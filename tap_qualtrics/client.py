import base64
import json
import random
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple
from urllib.parse import urlsplit

import backoff
import requests
from requests.exceptions import (
    ChunkedEncodingError,
    ConnectionError as RequestsConnectionError,
    Timeout,
)
from singer import get_logger, metrics

from tap_qualtrics.exceptions import (ERROR_CODE_EXCEPTION_MAPPING,
                                      QualtricsBadGatewayError, QualtricsError,
                                      QualtricsInternalServerError,
                                      QualtricsRateLimitError,
                                      QualtricsServiceUnavailableError,
                                      QualtricsUnauthorizedError)

LOGGER = get_logger()
REQUEST_TIMEOUT = 300
MAX_POLL_ATTEMPTS = 60
POLL_INTERVAL = 5  # seconds between status checks
# Reference for qualtrics scopes https://api.qualtrics.com/1450e85735dbf-o-auth-2-0-scopes
QUALTRICS_SCOPE = (
    "read:activity_logs "
    "read:contact_frequency_rules read:contact_transactions read:directories "
    "read:directory_contacts read:distributions read:divisions read:groups "
    "read:libraries read:mailing_list_contacts read:mailing_lists "
    "read:organizations read:subscriptions read:survey_responses read:surveys "
    "read:users read:tickets read:samples "
    "read:directory_segments manage:erasure_requests"
)


def parse_grant_types(grant_type_value: Any) -> set:
    """Normalize configured grant types into a set."""
    if not grant_type_value:
        return set()
    if isinstance(grant_type_value, str):
        return {
            value.strip()
            for value in grant_type_value.split(",")
            if value.strip()
        }
    return {str(grant_type_value).strip()}


def wait_if_retry_after(details_or_exception) -> float:
    """Return retry wait seconds from Retry-After header when available."""
    if isinstance(details_or_exception, dict):
        exception = details_or_exception.get("exception")
    else:
        exception = details_or_exception
    response = getattr(exception, "response", None)

    if response is not None and getattr(response, "headers", None):
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return float(retry_after)
            except (TypeError, ValueError):
                pass

    return random.randint(3, 7)


def raise_for_error(response: requests.Response) -> None:
    """Raise the appropriate exception for non-2xx responses."""
    try:
        response_json = response.json()
    except (ValueError, AttributeError):
        response_json = {}
    if not isinstance(response_json, dict):
        response_json = {}
    if response.status_code not in [200, 201, 204]:
        meta = response_json.get("meta")
        meta_error = meta.get("error") if isinstance(meta, dict) else None
        error_code = None
        if response_json.get("error"):
            message = (
                f"HTTP-error-code: {response.status_code}, "
                f"Error: {response_json.get('error')}"
            )
        elif isinstance(meta_error, dict) and meta_error.get("errorMessage"):
            error_code = meta_error.get("errorCode")
            message = (
                f"HTTP-error-code: {response.status_code}, "
                f"Error: {meta_error['errorMessage']} ({error_code})"
            )
            url = getattr(response, "url", None)
            if isinstance(url, str) and url:
                # Path only: query strings are not logged.
                message += f", path: {urlsplit(url).path}"
            if meta.get("requestId"):
                message += f", requestId: {meta['requestId']}"
        else:
            error_message = ERROR_CODE_EXCEPTION_MAPPING.get(
                response.status_code, {}
            ).get("message", "Unknown Error")
            message = (
                f"HTTP-error-code: {response.status_code}, "
                f"Error: {response_json.get('message', error_message)}"
            )
        exc = ERROR_CODE_EXCEPTION_MAPPING.get(response.status_code, {}).get(
            "raise_exception", QualtricsError
        )
        raise exc(message, response, error_code=error_code) from None


class Client:  # pylint: disable=too-many-instance-attributes
    """HTTP client for the Qualtrics API (OAuth2 client credentials auth)."""

    def __init__(
        self,
        config: Mapping[str, Any],
        config_path: Optional[str] = None,
    ) -> None:
        self.config = config
        self.config_path = Path(config_path) if config_path else None
        self.data_center = config.get("data_center")
        if not isinstance(self.data_center, str) or not re.fullmatch(
            r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?", self.data_center
        ):
            raise QualtricsError("Invalid data_center: expected a single Qualtrics data-center label.")
        self._hostname = f"{self.data_center}.qualtrics.com".lower()
        self.grant_types = parse_grant_types(config.get("auth_method"))
        self._session = requests.Session()
        self.base_url = f"https://{self.data_center}.qualtrics.com/API/v3"
        config_request_timeout = config.get("request_timeout")
        self.request_timeout = (
            float(config_request_timeout)
            if config_request_timeout
            else REQUEST_TIMEOUT
        )
        self.start_date = config.get("start_date")
        self.page_size = int(config.get("page_size", 100))
        self.access_token = config.get("access_token")
        self.__expires = datetime.now(timezone.utc) - timedelta(seconds=10)
        self.oauth_token_endpoint = f"https://{self.data_center}.qualtrics.com/oauth2/token"

    def __enter__(self):
        self._obtain_oauth_token()
        return self

    def __exit__(self, exception_type, exception_value, traceback):
        self._session.close()

    def fork(self) -> "Client":
        """Create a client copy with an independent requests session."""
        clone = Client(self.config, config_path=str(self.config_path) if self.config_path else None)
        clone.access_token = self.access_token
        clone._Client__expires = self.__expires  # pylint: disable=protected-access
        return clone

    def _get_headers(self) -> Dict[str, str]:
        """Get default headers for API requests."""
        return {
            "Content-Type": "application/json"
        }

    def check_api_credentials(self) -> None:
        pass

    def _validate_url(self, url: str) -> None:
        """Reject destinations outside the configured HTTPS Qualtrics origin."""
        try:
            if not isinstance(url, str) or any(
                char.isspace() or ord(char) < 32 or ord(char) == 127 or char == "\\"
                for char in url
            ):
                raise ValueError
            parsed = urlsplit(url)
            valid = (
                parsed.scheme == "https"
                and parsed.hostname == self._hostname
                and parsed.port in (None, 443)
                and parsed.username is None
                and parsed.password is None
                and not parsed.fragment
            )
        except ValueError:
            valid = False
        if not valid:
            raise QualtricsError(
                "Refusing request outside the configured HTTPS Qualtrics origin or with an invalid URL."
            )

    def _build_basic_auth_headers(self) -> Dict[str, str]:
        """Build Basic auth headers for client credentials token requests."""
        client_id = self.config.get("client_id")
        client_secret = self.config.get("client_secret")
        credentials = f"{client_id}:{client_secret}"
        encoded_credentials = base64.b64encode(credentials.encode()).decode()
        return {
            "Authorization": f"Basic {encoded_credentials}"
        }

    def _persist_authorization_code_tokens(
        self,
        access_token: str,
        refresh_token: Optional[str],
    ) -> None:
        """Persist refreshed OAuth tokens for subsequent tap runs."""
        if isinstance(self.config, dict):
            self.config["access_token"] = access_token
            if refresh_token:
                self.config["refresh_token"] = refresh_token

        if not self.config_path:
            return

        with self.config_path.open("w", encoding="utf-8") as config_file:
            json.dump(self.config, config_file, indent=4)
            config_file.write("\n")

    def _refresh_authorization_code_token(self) -> None:
        """Refresh an access token for authorization_code clients."""
        refresh_token = self.config.get("refresh_token")
        if not refresh_token:
            raise QualtricsError(
                "Missing required OAuth2 credential: refresh_token"
            )

        LOGGER.info("Authenticating with OAuth2 authorization_code flow via refresh_token")

        data = {
            "grant_type": "refresh_token",
            "client_id": self.config.get("client_id"),
            "client_secret": self.config.get("client_secret"),
            "refresh_token": refresh_token,
            "redirect_uri": self.config.get("redirect_uri"),
        }

        self._validate_url(self.oauth_token_endpoint)
        response = self._session.post(
            self.oauth_token_endpoint,
            data=data,
            timeout=self.request_timeout,
            allow_redirects=False,
        )
        if response.status_code != 200:
            raise QualtricsError(
                f"Failed to refresh OAuth2 token: HTTP {response.status_code}"
            )

        token_response = response.json()
        self.access_token = token_response.get("access_token")
        if not self.access_token:
            raise QualtricsError("No access_token in OAuth2 response")

        # Qualtrics may rotate refresh tokens on refresh.
        self._persist_authorization_code_tokens(
            self.access_token,
            token_response.get("refresh_token"),
        )

        LOGGER.info("Successfully refreshed OAuth2 access token")

        expires_in_seconds = token_response.get("expires_in", 60) - 60
        self.__expires = datetime.now(timezone.utc) + timedelta(
            seconds=max(expires_in_seconds, 0)
        )

    def _obtain_oauth_token(self) -> None:
        """Obtain OAuth2 access token using the configured grant flow."""
        client_id = self.config.get("client_id")
        client_secret = self.config.get("client_secret")

        if not client_id or not client_secret:
            raise QualtricsError(
                "Missing required OAuth2 credentials: client_id and client_secret"
            )

        if "authorization_code" in self.grant_types:
            if self.access_token:
                LOGGER.info(
                    "Authenticating with OAuth2 authorization_code flow using configured access_token"
                )
                return
            self._refresh_authorization_code_token()
            return

        # Check if the token is still valid
        if self.access_token and datetime.now(timezone.utc) < self.__expires:
            LOGGER.info("Authenticating with OAuth2 client_credentials flow using cached access token")
            return

        LOGGER.info("Authenticating with OAuth2 client_credentials flow")
        headers = self._build_basic_auth_headers()

        data = {
            "grant_type": "client_credentials",
            "scope": QUALTRICS_SCOPE,
        }

        try:
            self._validate_url(self.oauth_token_endpoint)
            response = self._session.post(
                self.oauth_token_endpoint,
                headers=headers,
                data=data,
                timeout=self.request_timeout,
                allow_redirects=False,
            )
            if response.status_code != 200:
                raise QualtricsError(
                    f"Failed to obtain OAuth2 token: HTTP {response.status_code}"
                )
            token_response = response.json()
            self.access_token = token_response.get("access_token")
            if not self.access_token:
                raise QualtricsError("No access_token in OAuth2 response")

            LOGGER.info("Successfully obtained OAuth2 access token")

            # Set token expiration time and pad a 60 seconds buffer to avoid using an expired token
            expires_in_seconds = token_response.get("expires_in") - 60
            self.__expires = datetime.now(timezone.utc) + timedelta(seconds=expires_in_seconds)

        except requests.exceptions.RequestException as e:
            raise QualtricsError(f"Failed to obtain OAuth2 token: {str(e)}") from e

    def authenticate(self, headers: Dict, params: Dict) -> Tuple[Dict, Dict]:
        """Authenticates the request with OAuth2 Bearer token"""
        headers["Authorization"] = f"Bearer {self.access_token}"
        return headers, params

    def make_request(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, Any]] = None,
        body: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
        path: Optional[str] = None,
    ) -> Any:
        """
        Sends an HTTP request to the specified API endpoint.
        """
        endpoint = endpoint or f"{self.base_url}/{path}"
        self._validate_url(endpoint)
        # Get the access token if it's not already set or expired
        self._obtain_oauth_token()

        params = params or {}
        headers = headers or {}
        body = body or {}
        headers, params = self.authenticate(headers, params)
        try:
            return self._make_request(
                method,
                endpoint,
                headers=headers,
                params=params,
                data=body,
                json=json,
                timeout=self.request_timeout
            )
        except QualtricsUnauthorizedError:
            # Token expired mid-sync; force refresh and retry once
            self.access_token = None
            self._obtain_oauth_token()
            headers["Authorization"] = f"Bearer {self.access_token}"
            return self._make_request(
                method,
                endpoint,
                headers=headers,
                params=params,
                data=body,
                json=json,
                timeout=self.request_timeout
            )

    @backoff.on_exception(
        wait_gen=backoff.expo,
        exception=(
            ConnectionResetError,
            RequestsConnectionError,
            ChunkedEncodingError,
            Timeout,
            QualtricsInternalServerError,
            QualtricsServiceUnavailableError,
            QualtricsBadGatewayError,
        ),
        max_tries=5,
        factor=2,
    )
    @backoff.on_exception(
        backoff.runtime,
        exception=(QualtricsRateLimitError,),
        max_tries=5,
        value=wait_if_retry_after,
        jitter=None,
    )
    def _make_request(
        self, method: str, url: str, **kwargs
    ) -> requests.Response:
        """Low-level request with retry/backoff."""
        kwargs.setdefault("headers", self._get_headers())
        kwargs.setdefault("timeout", self.request_timeout)
        kwargs["allow_redirects"] = False
        with metrics.http_request_timer(url):
            response = self._session.request(method.upper(), url, **kwargs)
        raise_for_error(response)
        return response

    def get(
        self,
        path: str,
        params: Optional[Dict] = None,
        full_url: Optional[str] = None,
    ) -> Any:
        """GET request. Uses full_url when provided (for next-page URLs)."""
        url = full_url or f"{self.base_url}/{path}"
        return self.make_request("GET", url, params=params).json()

    def post(
        self,
        path: str,
        payload: Optional[Dict] = None,
        full_url: Optional[str] = None,
    ) -> Any:
        """POST request with JSON body."""
        url = full_url or f"{self.base_url}/{path}"
        return self.make_request("POST", url, json=payload).json()

    def get_file(
        self,
        path: str,
        full_url: Optional[str] = None,
    ) -> requests.Response:
        """GET request returning the raw response (for file downloads)."""
        url = full_url or f"{self.base_url}/{path}"
        headers = dict(self._get_headers())
        # remove Content-Type for binary downloads
        headers.pop("Content-Type", None)
        return self.make_request("GET", url, headers=headers)

    def poll_export(
        self,
        status_path: str,
        max_attempts: int = MAX_POLL_ATTEMPTS,
        interval: int = POLL_INTERVAL,
    ) -> Any:
        """Poll an async export status endpoint until status == 'complete'."""
        for _ in range(max_attempts):
            response = self.get(status_path)
            status = (response.get("result") or {}).get("status", "")
            if status.lower() in ("complete", "completed"):
                return response
            if status.lower() in ("failed", "cancelled", "error"):
                raise QualtricsError(f"Export failed with status: {status}")
            time.sleep(interval)
        raise QualtricsError(f"Export did not complete after {max_attempts} attempts")
