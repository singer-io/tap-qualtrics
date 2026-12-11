class QualtricsError(Exception):
    """class representing Generic Http error."""

    def __init__(self, message=None, response=None, error_code=None):
        super().__init__(message)
        self.message = message
        self.response = response
        # Qualtrics `meta.error.errorCode`, e.g. "GD_2.0".
        self.error_code = error_code


class QualtricsBackoffError(QualtricsError):
    """class representing backoff error handling."""

class QualtricsBadRequestError(QualtricsError):
    """class representing 400 status code."""

class QualtricsUnauthorizedError(QualtricsError):
    """class representing 401 status code."""


class QualtricsForbiddenError(QualtricsError):
    """class representing 403 status code."""

class QualtricsNotFoundError(QualtricsError):
    """class representing 404 status code."""

class QualtricsConflictError(QualtricsError):
    """class representing 409 status code."""

class QualtricsUnprocessableEntityError(QualtricsError):
    """class representing 422 status code."""

class QualtricsRateLimitError(QualtricsBackoffError):
    """class representing 429 status code."""

class QualtricsInternalServerError(QualtricsBackoffError):
    """class representing 500 status code."""

class QualtricsNotImplementedError(QualtricsError):
    """class representing 501 status code."""

class QualtricsBadGatewayError(QualtricsError):
    """class representing 502 status code."""

class QualtricsServiceUnavailableError(QualtricsBackoffError):
    """class representing 503 status code."""

class QualtricsPaginationError(QualtricsError):
    """Raised when a paginated listing endpoint cannot be walked to completion safely -
    either a repeated page URL was observed (the API is looping) or an iteration safety
    cap was reached. Raised explicitly rather than silently truncating results, since a
    partial listing (e.g. of surveys during discovery) would otherwise look identical to
    a complete one and silently drop records downstream."""

ERROR_CODE_EXCEPTION_MAPPING = {
    400: {
        "raise_exception": QualtricsBadRequestError,
        "message": "A validation exception has occurred."
    },
    401: {
        "raise_exception": QualtricsUnauthorizedError,
        "message": (
            "The access token provided is expired, revoked, malformed "
            "or invalid for other reasons."
        )
    },
    403: {
        "raise_exception": QualtricsForbiddenError,
        "message": "You are missing the following required scopes: read"
    },
    404: {
        "raise_exception": QualtricsNotFoundError,
        "message": "The resource you have specified cannot be found."
    },
    409: {
        "raise_exception": QualtricsConflictError,
        "message": (
            "The API request cannot be completed because the requested "
            "operation would conflict with an existing item."
        )
    },
    422: {
        "raise_exception": QualtricsUnprocessableEntityError,
        "message": "The request content itself is not processable by the server."
    },
    429: {
        "raise_exception": QualtricsRateLimitError,
        "message": "The API rate limit for your organisation/application pairing has been exceeded."
    },
    500: {
        "raise_exception": QualtricsInternalServerError,
        "message": "The server encountered an unexpected condition which prevented" \
            " it from fulfilling the request."
    },
    501: {
        "raise_exception": QualtricsNotImplementedError,
        "message": "The server does not support the functionality required to fulfill the request."
    },
    502: {
        "raise_exception": QualtricsBadGatewayError,
        "message": "Server received an invalid response."
    },
    503: {
        "raise_exception": QualtricsServiceUnavailableError,
        "message": "API service is currently unavailable."
    }
}
