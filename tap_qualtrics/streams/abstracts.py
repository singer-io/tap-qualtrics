from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional

from singer import (
    Transformer,
    get_bookmark,
    get_logger,
    metadata,
    metrics,
    utils,
    write_bookmark,
    write_record,
    write_schema,
)

from tap_qualtrics.exceptions import (
    QualtricsError,
    QualtricsForbiddenError,
    QualtricsInternalServerError,
    QualtricsNotFoundError,
    QualtricsUnauthorizedError,
)

LOGGER = get_logger()


def _bookmark_datetime(value: str) -> datetime:
    """Treat the empty child-stream bookmark as earlier than any timestamp."""
    if value == "":
        return datetime.min.replace(tzinfo=timezone.utc)
    return utils.strptime_to_utc(value)


def _validate_bookmark_state(state: Dict, stream: str) -> None:
    if isinstance(state, dict):
        bookmarks = state.get("bookmarks", {})
        if isinstance(bookmarks, dict) and isinstance(bookmarks.get(stream, {}), dict):
            return
    message = f"Invalid bookmark state for stream '{stream}': expected bookmark objects."
    LOGGER.error(message)
    raise QualtricsError(message)


def _get_nested(data: Any, key_path: str) -> Any:
    """Navigate a dot-separated path through a nested dict."""
    for key in key_path.split("."):
        if isinstance(data, dict):
            data = data.get(key)
        else:
            return None
    return data


class BaseStream(ABC):
    """Abstract base class for all Singer streams."""

    tap_stream_id: str = ""
    key_properties: List[str] = []
    replication_method: str = "FULL_TABLE"
    replication_keys: List[str] = []
    http_method: str = "GET"
    path: str = ""
    # dot-path into the response JSON where the list of records lives
    data_key: str = "result.elements"
    # dot-path into the response JSON for the next-page URL/token
    next_page_key: str = "result.nextPage"
    page_size: int = 100
    children: List[str] = []
    parent: Optional[str] = None
    response_record_fields: Dict[str, type] = {}

    def __init__(self, client=None, catalog_entry=None) -> None:
        self.client = client
        self.catalog_entry = catalog_entry
        self.catalog = None  # full singer.Catalog; set for dynamic-schema streams
        self.url_endpoint = ""
        if catalog_entry:
            self.schema = catalog_entry.schema.to_dict()
            self.mdata = metadata.to_map(catalog_entry.metadata)
        else:
            self.schema = {}
            self.mdata = {}
        if client:
            # stream's class-level page_size is an endpoint-specific cap; never exceed it
            self.page_size = min(client.page_size, type(self).page_size)
        self.child_to_sync: List["BaseStream"] = []

    # ------------------------------------------------------------------ #
    # Abstract interface                                                   #
    # ------------------------------------------------------------------ #

    @abstractmethod
    def sync(self, state: Dict, transformer: Transformer, parent_id: Any = None) -> int:
        """Perform a full sync of this stream and return the record count."""

    # ------------------------------------------------------------------ #
    # Helpers                                                              #
    # ------------------------------------------------------------------ #

    def is_selected(self) -> bool:
        return bool(metadata.get(self.mdata, (), "selected"))

    def write_schema(self) -> None:
        try:
            write_schema(self.tap_stream_id, self.schema, self.key_properties)
        except OSError as err:
            LOGGER.error("OS Error writing schema for: %s", self.tap_stream_id)
            raise err

    def check_access(self, parent_record: Optional[Dict] = None) -> bool:
        """Return True if credentials can read this stream.

        Child streams require a parent_record to probe; without one they are
        assumed accessible.
        """
        path = getattr(self, "path", None)
        if not path:
            return True
        if self.parent and parent_record is None:
            return True
        try:
            probe = self._make_probe_path(parent_record) if parent_record is not None else path
            if not probe:
                return True
            self.client.get(probe, params={"pageSize": 1})
            return True
        except QualtricsForbiddenError:
            LOGGER.warning("Stream '%s' is not accessible due to authorization restrictions.", self.tap_stream_id)
            return False
        except QualtricsUnauthorizedError:
            # Some Qualtrics endpoints return 401 for endpoint-specific access;
            # keep discovery running so accessible streams remain available.
            LOGGER.warning("Stream '%s' is not accessible due to invalid or expired credentials.", self.tap_stream_id)
            return False


    def _make_probe_path(
        self,
        _parent_record: Dict,
    ) -> str:
        """Build probe URL for a parent record (top-level: no substitution needed)."""
        return getattr(self, "path", "")

    def _enrich_sample(
        self,
        sample: Dict,
        _parent_record: Dict,
    ) -> Dict:
        """Inject parent context so grandchild probes have the IDs they need."""
        return sample

    # ------------------------------------------------------------------ #
    # Pagination                                                           #
    # ------------------------------------------------------------------ #

    def _get_response_records(self, response: Any) -> Any:
        records = _get_nested(response, self.data_key)
        if not self.response_record_fields:
            return records

        expects_list = self.data_key.endswith(".elements")
        valid = isinstance(records, list if expects_list else dict)
        if valid:
            items = records if expects_list else [records]
            valid = all(
                isinstance(record, dict) and all(
                    isinstance(record.get(field), field_type)
                    for field, field_type in self.response_record_fields.items()
                )
                for record in items
            )
        if not valid:
            message = (
                f"Invalid response for stream '{self.tap_stream_id}': "
                f"expected '{self.data_key}' to contain "
                f"{'a list of records' if expects_list else 'a record'} "
                f"with fields {', '.join(self.response_record_fields)}."
            )
            LOGGER.error(message)
            raise QualtricsError(message)
        return records

    def _paginate(self, path: str, params: Optional[Dict] = None) -> Iterator[Any]:
        """Yield records from a paginated GET endpoint.

        Qualtrics returns a full URL in ``result.nextPage``; we follow it
        until it is null.
        """
        params = dict(params or {})
        params.setdefault("pageSize", self.page_size)
        next_url: Optional[str] = None
        visited_urls = set()

        while True:
            if next_url:
                response = self.client.get(path, full_url=next_url)
            else:
                response = self.client.get(path, params=params)
            records = self._get_response_records(response)
            if isinstance(records, list):
                yield from records
            elif isinstance(records, dict):
                yield records

            next_url = _get_nested(response, self.next_page_key)
            if not next_url:
                break
            if not isinstance(next_url, str) or next_url in visited_urls:
                raise QualtricsError(
                    f"Invalid or repeated pagination URL for stream '{self.tap_stream_id}'."
                )
            visited_urls.add(next_url)


class FullTableStream(BaseStream):
    """Full-table stream: dumps all records on every sync."""

    def get_records(
        self,
        _parent_id: Any = None,
    ) -> Iterator[Dict]:
        """Override in subclasses to customise how records are fetched."""
        yield from self._paginate(self.path)

    def sync(self, state: Dict, transformer: Transformer, parent_id: Any = None) -> int:
        with metrics.record_counter(self.tap_stream_id) as counter:
            for record in self.get_records(parent_id):
                transformed = transformer.transform(record, self.schema, self.mdata)
                if self.is_selected():
                    write_record(self.tap_stream_id, transformed)
                    counter.increment()
                for child in self.child_to_sync:
                    child.sync(state=state, transformer=transformer, parent_id=record)
            return counter.value


class IncrementalStream(BaseStream):
    """Base Class for Incremental Stream."""


    def get_bookmark(self, state: dict, stream: str, key: Any = None) -> str:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        _validate_bookmark_state(state, stream)
        return get_bookmark(
            state,
            stream,
            key or self.replication_keys[0],
            self.client.config["start_date"],
        )

    def write_bookmark(
        self,
        state: dict,
        stream: str,
        key: Any = None,
        value: Any = None,
    ) -> Dict:
        """A wrapper for singer.get_bookmark to deal with compatibility for
        bookmark values or start values."""
        if not (key or self.replication_keys):
            return state

        _validate_bookmark_state(state, stream)
        current_bookmark = get_bookmark(
            state,
            stream,
            key or self.replication_keys[0],
            self.client.config["start_date"],
        )
        value = max(current_bookmark, value, key=_bookmark_datetime)
        return write_bookmark(
            state, stream, key or self.replication_keys[0], value
        )


    def get_records(
        self,
        _parent_id: Any = None,
        bookmark: str = "",
    ) -> Iterator[Dict]:
        params: Dict = {}
        if bookmark:
            params["startDate"] = bookmark
        yield from self._paginate(self.path, params)

    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_id: Any = None,
    ) -> int:
        """Implementation for `type: Incremental` stream."""
        bookmark = self.get_bookmark(state, self.tap_stream_id)
        max_bk = bookmark
        with metrics.record_counter(self.tap_stream_id) as counter:
            try:
                for record in self.get_records(parent_id, bookmark):
                    transformed = transformer.transform(record, self.schema, self.mdata)
                    record_bk = transformed.get(self.replication_keys[0], "")
                    if _bookmark_datetime(record_bk) >= _bookmark_datetime(bookmark):
                        counter.increment()
                        if self.is_selected():
                            write_record(self.tap_stream_id, transformed)
                        max_bk = max(max_bk, record_bk, key=_bookmark_datetime)
                        for child in self.child_to_sync:
                            child.sync(state=state, transformer=transformer, parent_id=record)
            finally:
                state = self.write_bookmark(state, self.tap_stream_id, value=max_bk)
            return counter.value


class SurveyScopedIncrementalStream(IncrementalStream):
    """Incremental survey child whose new records do not change the survey's lastModified.

    The parent calls it for every survey, so each survey keeps its own bookmark under
    ``bookmarks[<stream>]["surveys"][<survey_id>]``. The stream-level replication key
    holds the maximum across surveys.
    """

    sync_every_parent = True
    survey_bookmarks_key = "surveys"
    # Survey-specific errors that skip only that survey, as the Precog connector did:
    # any 404, GD_2.0 "Survey not found" (400) for listed surveys, and SL_6 "You do not
    # have permission to access distributions for this survey" (401).
    skippable_survey_error_codes = frozenset({"GD_2.0", "SL_6"})

    def _survey_bookmarks(self, state: Dict) -> Dict:
        _validate_bookmark_state(state, self.tap_stream_id)
        stream_state = state.setdefault("bookmarks", {}).setdefault(self.tap_stream_id, {})
        survey_bookmarks = stream_state.setdefault(self.survey_bookmarks_key, {})
        if not isinstance(survey_bookmarks, dict):
            message = (
                f"Invalid bookmark state for stream '{self.tap_stream_id}': "
                f"expected '{self.survey_bookmarks_key}' to be an object."
            )
            LOGGER.error(message)
            raise QualtricsError(message)
        return survey_bookmarks

    def _is_unavailable_survey_error(self, exc: QualtricsError) -> bool:
        return isinstance(exc, QualtricsNotFoundError) or (
            getattr(exc, "error_code", None) in self.skippable_survey_error_codes
        )

    def get_survey_bookmark(self, state: Dict, survey_id: str) -> str:
        # Surveys without their own bookmark backfill from start_date: the legacy
        # stream-level bookmark may be ahead of records the parent gate skipped.
        return self._survey_bookmarks(state).get(survey_id) or self.client.config["start_date"]

    def write_survey_bookmark(self, state: Dict, survey_id: str, value: str) -> Dict:
        survey_bookmarks = self._survey_bookmarks(state)
        current = survey_bookmarks.get(survey_id) or self.client.config["start_date"]
        survey_bookmarks[survey_id] = max(current, value, key=_bookmark_datetime)
        return self.write_bookmark(state, self.tap_stream_id, value=survey_bookmarks[survey_id])

    def sync(
        self,
        state: Dict,
        transformer: Transformer,
        parent_id: Any = None,
    ) -> int:
        survey_id = (parent_id or {}).get("id") if isinstance(parent_id, dict) else parent_id
        if not survey_id:
            return 0
        bookmark = self.get_survey_bookmark(state, survey_id)
        max_bk = bookmark
        with metrics.record_counter(self.tap_stream_id) as counter:
            records = iter(self.get_records(parent_id, bookmark))
            while True:
                # Only errors from this survey's listing may skip the survey; child
                # stream errors propagate so they cannot silently drop later records.
                try:
                    record = next(records)
                except StopIteration:
                    break
                except QualtricsError as exc:
                    if not self._is_unavailable_survey_error(exc):
                        raise
                    LOGGER.warning(
                        "Skipping %s for survey %s; its bookmark is unchanged: %s",
                        self.tap_stream_id, survey_id, exc,
                    )
                    return counter.value
                transformed = transformer.transform(record, self.schema, self.mdata)
                record_bk = transformed.get(self.replication_keys[0], "")
                if _bookmark_datetime(record_bk) >= _bookmark_datetime(bookmark):
                    if self.is_selected():
                        write_record(self.tap_stream_id, transformed)
                        counter.increment()
                    max_bk = max(max_bk, record_bk, key=_bookmark_datetime)
                    for child in self.child_to_sync:
                        child.sync(state=state, transformer=transformer, parent_id=record)
            # Records are not guaranteed to arrive in date order, so a partially
            # synced survey must keep its previous bookmark.
            self.write_survey_bookmark(state, survey_id, max_bk)
            return counter.value


# ------------------------------------------------------------------ #
# Specialised base classes                                             #
# ------------------------------------------------------------------ #

class SurveyChildStream(FullTableStream):
    """Stream whose records are fetched once per survey."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        survey_id = (parent_id or {}).get("id") or parent_id
        if not survey_id:
            return
        path = self.path.format(survey_id=survey_id)
        for record in self._paginate(path):
            record["survey_id"] = survey_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        survey_id = (parent_record or {}).get("id", "")
        return self.path.format(survey_id=survey_id) if survey_id else ""


class IncrementalSurveyChildStream(IncrementalStream):
    """Incremental stream fetched once per survey."""

    def __init__(self, client=None, catalog_entry=None) -> None:
        super().__init__(client=client, catalog_entry=catalog_entry)
        self._starting_bookmark = None

    def get_bookmark(self, state: dict, stream: str, key: Any = None) -> str:
        if self._starting_bookmark is None:
            self._starting_bookmark = super().get_bookmark(state, stream, key)
        return self._starting_bookmark

    def get_records(self, parent_id: Any = None, bookmark: str = "") -> Iterator[Dict]:
        survey_id = (parent_id or {}).get("id") or parent_id
        if not survey_id:
            return
        parent_bk = (parent_id or {}).get("lastModified", "") if isinstance(parent_id, dict) else ""
        path = self.path.format(survey_id=survey_id)
        for record in self._paginate(path):
            record["survey_id"] = survey_id
            record["lastModified"] = parent_bk
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        survey_id = (parent_record or {}).get("id", "")
        return self.path.format(survey_id=survey_id) if survey_id else ""


class DirectoryChildStream(FullTableStream):
    """Stream whose records are fetched once per directory."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        directory_id = (parent_id or {}).get("directoryId") or parent_id
        if not directory_id:
            return
        path = self.path.format(directory_id=directory_id)
        for record in self._paginate(path):
            record["directoryId"] = directory_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("directoryId", "")
        return self.path.format(directory_id=directory_id) if directory_id else ""

    def _enrich_sample(self, sample: Dict, parent_record: Dict) -> Dict:
        return {**sample, "_directory_id": (parent_record or {}).get("directoryId", "")}


class IncrementalDirectoryChildStream(IncrementalStream):
    """Incremental stream whose records are fetched once per directory."""

    def get_records(self, parent_id: Any = None, bookmark: str = "") -> Iterator[Dict]:
        directory_id = (parent_id or {}).get("directoryId") or parent_id
        if not directory_id:
            return
        path = self.path.format(directory_id=directory_id)
        params: Dict = {"pageSize": self.page_size}
        if bookmark:
            params["startDate"] = bookmark
        for record in self._paginate(path, params):
            record["directoryId"] = directory_id
            record["_directory_id"] = directory_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("directoryId", "")
        return self.path.format(directory_id=directory_id) if directory_id else ""

    def _enrich_sample(self, sample: Dict, parent_record: Dict) -> Dict:
        return {**sample, "_directory_id": (parent_record or {}).get("directoryId", "")}


class MailingListChildStream(FullTableStream):
    """Stream whose records are fetched once per (directory, mailing-list) pair."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        mailing_list_id = parent_id.get("mailingListId", "")
        if not directory_id or not mailing_list_id:
            return
        path = self.path.format(directory_id=directory_id, mailing_list_id=mailing_list_id)
        yield from self._paginate(path)

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        mailing_list_id = (parent_record or {}).get("mailingListId", "")
        if directory_id and mailing_list_id:
            return self.path.format(directory_id=directory_id, mailing_list_id=mailing_list_id)
        return ""


class IncrementalMailingListChildStream(IncrementalStream):
    """Incremental stream fetched once per (directory, mailing-list) pair.

    Uses parent's lastModifiedDate.
    """

    def get_records(self, parent_id: Any = None, bookmark: str = "") -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        mailing_list_id = parent_id.get("mailingListId", "")
        if not directory_id or not mailing_list_id:
            return
        parent_bk = parent_id.get("lastModifiedDate", "")
        path = self.path.format(directory_id=directory_id, mailing_list_id=mailing_list_id)
        for record in self._paginate(path):
            record["lastModifiedDate"] = parent_bk
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        mailing_list_id = (parent_record or {}).get("mailingListId", "")
        if directory_id and mailing_list_id:
            return self.path.format(directory_id=directory_id, mailing_list_id=mailing_list_id)
        return ""


class GroupChildStream(FullTableStream):
    """Stream whose records are fetched once per group."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        group_id = (parent_id or {}).get("id") or parent_id
        if not group_id:
            return
        path = self.path.format(group_id=group_id)
        for record in self._paginate(path):
            record["groupId"] = group_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        group_id = (parent_record or {}).get("id", "")
        return self.path.format(group_id=group_id) if group_id else ""


class LibraryChildStream(FullTableStream):
    """Stream whose records are fetched once per library."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        library_id = (parent_id or {}).get("libraryId") or parent_id
        if not library_id:
            return
        path = self.path.format(library_id=library_id)
        for record in self._paginate(path):
            record["libraryId"] = library_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        library_id = (parent_record or {}).get("libraryId", "")
        return self.path.format(library_id=library_id) if library_id else ""


class SampleChildStream(FullTableStream):
    """Stream whose records are fetched once per (directory, sample) pair."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        sample_id = parent_id.get("sampleId", parent_id.get("id", ""))
        if not directory_id or not sample_id:
            return
        path = self.path.format(directory_id=directory_id, sample_id=sample_id)
        for record in self._paginate(path):
            record["sampleId"] = sample_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        sample_id = (parent_record or {}).get("sampleId", (parent_record or {}).get("id", ""))
        if directory_id and sample_id:
            return self.path.format(directory_id=directory_id, sample_id=sample_id)
        return ""


class SegmentChildStream(FullTableStream):
    """Stream whose records are fetched once per (directory, segment) pair."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        segment_id = parent_id.get("segmentId", "")
        if not directory_id or not segment_id:
            return
        path = self.path.format(directory_id=directory_id, segment_id=segment_id)
        for record in self._paginate(path):
            record["segmentId"] = segment_id
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        segment_id = (parent_record or {}).get("segmentId", "")
        if directory_id and segment_id:
            return self.path.format(directory_id=directory_id, segment_id=segment_id)
        return ""


class IncrementalSegmentChildStream(IncrementalStream):
    """Incremental stream fetched once per (directory, segment) pair.

    Uses parent's lastModifiedDate.
    """

    def get_records(self, parent_id: Any = None, bookmark: str = "") -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        segment_id = parent_id.get("segmentId", "")
        if not directory_id or not segment_id:
            return
        parent_bk = parent_id.get("lastModifiedDate", "")
        path = self.path.format(directory_id=directory_id, segment_id=segment_id)
        for record in self._paginate(path):
            record["segmentId"] = segment_id
            record["lastModifiedDate"] = parent_bk
            yield record

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        segment_id = (parent_record or {}).get("segmentId", "")
        if directory_id and segment_id:
            return self.path.format(directory_id=directory_id, segment_id=segment_id)
        return ""


class ContactChildStream(FullTableStream):
    """Stream whose records are fetched once per (directory, contact) pair."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        if not parent_id:
            return
        directory_id = parent_id.get("_directory_id", "")
        contact_id = parent_id.get("contactId", "")
        if not directory_id or not contact_id:
            return
        path = self.path.format(directory_id=directory_id, contact_id=contact_id)
        yield from self._paginate(path)

    def _make_probe_path(self, parent_record: Dict) -> str:
        directory_id = (parent_record or {}).get("_directory_id", "")
        contact_id = (parent_record or {}).get("contactId", "")
        if directory_id and contact_id:
            return self.path.format(directory_id=directory_id, contact_id=contact_id)
        return ""


class TicketChildStream(FullTableStream):
    """Stream whose records are fetched once per ticket."""

    def get_records(self, parent_id: Any = None) -> Iterator[Dict]:
        ticket_id = (
            (parent_id or {}).get("key")
            or (parent_id or {}).get("ticketId")
            or (parent_id or {}).get("id")
            or parent_id
        )
        if not ticket_id:
            return
        path = self.path.format(ticket_id=ticket_id)
        yield from self._paginate(path)

    def _make_probe_path(self, parent_record: Dict) -> str:
        ticket_id = (
            (parent_record or {}).get("key")
            or (parent_record or {}).get("ticketId")
            or (parent_record or {}).get("id", "")
        )
        return self.path.format(ticket_id=ticket_id) if ticket_id else ""


class ChildBaseStream(IncrementalStream):
    """Base Class for Child Stream - mirrors tap-gitlab ChildBaseStream pattern."""

    bookmark_value = None
    # True when the parent has already filtered by a bookmark that this stream's
    # replication key is copied from, so a stream-wide bookmark must not re-filter.
    parent_filters_records = False

    def get_url_endpoint(self, _parent_obj=None) -> str:
        """Override in subclasses to build the child's URL from the parent record."""
        return ""

    def modify_object(self, record: Dict, _parent_record: Dict = None) -> Dict:
        """Override to inject parent context (IDs, replication key) into each record."""
        return record

    def get_records(
        self,
        parent_id: Any = None,
        bookmark: str = "",
    ) -> Iterator[Any]:  # pylint: disable=unused-argument
        """Paginate self.url_endpoint, which sync() sets before calling this."""
        _ = (parent_id, bookmark)
        if not self.url_endpoint:
            return
        try:
            yield from self._paginate(self.url_endpoint)
        except QualtricsInternalServerError:
            LOGGER.warning(
                "API returned HTTP 500 for %s at %s; allowing retry/backoff to handle the transient server error.",
                self.tap_stream_id,
                self.url_endpoint,
            )
            raise

    # pylint: disable=access-member-before-definition
    def get_bookmark(self, state: Dict, stream: str, key: Any = None) -> str:
        """Singleton bookmark; defaults to '' so all records pass on first run without state."""
        if self.parent_filters_records:
            return ""
        if self.bookmark_value is None:
            bk = get_bookmark(state, stream, key or self.replication_keys[0], None)
            self.bookmark_value = bk if bk is not None else ""
        return self.bookmark_value

    def sync(self, state: Dict, transformer: Transformer, parent_id: Any = None) -> int:
        """Tap-gitlab-style: set URL from parent → fetch → modify → filter → write."""
        bookmark = self.get_bookmark(state, self.tap_stream_id)
        max_bk = bookmark
        self.url_endpoint = self.get_url_endpoint(parent_id)

        with metrics.record_counter(self.tap_stream_id) as counter:
            try:
                for record in self.get_records(parent_id=parent_id, bookmark=bookmark):
                    record = self.modify_object(record, parent_id)
                    transformed = transformer.transform(record, self.schema, self.mdata)
                    record_bk = transformed.get(self.replication_keys[0], "")
                    if _bookmark_datetime(record_bk) >= _bookmark_datetime(bookmark):
                        counter.increment()
                        if self.is_selected():
                            write_record(self.tap_stream_id, transformed)
                        max_bk = max(max_bk, record_bk, key=_bookmark_datetime)
                        for child in self.child_to_sync:
                            child.sync(state=state, transformer=transformer, parent_id=record)
            finally:
                state = self.write_bookmark(state, self.tap_stream_id, value=max_bk)
                # Keep child bookmarks moving with the parent only when both streams
                # use the same replication key (e.g. segments -> segment_contacts).
                for child in self.child_to_sync:
                    child_keys = getattr(child, "replication_keys", []) or []
                    parent_keys = self.replication_keys or []
                    if child_keys and parent_keys and child_keys[0] == parent_keys[0]:
                        state = child.write_bookmark(
                            state,
                            child.tap_stream_id,
                            value=max_bk,
                        )
            return counter.value
