import io
import json
import hashlib
import shutil
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from itertools import islice
from typing import Any, Dict, Iterator

import backoff
from requests.exceptions import ChunkedEncodingError, ConnectionError as RequestsConnectionError, Timeout
from singer import (
    Transformer,
    get_bookmark,
    get_logger,
    metadata,
    metrics,
    write_bookmark,
    write_record,
    write_schema,
)
from urllib3.exceptions import ProtocolError, ReadTimeoutError

from tap_qualtrics.client import Client
from tap_qualtrics.exceptions import (
    QualtricsBadRequestError,
    QualtricsError,
    QualtricsForbiddenError,
    QualtricsBadGatewayError,
    QualtricsInternalServerError,
    QualtricsRateLimitError,
    QualtricsServiceUnavailableError,
)
from tap_qualtrics.streams.abstracts import IncrementalStream

LOGGER = get_logger()
DISCOVERY_MAX_WORKERS = 4
DISCOVERY_SAMPLE_RECORD_LIMIT = 50
AUDIT_DOWNLOAD_MAX_TRIES = 5


def _canonical_json(value: Any) -> str:
    """Return deterministic JSON for hashing, tolerating non-serializable values."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _ensure_record_id(record: Dict) -> Dict:
    """Guarantee a stable string id for Singer key_properties compatibility."""
    if record.get("id"):
        return record
    digest = hashlib.sha256(_canonical_json(record).encode("utf-8")).hexdigest()
    record["id"] = digest
    return record


class _JsonStream:
    """Split a JSON stream into values without retaining previous records."""

    def __init__(self, source):
        self.source = source
        self.buffer = ""
        self.position = 0

    def _fill(self):
        self.buffer = self.source.read(4096)
        self.position = 0
        return bool(self.buffer)

    def peek(self):
        while self.position < len(self.buffer) or self._fill():
            char = self.buffer[self.position]
            if char not in " \t\r\n":
                return char
            self.position += 1
        return ""

    def expect(self, char):
        if self.peek() != char:
            raise ValueError(f"Expected {char!r} in audit export")
        self.position += 1

    def read_value(self):
        first = self.peek()
        if not first:
            raise ValueError("Incomplete JSON value in audit export")
        chunks = []
        start = self.position
        stack = []
        in_string = False
        escaped = False
        scalar = first not in '{["'
        if first in "[{":
            stack.append("]" if first == "[" else "}")
            self.position += 1
        elif first == '"':
            in_string = True
            self.position += 1
        complete = False
        while not complete:
            if self.position == len(self.buffer):
                chunks.append(self.buffer[start:self.position])
                if not self._fill():
                    if scalar:
                        break
                    raise ValueError("Incomplete JSON value in audit export")
                start = 0
            char = self.buffer[self.position]
            if scalar and char in " \t\r\n,]}":
                break
            self.position += 1
            if in_string:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    in_string = False
                    complete = not stack
            elif char == '"':
                in_string = True
            elif char in "[{":
                stack.append("]" if char == "[" else "}")
            elif char in "]}":
                if not stack or stack.pop() != char:
                    raise ValueError("Mismatched JSON brackets in audit export")
                complete = not stack
        chunks.append(self.buffer[start:self.position])
        return json.loads("".join(chunks))


def _read_json_array(reader):
    reader.expect("[")
    if reader.peek() == "]":
        reader.expect("]")
        return
    has_more = True
    while has_more:
        yield reader.read_value()
        delimiter = reader.peek()
        if delimiter == "]":
            reader.expect("]")
            has_more = False
        else:
            reader.expect(",")


def _read_json_object(reader):
    reader.expect("{")
    record = {}
    wrapped = False
    if reader.peek() == "}":
        reader.expect("}")
        yield record
        return
    has_more = True
    while has_more:
        if reader.peek() != '"':
            raise ValueError("Expected a JSON object key in audit export")
        key = reader.read_value()
        reader.expect(":")
        if key == "events" and reader.peek() == "[":
            wrapped = True
            yield from _read_json_array(reader)
        else:
            record[key] = reader.read_value()
        delimiter = reader.peek()
        if delimiter == "}":
            reader.expect("}")
            has_more = False
        else:
            reader.expect(",")
    if not wrapped:
        yield record


def _iter_json_records(source):
    """Read NDJSON, a JSON array, or an object containing an events array."""
    with io.TextIOWrapper(source, encoding="utf-8-sig") as text:
        reader = _JsonStream(text)
        first = reader.peek()
        while first:
            if first == "[":
                yield from _read_json_array(reader)
            elif first == "{":
                yield from _read_json_object(reader)
            else:
                raise ValueError("Expected an object or array in audit export")
            first = reader.peek()


class _ResponseReader(io.RawIOBase):
    """Adapt urllib3's EOF behavior to BufferedReader's IOBase contract."""

    def __init__(self, raw):
        super().__init__()
        self.raw = raw

    def readable(self):
        return True

    def readinto(self, buffer):
        data = self.raw.read(len(buffer))
        buffer[:len(data)] = data
        return len(data)


def _iter_zip_records(archive):
    with zipfile.ZipFile(archive) as zip_file:
        for name in zip_file.namelist():
            if not name.endswith("/"):
                with zip_file.open(name) as member:
                    yield from _iter_json_records(member)


def _iter_export_source(source, seekable=False):
    header = source.peek(4)
    while header and not header.lstrip(b" \t\r\n"):
        source.read(len(header))
        header = source.peek(4)
    if not header:
        return
    if header.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")):
        if seekable:
            yield from _iter_zip_records(source)
        else:
            with tempfile.TemporaryFile() as archive:
                shutil.copyfileobj(source, archive, length=64 * 1024)
                archive.seek(0)
                yield from _iter_zip_records(archive)
    else:
        yield from _iter_json_records(source)


def _iter_export_records(response):
    """Stream JSON exports; spool ZIP archives to disk for random access."""
    response.raw.decode_content = True
    with io.BufferedReader(_ResponseReader(response.raw)) as source:
        yield from _iter_export_source(source)


def _log_download_retry(details):
    LOGGER.warning(
        "Audit export download interrupted; retrying after %.1f seconds (attempt %d of %d).",
        details["wait"],
        details["tries"],
        AUDIT_DOWNLOAD_MAX_TRIES,
    )


@backoff.on_exception(
    backoff.expo,
    (
        ConnectionError,
        TimeoutError,
        RequestsConnectionError,
        ChunkedEncodingError,
        Timeout,
        ProtocolError,
        ReadTimeoutError,
    ),
    max_tries=AUDIT_DOWNLOAD_MAX_TRIES,
    factor=2,
    on_backoff=_log_download_retry,
)
def _download_export(client, path, archive):
    """Download a complete export before any records can be emitted."""
    archive.seek(0)
    archive.truncate()
    with closing(client.get_file(path, stream=True)) as response:
        response.raw.decode_content = True
        shutil.copyfileobj(response.raw, archive, length=64 * 1024)
    archive.seek(0)


class AuditExport(IncrementalStream):
    tap_stream_id = "audit_export"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["timestamp"]
    data_key = ""
    parent = "audit_export_event_types"
    dynamic_schema = True

    @classmethod
    def discover_dynamic_entries(cls, client):  # pylint: disable=too-many-locals
        """Return ((stream_name, schema, key_properties)[], skipped_names[]) for each event type."""
        from tap_qualtrics.schema import infer_schema  # pylint: disable=import-outside-toplevel

        def _worker_client():
            if isinstance(client, Client):
                return client.fork()
            return client

        try:
            resp = client.get("audit-events")
        except QualtricsForbiddenError as exc:
            LOGGER.warning("Cannot list audit event types during discovery: %s", exc)
            return [], []
        event_types = (resp.get("result") or {}).get("elements", [])
        unique_event_names = []
        seen = set()
        for event_type in event_types:
            event_name = event_type.get("name") if isinstance(event_type, dict) else event_type
            if not event_name or event_name in seen:
                continue
            seen.add(event_name)
            unique_event_names.append(event_name)

        discovery_start = client.start_date
        discovery_end = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Qualtrics has no documented cancel/delete endpoint for these export jobs.
        # Discovery therefore creates provider-managed jobs solely to infer
        # per-event schemas. This side effect is unavoidable provider behavior.
        # Worker concurrency is capped and local schema inference uses a bounded sample.
        @backoff.on_exception(
            backoff.expo,
            (
                QualtricsRateLimitError,
                QualtricsInternalServerError,
                QualtricsBadGatewayError,
                QualtricsServiceUnavailableError,
            ),
            max_tries=5,
            jitter=backoff.full_jitter,
        )
        def _fetch_records(worker_client, event_name):
            """Fetch a bounded sample; retries on rate limit."""
            body = {
                "eventName": event_name,
                "startDate": discovery_start,
                "endDate": discovery_end,
            }
            start = worker_client.post("audit-exports", body)
            export_id = (start.get("result") or {}).get("id", "")
            if not export_id:
                return []
            final = worker_client.poll_export(f"audit-exports/{export_id}")
            file_id = (final.get("result") or {}).get("fileId", export_id)
            resp_file = worker_client.get_file(
                f"audit-exports/{export_id}/files/{file_id}", stream=True
            )
            try:
                with closing(_iter_export_records(resp_file)) as records:
                    return list(islice(records, DISCOVERY_SAMPLE_RECORD_LIMIT))
            finally:
                resp_file.close()

        def _discover_event(event_name):
            try:
                records = _fetch_records(_worker_client(), event_name)
            except QualtricsRateLimitError:
                return (event_name, "rate_limited", None)
            except QualtricsError as exc:
                return (event_name, "error", exc)
            if not records:
                return (event_name, "empty", None)

            records = [_ensure_record_id(record or {}) for record in records]
            schema = infer_schema(records)
            schema["properties"]["event_type"] = {"type": ["null", "string"]}
            schema.setdefault("properties", {}).setdefault(
                "id",
                {"type": ["null", "string"]},
            )
            return (
                event_name,
                "entry",
                (f"audit_export__{event_name}", schema, ["id"], len(records)),
            )

        entries = []
        skipped = []
        with ThreadPoolExecutor(max_workers=min(DISCOVERY_MAX_WORKERS, len(unique_event_names)) or 1) as executor:
            for event_name, status, payload in executor.map(_discover_event, unique_event_names):
                if status == "entry":
                    stream_name, schema, key_props, record_count = payload
                    entries.append((stream_name, schema, key_props))
                    LOGGER.info(
                        "Discovered schema for audit_export__%s (%d sample records).",
                        event_name,
                        record_count,
                    )
                    continue
                if status == "rate_limited":
                    LOGGER.warning(
                        "Skipping '%s' from catalog: discovery retries were exhausted because the Qualtrics API remained rate limited, so there is no reliable schema to expose for this event type.",
                        event_name,
                    )
                elif status == "empty":
                    LOGGER.info(
                        "Skipping '%s' from catalog: the export returned no records in the discovery window, so this event type would create an empty schema with no usable data to sync.",
                        event_name,
                    )
                else:
                    LOGGER.warning(
                        "Skipping '%s' from catalog: export discovery failed with %s. This provider-side discovery job cannot be canceled by the tap.",
                        event_name,
                        payload,
                    )
                skipped.append(event_name)

        return entries, skipped

    # pylint: disable=too-many-branches
    def get_records(
        self,
        parent_id: Any = None,
        bookmark: str = "",
    ) -> Iterator[Dict]:
        event_name = (parent_id or {}).get("name") if isinstance(parent_id, dict) else parent_id
        if not event_name:
            return

        start_date = bookmark or self.client.start_date
        end_date = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        body = {"eventName": event_name, "startDate": start_date, "endDate": end_date}
        try:
            start = self.client.post("audit-exports", body)
        except QualtricsBadRequestError:
            LOGGER.warning("Skipping unsupported audit export eventName: %s", event_name)
            return

        # API returns 'id', not 'exportId'
        export_id = (start.get("result") or {}).get("id", "")
        if not export_id:
            return

        final = self.client.poll_export(f"audit-exports/{export_id}")
        file_id = (final.get("result") or {}).get("fileId", export_id)

        with tempfile.TemporaryFile() as archive:
            _download_export(self.client, f"audit-exports/{export_id}/files/{file_id}", archive)
            with io.BufferedReader(archive) as source:
                with closing(_iter_export_source(source, seekable=True)) as records:
                    for record in records:
                        if not isinstance(record, dict):
                            raise ValueError("Expected an object in audit export")
                        record["event_type"] = event_name
                        yield _ensure_record_id(record)

    def sync(  # pylint: disable=too-many-branches
        self,
        state: Dict,
        transformer: Transformer,
        parent_id: Any = None,
    ) -> int:
        event_name = (parent_id or {}).get("name") if isinstance(parent_id, dict) else parent_id
        if not event_name:
            return 0

        dynamic_id = f"{self.tap_stream_id}__{event_name}"

        # Only sync event types that were discovered and selected in the catalog.
        catalog_entry = self.catalog.get_stream(dynamic_id) if self.catalog else None
        if not catalog_entry:
            LOGGER.debug("Skipping %s: not in catalog (no data in discovery window).", dynamic_id)
            return 0
        if not metadata.get(metadata.to_map(catalog_entry.metadata), (), "selected"):
            LOGGER.debug("Skipping %s: not selected.", dynamic_id)
            return 0

        schema = catalog_entry.schema.to_dict()
        mdata = metadata.to_map(catalog_entry.metadata)
        write_schema(dynamic_id, schema, self.key_properties)

        bookmark = get_bookmark(
            state,
            dynamic_id,
            self.replication_keys[0],
            self.client.start_date,
        )
        max_bk = bookmark
        with metrics.record_counter(dynamic_id) as counter:
            for record in self.get_records(parent_id=parent_id, bookmark=bookmark):
                transformed = transformer.transform(record, schema, mdata)
                record_bk = transformed.get(self.replication_keys[0], "")
                if record_bk >= bookmark:
                    write_record(dynamic_id, transformed)
                    counter.increment()
                    max_bk = max(max_bk, record_bk)
            state = write_bookmark(state, dynamic_id, self.replication_keys[0], max_bk)
            return counter.value
