"""Unit tests for tap_qualtrics/streams/audit_export.py."""
import io
import gzip
import json
import tempfile
import zipfile
import unittest
from unittest.mock import MagicMock, patch

import requests
from urllib3.exceptions import ProtocolError
from urllib3.response import HTTPResponse

from tap_qualtrics.streams.audit_export import AuditExport
from tap_qualtrics.exceptions import (
    QualtricsBadRequestError,
    QualtricsError,
    QualtricsUnprocessableEntityError,
)


def _make_client():
    c = MagicMock()
    c.page_size = 100
    c.start_date = "2020-01-01"
    return c


def _file_response(content):
    response = requests.Response()
    response.status_code = 200
    response.raw = io.BytesIO(content)
    return response


class _TrackingBytesIO(io.BytesIO):
    def __init__(self, content):
        super().__init__(content)
        self.bytes_read = 0
        self.read_sizes = []

    def read(self, size=-1):
        self.read_sizes.append(size)
        data = super().read(size)
        self.bytes_read += len(data)
        return data


class _InterruptedBytesIO(_TrackingBytesIO):
    def read(self, size=-1):
        if self.bytes_read:
            raise ProtocolError("Connection broken: incomplete response")
        return super().read(size)


def _make_entry(schema=None):
    entry = MagicMock()
    entry.schema.to_dict.return_value = schema or {
        "type": "object",
        "properties": {"id": {"type": "string"}, "timestamp": {"type": "string"}},
        "additionalProperties": True,
    }
    entry.metadata = []
    return entry


def _make_catalog(stream_name, selected=True):
    catalog = MagicMock()
    entry = _make_entry()
    from singer import metadata as md
    entry.metadata = md.to_list(
        md.write(md.new(), (), "selected", selected)
    )
    catalog.get_stream.return_value = entry
    return catalog


# ---------------------------------------------------------------------------
# get_records
# ---------------------------------------------------------------------------

class TestAuditExportGetRecords(unittest.TestCase):

    def _stream(self):
        return AuditExport(client=_make_client(), catalog_entry=_make_entry())

    def test_no_event_name_yields_nothing(self):
        stream = self._stream()
        records = list(stream.get_records(parent_id=None))
        self.assertEqual(records, [])

    def test_ndjson_response(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"id": "e1", "timestamp": "2021-01-01"}\n{"id": "e2", "timestamp": "2021-01-02"}\n')
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id={"name": "login"}))

        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["id"], "e1")

    def test_empty_content_skipped(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b"")
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id={"name": "login"}))

        self.assertEqual(records, [])

    def test_whitespace_only_content_is_empty(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        stream.client.get_file.return_value = _file_response(b" \n" * 10000)
        self.assertEqual(list(stream.get_records(parent_id="login")), [])

    def test_compressed_http_response(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        response = requests.Response()
        response.raw = HTTPResponse(
            body=io.BytesIO(gzip.compress(b'{"id":"e1"}\n')),
            headers={"content-encoding": "gzip"},
            preload_content=False,
        )
        stream.client.get_file.return_value = response
        self.assertEqual(list(stream.get_records(parent_id="login"))[0]["id"], "e1")

    def test_bad_request_returns_empty(self):
        stream = self._stream()
        stream.client.post.side_effect = QualtricsBadRequestError("bad request")

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual(stream.client.post.call_count, 1)
        self.assertEqual(records, [])

    def test_no_export_id_returns_empty(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {}}  # no id

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual(records, [])
        stream.client.poll_export.assert_not_called()

    def test_json_list_fallback(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'[{"id": "e1", "timestamp": "2021-01-01"}]')
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual(len(records), 1)

    def test_dict_response_uses_events_key(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"events": [{"id": "e1"}]}')
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual(len(records), 1)

    def test_zip_fallback(self):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("events.json", json.dumps([{"id": "e1"}]))
        buf.seek(0)

        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(buf.read())
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual(len(records), 1)

    def test_ndjson_missing_id_gets_hashed_id(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"timestamp": "2021-01-01", "actor": {"id": "u1"}}\n')
        stream.client.get_file.return_value = file_resp

        records = list(stream.get_records(parent_id={"name": "login"}))

        self.assertEqual(len(records), 1)
        self.assertIn("id", records[0])
        self.assertTrue(records[0]["id"])

    def test_sync_downloads_before_yielding_and_closes_response(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        content = b'{"id":"one"}\n' + b'{"id":"later"}\n' * 20000
        response = _file_response(content)
        response.raw = _TrackingBytesIO(content)
        stream.client.get_file.return_value = response
        records = stream.get_records(parent_id="login")

        self.assertEqual(next(records)["id"], "one")
        self.assertEqual(response.raw.bytes_read, len(content))
        self.assertLessEqual(max(response.raw.read_sizes), 64 * 1024)
        records.close()
        self.assertTrue(response.raw.closed)
        stream.client.get_file.assert_called_once_with("audit-exports/exp1/files/f1", stream=True)

    def test_malformed_later_record_fails_without_replaying(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        response = _file_response(b'{"id":"one"}\n{"id":')
        stream.client.get_file.return_value = response
        records = stream.get_records(parent_id="login")
        self.assertEqual(next(records)["id"], "one")
        with self.assertRaises(ValueError):
            next(records)
        self.assertTrue(response.raw.closed)
        stream.client.get_file.assert_called_once()

    def test_numeric_values_keep_json_compatible_types(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        stream.client.get_file.return_value = _file_response(
            b'{"value":1.25,"nested":[1.5],"large":123456789012345678901234567890}'
        )
        record = next(stream.get_records(parent_id="login"))
        self.assertEqual(record["large"], 123456789012345678901234567890)
        self.assertIsInstance(record["value"], float)
        self.assertIsInstance(record["nested"][0], float)

    def test_json_values_cross_buffer_boundaries(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        expected = {
            "id": "e1",
            "text": "x" * 4090 + '\\"}[]\u00e9' + "y" * 5000,
            "nested": {"values": [1.25e-20, None, True, {"a": "[}]"}]},
        }
        payload = json.dumps({"meta": 1.2e30, "events": [expected]}, ensure_ascii=False)
        stream.client.get_file.return_value = _file_response(payload.encode("utf-8"))
        record = next(stream.get_records(parent_id="login"))
        self.assertEqual({key: record[key] for key in expected}, expected)

    def test_array_formats_download_before_yielding(self):
        for prefix, suffix in ((b"[", b"]"), (b'{"events":[', b"]}")):
            with self.subTest(prefix=prefix):
                stream = self._stream()
                stream.client.post.return_value = {"result": {"id": "exp1"}}
                stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
                content = prefix + b'{"id":"one"},' * 20000 + b'{"id":"last"}' + suffix
                response = _file_response(content)
                response.raw = _TrackingBytesIO(content)
                stream.client.get_file.return_value = response
                records = stream.get_records(parent_id="login")
                self.assertEqual(next(records)["id"], "one")
                self.assertEqual(response.raw.bytes_read, len(content))
                records.close()
                self.assertTrue(response.raw.closed)

    @patch("time.sleep")
    def test_interrupted_download_is_retried_without_duplicate_records(self, _sleep):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        interrupted_content = b'{"id":"stale","data":"' + b'x' * 70000 + b'"}\n'
        content = b'{"id":"one"}\n{"id":"two"}\n'
        interrupted = _file_response(b"")
        interrupted.raw = _InterruptedBytesIO(interrupted_content)
        complete = _file_response(content)
        stream.client.get_file.side_effect = [interrupted, complete]

        records = list(stream.get_records(parent_id="login"))

        self.assertEqual([record["id"] for record in records], ["one", "two"])
        self.assertEqual(stream.client.get_file.call_count, 2)
        self.assertEqual(stream.client.get_file.call_args_list[0], stream.client.get_file.call_args_list[1])
        stream.client.post.assert_called_once()
        stream.client.poll_export.assert_called_once()
        self.assertTrue(interrupted.raw.closed)
        self.assertTrue(complete.raw.closed)

    def test_temporary_export_is_closed_when_iterator_closes(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        stream.client.get_file.return_value = _file_response(b'{"id":"one"}\n{"id":"two"}\n')
        archives = []
        make_temp = tempfile.TemporaryFile

        def capture_temp():
            archive = make_temp()
            archives.append(archive)
            return archive

        with patch("tap_qualtrics.streams.audit_export.tempfile.TemporaryFile", side_effect=capture_temp):
            records = stream.get_records(parent_id="login")
            self.assertEqual(next(records)["id"], "one")
            self.assertFalse(archives[0].closed)
            records.close()
        self.assertTrue(archives[0].closed)

    def test_disk_write_error_is_not_retried(self):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        response = _file_response(b'{"id":"one"}')
        stream.client.get_file.return_value = response
        archive = MagicMock()
        archive.__enter__.return_value = archive
        archive.write.side_effect = OSError(28, "No space left on device")

        with patch("tap_qualtrics.streams.audit_export.tempfile.TemporaryFile", return_value=archive):
            with self.assertRaises(OSError):
                list(stream.get_records(parent_id="login"))

        stream.client.get_file.assert_called_once()
        self.assertTrue(response.raw.closed)
        archive.__exit__.assert_called_once()

    def test_malformed_array_fails(self):
        for payload in (b'[{"id":"one"},]', b'[{"id":"one"} {"id":"two"}]', b'[{"id":[1}]}'):
            with self.subTest(payload=payload):
                stream = self._stream()
                stream.client.post.return_value = {"result": {"id": "exp1"}}
                stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
                stream.client.get_file.return_value = _file_response(payload)
                with self.assertRaises(ValueError):
                    list(stream.get_records(parent_id="login"))


# ---------------------------------------------------------------------------
# sync
# ---------------------------------------------------------------------------

class TestAuditExportSync(unittest.TestCase):

    def _stream(self, catalog=None, selected=True):
        stream = AuditExport(client=_make_client(), catalog_entry=_make_entry())
        stream.catalog = catalog or _make_catalog("audit_export__login", selected=selected)
        return stream

    @patch("time.sleep")
    @patch("tap_qualtrics.streams.audit_export.write_record")
    @patch("tap_qualtrics.streams.audit_export.write_schema")
    @patch("tap_qualtrics.streams.audit_export.write_bookmark")
    def test_exhausted_download_retries_emit_no_records_or_bookmark(
        self, mock_bookmark, _schema, mock_record, _sleep
    ):
        stream = self._stream()
        stream.client.post.return_value = {"result": {"id": "exp1"}}
        stream.client.poll_export.return_value = {"result": {"fileId": "f1"}}
        content = b'{"id":"one","timestamp":"2021-01-01"}\n' * 3000
        responses = [_file_response(b"") for _ in range(5)]
        for response in responses:
            response.raw = _InterruptedBytesIO(content)
        stream.client.get_file.side_effect = responses
        transformer = MagicMock()
        transformer.transform.side_effect = lambda record, *_args: record
        archives = []
        make_temp = tempfile.TemporaryFile

        def capture_temp():
            archive = make_temp()
            archives.append(archive)
            return archive

        with patch("tap_qualtrics.streams.audit_export.tempfile.TemporaryFile", side_effect=capture_temp):
            with self.assertRaises(ProtocolError):
                stream.sync(state={}, transformer=transformer, parent_id="login")

        self.assertEqual(stream.client.get_file.call_count, 5)
        self.assertTrue(all(response.raw.closed for response in responses))
        self.assertEqual(len(archives), 1)
        self.assertTrue(archives[0].closed)
        mock_record.assert_not_called()
        mock_bookmark.assert_not_called()

    def test_no_event_name_returns_zero(self):
        stream = self._stream()
        count = stream.sync(state={}, transformer=MagicMock(), parent_id=None)
        self.assertEqual(count, 0)

    def test_catalog_entry_missing_skips(self):
        stream = self._stream()
        stream.catalog.get_stream.return_value = None
        count = stream.sync(state={}, transformer=MagicMock(), parent_id="login")
        self.assertEqual(count, 0)

    def test_not_selected_skips(self):
        stream = self._stream(selected=False)
        count = stream.sync(state={}, transformer=MagicMock(), parent_id="login")
        self.assertEqual(count, 0)

    @patch("tap_qualtrics.streams.audit_export.write_record")
    @patch("tap_qualtrics.streams.audit_export.write_schema")
    @patch("tap_qualtrics.streams.audit_export.get_bookmark", return_value="2021-01-01")
    @patch("tap_qualtrics.streams.audit_export.write_bookmark")
    def test_sync_writes_records(self, mock_wb, mock_bk, mock_ws, mock_wr):
        stream = self._stream()
        records = [{'id': 'e1', 'timestamp': '2021-06-01'}]
        with patch.object(stream, "get_records", return_value=iter(records)):
            transformer = MagicMock()
            transformer.transform.side_effect = lambda r, *a, **kw: r
            stream.sync(state={}, transformer=transformer, parent_id="login")

        mock_wr.assert_called_once()
        mock_wb.assert_called_once()

    @patch("tap_qualtrics.streams.audit_export.write_record")
    @patch("tap_qualtrics.streams.audit_export.write_schema")
    @patch("tap_qualtrics.streams.audit_export.get_bookmark", return_value="2021-06-01")
    @patch("tap_qualtrics.streams.audit_export.write_bookmark")
    def test_sync_skips_old_records(self, mock_wb, mock_bk, mock_ws, mock_wr):
        stream = self._stream()
        records = [{"id": "e1", "timestamp": "2020-01-01"}]
        with patch.object(stream, "get_records", return_value=iter(records)):
            transformer = MagicMock()
            transformer.transform.side_effect = lambda r, *a, **kw: r
            count = stream.sync(state={}, transformer=transformer, parent_id="login")

        self.assertEqual(count, 0)
        mock_wr.assert_not_called()


# ---------------------------------------------------------------------------
# discover_dynamic_entries
# ---------------------------------------------------------------------------

class TestAuditExportDiscoverDynamicEntries(unittest.TestCase):

    @patch("tap_qualtrics.streams.audit_export.ThreadPoolExecutor")
    def test_discovery_uses_thread_pool(self, mock_executor):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"id": "e1", "timestamp": "2021-01-01"}\n')
        client.get_file.return_value = file_resp
        executor = MagicMock()
        executor.__enter__.return_value = executor
        executor.__exit__.return_value = False
        executor.map.return_value = [("login", "entry", ("audit_export__login", {"type": "object", "properties": {}}, ["id"], 1))]
        mock_executor.return_value = executor

        entries, skipped = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(len(entries), 1)
        self.assertEqual(skipped, [])
        mock_executor.assert_called_once()
        executor.map.assert_called_once()

    def test_no_event_types_returns_empty(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": []}}
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])

    def test_get_error_propagates(self):
        client = _make_client()
        client.get.side_effect = QualtricsError("error")
        with self.assertRaises(QualtricsError):
            AuditExport.discover_dynamic_entries(client)

    def test_bad_request_event_type_is_skipped(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.side_effect = QualtricsBadRequestError("not supported")
        entries, skipped = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])
        self.assertEqual(skipped, ["login"])

    def test_unprocessable_event_type_is_not_retried(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.side_effect = QualtricsUnprocessableEntityError("unprocessable")

        entries, skipped = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(entries, [])
        self.assertEqual(skipped, ["login"])
        self.assertEqual(client.post.call_count, 1)

    def test_deduplicates_event_jobs_within_discovery(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}, {"name": "login"}, {"name": "api_access"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        client.get_file.side_effect = lambda *args, **kwargs: _file_response(
            b'{"id": "e1", "timestamp": "2021-01-01"}\n'
        )

        entries, _ = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(len(entries), 2)
        self.assertEqual(client.post.call_count, 2)

    @patch("tap_qualtrics.streams.audit_export.ThreadPoolExecutor")
    def test_worker_count_is_capped(self, mock_executor):
        client = _make_client()
        client.get.return_value = {
            "result": {
                "elements": [{"name": f"event_{idx}"} for idx in range(10)]
            }
        }
        executor = MagicMock()
        executor.__enter__.return_value = executor
        executor.__exit__.return_value = False
        executor.map.return_value = []
        mock_executor.return_value = executor

        AuditExport.discover_dynamic_entries(client)

        self.assertEqual(mock_executor.call_args.kwargs["max_workers"], 4)

    def test_qualtrics_error_is_skipped(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.side_effect = QualtricsError("known api error")

        entries, skipped = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(entries, [])
        self.assertEqual(skipped, ["login"])

    def test_generic_exception_fails_discovery(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.side_effect = Exception("unexpected")

        with self.assertRaises(Exception):
            AuditExport.discover_dynamic_entries(client)

    def test_no_records_skips_event_type(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b"")
        client.get_file.return_value = file_resp
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])

    def test_successful_discovery(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"id": "e1", "timestamp": "2021-01-01"}\n')
        client.get_file.return_value = file_resp

        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(len(entries), 1)
        stream_name, schema, key_props = entries[0]
        self.assertEqual(stream_name, "audit_export__login")
        self.assertIn("id", schema["properties"])
        self.assertEqual(key_props, ["id"])

    def test_discovery_reads_only_sample_and_closes_response(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"fileId": "f1"}}
        content = b'{"id":"e","sample_field":1}\n' * 50 + b'{"id":"e","later_field":1}\n' * 20000
        response = _file_response(content)
        response.raw = _TrackingBytesIO(content)
        client.get_file.return_value = response

        entries, skipped = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(skipped, [])
        self.assertIn("sample_field", entries[0][1]["properties"])
        self.assertNotIn("later_field", entries[0][1]["properties"])
        self.assertLess(response.raw.bytes_read, len(content))
        self.assertTrue(response.raw.closed)
        client.get_file.assert_called_once_with("audit-exports/exp1/files/f1", stream=True)

    def test_discovery_limits_json_array_and_wrapped_array(self):
        for prefix, suffix in ((b"[", b"]"), (b'{"events":[', b"]}")):
            with self.subTest(prefix=prefix):
                client = _make_client()
                client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
                client.post.return_value = {"result": {"id": "exp1"}}
                client.poll_export.return_value = {"result": {"fileId": "f1"}}
                content = prefix + b'{"id":"e","sample_field":1},' * 50 + b'{"id":"e","later_field":1}' + suffix
                client.get_file.return_value = _file_response(content)
                entries, skipped = AuditExport.discover_dynamic_entries(client)
                self.assertEqual(skipped, [])
                self.assertIn("sample_field", entries[0][1]["properties"])
                self.assertNotIn("later_field", entries[0][1]["properties"])

    def test_successful_discovery_without_id_still_sets_key_props(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"timestamp": "2021-01-01", "actor": {"id": "u1"}}\n')
        client.get_file.return_value = file_resp

        entries, _ = AuditExport.discover_dynamic_entries(client)

        self.assertEqual(len(entries), 1)
        _, schema, key_props = entries[0]
        self.assertEqual(key_props, ["id"])
        self.assertIn("id", schema["properties"])

    def test_no_export_id_in_discover_skips(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {}}  # no id returned
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])
        client.poll_export.assert_not_called()

    def test_ndjson_parse_fails_json_list_fallback(self):
        """A JSON array can be sampled."""
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'[{"id": "e1"}]')
        client.get_file.return_value = file_resp
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(len(entries), 1)

    def test_ndjson_parse_fails_json_dict_fallback(self):
        """A JSON events wrapper can be sampled."""
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b'{"events": [{"id": "e1"}]}')
        client.get_file.return_value = file_resp
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(len(entries), 1)

    def test_invalid_export_fails_discovery(self):
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.return_value = {"result": {"id": "exp1"}}
        client.poll_export.return_value = {"result": {"status": "complete", "fileId": "f1"}}
        file_resp = _file_response(b"not-json")
        client.get_file.return_value = file_resp
        with self.assertRaises(ValueError):
            AuditExport.discover_dynamic_entries(client)

    def test_event_type_with_no_name_skipped(self):
        """Line 67: event_name is falsy → continue."""
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": ""}]}}
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])
        client.post.assert_not_called()

    def test_backoff_error_skips_event_type(self):
        """Lines 74-76: QualtricsBackoffError from _fetch_records → skip."""
        from tap_qualtrics.exceptions import QualtricsBackoffError
        client = _make_client()
        client.get.return_value = {"result": {"elements": [{"name": "login"}]}}
        client.post.side_effect = QualtricsBackoffError("rate limited")
        entries, _ = AuditExport.discover_dynamic_entries(client)
        self.assertEqual(entries, [])


if __name__ == "__main__":
    unittest.main()
