"""Unit tests for tap_qualtrics/streams/distributions.py and distribution child streams."""
import copy
import unittest
from unittest.mock import MagicMock, patch

from tap_qualtrics.client import raise_for_error
from tap_qualtrics.exceptions import QualtricsError, QualtricsNotFoundError
from tap_qualtrics.streams.distributions import Distributions
from tap_qualtrics.streams.sms_distributions import SmsDistributions
from tap_qualtrics.streams.distribution_history import DistributionHistory
from tap_qualtrics.streams.distribution_links import DistributionLinks


def _make_client():
    c = MagicMock()
    c.page_size = 100
    c.start_date = "2020-01-01"
    return c


def _make_entry():
    entry = MagicMock()
    entry.schema.to_dict.return_value = {
        "type": "object",
        "properties": {"id": {"type": "string"}, "modifiedDate": {"type": "string"}},
        "additionalProperties": True,
    }
    entry.metadata = []
    return entry


class TestDistributionsGetRecords(unittest.TestCase):

    def _stream(self):
        return Distributions(client=_make_client(), catalog_entry=_make_entry())

    def test_no_survey_id_yields_nothing(self):
        stream = self._stream()
        records = list(stream.get_records(parent_id=None))
        self.assertEqual(records, [])

    def test_with_survey_id_dict(self):
        stream = self._stream()
        stream.client.get.return_value = {
            "result": {"elements": [{"id": "D_1"}], "nextPage": None}
        }
        records = list(stream.get_records(parent_id={"id": "SV_1"}))
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["survey_id"], "SV_1")

    def test_survey_id_passed_as_param(self):
        stream = self._stream()
        stream.client.get.return_value = {
            "result": {"elements": [], "nextPage": None}
        }
        list(stream.get_records(parent_id={"id": "SV_1"}, bookmark="2021-01-01"))
        _, kw = stream.client.get.call_args
        self.assertEqual(kw["params"]["surveyId"], "SV_1")


class TestDistributionsSync(unittest.TestCase):

    def _stream(self):
        stream = Distributions(client=_make_client(), catalog_entry=_make_entry())
        stream.client.config = {"start_date": "2020-01-01T00:00:00Z"}
        return stream

    @staticmethod
    def _state(survey_bookmark):
        return {"bookmarks": {"distributions": {"surveys": {"SV_1": survey_bookmark}}}}

    def _sync(self, stream, modified_date, state):
        stream.client.get.return_value = {
            "result": {
                "elements": [{"id": "D_1", "modifiedDate": modified_date, "survey_id": "SV_1"}],
                "nextPage": None,
            }
        }
        transformer = MagicMock()
        transformer.transform.side_effect = lambda r, *a, **kw: r
        with patch("tap_qualtrics.streams.abstracts.write_record") as mock_wr, \
                patch("tap_qualtrics.streams.abstracts.BaseStream.is_selected", return_value=True):
            count = stream.sync(state=state, transformer=transformer, parent_id={"id": "SV_1"})
        return count, mock_wr

    def test_sync_writes_records_above_bookmark(self):
        state = self._state("2021-01-01T00:00:00Z")
        count, mock_wr = self._sync(self._stream(), "2021-06-01T00:00:00Z", state)
        self.assertEqual(count, 1)
        mock_wr.assert_called_once()
        self.assertEqual(
            state["bookmarks"]["distributions"],
            {"surveys": {"SV_1": "2021-06-01T00:00:00Z"}, "modifiedDate": "2021-06-01T00:00:00Z"},
        )

    def test_sync_skips_old_records(self):
        state = self._state("2021-06-01T00:00:00Z")
        count, mock_wr = self._sync(self._stream(), "2020-01-01T00:00:00Z", state)
        self.assertEqual(count, 0)
        mock_wr.assert_not_called()

    def test_sync_calls_children(self):
        stream = self._stream()
        child = MagicMock()
        child.sync.return_value = 0
        stream.child_to_sync = [child]
        self._sync(stream, "2021-06-01T00:00:00Z", self._state("2021-01-01T00:00:00Z"))
        child.sync.assert_called_once()

    def test_sync_empty_modified_date(self):
        # empty modifiedDate < bookmark → not written
        count, _ = self._sync(self._stream(), "", self._state("2021-01-01T00:00:00Z"))
        self.assertEqual(count, 0)

    def test_survey_bookmarks_are_independent(self):
        """A newer distribution in one survey must not hide another survey's new ones."""
        stream = self._stream()
        state = {}
        self._sync(stream, "2024-06-01T00:00:00Z", state)
        stream.client.get.return_value = {
            "result": {
                "elements": [{"id": "D_2", "modifiedDate": "2024-03-01T00:00:00Z"}],
                "nextPage": None,
            }
        }
        transformer = MagicMock()
        transformer.transform.side_effect = lambda r, *a, **kw: r
        with patch("tap_qualtrics.streams.abstracts.write_record") as mock_wr, \
                patch("tap_qualtrics.streams.abstracts.BaseStream.is_selected", return_value=True):
            count = stream.sync(state=state, transformer=transformer, parent_id={"id": "SV_2"})
        self.assertEqual(count, 1)
        self.assertEqual(mock_wr.call_args.args[1]["id"], "D_2")
        self.assertEqual(state["bookmarks"]["distributions"], {
            "surveys": {"SV_1": "2024-06-01T00:00:00Z", "SV_2": "2024-03-01T00:00:00Z"},
            "modifiedDate": "2024-06-01T00:00:00Z",
        })

    def test_failure_mid_survey_keeps_that_surveys_bookmark(self):
        stream = self._stream()
        state = self._state("2021-01-01T00:00:00Z")
        stream.client.get.return_value = {
            "result": {
                "elements": [
                    {"id": "D_new", "modifiedDate": "2021-06-01T00:00:00Z"},
                    {"id": "D_old", "modifiedDate": "2021-03-01T00:00:00Z"},
                ],
                "nextPage": None,
            }
        }
        transformer = MagicMock()
        transformer.transform.side_effect = lambda r, *a, **kw: r
        with patch("tap_qualtrics.streams.abstracts.write_record",
                   side_effect=[None, RuntimeError("target failed")]), \
                patch("tap_qualtrics.streams.abstracts.BaseStream.is_selected", return_value=True):
            with self.assertRaises(RuntimeError):
                stream.sync(state=state, transformer=transformer, parent_id={"id": "SV_1"})
        self.assertEqual(state, self._state("2021-01-01T00:00:00Z"))

    @staticmethod
    def _api_error(status, code=None, message=None):
        resp = MagicMock()
        resp.status_code = status
        resp.url = "https://sjc1.qualtrics.com/API/v3/distributions?surveyId=SV_bad"
        resp.json.return_value = (
            {"meta": {"error": {"errorCode": code, "errorMessage": message}, "requestId": "req-1"}}
            if code else {}
        )
        try:
            raise_for_error(resp)
        except QualtricsError as exc:
            return exc
        raise AssertionError("raise_for_error did not raise")

    def _sync_surveys(self, stream, responses):
        """Sync surveys in order; ``responses`` maps survey id to elements or an exception."""
        def get(_path, params=None, **_):
            response = responses[params["surveyId"]]
            if isinstance(response, Exception):
                raise response
            return {"result": {"elements": copy.deepcopy(response), "nextPage": None}}

        stream.client.get.side_effect = get
        state = {}
        transformer = MagicMock()
        transformer.transform.side_effect = lambda r, *a, **kw: r
        with patch("tap_qualtrics.streams.abstracts.write_record") as mock_wr, \
                patch("tap_qualtrics.streams.abstracts.BaseStream.is_selected", return_value=True):
            for survey_id in responses:
                stream.sync(state=state, transformer=transformer, parent_id={"id": survey_id})
        return state, [c.args[1]["id"] for c in mock_wr.call_args_list]

    def test_unavailable_survey_between_good_surveys_is_skipped(self):
        for error in (
            self._api_error(400, "GD_2.0", "Survey not found"),
            self._api_error(404),
        ):
            with self.subTest(status=error.response.status_code):
                stream = self._stream()
                with patch("tap_qualtrics.streams.abstracts.LOGGER") as logger:
                    state, written = self._sync_surveys(stream, {
                        "SV_1": [{"id": "D_1", "modifiedDate": "2021-06-01T00:00:00Z"}],
                        "SV_bad": error,
                        "SV_2": [{"id": "D_2", "modifiedDate": "2021-03-01T00:00:00Z"}],
                    })
                self.assertEqual(written, ["D_1", "D_2"])
                self.assertEqual(set(state["bookmarks"]["distributions"]["surveys"]), {"SV_1", "SV_2"})
                logger.warning.assert_called_once()
                args = logger.warning.call_args.args
                self.assertEqual(args[1:3], ("distributions", "SV_bad"))
                self.assertIs(args[3], error)

    def test_sms_survey_permission_error_skips_only_that_survey(self):
        stream = SmsDistributions(client=_make_client(), catalog_entry=_make_entry())
        stream.client.config = {"start_date": "2020-01-01T00:00:00Z"}
        state, written = self._sync_surveys(stream, {
            "SV_bad": self._api_error(
                401, "SL_6", "You do not have permission to access distributions for this survey."
            ),
            "SV_2": [{"id": "S_2", "sendDate": "2021-06-01T00:00:00Z"}],
        })
        self.assertEqual(written, ["S_2"])
        self.assertEqual(set(state["bookmarks"]["sms_distributions"]["surveys"]), {"SV_2"})

    def test_other_api_errors_still_fail_the_sync(self):
        with self.assertRaises(QualtricsError):
            self._sync_surveys(self._stream(), {
                "SV_bad": self._api_error(400, "QVAL_7", "Parameter surveyId is invalid."),
                "SV_2": [],
            })

    def test_legacy_stream_bookmark_backfills_from_start_date(self):
        """Surveys skipped by the old parent gate have no bookmark of their own."""
        state = {"bookmarks": {"distributions": {"modifiedDate": "2025-01-01T00:00:00Z"}}}
        count, _ = self._sync(self._stream(), "2024-01-01T00:00:00Z", state)
        self.assertEqual(count, 1)
        self.assertEqual(state["bookmarks"]["distributions"]["modifiedDate"], "2025-01-01T00:00:00Z")


class TestDistributionDescendantsSync(unittest.TestCase):
    """Distributions with real distribution_history and distribution_links children."""

    def _stream(self, pages):
        """``pages`` maps a request path to its elements or an exception."""
        client = _make_client()
        client.config = {"start_date": "2020-01-01T00:00:00Z"}

        def get(path, params=None, **_):
            response = pages[path]
            if isinstance(response, Exception):
                raise response
            return {"result": {"elements": copy.deepcopy(response), "nextPage": None}}

        client.get.side_effect = get
        stream = Distributions(client=client, catalog_entry=_make_entry())
        stream.child_to_sync = [
            DistributionHistory(client=client, catalog_entry=_make_entry()),
            DistributionLinks(client=client, catalog_entry=_make_entry()),
        ]
        return stream

    @staticmethod
    def _sync(stream, state):
        transformer = MagicMock()
        transformer.transform.side_effect = lambda r, *a, **kw: r
        with patch("tap_qualtrics.streams.abstracts.write_record") as mock_wr, \
                patch("tap_qualtrics.streams.abstracts.BaseStream.is_selected", return_value=True):
            try:
                stream.sync(state=state, transformer=transformer, parent_id={"id": "SV_1"})
            finally:
                written = [(c.args[0], c.args[1].get("id") or c.args[1].get("contactId"))
                           for c in mock_wr.call_args_list]
        return written

    def test_recovered_distribution_emits_history_and_links_behind_legacy_bookmarks(self):
        legacy = {"modifiedDate": "2026-09-01T00:00:00Z"}
        state = {"bookmarks": {
            "distributions": dict(legacy),
            "distribution_history": dict(legacy),
            "distribution_links": dict(legacy),
        }}
        stream = self._stream({
            "distributions": [{"id": "D_1", "modifiedDate": "2026-06-01T00:00:00Z"}],
            "distributions/D_1/history": [{"contactId": "C_1"}],
            "distributions/D_1/links": [{"contactId": "C_2", "link": "https://x"}],
        })
        written = self._sync(stream, state)
        self.assertEqual(written, [
            ("distributions", "D_1"),
            ("distribution_history", "C_1"),
            ("distribution_links", "C_2"),
        ])
        self.assertEqual(
            state["bookmarks"]["distributions"]["surveys"], {"SV_1": "2026-06-01T00:00:00Z"}
        )

    def test_child_404_fails_the_survey_without_skipping_silently(self):
        not_found = QualtricsNotFoundError("HTTP-error-code: 404", MagicMock(status_code=404))
        stream = self._stream({
            "distributions": [
                {"id": "D_1", "modifiedDate": "2026-06-01T00:00:00Z"},
                {"id": "D_2", "modifiedDate": "2026-06-02T00:00:00Z"},
            ],
            "distributions/D_1/history": not_found,
            "distributions/D_2/history": [{"contactId": "C_2"}],
            "distributions/D_1/links": [],
            "distributions/D_2/links": [],
        })
        state = {}
        with patch("tap_qualtrics.streams.abstracts.LOGGER") as logger, \
                self.assertRaises(QualtricsNotFoundError):
            self._sync(stream, state)
        logger.warning.assert_not_called()
        self.assertNotIn("SV_1", state["bookmarks"]["distributions"].get("surveys", {}))


class TestDistributionHistory(unittest.TestCase):

    def _stream(self):
        return DistributionHistory(client=_make_client(), catalog_entry=_make_entry())

    def test_no_distribution_id_yields_nothing(self):
        stream = self._stream()
        stream.url_endpoint = stream.get_url_endpoint(None)
        records = list(stream.get_records())
        self.assertEqual(records, [])

    def test_with_distribution_id(self):
        stream = self._stream()
        stream.client.get.return_value = {
            "result": {"elements": [{"contactId": "C1"}], "nextPage": None}
        }
        stream.url_endpoint = stream.get_url_endpoint({"id": "D_1"})
        records = list(stream.get_records())
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["contactId"], "C1")

    def test_with_string_parent_id(self):
        stream = self._stream()
        stream.client.get.return_value = {
            "result": {"elements": [{"contactId": "C1"}], "nextPage": None}
        }
        stream.url_endpoint = stream.get_url_endpoint({"id": "D_1"})
        records = list(stream.get_records())
        self.assertEqual(records[0]["contactId"], "C1")


if __name__ == "__main__":
    unittest.main()
