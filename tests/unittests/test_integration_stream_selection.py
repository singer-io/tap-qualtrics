import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts.generate_stream_test_matrix import _extract_metadata, _rows

TESTS_DIR = Path(__file__).resolve().parents[1]


@pytest.fixture
def suites(monkeypatch):
    """Load real suite classes with only the external live runner stubbed."""
    live_setup = Mock()

    class BaseCase(unittest.TestCase):
        PRIMARY_KEYS = "table-key-properties"
        REPLICATION_METHOD = "forced-replication-method"
        REPLICATION_KEYS = "valid-replication-keys"
        OBEYS_START_DATE = "obey-start-date"
        API_LIMIT = "API_LIMIT"
        FULL_TABLE = "FULL_TABLE"
        INCREMENTAL = "INCREMENTAL"

        def expected_replication_keys(self, stream):
            return self.expected_metadata()[stream][self.REPLICATION_KEYS]

    class LiveSuite:
        def setUp(self):
            live_setup()
            super().setUp()

    external = {
        "tap_tester": {
            "LOGGER": Mock(), "connections": Mock(), "menagerie": Mock(), "runner": Mock(),
        },
        "tap_tester.base_suite_tests": {},
        "tap_tester.base_suite_tests.base_case": {"BaseCase": BaseCase},
        "tap_tester.base_suite_tests.all_fields_test": {"AllFieldsTest": LiveSuite},
        "tap_tester.base_suite_tests.automatic_fields_test": {"MinimumSelectionTest": LiveSuite},
        "tap_tester.base_suite_tests.interrupted_sync_test": {"InterruptedSyncTest": LiveSuite},
    }
    for name, attributes in external.items():
        module = types.ModuleType(name)
        module.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, module)

    def load(name, filename):
        spec = importlib.util.spec_from_file_location(name, TESTS_DIR / filename)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        return module

    base = load("base", "base.py")
    classes = {
        "all_fields": ("test_all_fields.py", "QualtricsAllFields"),
        "automatic_fields": ("test_automatic_fields.py", "QualtricsAutomaticFields"),
        "bookmark": ("test_bookmark.py", "QualtricsBookMarkTest"),
        "interrupted_sync": ("test_interrupted_sync.py", "QualtricsInterruptedSyncTest"),
        "pagination": ("test_pagination.py", "QualtricsPaginationTest"),
        "start_date": ("test_start_date.py", "QualtricsStartDateTest"),
    }
    loaded = {
        suite: getattr(load(f"_selection_{suite}", filename), class_name)
        for suite, (filename, class_name) in classes.items()
    }
    monkeypatch.delenv("TAP_QUALTRICS_TEST_STREAM_TIER", raising=False)
    monkeypatch.delenv("TAP_QUALTRICS_TEST_STREAM_GROUP", raising=False)
    return base.QualtricsBaseTest, loaded, live_setup


@pytest.mark.parametrize("tier,group", [
    ("pr", "pr-core"),
    ("pr", "pr-stateful"),
    ("nightly", "nightly-core"),
    ("nightly", "nightly-catalog"),
    ("nightly", "nightly-incremental"),
])
def test_suites_obey_shards_and_match_published_matrix(suites, monkeypatch, tier, group):
    base, classes, _ = suites
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_TIER", tier)
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_GROUP", group)
    matrix = _rows(*_extract_metadata(TESTS_DIR / "base.py"))
    selected = base.expected_stream_names()

    for suite, case in classes.items():
        streams = case().streams_to_test()
        published = {row["stream"] for row in matrix if row[suite]}
        assert streams == published.intersection(selected)
        if suite in {"bookmark", "interrupted_sync", "start_date"}:
            assert all(
                base.expected_metadata()[stream][base.REPLICATION_METHOD] == base.INCREMENTAL
                for stream in streams
            )

    assert base.streams_for_test("discovery") == selected
    assert base.streams_for_test("all_fields") == selected


@pytest.mark.parametrize("suite,group", [
    ("bookmark", "pr-core"),
    ("start_date", "nightly-catalog"),
    ("pagination", "nightly-catalog"),
    ("pagination", "nightly-incremental"),
])
def test_empty_suite_skips_before_live_setup(suites, monkeypatch, suite, group):
    _, classes, live_setup = suites
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_TIER", "nightly")
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_GROUP", group)
    case = classes[suite]()
    if case.streams_to_test():
        pytest.fail(f"Expected no representatives for {suite}/{group}")
    with pytest.raises(unittest.SkipTest, match=f"No {suite} representatives"):
        case.setUp()
    live_setup.assert_not_called()


def test_nonempty_suite_still_runs_upstream_setup(suites):
    _, classes, live_setup = suites
    classes["automatic_fields"]().setUp()
    live_setup.assert_called_once_with()


def test_similar_full_table_streams_keep_schema_but_not_redundant_sync_coverage(suites):
    base, classes, _ = suites
    assert "groups" in base.streams_for_test("discovery")
    assert "groups" in classes["all_fields"]().streams_to_test()
    assert "groups" not in classes["automatic_fields"]().streams_to_test()
    assert "groups" not in classes["pagination"]().streams_to_test()
    assert "users" in classes["automatic_fields"]().streams_to_test()
    assert "users" in classes["pagination"]().streams_to_test()


@pytest.mark.parametrize("group", ["pr-core", "pr-stateful", "nightly-catalog", "nightly-incremental"])
def test_interrupted_state_only_references_selected_streams(suites, monkeypatch, group):
    base, classes, _ = suites
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_TIER", "nightly")
    monkeypatch.setenv("TAP_QUALTRICS_TEST_STREAM_GROUP", group)
    case = classes["interrupted_sync"]()
    streams = case.streams_to_test()
    observed_order = sorted(streams, reverse=True)
    case.first_sync_records = {stream: {"messages": []} for stream in observed_order}
    state = case.manipulate_state()

    assert state["currently_syncing"] == observed_order[0]
    assert set(state["bookmarks"]).issubset(streams)
    for stream, bookmark in state["bookmarks"].items():
        assert set(bookmark) == base.expected_metadata()[stream][base.REPLICATION_KEYS]
    if len(streams) > 1:
        assert streams - state["bookmarks"].keys() == {observed_order[1]}
    case.resuming_sync_order = [
        state["currently_syncing"],
        *sorted(streams - state["bookmarks"].keys()),
        *sorted(state["bookmarks"].keys() - {state["currently_syncing"]}),
    ]
    case.test_interrupted_sync_stream_order()
    case.resuming_sync_order.append("unexpected")
    with pytest.raises(AssertionError):
        case.test_interrupted_sync_stream_order()


def test_invalid_suite_configuration_fails_explicitly(suites, monkeypatch):
    base, _, _ = suites
    with pytest.raises(ValueError, match="Unknown test suite"):
        base.streams_for_test("typo")
    monkeypatch.setitem(base._TEST_STREAM_SUITES, "pagination", {"unknown_stream"})
    with pytest.raises(ValueError, match="Unknown representatives"):
        base.streams_for_test("pagination")
