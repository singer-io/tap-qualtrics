import ast
import csv
from pathlib import Path

import pytest

from scripts import generate_stream_test_matrix
from scripts.generate_stream_test_matrix import (
    _extract_metadata,
    _rows,
    _set_assignment,
)


@pytest.mark.parametrize("assignment", [
    "streams = {'users', 'surveys'}",
    "streams: ClassVar = {'users', 'surveys'}",
])
def test_set_assignment_accepts_annotated_and_unannotated_sets(assignment):
    class_node = ast.parse(f"class Example:\n    {assignment}").body[0]

    assert _set_assignment(class_node, "streams") == {"users", "surveys"}


def test_set_assignment_rejects_missing_set():
    class_node = ast.parse("class Example:\n    streams: ClassVar = ['users']").body[0]

    with pytest.raises(ValueError, match="Set assignment streams not found"):
        _set_assignment(class_node, "streams")


def test_matrix_uses_actual_stream_tiers_and_exclusions():
    base_path = Path(__file__).resolve().parents[1] / "base.py"
    rows = {row["stream"]: row for row in _rows(*_extract_metadata(base_path))}

    assert rows["users"]["in_pr_tier"]
    assert rows["users"]["in_nightly_tier"]
    assert not rows["audit_events_types"]["in_pr_tier"]
    assert rows["audit_events_types"]["in_nightly_tier"]
    assert not rows["tickets"]["in_pr_tier"]
    assert not rows["tickets"]["in_nightly_tier"]


def test_matrix_reflects_test_specific_representatives():
    base_path = Path(__file__).resolve().parents[1] / "base.py"
    rows = {row["stream"]: row for row in _rows(*_extract_metadata(base_path))}

    assert rows["groups"]["discovery"]
    assert rows["groups"]["all_fields"]
    assert not rows["groups"]["automatic_fields"]
    assert not rows["groups"]["pagination"]
    assert rows["users"]["automatic_fields"]
    assert rows["users"]["pagination"]
    assert not rows["users"]["interrupted_sync"]
    assert not rows["mailing_list_contacts"]["interrupted_sync"]
    assert rows["segments"]["interrupted_sync"]
    assert not rows["segments"]["start_date"]
    assert rows["survey_response_export"]["automatic_fields"]
    assert rows["survey_response_export"]["interrupted_sync"]
    assert rows["survey_response_export"]["start_date"]
    assert all(row["contract_consistency"] for row in rows.values())


def test_main_writes_matching_csv_and_markdown(tmp_path, monkeypatch):
    base_path = Path(__file__).resolve().parents[1] / "base.py"
    extracted = _extract_metadata(base_path)
    monkeypatch.setattr(
        generate_stream_test_matrix, "__file__", str(tmp_path / "scripts" / "generate.py")
    )
    monkeypatch.setattr(generate_stream_test_matrix, "_extract_metadata", lambda _path: extracted)

    generate_stream_test_matrix.main()

    output = tmp_path / "test_output"
    with (output / "stream_test_matrix.csv").open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        csv_rows = list(reader)
        columns = reader.fieldnames
    expected_rows = _rows(*extracted)
    assert csv_rows == [
        {key: str(value) for key, value in row.items()} for row in expected_rows
    ]
    markdown = (output / "stream_test_matrix.md").read_text(encoding="utf-8")
    assert "| " + " | ".join(columns) + " |" in markdown
    assert len([line for line in markdown.splitlines() if line.startswith("|")]) == len(csv_rows) + 2
