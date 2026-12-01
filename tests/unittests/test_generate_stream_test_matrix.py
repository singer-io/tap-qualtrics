import ast
from pathlib import Path

import pytest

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
    metadata, pr_tier, nightly_tier, exclusions = _extract_metadata(base_path)
    rows = {row["stream"]: row for row in _rows(metadata, pr_tier, nightly_tier, exclusions)}

    assert rows["users"]["in_pr_tier"]
    assert rows["users"]["in_nightly_tier"]
    assert not rows["audit_events_types"]["in_pr_tier"]
    assert rows["audit_events_types"]["in_nightly_tier"]
    assert not rows["tickets"]["in_pr_tier"]
    assert not rows["tickets"]["in_nightly_tier"]
