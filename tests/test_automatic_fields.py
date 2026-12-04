"""Test that with no fields selected for a stream automatic fields are still
replicated."""
from base import QualtricsBaseTest, StreamSelectionMixin
from tap_tester.base_suite_tests.automatic_fields_test import MinimumSelectionTest


class QualtricsAutomaticFields(StreamSelectionMixin, MinimumSelectionTest, QualtricsBaseTest):
    """Test that with no fields selected for a stream automatic fields are
    still replicated."""

    TEST_SUITE = "automatic_fields"

    @staticmethod
    def name():
        return "tap_tester_qualtrics_automatic_fields_test"
