
from base import QualtricsBaseTest
from tap_tester.base_suite_tests.interrupted_sync_test import InterruptedSyncTest


class QualtricsInterruptedSyncTest(InterruptedSyncTest, QualtricsBaseTest):
    """Test tap sets a bookmark and respects it for the next sync of a
    stream."""

    @staticmethod
    def name():
        return "tap_tester_qualtrics_interrupted_sync_test"

    def streams_to_test(self):
        return self.expected_stream_names().intersection({"surveys", "mailing_lists"})

    def setUp(self):
        if self.streams_to_test() != {"surveys", "mailing_lists"}:
            self.skipTest("Interrupted sync requires surveys and mailing_lists in the same shard.")
        super().setUp()

    def manipulate_state(self):
        return {
            "currently_syncing": "surveys",
            "bookmarks": {
                "surveys": {"lastModified": self.start_date},
                "mailing_lists": {"lastModifiedDate": self.start_date}
        }
    }
