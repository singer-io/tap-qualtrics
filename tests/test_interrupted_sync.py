
from base import QualtricsBaseTest, StreamSelectionMixin
from tap_tester.base_suite_tests.interrupted_sync_test import InterruptedSyncTest


class QualtricsInterruptedSyncTest(StreamSelectionMixin, InterruptedSyncTest, QualtricsBaseTest):
    """Test tap sets a bookmark and respects it for the next sync of a
    stream."""

    TEST_SUITE = "interrupted_sync"

    @staticmethod
    def name():
        return "tap_tester_qualtrics_interrupted_sync_test"

    def manipulate_state(self):
        selected = self.streams_to_test()
        streams = [stream for stream in self.first_sync_records if stream in selected]
        self.assertSetEqual(
            set(streams), selected,
            msg="Initial sync must produce records for every interrupted-sync representative",
        )
        self.assertTrue(streams, msg="No streams selected for interrupted-sync validation")
        # Preserve observed parent/child traversal order rather than alphabetic order.
        interrupted = streams[0]
        pending = streams[1] if len(streams) > 1 else None
        return {
            "currently_syncing": interrupted,
            "bookmarks": {
                stream: {
                    next(iter(self.expected_replication_keys(stream))): self.start_date
                }
                for stream in streams
                if stream != pending
            },
        }

    def test_interrupted_sync_stream_order(self):
        """Validate interrupted/pending/completed order, including single-stream shards."""
        state = self.manipulate_state()
        interrupted = state["currently_syncing"]
        pending = self.streams_to_test() - state["bookmarks"].keys()
        completed = state["bookmarks"].keys() - {interrupted}
        order = self.resuming_sync_order
        self.assertEqual(order[0], interrupted)
        self.assertSetEqual(set(order[1:1 + len(pending)]), pending)
        self.assertSetEqual(set(order[1 + len(pending):]), completed)
