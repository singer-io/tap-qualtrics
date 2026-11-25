from base import QualtricsBaseTest
from tap_tester import connections, menagerie, runner


class QualtricsBookMarkTest(QualtricsBaseTest):
    """Custom bookmark test for mailing_lists (INCREMENTAL stream).

    Requires a mailing list modified after INITIAL_BOOKMARK. Runs two syncs
    and checks that each bookmark reflects the records returned.
    """
    # Recent start_date keeps audit_export discovery window small (fast discovery).
    start_date = "2026-08-20T00:00:00Z"

    STREAM = "mailing_lists"
    REPLICATION_KEY = "lastModifiedDate"
    INITIAL_BOOKMARK = "2026-01-01T00:00:00Z"

    @staticmethod
    def name():
        return "tap_tester_qualtrics_bookmark_test"

    def streams_to_test(self):
        return {self.STREAM}

    def test_bookmark(self):
        """Verify mailing_lists writes a bookmark and sync 2 respects it."""
        conn_id = connections.ensure_connection(self)

        # Discovery — our override filters catalog to the 5 selected streams.
        found_catalogs = self.run_and_verify_check_mode(conn_id)
        test_catalogs = [c for c in found_catalogs
                         if c['stream_name'] in self.streams_to_test()]
        self.assertGreater(len(test_catalogs), 0,
                           msg=f"Stream '{self.STREAM}' not found in catalog")

        self.select_all_streams_and_fields(conn_id, test_catalogs)

        # --- Sync 1: seed with a known start bookmark ---
        menagerie.set_state(conn_id, {
            "bookmarks": {self.STREAM: {self.REPLICATION_KEY: self.INITIAL_BOOKMARK}}
        })
        self.run_sync_mode(conn_id)
        records_1 = self._upsert_records(runner.get_records_from_target_output())
        state_1 = menagerie.get_state(conn_id)

        # A seeded bookmark alone does not prove that records were synced.
        self.assertTrue(
            records_1,
            f"Test requires a '{self.STREAM}' record after {self.INITIAL_BOOKMARK}",
        )
        bookmark_1 = (state_1.get("bookmarks", {})
                             .get(self.STREAM, {})
                             .get(self.REPLICATION_KEY))
        self.assertIsNotNone(bookmark_1, "Sync 1 did not write a bookmark")
        initial_dt = self.parse_date(self.INITIAL_BOOKMARK)
        dates_1 = [self.parse_date(record[self.REPLICATION_KEY]) for record in records_1]
        self.assertGreaterEqual(min(dates_1), initial_dt)
        self.assertGreater(
            max(dates_1), initial_dt,
            f"Test requires a '{self.STREAM}' record after {self.INITIAL_BOOKMARK}",
        )
        self.assertEqual(self.parse_date(bookmark_1), max(dates_1))

        # --- Sync 2: start from the bookmark written by sync 1 ---
        menagerie.set_state(conn_id, state_1)
        self.run_sync_mode(conn_id)
        records_2 = self._upsert_records(runner.get_records_from_target_output())
        state_2 = menagerie.get_state(conn_id)

        # The boundary is inclusive, so records at the bookmark may be replayed.
        bookmark_dt = self.parse_date(bookmark_1)
        dates_2 = [self.parse_date(record[self.REPLICATION_KEY]) for record in records_2]
        for record_dt in dates_2:
            self.assertGreaterEqual(
                record_dt, bookmark_dt,
                msg=f"Sync 2 record pre-dates bookmark: {record_dt} < {bookmark_dt}")

        bookmark_2 = (state_2.get("bookmarks", {})
                             .get(self.STREAM, {})
                             .get(self.REPLICATION_KEY))
        self.assertIsNotNone(bookmark_2, "Sync 2 did not write a bookmark")
        # An empty resumed sync must retain the previous bookmark.
        self.assertEqual(self.parse_date(bookmark_2), max([bookmark_dt] + dates_2))

    # -------------------------------------------------------------------------

    def _upsert_records(self, target_output):
        """Return upsert-action record data list for the test stream."""
        return [
            msg["data"]
            for msg in target_output.get(self.STREAM, {}).get("messages", [])
            if msg.get("action") == "upsert"
        ]
