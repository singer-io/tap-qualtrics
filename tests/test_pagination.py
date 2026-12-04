from tap_tester import connections, runner
from base import QualtricsBaseTest


class QualtricsPaginationTest(QualtricsBaseTest):
    """Compare baseline and small-page syncs against stable live account data."""

    BASELINE_PAGE_SIZE = 50
    PAGINATION_PAGE_SIZE = 1

    def get_properties(self, original: bool = True):
        properties = super().get_properties(original)
        properties["page_size"] = (
            self.BASELINE_PAGE_SIZE if original else self.PAGINATION_PAGE_SIZE
        )
        return properties

    @staticmethod
    def name():
        return "tap_tester_qualtrics_pagination_test"

    def streams_to_test(self):
        return {"surveys"}

    def test_pagination(self):
        """Verify smaller pages preserve every baseline primary key exactly once."""
        baseline = self._sync_primary_keys(original_properties=True)
        baseline_counts = {
            stream: len(baseline[stream]) for stream in self.streams_to_test()
        }
        self.assertTrue(
            any(count > self.PAGINATION_PAGE_SIZE for count in baseline_counts.values()),
            "Pagination test requires a stable selected stream with at least "
            "2 records so the small-page sync must require multiple pages. "
            f"Baseline record counts: {baseline_counts}",
        )

        paginated = self._sync_primary_keys(original_properties=False)
        for stream in self.streams_to_test():
            with self.subTest(stream=stream):
                self.assertSetEqual(
                    baseline[stream], paginated[stream],
                    msg=f"'{stream}' returned different primary keys with smaller pages; "
                    "records were lost or the live account changed between syncs",
                )

    def _sync_primary_keys(self, original_properties):
        conn_id = connections.ensure_connection(
            self, original_properties=original_properties
        )

        found_catalogs = self.run_and_verify_check_mode(conn_id)
        test_catalogs = [c for c in found_catalogs
                         if c['stream_name'] in self.streams_to_test()]
        self.assertGreater(len(test_catalogs), 0, msg="No test catalogs found")

        self.select_all_streams_and_fields(conn_id, test_catalogs)

        self.run_and_verify_sync_mode(conn_id)
        synced_records = runner.get_records_from_target_output()

        primary_keys = {}
        for stream in self.streams_to_test():
            with self.subTest(stream=stream):
                upserts = [
                    msg['data']
                    for msg in synced_records.get(stream, {}).get('messages', [])
                    if msg.get('action') == 'upsert'
                ]
                pkeys = self.expected_primary_keys(stream)
                pk_tuples = [tuple(r[pk] for pk in sorted(pkeys)) for r in upserts]

                # No duplicate records across pages.
                self.assertEqual(
                    len(pk_tuples), len(set(pk_tuples)),
                    msg=f"Duplicate records found in '{stream}'")
                primary_keys[stream] = set(pk_tuples)
        return primary_keys
