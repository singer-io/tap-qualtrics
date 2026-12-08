import math
import re

from base import QualtricsBaseTest
from tap_tester import LOGGER, connections, runner


class QualtricsPaginationTest(QualtricsBaseTest):
    """Custom pagination test — one sync, two focused assertions.

    Assertions:
      1. No duplicate records (by primary key) in any tested stream.
      2. For streams where record count exceeds the API page limit,
         confirm pagination actually occurred.
    """

    @staticmethod
    def name():
        return "tap_tester_qualtrics_pagination_test"

    @staticmethod
    def test_page_size():
        return 1

    def streams_to_test(self):
        return self.expected_stream_names().intersection({"users", "groups", "surveys", "mailing_lists"})

    def get_properties(self, original: bool = True):
        properties = super().get_properties(original=original)
        properties["page_size"] = self.test_page_size()
        return properties

    @staticmethod
    def _stream_request_pattern(stream):
        patterns = {
            "users": re.compile(r"HTTP_REQUEST method=GET url=.*/API/v3/users(?:[?\s]|$)"),
            "groups": re.compile(r"HTTP_REQUEST method=GET url=.*/API/v3/groups(?:[?\s]|$)"),
            "surveys": re.compile(r"HTTP_REQUEST method=GET url=.*/API/v3/surveys(?:[?\s]|$)"),
            "mailing_lists": re.compile(
                r"HTTP_REQUEST method=GET url=.*/API/v3/directories/[^/]+/mailinglists(?:[?\s]|$)"
            ),
        }
        return patterns[stream]

    def _count_api_page_requests(self, logs, stream):
        pattern = self._stream_request_pattern(stream)
        return sum(1 for line in logs if pattern.search(line))

    def _sync_logs(self, logs):
        for index, line in enumerate(logs):
            if "Running sync mode:" in line:
                return logs[index + 1:]
        self.fail("Tap-tester did not log the sync command; cannot verify pagination request counts.")

    def test_pagination(self):
        """Verify no duplicate records and assert API pagination requests are exercised."""
        conn_id = connections.ensure_connection(self)

        found_catalogs = self.run_and_verify_check_mode(conn_id)
        test_catalogs = [c for c in found_catalogs
                         if c['stream_name'] in self.streams_to_test()]
        self.assertGreater(len(test_catalogs), 0, msg="No test catalogs found")

        self.select_all_streams_and_fields(conn_id, test_catalogs)

        with self.assertLogs("tap-tester", level="INFO") as captured_logs:
            record_count_by_stream = self.run_and_verify_sync_mode(conn_id)

        api_logs = self._sync_logs(captured_logs.output)
        synced_records = runner.get_records_from_target_output()
        insufficient_streams = []
        exercised_streams = []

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

                page_limit = min(self.expected_page_size(stream), self.test_page_size())
                record_count = record_count_by_stream.get(stream, 0)
                if record_count <= page_limit:
                    reason = f"{stream}: {record_count} record(s) with effective page size {page_limit}"
                    insufficient_streams.append(reason)
                    LOGGER.warning("Pagination not exercised for %s; seed more records.", reason)
                    continue

                expected_min_pages = math.ceil(record_count / page_limit)
                api_page_requests = self._count_api_page_requests(api_logs, stream)

                self.assertGreaterEqual(
                    api_page_requests,
                    expected_min_pages,
                    msg=(
                        f"Expected at least {expected_min_pages} API page requests for stream '{stream}' "
                        f"(record_count={record_count}, effective_page_size={page_limit}) but observed {api_page_requests}."
                    ),
                )
                # Continuations follow nextPage with full_url and no explicit params;
                # separate initial requests for multiple parents are not pagination.
                pattern = self._stream_request_pattern(stream)
                if not any(pattern.search(line) and "params=None" in line for line in api_logs):
                    reason = f"{stream}: no nextPage continuation request observed"
                    insufficient_streams.append(reason)
                    LOGGER.warning("Pagination not exercised for %s; seed more records.", reason)
                    continue
                exercised_streams.append(stream)

        self.assertGreater(
            len(exercised_streams),
            0,
            msg=(
                f"Pagination was not exercised for any selected representative: {insufficient_streams}. "
                "Seed at least two records for a selected stream."
            ),
        )
        LOGGER.info("Pagination exercised for streams: %s", sorted(exercised_streams))
