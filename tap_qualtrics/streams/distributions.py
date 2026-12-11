from tap_qualtrics.streams.abstracts import SurveyScopedIncrementalStream


class Distributions(SurveyScopedIncrementalStream):
    tap_stream_id = "distributions"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["modifiedDate"]
    data_key = "result.elements"
    path = "distributions"
    page_size = 100
    parent = "surveys"
    children = ["distribution_history", "distribution_links"]

    def get_records(self, parent_id=None, bookmark=""):
        survey_id = (parent_id or {}).get("id") or parent_id
        if not survey_id:
            return
        params = {"surveyId": survey_id, "pageSize": self.page_size}
        for record in self._paginate("distributions", params):
            record["survey_id"] = survey_id
            yield record

    def _make_probe_path(self, parent_record):
        survey_id = (parent_record or {}).get("id", "")
        return f"{self.path}?surveyId={survey_id}" if survey_id else ""

    def _enrich_sample(self, sample: dict, parent_record: dict) -> dict:
        enriched = dict(sample or {})
        survey_id = (parent_record or {}).get("id", "")
        if survey_id:
            enriched["survey_id"] = survey_id
        return enriched
