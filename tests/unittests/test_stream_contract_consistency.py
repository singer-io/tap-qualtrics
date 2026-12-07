import unittest
from pathlib import Path

from tap_qualtrics.schema import get_schemas
from tap_qualtrics.streams import STREAMS


class TestStreamContractConsistency(unittest.TestCase):
    """Verify the tap's stream registry, schema files, and schema generation agree."""

    @staticmethod
    def _schema_file_stream_names():
        schema_dir = Path(__file__).resolve().parents[2] / "tap_qualtrics" / "schemas"
        return {path.stem for path in schema_dir.glob("*.json")}

    def test_registry_and_schema_files_match(self):
        registry_streams = set(STREAMS)
        schema_file_streams = self._schema_file_stream_names()

        self.assertSetEqual(
            registry_streams,
            schema_file_streams,
            msg=(
                "Stream drift between tap_qualtrics.streams.STREAMS and "
                "tap_qualtrics/schemas/*.json."
            ),
        )

    def test_get_schemas_and_field_metadata_match_registry(self):
        schemas, field_metadata = get_schemas()
        registry_streams = set(STREAMS)

        self.assertSetEqual(
            registry_streams,
            set(schemas),
            msg="Stream drift between STREAMS and get_schemas() schema keys.",
        )
        self.assertSetEqual(
            registry_streams,
            set(field_metadata),
            msg="Stream drift between STREAMS and get_schemas() metadata keys.",
        )


if __name__ == "__main__":
    unittest.main()
