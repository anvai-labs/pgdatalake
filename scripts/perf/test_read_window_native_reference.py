import gzip
import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from read_window_native_reference import (
    choose_queries,
    compare_receipt,
    expected_rows,
    source_tables_from_dependencies,
    verify_metadata,
)
from read_window_rollout import sha256


class NativeReferenceTest(unittest.TestCase):
    def test_postgres_attribute_dependency_enrolls_the_source_table(self):
        tables = {
            "sales": {"fields": [["key", 19, "long"], ["amount", 2, "decimal(7,2)"]]}
        }
        self.assertEqual(
            source_tables_from_dependencies([("sales", 2)], tables), ["sales"]
        )
        self.assertEqual(
            source_tables_from_dependencies([("sales", 2), ("sales", 0)], tables),
            ["sales"],
        )
        with self.assertRaisesRegex(ValueError, "outside the bound source schema"):
            source_tables_from_dependencies([("sales", -1)], tables)

    def test_metadata_drift_and_delete_files_invalidate_control(self):
        table = {
            "uuid": "id",
            "snapshot_id": "1",
            "root": "s3://fixture/sales",
            "metadata_location": "s3://fixture/sales/metadata/v1.json",
            "fields": [],
        }
        document = {
            "metadata-location": table["metadata_location"],
            "metadata": {
                "table-uuid": "id",
                "location": table["root"],
                "format-version": 2,
                "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": []}],
                "snapshots": [{"snapshot-id": 1, "summary": {"total-records": "7"}}],
            },
        }
        object_meta = deepcopy(document["metadata"])
        self.assertEqual(expected_rows(document, table, object_meta), 7)
        with self.assertRaisesRegex(ValueError, "binding changed"):
            expected_rows(
                document | {"metadata-location": "s3://fixture/sales/metadata/v2.json"},
                table,
                object_meta,
            )
        object_meta["snapshots"][0]["manifest-list"] = "s3://fixture/sales/other.avro"
        with self.assertRaisesRegex(ValueError, "disagrees with the catalog snapshot"):
            expected_rows(document, table, object_meta)
        document["metadata"]["snapshots"][0]["summary"]["total-position-deletes"] = "1"
        with self.assertRaisesRegex(ValueError, "without delete files"):
            expected_rows(document, table, document["metadata"])

    def test_object_attestation_hashes_the_stored_gzip_bytes(self):
        table = {
            "uuid": "id",
            "snapshot_id": "1",
            "root": "s3://fixture/sales",
            "fields": [],
            "metadata_location": "s3://fixture/sales/metadata/v1.gz.metadata.json",
            "catalog_route": "/v1/p/ns/sales",
        }
        metadata = {
            "table-uuid": "id",
            "location": table["root"],
            "format-version": 2,
            "current-schema-id": 0,
            "schemas": [{"schema-id": 0, "fields": []}],
            "snapshots": [{"snapshot-id": 1, "summary": {"total-records": "7"}}],
        }
        body = gzip.compress(json.dumps(metadata).encode(), mtime=0)
        origins = Mock()
        origins.object.return_value = (200, [("ETag", "stable")], body)
        with patch(
            "read_window_native_reference.catalog",
            return_value={
                "metadata-location": table["metadata_location"],
                "metadata": metadata,
            },
        ):
            rows, digest, path, etag = verify_metadata(origins, "fixture", table)
        self.assertEqual(
            (rows, path, etag),
            (7, "/fixture/sales/metadata/v1.gz.metadata.json", "stable"),
        )
        self.assertEqual(digest, sha256(body))

    def test_default_prioritizes_queries_with_completed_arms(self):
        receipt = {
            "selected_queries": [4, 7, 22],
            "queries": {
                "4": {"runs": [{"status": "censored"}, {"status": "ok"}]},
                "7": {"runs": [{"status": "censored"}]},
                "22": {"runs": []},
            },
        }
        self.assertEqual(list(choose_queries(receipt, None)), [4])
        self.assertEqual(list(choose_queries(receipt, [7, 22, 7])), [7, 22])
        with self.assertRaisesRegex(ValueError, "outside the rollout receipt"):
            choose_queries(receipt, [23])

    def test_native_match_preserves_the_censored_baseline(self):
        table = {
            "uuid": "id",
            "snapshot_id": "9",
            "catalog_route": "/sales",
            "metadata_location": "s3://fixture/sales/metadata/v9.json",
        }
        reference = {
            "scale": "sf1",
            "query": 7,
            "sql_sha256": "sql",
            "fixture_binding_sha256": "fixture-a",
            "tables": {
                "sales": {
                    "uuid": "id",
                    "pin": "9",
                    "metadata_location": table["metadata_location"],
                }
            },
            "arms": {
                "native_postgres": {
                    "status": "ok",
                    "rows": 1,
                    "typed_multiset_sha256": "one",
                }
            },
        }
        runs = [
            {"mode": "auto", "pair": 1, "status": "censored"},
            {
                "mode": "budgeted",
                "pair": 1,
                "status": "ok",
                "rows": 1,
                "digest": "one",
                "catalog_attested_routes": ["/sales"],
            },
        ]
        receipt = {
            "scale": "sf1",
            "fixture_binding_sha256": "fixture-a",
            "tables": {"sales": table},
            "repetitions": 1,
            "selected_modes": ["auto", "budgeted"],
            "queries": {
                "7": {
                    "sql_sha256": "sql",
                    "runs": runs,
                    "explain": {
                        "status": "ok",
                        "plan": [
                            {
                                "Plan": {
                                    "Node Type": "Foreign Scan",
                                    "Relation Name": "sales",
                                }
                            }
                        ],
                    },
                }
            },
        }
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            path = directory / "sf1-lakekeeper-q7.json"
            path.write_text(json.dumps(reference))
            result = compare_receipt(receipt, "receipt", directory)["queries"]["7"]
            self.assertEqual(result["summary"]["status"], "incomplete")
            self.assertEqual(result["runs"][1]["native_comparison"], "matched")
            self.assertNotIn("native_comparison", runs[1])
            reference["fixture_binding_sha256"] = "fixture-b"
            path.write_text(json.dumps(reference))
            result = compare_receipt(receipt, "receipt", directory)["queries"]["7"]
            self.assertEqual(result["runs"][1]["native_comparison"], "binding_mismatch")
            reference["fixture_binding_sha256"] = "fixture-a"
            reference["tables"]["sales"][
                "metadata_location"
            ] = "s3://fixture/other.json"
            path.write_text(json.dumps(reference))
            result = compare_receipt(receipt, "receipt", directory)["queries"]["7"]
            self.assertEqual(result["runs"][1]["native_comparison"], "binding_mismatch")
            reference["tables"]["sales"].pop("metadata_location")
            path.write_text(json.dumps(reference))
            result = compare_receipt(receipt, "receipt", directory)["queries"]["7"]
            self.assertEqual(result["runs"][1]["native_comparison"], "binding_mismatch")
