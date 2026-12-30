import hashlib
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

from check_q9_ranges import (
    ARMS,
    BANKED_RECEIPT,
    COLUMN_TYPES,
    GATES,
    QUERY,
    banked_counts,
    check_counts,
    load_oracle,
    run_samples,
)
from pinned_receipt import result_digest


def fixture_oracle():
    banked = json.loads(BANKED_RECEIPT.read_text())
    observation = banked["observation"]
    server = {"endpoint": "http://127.0.0.1:8181/catalog", "warehouse": "fixture",
              "catalog_prefix": "", "storage_root": "s3://fixture/data",
              "s3_endpoint": "http://127.0.0.1:9000", "s3_region": "us-east-1"}
    return {
        "version": 1, "reference_engine": "independent heap", "dataset": "fixture",
        "tables": {name: {"table": f"fixture.{name}", "snapshot_id": pin,
                          "server": {**server, "expected_table_uuid": observation["table_uuids"][name]}}
                   for name, pin in observation["pins"].items()},
        "queries": {"query9": {"sql_sha256": observation["sql_sha256"], "row_count": 1,
                               "sha256": banked["samples"][0]["digest"]}},
    }


class CheckQ9RangesTest(unittest.TestCase):
    def test_oracle_locks_canonical_query_and_enrollment(self):
        oracle = fixture_oracle()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "q9.json"
            path.write_text(json.dumps(oracle))
            self.assertEqual(load_oracle(path), (oracle, QUERY.read_text()))
            self.assertEqual(hashlib.sha256(QUERY.read_bytes()).hexdigest(),
                             oracle["queries"]["query9"]["sql_sha256"])
            oracle["queries"]["query9"]["sql_sha256"] = "0" * 64
            path.write_text(json.dumps(oracle))
            with self.assertRaisesRegex(ValueError, "query9.*SQL"):
                load_oracle(path)
            oracle = fixture_oracle()
            oracle["tables"]["reason"]["server"]["endpoint"] = "http://user:password@localhost"
            path.write_text(json.dumps(oracle))
            with self.assertRaisesRegex(ValueError, "reason.*endpoint"):
                load_oracle(path)

    @patch("check_q9_ranges.preflight")
    def test_one_backend_and_all_toggle_arms_with_rollback(self, preflight):
        oracle = fixture_oracle()
        rows = [(Decimal("10.00"), Decimal("20"), None, Decimal("40"), Decimal("50"))]
        _, oracle["queries"]["query9"]["sha256"] = result_digest(rows)
        conn = MagicMock(closed=False)
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [(42, "20devel", "reader"), ("0",), ("10000",)] + [(9, 100)] * 6
        cur.fetchall.side_effect = [[(name,) for name in GATES], list(COLUMN_TYPES.items())] + [rows] * 6
        connect = MagicMock(return_value=conn)
        database, samples = run_samples(connect, "q9_fixture", oracle, QUERY.read_text(), 10)
        self.assertEqual(database["backend_pid"], 42)
        self.assertEqual(database["group_range_settings"], {
            "lakehouse.parquet_range_gap_bytes": "0",
            "lakehouse.parquet_whole_group_threshold_bps": "10000",
        })
        self.assertEqual([(s["cache"], s["arm"]) for s in samples],
                         [(cache, arm) for cache in ("off", "on") for arm in ARMS])
        self.assertTrue(all(s["range_gets"] == 9 for s in samples))
        preflight.assert_called_once_with(cur, "q9_fixture", oracle["tables"], 10)
        settings = [c.args[1] for c in cur.execute.call_args_list if len(c.args) == 2
                    and "set_config('lakehouse.cache_max_bytes_kb'" in c.args[0]]
        self.assertEqual(settings, [(cache, *ARMS[arm])
                                    for cache in ("0", "262144") for arm in ARMS])
        protocol = ("SELECT lakehouse.origin_stats_reset()", QUERY.read_text(),
                    "SELECT range_gets, range_bytes FROM lakehouse.origin_stats()")
        observed = tuple(c.args[0] for c in cur.execute.call_args_list if c.args[0] in protocol)
        self.assertEqual(observed, protocol * 6)
        connect.assert_called_once_with()
        conn.set_session.assert_called_once_with(readonly=True, autocommit=False,
                                                 isolation_level="REPEATABLE READ")
        conn.rollback.assert_called_once_with()
        conn.commit.assert_not_called()
        conn.close.assert_called_once_with()

    @patch("check_q9_ranges.preflight")
    def test_wrong_precision_or_digest_stops_before_next_arm(self, preflight):
        for types, rows, error in (
            ([("store_sales.ss_quantity", "double precision")], [], "canonical"),
            (list(COLUMN_TYPES.items()), [(Decimal("1"),) * 5], "baseline.*digest"),
        ):
            with self.subTest(error=error):
                conn = MagicMock(closed=False)
                cur = conn.cursor.return_value.__enter__.return_value
                cur.fetchone.side_effect = [(42, "20devel", "reader"), (None,), (None,)]
                cur.fetchall.side_effect = [[(name,) for name in GATES], types, rows]
                with self.assertRaisesRegex(ValueError, error):
                    run_samples(lambda: conn, "q9_fixture", fixture_oracle(), QUERY.read_text(), 10)
                self.assertLessEqual(sum(c.args == (QUERY.read_text(),)
                                         for c in cur.execute.call_args_list), 1)
                conn.rollback.assert_called_once_with()

    @patch("check_q9_ranges.preflight")
    def test_active_gap_refuses_legacy_geometry_before_any_query(self, preflight):
        conn = MagicMock(closed=False)
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.side_effect = [(42, "20devel", "reader"), ("16384",)]
        cur.fetchall.side_effect = [[(name,) for name in GATES], list(COLUMN_TYPES.items())]
        query = QUERY.read_text()
        with self.assertRaisesRegex(ValueError, "parquet_range_gap_bytes=0"):
            run_samples(lambda: conn, "q9_fixture", fixture_oracle(), query, 10)
        self.assertNotIn((query,), [call.args for call in cur.execute.call_args_list])
        conn.rollback.assert_called_once_with()

    def test_banked_checks_use_logical_range_counts_and_bytes(self):
        banked = json.loads(BANKED_RECEIPT.read_text())
        arms = {flags: name for name, flags in ARMS.items()}
        samples = [{"cache": s["cache"], "arm": arms[(s["coalescing"], s["growth"])],
                    "range_gets": s["logical"]["range_gets"],
                    "range_bytes": s["logical"]["range_bytes"]} for s in banked["samples"]]
        oracle = fixture_oracle()
        expected = banked_counts(oracle)
        check_counts(samples, expected=expected, require_growth=True)
        growth = next(s for s in samples if s["arm"] == "growth")
        growth["range_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "banked.*logical"):
            check_counts(samples, expected=expected, require_growth=False)
        growth["range_gets"] = 4628
        with self.assertRaisesRegex(ValueError, "growth.*fewer"):
            check_counts(samples, expected=None, require_growth=True)
        oracle["tables"]["reason"]["snapshot_id"] = "1"
        with self.assertRaisesRegex(ValueError, "banked.*pins"):
            banked_counts(oracle)


if __name__ == "__main__":
    unittest.main()
