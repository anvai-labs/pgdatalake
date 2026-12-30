"""Qualification must distinguish a candidate from an observed execution."""
import unittest
from unittest.mock import patch

from sf10_shadow import pinned_queries, scan_candidate, check_pair, check_tables


class ShadowChecks(unittest.TestCase):
    def test_failure_keeps_sql_and_connection_details_private(self):
        import sf10_shadow
        for stage in ("connect", "replay"):
            with patch.object(sf10_shadow, "replay") as replay, patch("builtins.print") as output:
                connection = unittest.mock.Mock()
                (replay if stage == "replay" else connection).side_effect = RuntimeError("private SQL")
                with self.assertRaises(SystemExit) as failed:
                    sf10_shadow.main(connection)
                self.assertNotIn("private SQL", str(failed.exception))
                output.assert_not_called()

    def test_pinned(self):
        self.assertEqual(list(pinned_queries()), list(range(1, 104)))

    def test_reject_changed_sql(self):
        with patch("sf10_shadow.Path.read_text", return_value="select 1"):
            with self.assertRaisesRegex(ValueError, "hash mismatch"):
                pinned_queries()

    def test_pin_is_specific_to_the_binding(self):
        pins = {name: str(i) for i, name in enumerate(
            ("customer", "catalog_returns", "web_returns", "store_sales", "date_dim"))}
        names = list(pins) + ["customer_c", "catalog_returns_cr2", "web_returns_wr2",
                              "store_sales_full", "date_dim_d"]
        tables = [(name, "tpcds." + target, pins[target]) for name, target in zip(names, list(pins) * 2)]
        check_tables(tables, pins)
        for invalid in [tables[:-1], tables + tables[:1],
                        tables[1:] + [("customer", "tpcds.date_dim", pins["date_dim"])],
                        tables[1:] + [("customer", "tpcds.customer", None)]]:
            with self.assertRaises(ValueError):
                check_tables(invalid, pins)

    def test_scan_is_a_root_gate_only(self):
        scan = {"Node Type": "Foreign Scan", "Filter": "x = 1"}
        agg = {"Node Type": "Aggregate", "Strategy": "Plain", "Plans": [scan]}
        self.assertTrue(scan_candidate(scan))
        self.assertTrue(scan_candidate(agg))
        self.assertFalse(scan_candidate({"Node Type": "Limit", "Plans": [agg]}))
        self.assertFalse(scan_candidate(dict(agg, Strategy="Hashed")))
        self.assertFalse(scan_candidate({"Node Type": "Foreign Scan"}))

    def test_reject_drift_and_work(self):
        sample = {"plan": {"Node Type": "Limit", "Plan Rows": 3}, "origin": [0] * 7,
                  "requests": {"catalog_config_gets": 0}}
        check_pair(sample, sample)
        for mismatch in [dict(sample, plan=dict(sample["plan"], **{"Plan Rows": 4})),
                         dict(sample, origin=[0, 0, 0, 1, 0, 0, 0]),
                         dict(sample, requests={"catalog_config_gets": 1})]:
            with self.assertRaises(ValueError):
                check_pair(sample, mismatch)
