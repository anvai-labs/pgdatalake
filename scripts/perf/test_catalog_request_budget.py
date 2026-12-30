"""Tests for catalog_request_budget.py: its sample cap, its sums and its
refusal to compare arms that measured different things."""

import contextlib
import io
import unittest

from catalog_request_budget import (MAX_SAMPLES, catalog_counts, compare, main, measure_database,
                                    query_sql, summarize_samples, table, totals)


def ledger(config, load):
    return {"catalog_config_gets": config, "catalog_load_table_gets": load, "catalog_list_gets": 0}


def sample(config, load, wall=1.0, digest="d"):
    return {"wall_s": wall, "rows": 1, "digest": digest, "catalog": ledger(config, load)}


def arm(name, plan, statements, digest="d"):
    """One database, two queries: the first pays the plan, the second not."""
    return {"arm": name, "build": name * 3, "settings": {},
            "databases": [{"label": "sf1", "database": "smoke", "queries": [
                {"query": 4, "plan": ledger(*plan),
                 "samples": [sample(c, l, digest=digest) for c, l in statements]},
                {"query": 96, "plan": ledger(0, 1),
                 "samples": [sample(0, 2, digest=digest)]}]}]}


class SampleCapTests(unittest.TestCase):
    def test_refuses_more_than_three_samples(self):
        with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit) as stop:
            main(["measure", "--arm", "a", "--build", "x", "--host", "/nonexistent", "--port", "1",
                  "--database", "sf1=smoke", "--queries", "sf1=4", "--samples", "4", "--out", "o"])
        self.assertEqual(stop.exception.code, 2)
        self.assertIn("--samples", err.getvalue())
        self.assertEqual(MAX_SAMPLES, 3)

    def test_refuses_a_database_without_queries(self):
        with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
            main(["measure", "--arm", "a", "--build", "x", "--host", "/nonexistent", "--port", "1",
                  "--database", "sf10=smoke10", "--queries", "sf1=4", "--out", "o"])
        self.assertIn("no --queries for sf10", err.getvalue())


class HelperTests(unittest.TestCase):
    def test_catalog_counts_reads_missing_keys_as_zero(self):
        self.assertEqual(catalog_counts({"catalog_config_gets": 2, "validate_gets": 9}),
                         {"catalog_config_gets": 2, "catalog_load_table_gets": 0, "catalog_list_gets": 0})

    def test_summary_reports_median_range_and_one_digest(self):
        summary = summarize_samples([sample(0, 1, 3.0), sample(0, 1, 1.0), sample(0, 1, 2.0)])
        self.assertEqual((summary["median_s"], summary["range_s"], summary["digest"]),
                         (2.0, [1.0, 3.0], "d"))
        self.assertIsNone(summarize_samples([sample(0, 1, digest="a"), sample(0, 1, digest="b")])["digest"])
        # result_digest's [rows, sha256], as it reads back from the JSON file
        self.assertEqual(summarize_samples([sample(0, 1, digest=[3, "x"]), sample(0, 1, digest=[3, "x"])])["digest"],
                         (3, "x"))
        self.assertIsNone(summarize_samples([sample(0, 1, digest=[3, "x"]), sample(0, 1, digest=[4, "x"])])["digest"])

    def test_totals_sum_both_windows_over_every_sample(self):
        result = totals(arm("tip", (5, 5), [(6, 10), (6, 10)]))
        self.assertEqual(result["plan"]["catalog_config_gets"], 5)
        self.assertEqual(result["plan"]["catalog_load_table_gets"], 6)
        self.assertEqual(result["statement"]["catalog_config_gets"], 12)
        self.assertEqual(result["statement"]["catalog_load_table_gets"], 22)
        self.assertEqual(result["statements"], 3)

    def test_query_sql_drops_the_trailing_semicolon(self):
        self.assertFalse(query_sql(96).endswith(";"))


class CompareTests(unittest.TestCase):
    def test_compare_keeps_both_arms_and_their_totals(self):
        receipt = compare(arm("tip", (5, 5), [(6, 10), (6, 10)]), arm("branch", (1, 5), [(1, 10), (0, 10)]))
        self.assertEqual(receipt["totals"]["before"]["statement"]["catalog_config_gets"], 12)
        self.assertEqual(receipt["totals"]["after"]["statement"]["catalog_config_gets"], 1)
        self.assertEqual(receipt["queries"][0]["after"]["statement"][1]["catalog_config_gets"], 0)
        self.assertIn("| sf1 | q4 | 5+5 | 1+5 | 6+10 | 1+10 | 6+10 | 0+10 |", table(receipt))

    def test_compare_marks_a_null_only_result_as_a_vacuous_check(self):
        before, after = arm("tip", (5, 5), [(6, 10)]), arm("branch", (1, 5), [(1, 10)])
        receipt = compare(before, after)
        self.assertEqual([row["result_check"] for row in receipt["queries"]], ["rows", "rows"])
        after["databases"][0]["queries"][1]["samples"][0]["null_only"] = True
        receipt = compare(before, after)
        self.assertEqual([row["result_check"] for row in receipt["queries"]], ["rows", "vacuous"])

    def test_compare_refuses_different_results(self):
        with self.assertRaisesRegex(ValueError, "results differ"):
            compare(arm("tip", (5, 5), [(6, 10)]), arm("branch", (1, 5), [(1, 10)], digest="other"))

    def test_compare_refuses_different_queries_or_sample_counts(self):
        other = arm("branch", (1, 5), [(1, 10)])
        other["databases"][0]["queries"][1]["query"] = 72
        with self.assertRaisesRegex(ValueError, "different databases or queries"):
            compare(arm("tip", (5, 5), [(6, 10)]), other)
        with self.assertRaisesRegex(ValueError, "sample counts differ"):
            compare(arm("tip", (5, 5), [(6, 10), (6, 10)]), arm("branch", (1, 5), [(1, 10)]))


class FakeCursor:
    """Answers the runner's statements: the ledger is (1, 2) after every
    window, and the query returns ``rows``."""

    def __init__(self, rows, duration="lakehouse.catalog_config_max_age"):
        self.rows, self.last = rows, None
        self.duration = duration

    def execute(self, text, params=None):
        self.last = text
        if "lakehouse.version()" in text:
            self.loaded = True
        if "FROM pg_settings" in text:
            self.requested = params[0] if getattr(self, "loaded", False) else []

    def fetchone(self):
        if "request_stats()" in self.last:
            return ['{"catalog_config_gets": 1, "catalog_load_table_gets": 2, "catalog_list_gets": 0}']
        return ["x"]

    def fetchall(self):
        if "FROM pg_settings" in self.last:
            values = {self.duration: "60", "lakehouse.cache_catalog_config": "on"}
            return [(name, value) for name, value in values.items() if name in self.requested]
        return self.rows


class MeasureTests(unittest.TestCase):
    def measured(self, rows):
        with contextlib.redirect_stdout(io.StringIO()):
            return measure_database(FakeCursor(rows), "sf1", "smoke", [96], 2, repr)["queries"][0]

    def test_captures_registered_catalog_duration_after_module_load(self):
        for name in ("lakehouse.catalog_config_ttl", "lakehouse.catalog_config_max_age"):
            with self.subTest(name=name), contextlib.redirect_stdout(io.StringIO()):
                cur = FakeCursor([(1,)], name)
                record = measure_database(cur, "sf1", "smoke", [96], 1, repr)
                self.assertEqual(record["settings"],
                                 {"lakehouse.cache_catalog_config": "on", name: "60"})

    def test_a_result_of_nulls_only_is_marked(self):
        record = self.measured([(None, None)])
        self.assertEqual([s["null_only"] for s in record["samples"]], [True, True])
        self.assertEqual(record["plan"]["catalog_load_table_gets"], 2)

    def test_a_result_with_a_value_is_not(self):
        record = self.measured([(None, 3), (None, None)])
        self.assertEqual([s["null_only"] for s in record["samples"]], [False, False])
        self.assertEqual(len(record["samples"]), 2)


if __name__ == "__main__":
    unittest.main()
