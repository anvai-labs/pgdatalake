import datetime
import decimal
import unittest

from duckdb_tpcds import (
    MISMATCH_ROWS,
    REWRITES,
    classify,
    differing_rows,
    digest_verdict,
    normalize,
    rewrite,
    rows_digest,
    summarize_requests,
    tables_referenced,
)


class RewriteTests(unittest.TestCase):
    def test_the_two_dialect_rewrites_and_the_integer_division_are_applied_by_query(self):
        sql76 = "select w_warehouse_name, d_week_seq limit 100"
        out, applied = rewrite(76, sql76)
        self.assertEqual(out, "select w_warehouse_name,d1.d_week_seq LIMIT 100")
        self.assertEqual(applied[0]["count"], 1)
        out, applied = rewrite(81, "select returns from t where returns > 1")
        self.assertEqual(out, 'select "returns" from t where "returns" > 1')
        self.assertEqual(applied[0]["count"], 2)
        out, applied = rewrite(22, "then inv_after / inv_before else 0 end")
        self.assertEqual(out, "then inv_after // inv_before else 0 end")
        out, applied = rewrite(94, "... between 5000 and 5200) at,\n (select")
        self.assertEqual(out, '... between 5000 and 5200) AS "at",\n (select')

    def test_a_query_without_a_rewrite_runs_as_written(self):
        out, applied = rewrite(35, "select a / b from t")
        self.assertEqual((out, applied), ("select a / b from t", []))

    def test_an_extra_rewrite_is_recorded_and_counted(self):
        out, applied = rewrite(7, "select x / 2 from t", extra={7: [(r"x\s*/\s*2", "x // 2")]})
        self.assertEqual(out, "select x // 2 from t")
        self.assertEqual(applied, [{"pattern": r"x\s*/\s*2", "replacement": "x // 2", "count": 1}])

    def test_every_rewrite_matches_the_shipped_query(self):
        """A rewrite that no longer matches is a silent change of subject."""
        import pathlib
        import re
        root = pathlib.Path(__file__).resolve().parents[2] / "scripts/perf/tpcds/queries99"
        for number, rules in REWRITES.items():
            sql = (root / f"query{number}.sql").read_text()
            for pattern, replacement in rules:
                self.assertRegex(sql, pattern, f"q{number}: {pattern}")
                self.assertEqual(rewrite(number, sql)[0],
                                 re.sub(pattern, replacement, sql, flags=re.I))


class RequestTests(unittest.TestCase):
    def test_every_request_kind_is_told_apart(self):
        self.assertEqual(classify("HEAD", "/warehouse/x/data/a.parquet"), "head")
        self.assertEqual(classify("GET", "/warehouse/x/data/a.parquet"), "get")
        self.assertEqual(classify("GET", "/warehouse?list-type=2&prefix=x"), "list")
        self.assertEqual(classify("GET", "/warehouse?continuation-token=1"), "list")
        self.assertEqual(classify("PUT", "/warehouse/x"), "other")

    def test_the_ledger_splits_gets_by_range_and_sums_the_bytes_of_each(self):
        log = [
            {"method": "HEAD", "path": "/w/a", "range": None, "bytes": 0},
            {"method": "GET", "path": "/w/a", "range": "bytes=0-3", "bytes": 4},
            {"method": "GET", "path": "/w/a", "range": "bytes=4-11", "bytes": 8},
            {"method": "GET", "path": "/w/m.json", "range": None, "bytes": 900},
            {"method": "GET", "path": "/w?list-type=2", "range": None, "bytes": 1000},
        ]
        self.assertEqual(summarize_requests(log), {"head": 1, "whole_get": 1, "range_get": 2, "list": 1,
                                                 "other": 0, "whole_bytes": 900, "range_bytes": 12})


class DigestVerdictTests(unittest.TestCase):
    def test_a_known_postgresql_digest_is_compared(self):
        self.assertIs(digest_verdict({"digest": "a"}, 1, {1: "a"}), True)
        self.assertIs(digest_verdict({"digest": "a"}, 1, {1: "b"}), False)

    def test_an_unrun_comparison_is_not_a_match(self):
        self.assertIsNone(digest_verdict({"digest": "a"}, 1, {}))          # no PostgreSQL digest
        self.assertIsNone(digest_verdict({"digest": None}, 1, {1: "a"}))    # DuckDB produced none


class DigestTests(unittest.TestCase):
    def test_the_repository_digest_is_used_when_it_encodes_every_value(self):
        count, digest, kind = rows_digest([(1, decimal.Decimal("1.50")), (2, None)])
        self.assertEqual((count, kind), (2, "sha256-sorted-row-json-v1"))
        self.assertEqual(len(digest), 64)

    def test_a_type_the_repository_digest_cannot_encode_falls_back_and_says_so(self):
        count, digest, kind = rows_digest([(1, datetime.datetime(2026, 12, 11, 10, 0))])
        self.assertEqual((count, kind), (1, "normalized-row-json-v1"))
        self.assertEqual(len(digest), 64)

    def test_normalize_brings_the_engines_to_comparable_values(self):
        self.assertEqual(normalize(decimal.Decimal("1.5000")), 1.5)
        self.assertEqual(normalize(1), 1)
        self.assertIsNone(normalize(None))
        self.assertEqual(normalize(datetime.date(2026, 12, 11)), "2026-12-11")
        self.assertEqual(normalize(b"\x01"), "bytes:b'\\x01'")

    def test_differing_rows_is_a_multiset_difference_to_the_limit(self):
        left = [(1,), (1,), (2,), (3,)]
        right = [(1,), (4,), (4,)]
        only_left, only_right = differing_rows(left, right)
        self.assertEqual(only_left, [[1], [2], [3]])
        self.assertEqual(only_right, [[4], [4]])
        many = [(i,) for i in range(100)]
        self.assertEqual(len(differing_rows(many, [])[0]), MISMATCH_ROWS)


class TableDiscoveryTests(unittest.TestCase):
    def test_tables_referenced_ignores_ctes_and_comments_and_finds_comma_joins(self):
        import pathlib
        from gen_tpcds import TABLES
        root = pathlib.Path(__file__).resolve().parents[2] / "scripts/perf/tpcds/queries99"
        sqls = [path.read_text() for path in sorted(root.glob("query*.sql"))]
        available = list(TABLES) + ["store_sales_small", "unused_helper"]
        found = tables_referenced(sqls, available)
        self.assertEqual(sorted(found), sorted(TABLES))
        self.assertNotIn("customer_total_return", found)
        self.assertNotIn("store_sales_small", found)
        self.assertEqual(tables_referenced(["-- from store_sales\nSELECT 1 FROM date_dim, ship_mode"],
                                           ["store_sales", "date_dim", "ship_mode"]),
                         {"date_dim": "date_dim", "ship_mode": "ship_mode"})


if __name__ == "__main__":
    unittest.main()
