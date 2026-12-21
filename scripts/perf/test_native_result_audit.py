"""Verify the published TPC-DS result audit against the original execution records."""

from collections import Counter
import csv
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import unittest
import zipfile

from duckdb_tpcds import normalize, query_record
from pinned_receipt import result_digest
from tpcds_sweep import query_texts


REPO = Path(__file__).resolve().parents[2]
HOTSPOTS = REPO / "specs/lakehouse/modules/fixtures/tpcds-hotspots"
AUDIT = HOTSPOTS / "result-audit"


def read_json(path):
    return json.loads(path.read_bytes())


def sql_hash(query):
    text = (REPO / "scripts/perf/tpcds/queries99" / f"query{query}.sql").read_bytes()
    return hashlib.sha256(text).hexdigest()


class NativeResultAuditTest(unittest.TestCase):
    def result(self, record, digest_key="digest"):
        if record["status"] != "ok":
            self.assertIsNone(record.get("rows"))
            self.assertIsNone(record.get(digest_key))
            return None
        self.assertIs(type(record["rows"]), int)
        self.assertGreaterEqual(record["rows"], 0)
        self.assertRegex(record[digest_key], r"^[0-9a-f]{64}$")
        return record["rows"], record[digest_key]

    def test_signed_sf1_comparisons(self):
        native = read_json(AUDIT / "native-pg-sf1-returns.json")
        fixed = read_json(AUDIT / "corrected-fdw-sf1-returns.json")
        manifest = read_json(HOTSPOTS / "native-result-audit.json")
        self.assertEqual(fixed["run"]["module_sha256"], manifest["candidate_module_sha256"])
        self.assertEqual(fixed["run"]["source_sha256"], manifest["input_source_sha256"])
        self.assertEqual(native["statement_cap_ms"], 1000 * fixed["run"]["cap_seconds"])
        with zipfile.ZipFile(HOTSPOTS / "explain-and-runtime.zip") as archive:
            pins = json.loads(archive.read("run/pins.json"))
            attempts = [json.loads(line) for wave in ("run", "extended", "additional")
                        for line in archive.read(f"{wave}/attempts.jsonl").splitlines()]
        self.assertEqual(len(pins), 24)
        self.assertEqual(native["tables"], fixed["table_pins"])
        self.assertEqual(native["tables"], {
            name: {key: pin[key] for key in ("pin", "uuid", "sha256", "rows", "metadata_sha256")}
            for name, pin in pins.items()
        })
        expected = {int(q) for q in native["runs"]}
        self.assertEqual(len(expected), 63)
        self.assertCountEqual((r["q"] for r in fixed["arms"]), expected)
        counts = Counter()
        for arm in ("off", "on", "duck", "corrected"):
            records = fixed["arms"] if arm == "corrected" else [r for r in attempts if r["arm"] == arm]
            self.assertCountEqual((r["q"] for r in records), expected)
            for r in records:
                q = r["q"]
                ref = native["runs"][str(q)]
                self.assertEqual(ref["sql_sha256"], sql_hash(q))
                self.assertEqual(r["sql_sha256"], ref["sql_sha256"])
                observed, reference = self.result(r), self.result(ref)
                if observed is None or reference is None:
                    verdict = "incomplete"
                elif observed == reference:
                    verdict = "match"
                else:
                    verdict = "different"
                counts[arm, verdict] += 1
                if arm == "corrected":
                    self.assertEqual(r["native_postgres_comparison"], verdict, q)
                    self.assertNotEqual(verdict, "different", q)
                elif arm in ("off", "on") and verdict == "different":
                    self.assertEqual(q, 22)
        for arm, totals in (("off", (48, 1, 14)), ("on", (50, 1, 12)),
                            ("duck", (34, 20, 9)), ("corrected", (51, 0, 12))):
            self.assertEqual(tuple(counts[arm, v] for v in ("match", "different", "incomplete")), totals)

        successful = [r for r in attempts if r["status"] == "ok" and r["arm"] in ("off", "on")]
        self.assertEqual(len(successful), 106)
        for r in successful:
            origin = r["event"]["origin"]
            wire = [value for name, value in r["wire"].items() if name != "catalog"]
            self.assertEqual(origin["head"], sum(v.get("head", 0) for v in wire))
            self.assertEqual(origin["whole_get"] + origin["range_get"] + origin["stream_get"],
                             sum(v.get("whole", 0) + v.get("range", 0) for v in wire))
            self.assertEqual(origin["whole_bytes"] + origin["range_bytes"] + origin["stream_bytes"],
                             sum(v.get("bytes", 0) for v in wire))

    def test_sf10_equal_counts(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with (gap / "cohorts.csv").open() as source:
            cohort = {int(r["q"]): r for r in csv.DictReader(source)
                      if r["pg_status"] == r["duck_status"] == "ok"
                      and r["pg_rows"] == r["duck_rows"]
                      and r["pg_digest"] != r["duck_digest"]}
        self.assertEqual(len(cohort), 29)
        queries = query_texts(REPO / "scripts/perf/tpcds/queries99", cohort)
        self.assertEqual(queries.keys(), cohort.keys())

        def decode(value):
            if isinstance(value, dict):
                self.assertEqual(list(value), ["numeric"])
                return Decimal(value["numeric"])
            self.assertIn(type(value), (int, float, str, type(None)))
            return value

        with (gap / "equal-counts.csv").open() as source:
            report = list(csv.DictReader(source))
        self.assertEqual([int(r["q"]) for r in report], sorted(cohort))
        with zipfile.ZipFile(gap / "equal-counts.zip") as archive:
            inputs = json.loads(archive.read("inputs.json"))
            self.assertEqual(inputs["scale_factor"], 10)
            self.assertEqual(len(inputs["inputs"]), 19)
            ddl = REPO / "scripts/perf/tpcds/ddl.sql"
            self.assertEqual(inputs["ddl_sha256"], hashlib.sha256(ddl.read_bytes()).hexdigest())
            for summary in report:
                n = int(summary["q"])
                _, sql = query_record(n, queries[n], 4, None)
                expected = {"q": str(n)}
                results = []
                types = []
                for engine in ("pg", "duck"):
                    record = json.loads(archive.read(f"{n}-{engine}.json"))
                    self.assertEqual((record["query"], record["engine"]), (n, engine))
                    types.append(record["types"])
                    if engine == "pg" and n in (14, 38):
                        self.assertEqual(record["initial_attempt"], {
                            "enable_nestloop": "on", "status": "statement_timeout",
                            "timeout_ms": 300000})
                        self.assertEqual(record["enable_nestloop"], "off")
                    key = "sql_sha256" if engine == "pg" else "executed_sql_sha256"
                    self.assertEqual(record["sql_sha256"], sql[key])
                    rows = [tuple(map(decode, row)) for row in record["rows"]]
                    self.assertTrue(all(len(row) == len(record["types"]) for row in rows))
                    count, digest = result_digest(rows)
                    self.assertEqual(digest, record["digest"])
                    expected[f"{engine}_rows"] = str(count)
                    match = (str(count) == cohort[n][f"{engine}_rows"]
                             and digest == cohort[n][f"{engine}_digest"])
                    expected[f"{engine}_archive"] = str(int(match))
                    results.append(rows)
                self.check_numeric_differences(n, results, types)
                for mode in ("exact", "float"):
                    left, right = results
                    if mode == "float":
                        left, right = ([tuple(map(normalize, row)) for row in rows]
                                       for rows in results)
                    pg, duck = Counter(left), Counter(right)
                    expected[f"{mode}_pg_only"] = str(sum((pg - duck).values()))
                    expected[f"{mode}_duck_only"] = str(sum((duck - pg).values()))
                    expected[f"{mode}_sequence"] = str(int(left == right))
                self.assertEqual(summary, expected, f"q{n}")

    def check_numeric_differences(self, n, results, types):
        pg, duck = results
        self.assertEqual(len(pg), len(duck))
        self.assertEqual(len(types[0]), len(types[1]))
        max_steps = 0
        for left, right in zip(pg, duck):
            for i, (x, y) in enumerate(zip(left, right)):
                if x == y:
                    continue
                self.assertEqual((types[0][i], types[1][i]), (1700, "DOUBLE"))
                self.assertIsInstance(x, Decimal)
                self.assertIsInstance(y, float)
                rounded = float(x)
                if rounded != y:
                    neighbor = math.nextafter(rounded, y)
                    self.assertEqual(math.nextafter(neighbor, y), y, f"q{n}")
                    max_steps = max(max_steps, 1 if neighbor == y else 2)
        if n in (34, 62):
            self.assertEqual(max_steps, 2)
        else:
            self.assertLessEqual(max_steps, 1)

    def test_lakekeeper_results(self):
        for scale, query, expected in (("sf1", 22, []), ("sf10", 35, [(Decimal("241680.96"),)])):
            receipt = read_json(AUDIT / f"{scale}-lakekeeper-q{query}.json")
            self.assertEqual((receipt["scale"], receipt["query"], receipt["sql_sha256"]),
                             (scale, query, sql_hash(query)))
            expected_arms = {"native_postgres", "corrected_fdw", "original_duckdb"}
            if query == 22:
                expected_arms.add("integer_division_control")
            self.assertEqual(set(receipt["arms"]), expected_arms)
            for arm in receipt["arms"].values():
                self.assertEqual(self.result(arm, "typed_multiset_sha256"), result_digest(expected))
                if query == 35:
                    self.assertEqual(arm["returned_numeric"], "241680.96")

        missing = read_json(AUDIT / "sf10-lakekeeper-q22.json")
        self.assertEqual(missing["status"], "incomplete_missing_input")
        self.assertEqual(missing["missing"]["table"], "inventory")
        self.assertEqual(missing["arms"], {})


if __name__ == "__main__":
    unittest.main()
