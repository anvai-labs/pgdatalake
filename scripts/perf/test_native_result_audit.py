"""Verify the published TPC-DS result audit against the original execution records."""

from collections import Counter
import csv
from datetime import date
from decimal import Decimal
import hashlib
import json
import math
import re
from pathlib import Path
from statistics import median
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

    def test_stock_cte_archive(self):
        # Also freeze the uncompressed historical observations, including
        # fields outside the published tables. ZIP metadata may vary.
        with zipfile.ZipFile(HOTSPOTS / "stock-cte-demand-sf10.zip") as archive:
            members = sorted(archive.namelist())
            digests = b"".join(hashlib.sha256(archive.read(k)).digest() for k in members)
            self.assertEqual(hashlib.sha256(digests).hexdigest(),
                             "5f10393963f8bac205c039ee6843b832cb27654113142a534a7ef4ef48649337")

    def fixed_cte_settings(self, row):
        varied = {"statement_timeout", "enable_nestloop", "lakehouse.cte_pivot", "lakehouse.cte_stats_hook"}
        return {k: v for k, v in row["settings"].items() if k not in varied}

    def check_cte_observation(self, r):
        self.assertEqual(r["status"], "ok")
        query = (REPO / "scripts/perf/tpcds/queries99" / f"query{r['q']}.sql").read_text()
        if r["limit"] != "orig":
            query, count = re.subn(r"(?i)limit\s+100\s*;?\s*$",
                                   {"full": "", "one": "LIMIT 1"}[r["limit"]], query)
            self.assertEqual(count, 1)
        self.assertEqual(hashlib.sha256(query.encode()).hexdigest(), r["sql_sha256"])
        settings = {k: v[0] for k, v in r["settings"].items()}
        self.assertEqual(settings["lakehouse.stats_source"], "dynamic")
        self.assertEqual(settings["lakehouse.cte_predicate_pushdown"], "off")
        self.assertEqual(settings["lakehouse.cte_pivot"], "on" if "pivot" in r["arm"] else "off")
        self.assertEqual(settings.get("lakehouse.cte_stats_hook"),
                         None if r["label"] in ("baseline", "base", "fix") or r["arm"] == "native"
                         else "on" if "stats" in r["arm"] else "off")
        cap = 30 if r["mode"] == "plan" else 180 if r["arm"] == "native" else 120
        self.assertEqual((r["cap"], settings["statement_timeout"]), (cap, str(cap * 1000)))
        self.assertEqual(settings["lakehouse.plan_rows_scale"], "1")
        self.assertEqual(settings["work_mem"], "262144")
        self.assertEqual(settings["max_parallel_workers_per_gather"], "2")
        self.assertEqual(settings["jit"], "off")
        self.assertEqual(settings["enable_nestloop"], "off" if r["arm"] == "native" else "on")

    def cte_times(self, runs):
        times = sorted(r["wall_s"] for r in runs)
        self.assertEqual(len(times), 3)
        return f"{times[1]:.4f} ({times[0]:.4f}–{times[2]:.4f})"

    def test_stock_cte_full_demand(self):
        # Read the historical experiment as data. Never install its prototype.
        with zipfile.ZipFile(HOTSPOTS / "stock-cte-demand-sf10.zip") as archive:
            meta = json.loads(archive.read("manifest.json"))
            rows = [json.loads(line) for line in archive.read("observations.jsonl").splitlines()]
            self.assertEqual(hashlib.sha256(archive.read("candidate.patch")).hexdigest(),
                             meta["patch_sha256"])
        self.assertEqual(meta["inputs_sha256"],
                         "363d63245ea58e15e2ef87cb4281650d4eecc5ba5ead0f0fbb99d6bb99cfb91e")
        # All five identities from the immutable native receipt linked in the report,
        # including snapshot_schema_id, which the earlier pivot receipt omits.
        pins = json.dumps(meta["pins"], sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(hashlib.sha256(pins).hexdigest(),
                         "0989fae0a74d1ba11adf6fb8c50a7763ec683836866d2ca51b9e3d8f296fe684")
        prior = read_json(HOTSPOTS / "stock-cte-sf10.json")
        for name, identity in prior["pins"].items():
            for key, value in identity.items():
                self.assertEqual(meta["pins"][name][key], value)
        controls = ("default", "stats", "pivot", "pivotstats")
        for r in rows:
            self.check_cte_observation(r)
            self.assertEqual(self.fixed_cte_settings(r), self.fixed_cte_settings(rows[0]))
            if r["mode"] != "plan":
                self.assertEqual(r["limit"], "full")
        matrix = [r for r in rows if r["label"] == "matrix"]
        self.assertEqual(len(matrix), 40)
        for q in (2, 4, 11, 78):
            for limit in (("orig",) if q == 2 else ("orig", "full", "one")):
                plans = [r for r in matrix if r["q"] == q and r["limit"] == limit]
                self.assertEqual([r["arm"] for r in plans], list(controls))
                for r in plans:
                    self.assertEqual(r["mode"], "plan")
                    self.assertEqual(r["stats_applied"] > 0, q != 2 and "stats" in r["arm"])
                    if q == 2:
                        self.assertEqual(r["nodes"], plans[0]["nodes"])
                        self.assertEqual(r["cost"], plans[0]["cost"])

        report = (HOTSPOTS / "stock-cte-demand-sf10.md").read_text()
        for q, actual, estimates in [(4, 637, [138524292970400, 189]),
                                     (11, 4274, [5458501107, 1202]), (78, 4451, [48, 12])]:
            obs = [r for r in rows if r["q"] == q]
            runs = [r for r in obs if r["mode"] == "run"]
            native, = [r for r in runs if r["arm"] == "native"]
            self.assertEqual(native["rows"], actual)
            self.assertRegex(native["sequence"], r"^[0-9a-f]{64}$")
            for r in runs:
                self.assertEqual(self.result(r), self.result(native))
                self.assertEqual(r["types"], native["types"])
                self.assertEqual(r["sequence"], native["sequence"])
            pair = ["pivot", "pivotstats"] if q == 11 else ["pivotstats", "pivot"]
            order = [r["arm"] for r in runs if r["arm"] != "native" and r["label"] in ("exec", "pairs")]
            self.assertEqual(order, pair + pair[::-1] + pair)
            timings, blocks, producers = [], [], set()
            for arm, estimate in zip(("pivot", "pivotstats"), estimates):
                timings.append(self.cte_times(r for r in runs if r["label"] in ("exec", "pairs")
                                              and r["arm"] == arm))
                profile, = [r for r in obs if r["mode"] == "analyze"
                            and r["label"] == "exec" and r["arm"] == arm]
                # The producer uses hash joins. Only consumers have merge joins.
                join = next(n for n in profile["nodes"] if n["Node Type"] == "Merge Join")
                self.assertEqual((join["Plan Rows"], join["Actual Rows"], join["Actual Loops"]),
                                 (estimate, actual, 1))
                root = profile["nodes"][0]
                producer, = [n for n in profile["nodes"] if n.get("Parent Relationship") == "InitPlan"]
                self.assertEqual(producer["Actual Loops"], 1)
                producers.add((producer["Plan Rows"], producer["Actual Rows"]))
                self.assertEqual(profile["temp_writes"], root["Temp Written Blocks"])
                self.assertEqual(profile["temp_reads"], root["Temp Read Blocks"])
                blocks.append(f"{profile['temp_reads']:,} / {profile['temp_writes']:,}")
            (planned, produced), = producers
            self.assertIn(f"| {q} | {planned:,} | {produced:,.0f} | {blocks[0]} | {blocks[1]} |", report)
            self.assertIn(f"| {q} | {actual:,} | {estimates[0]:,} | {estimates[1]:,} | "
                          f"{timings[0]} | {timings[1]} |", report)

    def test_stock_cte_filter_controls(self):
        with zipfile.ZipFile(HOTSPOTS / "stock-cte-demand-sf10.zip") as archive:
            meta = json.loads(archive.read("manifest.json"))
            for name in ("filter", "combined"):
                self.assertEqual(hashlib.sha256(archive.read(name + ".patch")).hexdigest(),
                                 meta[name + "_patch_sha256"])
            controls = [json.loads(line) for line in archive.read("date-plans.jsonl").splitlines()]
            confirm = [json.loads(line) for line in archive.read("confirm.jsonl").splitlines()]
            observations = [json.loads(line) for line in archive.read("observations.jsonl").splitlines()]
        full, = [r for r in observations if r["q"] == 78 and r["arm"] == "native"]
        orig, = [r for r in confirm if r["arm"] == "native"]
        self.assertEqual((orig["limit"], orig["sql_sha256"], orig["rows"]), ("orig", sql_hash(78), 100))
        self.assertEqual(len(confirm), 35)
        for demand in ("orig", "full"):
            self.assertEqual([r["label"] for r in confirm if r["mode"] == "run" and
                              r["arm"] != "native" and r["limit"] == demand],
                             ["base", "fix", "fix", "base", "base", "fix"] + ["both"] * 3)

        query = (REPO / "scripts/perf/tpcds/queries99/query78.sql").read_text()
        diagnostic = re.sub(r"(?i)limit\s+100\s*;?\s*$", "", query)
        without, count = re.subn(r"(?m)^   and d_year in \(1999,1999\+1\)\n", "", diagnostic)
        self.assertEqual(count, 2)
        self.assertEqual([r["pivot"] for r in controls], [False, True] * 2)
        aliases = ("date_dim", "date_dim_1")
        original = [f"({a}.d_year = ANY ('{{1999,2000}}'::bigint[]))" for a in aliases]
        pushed = [f"(({a}.d_year = 1999) OR ({a}.d_year = 2000))" for a in aliases]
        repeated = [f"({left} AND {right})" for left, right in zip(original, pushed)]
        for r, sql, estimate, predicates in zip(controls, (diagnostic, diagnostic, without, without),
                                               (426, 4, 42970, 425), (original, repeated, [None] * 2, pushed)):
            self.assertEqual(r["sql_sha256"], hashlib.sha256(sql.encode()).hexdigest())
            self.assertEqual([n.get("Filter") for n in r["date"]], predicates)
            for node in r["date"]:
                self.assertEqual((node["Node Type"], node["Relation Name"], node["Plan Rows"]),
                                 ("Foreign Scan", "date_dim", estimate))
        report = (HOTSPOTS / "stock-cte-demand-sf10.md").read_text()
        for r in confirm:
            self.check_cte_observation(r)
            self.assertEqual(self.fixed_cte_settings(r), self.fixed_cte_settings(full))
            if r["q"] == 78 and r["mode"] in ("plan", "analyze"):
                self.assertEqual(r["date_filters"], repeated if r["label"] == "base" else original)
            if r["mode"] == "run":
                ref = {"orig": orig, "full": full}[r["limit"]]
                for key in ("types", "rows", "sequence", "digest", "sql_sha256"):
                    self.assertEqual(r[key], ref[key])
        for label, title in [("base", "Release"), ("fix", "Skip duplicate"),
                             ("both", "Skip duplicate and estimate key")]:
            obs = [r for r in confirm if r["label"] == label and r["q"] == 78]
            self.assertEqual(Counter(r["limit"] for r in obs if r["mode"] == "run"),
                             {"orig": 3, "full": 3})
            self.assertCountEqual([r["limit"] for r in obs if r["mode"] == "plan"],
                                  ["orig", "full", "one"])
            profile, = [r for r in obs if r["mode"] == "analyze"]
            self.assertEqual(profile["limit"], "full")
            self.assertEqual(profile["sql_sha256"], full["sql_sha256"])
            scans = [n for n in profile["nodes"] if n.get("Relation Name") == "date_dim"]
            self.assertEqual(len(scans), 2)
            date_estimate = 4 if label == "base" else 426
            for scan in scans:
                self.assertEqual((scan["Node Type"], scan["Plan Rows"], scan["Actual Rows"],
                                  scan["Actual Loops"]), ("Foreign Scan", date_estimate, 243.67, 3))
            producer, = [n for n in profile["nodes"] if n.get("Parent Relationship") == "InitPlan"]
            self.assertEqual(producer["Actual Rows"], 454585)
            self.assertEqual(producer["Plan Rows"], 321 if label == "base" else 33210)
            self.assertEqual(producer["Actual Loops"], 1)
            root = profile["nodes"][0]
            join = next(n for n in profile["nodes"] if n["Node Type"] == "Merge Join")
            self.assertEqual((join["Actual Rows"], join["Actual Loops"]), (full["rows"], 1))
            self.assertEqual((root["Plan Rows"], root["Actual Rows"]), (join["Plan Rows"], full["rows"]))
            self.assertEqual(profile["temp_writes"], root["Temp Written Blocks"])
            self.assertIn(f"| {title} | {date_estimate} | {producer['Plan Rows']:,} | "
                          f"{join['Plan Rows']:,} | {profile['temp_writes']:,} |", report)
            times = [self.cte_times(r for r in obs if r["mode"] == "run" and r["limit"] == demand)
                     for demand in ("orig", "full")]
            row = "Both, separate series" if label == "both" else title
            self.assertIn(f"| {row} | {times[0]} | {times[1]} |", report)
            for r in obs:
                self.assertEqual(r["arm"], "pivotstats" if label == "both" else "pivot")
                if r["mode"] == "plan":
                    self.assertEqual(r["stats_applied"] > 0, label == "both")

    def test_stock_sf10_grouped_cte_comparison(self):
        record = read_json(HOTSPOTS / "stock-cte-sf10.json")
        reference = read_json(HOTSPOTS.parent / "stock-heap-equality-sf10.json")
        # Freeze the exact #661 input file and its five selected "after"
        # records. The source is linked by full commit ID in the receipt.
        self.assertEqual(record["native_input_receipt_sha256"],
                         "5abd7ee52a0276a4c71ccb6f49b225c346a5e2a3bca610c0123ec88869d78b84")
        pinned = json.dumps(record["pins"], sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(hashlib.sha256(pinned).hexdigest(),
                         "6d5f0fff7b9dbf2884a920130afcf0a8e790ad3983cb5092cf35f6a69eb95dd0")
        self.assertEqual(record["post_run_pins"], record["pins"])
        self.assertEqual(set(record["pins"]), {"customer", "date_dim", "catalog_sales",
                                              "store_sales", "web_sales"})
        for name, identity in record["pins"].items():
            self.assertEqual(identity["snapshot_id"], str(reference["sf10_snapshot_ids_before"][name]))
        self.assertEqual(set(record["queries"]), {"4", "11"})
        self.assertEqual(record["baseline_settings"]["lakehouse.cte_pivot"][0], "off")
        for name in ("plan_rows_mode", "plan_rows_scale", "plan_rows_max", "nestloop_guard",
                     "join_count_estimates", "join_count_session", "join_count_capture"):
            self.assertIn("lakehouse." + name, record["unrecorded_settings"])
            self.assertNotIn("lakehouse." + name, record["baseline_settings"])
        self.assertEqual(record["overrides"]["pivot"], {"lakehouse.cte_pivot": "on"})
        self.assertEqual(record["overrides"]["native"], {"enable_nestloop": "off"})
        for number, query in record["queries"].items():
            self.assertEqual(query["sql_sha256"], sql_hash(number))
            default, pivot, native = (query[k] for k in ("default", "pivot", "native"))
            self.assertEqual(default["plan"]["node_counts"]["Nested Loop"], {"4": 5, "11": 3}[number])
            self.assertFalse(default["plan"]["filtered_aggregates"])
            self.assertTrue(pivot["plan"]["filtered_aggregates"])
            self.assertEqual(pivot["plan"]["node_counts"].get("Nested Loop", 0), 0)
            self.assertEqual(len(default["samples"]), 1)
            self.assertEqual(default["samples"][0]["status"], "timeout")
            self.assertEqual(default["samples"][0]["sqlstate"], "57014")
            self.assertEqual(default["samples"][0]["cap_s"], 90)
            self.assertIsNone(self.result(default["samples"][0]))
            expected = native["samples"][0]
            self.assertEqual(expected["status"], "ok")
            self.assertEqual(expected["rows"], 100)
            self.assertEqual(expected["types"], [25] * 4)
            self.assertEqual(pivot["analyze"]["status"], "ok")
            consumers = [node for node in pivot["analyze"]["joins_and_cte_scans"]
                         if node["Node Type"] == "Merge Join"]
            self.assertEqual(len(consumers), {"4": 5, "11": 3}[number])
            self.assertEqual(consumers[0]["Plan Rows"], pivot["plan"]["max_join"])
            self.assertEqual(consumers[0]["Actual Rows"], 101)
            self.assertRegex(expected["sequence_digest"], r"^[0-9a-f]{64}$")
            self.assertEqual(len(pivot["samples"]), 3)
            for sample in pivot["samples"]:
                self.assertEqual(self.result(sample), self.result(expected))
                self.assertEqual(sample["types"], expected["types"])
                self.assertEqual(sample["sequence_digest"], expected["sequence_digest"])
                self.assertEqual(sample["cap_s"], default["samples"][0]["cap_s"])

        controls = record["control_plans"]
        for number in ("2", "78"):
            for arm in ("default", "pivot"):
                plan = controls[number][arm]
                self.assertEqual(plan["status"], "ok")
                self.assertEqual(plan["sql_sha256"], sql_hash(number))
                self.assertEqual(plan["filtered_aggregates"], number == "78" and arm == "pivot")
        for field in ("node_counts", "max_join", "root_cost"):
            self.assertEqual(controls["2"]["default"][field], controls["2"]["pivot"][field])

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

    def test_sf10_duckdb_stability(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with (gap / "cohorts.csv").open() as source:
            cohort = {int(r["q"]): r for r in csv.DictReader(source)
                      if r["duck_status"] == "RESULT_MISMATCH"}
        self.assertEqual(set(cohort), {42, 43, 69})
        queries = query_texts(REPO / "scripts/perf/tpcds/queries99", cohort)
        self.assertEqual(queries.keys(), cohort.keys())

        def checked_rows(record):
            rows = [tuple(Decimal(x["numeric"]) if isinstance(x, dict) else x
                          for x in row) for row in record["rows"]]
            self.assertEqual(result_digest(rows), (len(rows), record["digest"]))
            return rows

        with zipfile.ZipFile(gap / "stability.zip") as archive:
            inputs = json.loads(archive.read("inputs.json"))
            self.assertEqual((inputs["scale_factor"], inputs["threads"]), (10, 4))
            for n, sql in queries.items():
                runs = json.loads(archive.read(f"{n}.json"))
                self.assertEqual(len(runs), 5)
                self.assertEqual([r["sql"] for r in runs[:3]], [sql] * 3)
                rows = [checked_rows(r) for r in runs]
                self.assertEqual({len(r) for r in rows}, {int(cohort[n]["duck_rows"])})
                for i, order in enumerate(("asc", "desc"), 3):
                    if n == 69:
                        extra = f", sc.ss_store_sk {order}, sc.ss_item_sk {order} limit 100"
                        control = sql.replace("limit 100", extra)
                    else:
                        control = sql.replace("stddev_samp(inv_quantity_on_hand)",
                                              "stddev_samp(inv_quantity_on_hand "
                                              f"order by inv_date_sk {order})")
                    self.assertNotEqual(control, sql)
                    self.assertEqual(runs[i]["sql"], control)
                if n == 69:
                    prefix = json.loads(archive.read("prefix.json"))
                    extended = runs[3]["sql"].replace(" limit 100", "").replace(
                        "i_brand", "i_brand, sc.ss_store_sk, sc.ss_item_sk")
                    self.assertEqual(prefix["sql"], extended)
                    self.check_limit_tie(checked_rows(prefix), rows)
                    self.assertEqual(runs[0]["digest"], cohort[n]["duck_digest"])
                else:
                    self.assertNotIn(cohort[n]["duck_digest"], [r["digest"] for r in runs])
                    self.check_cov_columns(n, rows)

    def check_cov_columns(self, n, rows):
        self.assertEqual(len({r[:2] for r in rows[0]}), len(rows[0]))
        for result in rows:
            for a, b in zip(rows[0], result):
                self.assertEqual(a[:4] + a[5:9], b[:4] + b[5:9])
                self.assertEqual(len(b), 10)
        expected = {42: [455, 341, 481, 573], 43: [8, 20, 16, 32]}
        for (i, j), count in zip(((0, 1), (0, 2), (1, 2), (3, 4)), expected[n]):
            pairs = list(zip(rows[i], rows[j]))
            self.assertEqual(sum(a != b for a, b in pairs), count)
            for a, b in pairs:
                for k in (4, 9):
                    x, y = a[k], b[k]
                    self.assertEqual(math.nextafter(math.nextafter(x, y), y), y)

    def check_limit_tie(self, prefix, rows):
        self.assertEqual(len(prefix), 102)
        self.assertLess(prefix[98][:2], prefix[99][:2])
        self.assertEqual(prefix[99][:2], prefix[100][:2])
        self.assertLess(prefix[100][:2], prefix[101][:2])
        self.assertEqual([r[6:] for r in prefix[99:101]], [(52, 13153), (82, 13153)])
        self.assertEqual([r[2] for r in prefix[99:101]], [Decimal("0.98"), Decimal("6.98")])
        before = Counter(r[:6] for r in prefix[:99])
        for result, index in zip(rows, (100, 99, 99, 99, 100)):
            self.assertEqual(Counter(result), before + Counter([prefix[index][:6]]))

    def test_sf10_q82(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with (gap / "cohorts.csv").open() as source:
            historical, = (r for r in csv.DictReader(source) if r["q"] == "82")
        self.assertEqual(historical["pg_status"], "TIMEOUT")

        def decode(obj):
            return Decimal(obj["numeric"]) if set(obj) == {"numeric"} else obj

        with zipfile.ZipFile(gap / "q82-runtime.zip") as archive:
            dynamic, recorded, duck = [
                json.loads(archive.read(f"{name}.json"), object_hook=decode)
                for name in ("dynamic", "recorded", "duck")]
        for run in (dynamic, recorded, duck):
            self.assertEqual(result_digest(run["result"]), (100, run["sha256"]))
            self.assertEqual(run["rows"], 100)
        self.assertEqual(duck["sha256"], historical["duck_digest"])
        statement = query_texts(REPO / "scripts/perf/tpcds/queries99", [82])[82]
        self.assertEqual(duck["sql_sha256"], hashlib.sha256(statement.encode()).hexdigest())
        for key in ("inputs", "pins", "module_sha256", "sha256", "type_oids"):
            self.assertEqual(dynamic[key], recorded[key])
        self.assertEqual(len(dynamic["inputs"]), 7)
        for name, table in dynamic["inputs"].items():
            self.assertEqual(table["snapshot_id"], dynamic["pins"][name]["pin"])
            self.assertEqual(table["rows"], duck["inputs"][name]["rows"])
        for mode, run in (("dynamic", dynamic), ("recorded", recorded)):
            self.assertEqual(run["sql_sha256"], sql_hash(82))
            self.assertEqual(run["settings"]["lakehouse.stats_source"], mode)
            self.assertEqual(run["status"], "captured")
            self.check_q82_plan(run, mode == "dynamic")
            differences = Counter(i for pg, other in zip(run["result"], duck["result"])
                                  for i, (x, y) in enumerate(zip(pg, other)) if x != y)
            self.assertEqual(differences, {1: 94})
            for pg, other in zip(run["result"], duck["result"]):
                self.assertEqual([pg[0], float(pg[1]), *pg[2:]], other)

    def check_q82_plan(self, run, dynamic):
        def walk(node):
            yield node
            for child in node.get("Plans", []):
                yield from walk(child)

        root = run["explain"]["Plan"]
        nodes = list(walk(root))
        kinds = Counter(n["Node Type"] for n in nodes)
        self.assertEqual(kinds["Nested Loop"], 0)
        self.assertEqual(kinds["Foreign Scan"], 9)
        self.assertEqual(kinds["Hash Join"], 6 if dynamic else 8)
        self.assertEqual(kinds["Merge Join"], 2 if dynamic else 0)
        aggregates = [n for n in nodes if n["Node Type"] == "Aggregate"]
        self.assertEqual(len(aggregates), 5 if dynamic else 3)
        mode = "Finalize" if dynamic else "Simple"
        store, = (n for n in aggregates if n["Partial Mode"] == mode
                  and "store_sales.ss_item_sk" in n["Group Key"])
        self.assertEqual(store["Plan Rows"], 41244 if dynamic else 200)
        self.assertEqual(store["Actual Rows"], 4830296)
        for node in aggregates:
            self.assertEqual(node["Actual Loops"], 3 if node["Partial Mode"] == "Partial" else 1)
        scans = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
        self.assertTrue(all(n["Iceberg rescan calls"] == 0 for n in scans))
        catalog, = (n for n in scans if n["Relation Name"] == "catalog_sales")
        if dynamic:
            self.assertEqual(catalog["Iceberg files skipped by join"], 269)
            self.assertEqual(catalog["Iceberg files examined"], 340)
        self.assertEqual((root["Temp Read Blocks"], root["Temp Written Blocks"]),
                         (398261, 453329) if dynamic else (760327, 825796))
        io = run["observed_io"]
        self.assertEqual(io["tables"].keys(), run["pins"].keys())
        for key, total in io["statement"].items():
            self.assertEqual(total, sum(t["all"][key] for t in io["tables"].values()))
        self.assertEqual(io["statement"], {
            "gets": 4255 if dynamic else 5724, "heads": 0,
            "response_bytes": 468572261 if dynamic else 604483166})

    def test_sf10_q82_statistics(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with zipfile.ZipFile(gap / "q82-runtime.zip") as baseline:
            expected = json.loads(baseline.read("dynamic.json"))["sha256"]

        def read(name):
            return json.loads(archive.read(name + ".json"))

        with zipfile.ZipFile(gap / "q82-statistics.zip") as archive:
            keys, domain = read("keys"), read("domain")
            self.assertEqual(keys["store_sales"]["rows"], [[2400000, 102000, 495848]])
            self.assertEqual(domain["date_dim"]["rows"], [[73049, 73049, 365]])
            self.assertEqual(domain["store_sales"]["rows"],
                             [[28800991, 27504814, 1823, 1823, 363, 5443210]])
            self.assertEqual(read("1/setup"), read("2/setup"))
            setup = read("2/setup")
            self.assertEqual(setup["analyze_budget"], "64")
            tables = set(setup["inputs"])
            self.assertEqual(len(tables), 7)
            for table, info in setup["inputs"].items():
                self.assertEqual(info["snapshot_id"], setup["pins"][table]["pin"])
            for attempt in ("1/", "2/"):
                for table in tables:
                    maintenance = read(attempt + "analyze-" + table)
                    self.assertEqual(set(maintenance["io"]["tables"]), {table})
                    summary, = maintenance["summary"]
                    self.assertIn("sampled 30000 rows", summary)
                for arm in ("fresh", "date", "all", "recorded"):
                    run = read(attempt + arm)
                    if attempt == "1/" and arm == "recorded":
                        self.assertEqual(run["status"], "incomplete")
                        self.assertNotIn("result", run)
                        continue
                    self.assertEqual(run["status"], "captured")
                    self.assertEqual(run["sql_sha256"], sql_hash(82))
                    self.assertEqual(run["arm"], arm)
                    source = "recorded" if arm == "recorded" else "dynamic"
                    self.assertEqual(run["settings"]["lakehouse.stats_source"], source)
                    rows = [tuple(Decimal(x["numeric"]) if isinstance(x, dict) else x
                                  for x in row) for row in run["result"]]
                    self.assertEqual(result_digest(rows), (100, expected))
                    self.assertEqual((run["rows"], run["sha256"]), (100, expected))
                    inventory = run["inventory"]
                    analyzed = {t for t, stats in inventory.items() if stats["columns"]}
                    wanted = {"fresh": set(), "date": {"date_dim"}}.get(arm, tables)
                    self.assertEqual(analyzed, wanted)
                    if arm == "recorded":
                        self.assertEqual(inventory, read(attempt + "all")["inventory"])
                    self.check_store_estimates(run, attempt + arm)

    def check_store_estimates(self, run, label):
        def walk(node):
            yield node
            for child in node.get("Plans", []):
                yield from walk(child)

        nodes = list(walk(run["explain"]["Plan"]))
        store, = (n for n in nodes if n["Node Type"] == "Aggregate"
                  and n["Partial Mode"] != "Partial"
                  and "store_sales.ss_item_sk" in n["Group Key"])
        date_join, = (n for n in nodes if "store_sales.ss_sold_date_sk" in n.get("Hash Cond", ""))
        anti, = (n for n in nodes if "store_returns.sr_ticket_number" in n.get("Hash Cond", ""))
        self.assertEqual(store["Actual Rows"], 4830296)
        self.assertEqual(store["Actual Loops"], 1)
        self.assertEqual(run["observed_io"]["statement"], {
            "gets": 4254, "heads": 0,
            "response_bytes": 468869518 if label == "2/recorded" else 468092937})
        expected = {
            "1/fresh": (56950, 17185, 41244),
            "1/date": (56950, 17185, 41244),
            "1/all": (56950, 1655, 3971),
            "2/fresh": (56950, 17185, 41244),
            "2/date": (57263, 17280, 41472),
            "2/all": (57263, 2210, 5303),
            "2/recorded": (57300, 2211, 5306),
        }
        self.assertEqual(tuple(n["Plan Rows"] for n in (date_join, anti, store)),
                         expected[label], label)
        for node, kind, rows in ((date_join, "Inner", 1814403.33),
                                 (anti, "Right Anti", 1633614.67)):
            self.assertEqual(node["Join Type"], kind)
            self.assertEqual((node["Actual Rows"], node["Actual Loops"]), (rows, 3))
        if label.endswith(("/all", "/recorded")):
            stats = run["inventory"]["store_sales"]["columns"]
            self.assertEqual(stats["ss_sold_date_sk"]["distinct"], 1823)
            self.assertEqual(stats["ss_ticket_number"]["distinct"],
                             114740 if label.startswith("1/") else 119804)

    def test_q82_distinct_refresh(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with zipfile.ZipFile(gap / "q82-distinct.zip") as archive:
            run = json.loads(archive.read("receipt.json"))
            controls = json.loads(archive.read("controls.json"))
        for field in ("binary", "pins", "inputs", "settings", "sql_sha256"):
            self.assertEqual(controls[field], run[field])
        self.assertEqual(run["sql_sha256"], sql_hash(82))
        pins = read_json(HOTSPOTS / "managed-projection-screen-sf10.json")["pins"]
        self.assertEqual(len(run["pins"]), 7)
        for table, pair in run["pins"].items():
            self.assertEqual(pair, [pins[table]["uuid"], pins[table]["pin"]])

        self.assertEqual(run["settings"]["lakehouse.group_estimates"], "off")
        self.assertEqual(controls["counts"]["dates"]["rows"], 5443210)
        self.assertEqual(controls["counts"]["anti"]["rows"], 4900844)
        self.assertEqual(run["store_groups"]["rows"], 4830296)
        self.assertEqual(run["counts"]["store_sales"]["rows"], [28800991, 2400000, 102000])
        self.assertEqual(run["counts"]["store_returns"]["rows"], [2875432, 1696264, 102000])
        stages = run["stages"]
        self.assertEqual(stages["sample"]["stats"]["store_sales.ss_ticket_number"][0], 138781)
        previous = stages["sample"]["stats"]
        for name, table, column, estimate in (
            ("sales_ticket", "store_sales", "ss_ticket_number", 2428490),
            ("both_tickets", "store_returns", "sr_ticket_number", 1710252),
            ("sales_item", "store_sales", "ss_item_sk", 102068),
            ("both_items", "store_returns", "sr_item_sk", 102068),
        ):
            refresh = run["refresh"][name]
            self.assertEqual(refresh["table"], table)
            row, = refresh["rows"]
            self.assertEqual(row["column_name"], column)
            self.assertEqual(str(row["snapshot_id"]), run["pins"][table][1])
            self.assertEqual(row["files_read"], run["inputs"][table]["total-data-files"])
            self.assertEqual(row["live_rows"], run["counts"][table]["rows"][0])
            self.assertFalse(row["exact"])
            self.assertEqual(row["distinct_estimate"], estimate)
            key = table + "." + column
            current = stages[name]["stats"]
            self.assertEqual(current, {**previous, key: [estimate, *previous[key][1:]]})
            previous = current

        def walk(node):
            yield node
            for child in node["Plans"]:
                yield from walk(child)

        # Parallel right anti join, then the non-partial store aggregate.
        for name, dynamic, recorded in (
            ("sample", (1257, 3017), (1258, 3019)),
            ("sales_ticket", (43335, 104003), (43527, 104465)),
            ("both_tickets", (17172, 41213), (17650, 42360)),
            ("sales_item", (24300, 58319), (24721, 59330)),
            ("both_items", (16277, 39064), (16765, 40235)),
        ):
            for source, date_rows, expected in (("dynamic", 56636, dynamic),
                                                ("recorded", 56683, recorded)):
                nodes = list(walk(stages[name]["plans"][source]["plan"]))
                date, = (n for n in nodes if "store_sales.ss_sold_date_sk" in n.get("Hash Cond", ""))
                anti, = (n for n in nodes if "store_returns.sr_ticket_number" in n.get("Hash Cond", ""))
                store, = (n for n in nodes if n["Node Type"] == "Aggregate"
                          and n["Partial Mode"] != "Partial"
                          and "store_sales.ss_item_sk" in n["Group Key"])
                self.assertTrue(date["Parallel Aware"] and anti["Parallel Aware"])
                self.assertEqual(date["Plan Rows"], date_rows)
                self.assertEqual(anti["Join Type"], "Right Anti")
                self.assertEqual((anti["Plan Rows"], store["Plan Rows"]), expected)

    def test_join_counts(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with zipfile.ZipFile(gap / "date-coverage.zip") as archive:
            control = json.loads(archive.read("receipt.json"))
        with zipfile.ZipFile(gap / "join-counts.zip") as archive:
            runs = {name: json.loads(archive.read(name + ".json"))
                    for name in ("baseline", "repeat", "candidate", "quiet", "targeted")}
        self.assertEqual(runs["baseline"]["binary"], runs["repeat"]["binary"])
        self.assertEqual(runs["candidate"]["binary"], runs["quiet"]["binary"])
        self.assertNotEqual(runs["baseline"]["binary"]["module"],
                            runs["candidate"]["binary"]["module"])
        for name, run in runs.items():
            self.assertEqual(run["pins"], control["pins"])
            self.assertEqual(run["inputs"], control["inputs"])
            tables = {"catalog_sales"} if name == "repeat" else set(control["facts"])
            self.assertEqual(set(run["channels"]), tables)
            years = (2001, 1998, 1995) if name == "repeat" else (1995, 1998, 2001)
            for table, channel in run["channels"].items():
                self.assertEqual(channel["settings"]["max_parallel_workers_per_gather"], "0")
                if name == "targeted":
                    self.assertEqual(channel["settings"]["autovacuum"], "on")
                if name == "quiet":
                    self.assertEqual(channel["settings"]["autovacuum"], "off")
                fact = control["facts"][table]
                key = fact["key"]
                for side, rel, cols in (("fact", table, [key]),
                                        ("dimension", "date_dim", ["d_date_sk", "d_year"])):
                    self.assertEqual([r["column_name"] for r in channel[side]], cols)
                    for row in channel[side]:
                        self.assertEqual(row["snapshot_id"], int(run["pins"][rel][1]))
                        self.assertEqual(row["files_read"], run["inputs"][rel]["total-data-files"])
                        self.assertEqual(row["live_rows"], run["inputs"][rel]["total-records"])
                plans = channel["plans"]
                self.assertEqual([(r["year"], r["pruning"], r["estimator"]) for r in plans],
                                 [(y, p, e) for y in years for p in ("off", "on")
                                  for e in ("off", "on")])
                for i, record in enumerate(plans):
                    year = record["year"]
                    self.assertEqual(record["sql"], f"SELECT {key} FROM {table} JOIN date_dim "
                                     f"ON {key}=d_date_sk WHERE d_year={year}")
                    # TPC-DS date keys are Julian day numbers.
                    actual = sum(n for k, n in fact["counts"]["rows"]
                                 if k and date.fromordinal(k - 1721425).year == year)
                    plan = record["plan"]
                    self.assertEqual((plan["Node Type"], plan["Actual Rows"], plan["Actual Loops"]),
                                     ("Hash Join", actual, 1))
                    probe = plan["Plans"][0]
                    self.assertEqual(probe["Relation Name"], table)
                    self.assertEqual(probe["Actual Loops"], 1)
                    prune = record["pruning"] == "on"
                    self.assertEqual(bool(probe.get("Iceberg completed join bound")), prune)
                    if not prune:
                        self.assertEqual(probe["Actual Rows"], channel["fact"][0]["live_rows"])
                    if record["estimator"] == "off":
                        continue
                    native = plans[i - 1]["plan"]
                    self.assertEqual(probe["Actual Rows"], native["Plans"][0]["Actual Rows"])
                    self.assertNotEqual(native["Plan Rows"], max(1, actual))
                    fallback = ((name in ("baseline", "repeat") and prune) or
                                (name in ("baseline", "candidate") and
                                 table == "catalog_sales" and year == 2001))
                    self.assertEqual(plan["Plan Rows"],
                                     native["Plan Rows"] if fallback else max(1, actual))

    def test_date_coverage(self):
        gap = HOTSPOTS.parent / "sf10-gap"
        with zipfile.ZipFile(gap / "date-coverage.zip") as archive:
            data = json.loads(archive.read("receipt.json"))
        self.assertEqual(data["sql_sha256"], sql_hash(82))
        self.assertEqual(data["settings"]["max_parallel_workers_per_gather"], "0")
        pins = read_json(HOTSPOTS / "managed-projection-screen-sf10.json")["pins"]
        for table, pair in data["pins"].items():
            self.assertEqual(pair, [pins[table]["uuid"], pins[table]["pin"]])
        self.assertEqual(data["calendar"]["rows"][:2], [73049, 73049])
        self.assertEqual(set(data["facts"]), {"store_sales", "catalog_sales", "web_sales"})
        self.assertEqual(set(data["pins"]), set(data["facts"]) | {"date_dim"})
        self.assertEqual(data["inputs"].keys(), data["pins"].keys())
        self.assertEqual(data["inputs"]["date_dim"]["fields"], {
            "d_date_sk": [1, "long"], "d_year": [7, "long"], "d_moy": [9, "long"]})
        for table, meta in data["inputs"].items():
            self.assertEqual(meta["deletes"], 0)
            self.assertEqual(meta["schema_id"], pins[table]["schema_id"])

        dates = data["dates"]["rows"]
        self.assertEqual(len(dates), len({k for k, _, _ in dates}))
        periods = [(1995, 0), *[(1998, m) for m in range(13)]]
        expected = []
        for table in ("store_sales", "web_sales", "catalog_sales"):
            fact = data["facts"][table]
            key = fact["key"]
            self.assertEqual(data["inputs"][table]["fields"], {key: [1, "long"]})
            counts = dict(fact["counts"]["rows"])
            self.assertEqual(sum(counts.values()), data["inputs"][table]["total-records"])
            stats = fact["statistics"]
            histogram = self.date_frequencies(stats)
            nonnull = {"dynamic": sum(n for k, n in counts.items() if k is not None),
                       "recorded": stats["tuples"] * (1 - stats["null"])}
            if table == "catalog_sales":
                self.assertEqual(stats["nd"], 105)
                self.assertEqual(len(counts.keys() - {None}), 1835)
                self.assertEqual(min(stats["mcv"] + stats["bounds"]), 2451400)
            for year, month in periods:
                period = f"{year}-{month:02}"
                selected = {k for k, y, m in dates if y == year and (not month or m == month)}
                self.assertEqual(selected, set(range(min(selected), max(selected) + 1)))
                actual = sum(counts.get(k, 0) for k in selected)
                joined = sum(n for y, m, n in fact["joined"]["rows"]
                             if y == year and (not month or m == month))
                self.assertEqual(actual, joined)
                estimates = []
                for mode in ("dynamic", "recorded"):
                    record = fact["plans"][mode][period]
                    predicate = f"d_year={year}" + (f" AND d_moy={month}" if month else "")
                    self.assertEqual(record["sql"], f"SELECT {key} FROM {table} JOIN date_dim "
                                     f"ON {key}=d_date_sk WHERE {predicate}")
                    plan = record["plan"]
                    self.assertEqual(plan["Join Type"], "Inner")
                    self.assertFalse(plan["Parallel Aware"])
                    calendar = plan["Plans"][1]["Plans"][0]
                    self.assertEqual(calendar["Relation Name"], "date_dim")
                    estimate = nonnull[mode] * calendar["Plan Rows"] / 73049
                    self.assertEqual(plan["Plan Rows"], round(estimate))
                    estimates.append(plan["Plan Rows"])
                mass = math.fsum(histogram[k] for k in selected)
                predicted = round(mass * fact["statistics"]["tuples"])
                if table == "catalog_sales" and year == 1998:
                    self.assertGreater(actual, 0)
                    self.assertEqual(predicted, 0)
                expected.append([table, period, len(selected), len(selected.intersection(counts)),
                                 actual, *estimates, predicted])
        with (gap / "date-coverage.csv").open() as source:
            reader = csv.reader(source)
            self.assertEqual(next(reader), ["table", "period", "dates", "active", "actual",
                                            "dynamic", "recorded", "histogram"])
            self.assertEqual(list(reader), [list(map(str, row)) for row in expected])

        controls = [r for r in expected if r[1] == "1995-00"]
        self.assertEqual([(r[4], r[7]) for r in controls], [(0, 0)] * 3)
        for yearly, summary in (
            (True, [(39.61, 39.82), (39.57, 39.85), (1.02, math.inf)]),
            (False, [(23.97, 80.05), (23.97, 80.05), (1.09, math.inf)]),
        ):
            cases = [r for r in expected if r[1].startswith("1998")
                     and r[1].endswith("-00") == yearly]
            self.assertTrue(all(r[4] > 0 for r in cases))
            for column, pair in enumerate(summary, 5):
                errors = [max(r[4] / r[column], r[column] / r[4]) if r[column] else math.inf
                          for r in cases]
                self.assertEqual((round(median(errors), 2), round(max(errors), 2)), pair)

    def date_frequencies(self, stats):
        common = dict(zip(stats["mcv"] or [], stats["freq"] or []))
        bounds = stats["bounds"]
        per_bin = (1 - stats["null"] - sum(common.values())) / (len(bounds) - 1)
        weights = Counter(common)
        self.assertLessEqual(bounds[-1] - bounds[0], 73049)
        for low, high in zip(bounds, bounds[1:]):
            keys = set(range(low, high + 1)) - common.keys()
            self.assertTrue(keys)
            for key in keys:
                weights[key] += per_bin / len(keys)
        self.assertAlmostEqual(sum(weights.values()) + stats["null"], 1)
        return weights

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
