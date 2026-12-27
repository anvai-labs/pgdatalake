"""Unit checks for the offline, fixture-only PostgreSQL scan comparison."""
import json
import unittest
from zipfile import ZipFile

from scan_projection_shadow import origin_work, reader_work, shadow, width_demand


class ProjectionShadow(unittest.TestCase):
    def test_equal_host_costs_split_by_physical_projection(self):
        # (input rows, relation oid, snapshot) are supplied by the fixture.
        tables = {"columns": (2048, 42, 501)}
        plan = [{"Node Type": "Foreign Scan", "Relation Name": "columns",
                 "Plan Rows": 2048, "Total Cost": 251.2}]
        self.assertEqual(shadow(plan, [(19300, 42, 501)], tables, 8192)["shadow"], 81.2)
        self.assertEqual(shadow(plan, [(99, 42, 501)], tables, 8192)["shadow"], 61.2)

    def test_one_pass_per_planned_scan_never_per_consumer_loop(self):
        tables = {"t": (40, 2, 501)}
        node = {"Node Type": "Foreign Scan", "Relation Name": "t", "Total Cost": 11,
                "Plan Rows": 40, "Actual Loops": 9}
        plan = [node, node, {"Node Type": "CTE Scan", "Actual Loops": 20}]
        report = shadow(plan, [(8193, 2, 501), (0, 2, 501)], tables, 8192)
        self.assertEqual(report["projected"], 8193)
        self.assertEqual(report["shadow"], 32)
        for evidence in ([], [(9, 2, 501)], [(9, 2, 501), (0, 3, 501)],
                         [(9, 2, 500), (0, 2, 501)], [(9, 2, 501)] * 3):
            self.assertIsNone(shadow(plan, evidence, tables, 8192))

    def test_probe_separation_and_attempt_coverage(self):
        path = "/warehouse/sampling/t/part.parquet"
        responses = [("GET", "/v1/config", 120), ("HEAD", path, 0), ("GET", path, 45)]
        calls = [r[:2] for r in responses]
        self.assertEqual(origin_work(calls, responses, "execute")["payload"], 45)
        with self.assertRaises(ValueError):
            origin_work(calls, responses, "plan")
        with self.assertRaises(ValueError):
            origin_work(calls, responses[:2], "execute")

    def test_reader_counts_are_independent_of_tasks_and_consumer_loops(self):
        scan = {"Node Type": "Foreign Scan", "Iceberg scan tasks": 1,
                "Iceberg rescan calls": 2, "Iceberg row groups examined": 3}
        skipped = dict(scan, **{"Iceberg rescan calls": 0, "Iceberg row groups examined": 0})
        nodes = [scan, skipped, {"Node Type": "CTE Scan", "Actual Loops": 20}]
        self.assertEqual(reader_work(nodes, 2), {"rescans": 2, "groups": 3})
        for partial in (nodes[:1], [scan, dict(scan, **{"Parallel Aware": True})],
                        [scan, {"Node Type": "Foreign Scan"}]):
            with self.assertRaises(ValueError):
                reader_work(partial, 2)

    def test_demand_separates_initialization_from_per_pass_data(self):
        wide = dict(catalog=1, catalog_bytes=40, get=8, head=1, bytes=130,
                    data_get=5, data_head=1, payload=100)
        self.assertEqual(width_demand(wide, 0),
                         dict(catalog=1, catalog_bytes=40, get=3, head=0, bytes=30,
                              data_get=0, data_head=0, payload=0))
        self.assertEqual(width_demand(wide, 3, skip_head=True),
                         dict(catalog=1, catalog_bytes=40, get=18, head=0, bytes=330,
                              data_get=15, data_head=0, payload=300))

    def test_separate_pins_and_per_scan_cost_check(self):
        tables = {"sales": (28800991, 12, 4463670873295696396),
                  "store": (102, 13, 2947563152956253264)}
        scans = [{"Node Type": "Foreign Scan", "Relation Name": name,
                  "Plan Rows": rows, "Total Cost": cost}
                 for name, rows, cost in (("sales", 28800991, 3600114.78), ("store", 102, 12.55))]
        evidence = [(8192, 13, tables["store"][2]), (8193, 12, tables["sales"][2])]
        report = shadow(scans, evidence, tables, 8192)
        self.assertEqual(report["blocks"], 3)
        self.assertEqual(report["pages"], 288010)
        swapped = [(size, oid, evidence[1 - i][2]) for i, (size, oid, _) in enumerate(evidence)]
        self.assertIsNone(shadow(scans, swapped, tables, 8192))
        # The historical store cost disagrees with the controlled page term.
        # A compensating error on another scan must not hide that.
        scans[1]["Total Cost"] = 32.55
        scans[0]["Total Cost"] -= 20
        self.assertIsNone(shadow(scans, evidence, tables, 8192))

    def test_sf10_projection_pilot(self):
        from sf10_shapes import FIXTURES, REPLAY, inventory

        pilot = json.loads((FIXTURES / "sf10-projection.json").read_bytes())
        index = {r["ordinal"]: r for r in inventory()}
        with ZipFile(REPLAY) as archive:
            pins = json.loads(archive.read("manifest.json"))["scales"]["sf10"]["pins"]
            controls = {r["query"]: r for r in map(json.loads,
                        archive.read("sf10/executions.jsonl").splitlines())
                        if r["arm"] == "hash_control"}
        tables = {name: (p["physical_rows"], oid, int(p["snapshot_id"]))
                  for oid, (name, p) in enumerate(pins.items(), 1)}
        self.assertEqual([r["ordinal"] for r in pilot["runs"]], [18, 28])
        for run in pilot["runs"]:
            q = run["ordinal"]
            self.assertEqual(run["sql_sha256"], index[q]["sql_sha256"])
            self.assertEqual(run["typed_digest"], controls[q]["typed_digest"])
            self.assertEqual([s["level"] for s in run["samples"]],
                             ["warning", "debug1", "debug1", "warning"])
            nodes = []
            for name, rows, cost in run["scans"]:
                nodes.append({"Node Type": "Foreign Scan", "Relation Name": name,
                              "Plan Rows": rows, "Total Cost": cost})
            evidence = [(size, tables[name][1], int(pin))
                        for name, pin, sizes in run["projection"] for size in sizes]
            self.assertEqual(shadow(nodes, evidence, tables, int(pilot["settings"]["block_size"])),
                             run["score"])
            self.assertEqual(sum(pins[n]["file_count"] for n, *_ in run["scans"]),
                             run["opened"])
            self.assertEqual(run["scan_loops"], len(nodes))
            self.assertEqual(run["execution"]["range_bytes"] + run["execution"]["whole_bytes"],
                             run["body_bytes"])
