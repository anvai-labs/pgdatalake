"""Test the matched layout checks with tiny local Parquet inputs and a fake cursor."""
import json
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import q35_layouts as q


class Layouts(unittest.TestCase):
    def setUp(self):
        import pyarrow as pa
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.wide = pa.table({name: [1, 2, 3, 4] for name in q.WIDE})
        self.cells = {}
        for name in q.NAMES:
            data = self.wide if name.startswith("wide") else self.wide.select(q.NARROW)
            self.write(name, data)

    def write(self, name, data, group_size=2, codec="zstd"):
        import pyarrow.parquet as pq
        paths = []
        step = 2 if name.endswith("many") else 4
        for i in range(0, 4, step):
            path = Path(self.tmp.name) / f"{name}_{i}.parquet"
            pq.write_table(data.slice(i, step), path, compression=codec, row_group_size=group_size)
            paths.append(path)
        self.cells[name] = {"files": paths}

    def test_matching_and_live_inventory(self):
        layouts = q.verify_layouts(self.cells, 4)
        for name, layout in layouts.items():
            self.assertEqual(layout["group_rows"], [2, 2])
            for file in layout["files"]:
                self.assertGreater(file["footer_bytes"], 8)
                self.assertGreater(file["projected_bytes"], 0)
                self.assertLessEqual(file["projected_bytes"] + file["footer_bytes"], file["size_bytes"])
            self.assertEqual(len(layout["files"]), 2 if name.endswith("many") else 1)
        paths = self.cells["wide_many"]["files"]
        rows = [(77, "s3://fixture/" + path.name, 2, path.stat().st_size) for path in paths]
        q.verify_live(rows[::-1], 77, layouts["wide_many"])
        for changed in [rows[:1], rows * 2, [rows[0], rows[0]],
                        [rows[0], (*rows[1][:3], 0)], [(78, *rows[0][1:]), rows[1]]]:
            with self.assertRaisesRegex(ValueError, "live"):
                q.verify_live(changed, 77, layouts["wide_many"])

    def test_wide_nonprojected_column_changes(self):
        other = self.wide.set_column(1, q.WIDE[1], [[1, 2, 4, 3]])
        self.assertNotIn(q.WIDE[1], q.NARROW)
        self.write("wide_few", other)
        with self.assertRaisesRegex(ValueError, "values"):
            q.verify_layouts(self.cells, 4)

    def test_widths_must_share_the_projected_data(self):
        for name in ("narrow_many", "narrow_few"):
            self.write(name, self.wide.select(q.NARROW).take([1, 0, 2, 3]))
        with self.assertRaisesRegex(ValueError, "values"):
            q.verify_layouts(self.cells, 4)

    def test_offline_receipt_excludes_private_oracles_and_detects_drift(self):
        fixture = q.HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf10.json"
        reference = json.loads(fixture.read_text())
        oracle = reference["oracle"]
        root = Path(self.tmp.name)
        inputs = {}
        for index, name in enumerate(q.NAMES):
            oracle["tables"]["catalog_sales"]["snapshot_id"] = str(100 + index)
            oracle["tables"]["catalog_sales"]["server"]["expected_table_uuid"] = str(uuid.uuid4())
            for table in oracle["tables"].values():
                table["server"]["endpoint"] = "https://private.example"
            target = root / f"{name}.json"
            target.write_text(json.dumps(oracle))
            inputs[name] = {"schema": name, "oracle": target.name,
                            "files": [p.name for p in self.cells[name]["files"]]}
        manifest = root / "case.json"
        manifest.write_text(json.dumps(inputs))
        receipt = root / "receipt.json"
        with patch.object(q, "ROWS", 4), patch.object(sys, "argv", ["test", str(manifest), str(receipt)]), \
             patch.object(q, "run", side_effect=AssertionError):
            self.assertEqual(q.main(), 0)
        self.assertEqual(json.loads(receipt.read_text())["status"], "OFFLINE_VERIFIED")
        self.assertNotIn("private", receipt.read_text())
        original = target.read_text()
        first = json.loads((root / "narrow_many.json").read_text())
        oracle["tables"]["catalog_sales"]["server"]["expected_table_uuid"] = (
            first["tables"]["catalog_sales"]["server"]["expected_table_uuid"])
        target.write_text(json.dumps(oracle))
        with self.assertRaisesRegex(ValueError, "distinct"):
            q.load_cells(manifest)
        oracle = json.loads(original)
        oracle["tables"]["catalog_sales"]["server"]["endpoint"] = "https://different.example"
        target.write_text(json.dumps(oracle))
        with self.assertRaisesRegex(ValueError, "storage"):
            q.load_cells(manifest)
        oracle["tables"]["item"]["snapshot_id"] = "101"
        target.write_text(json.dumps(oracle))
        with self.assertRaisesRegex(ValueError, "dimension"):
            q.load_cells(manifest)
        for name in q.NAMES:
            oracle = json.loads((root / f"{name}.json").read_text())
            oracle["tables"]["item"]["snapshot_id"] = "101"
            oracle["tables"]["catalog_sales"]["server"]["endpoint"] = "https://private.example"
            (root / f"{name}.json").write_text(json.dumps(oracle))
        with self.assertRaisesRegex(ValueError, "dimension"):
            q.load_cells(manifest)
        for filename in ("q35-reuse-defaults-sf10.json", "q35-reuse-defaults-dataserver3-sf10.json"):
            ref = json.loads(fixture.with_name(filename).read_text())
            arm = ref["queries"]["query35"]["arms"]["defaults"]
            summary = q.plan_summary(arm["analyzed_plan"], True)
            self.assertEqual(sum(s["table"] == "catalog_sales" for s in summary["scans"]), 2)

    def test_rejects_correlated_sf10_even_when_it_contains_avg(self):
        fixture = q.HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-pullup-sf10.json"
        arms = json.loads(fixture.read_text())["queries"]["query35"]["arms"]
        for key in ("plan", "analyzed_plan"):
            q.plan_summary(arms["on"][key], key == "analyzed_plan")
            with self.assertRaises(ValueError):
                q.plan_summary(arms["off"][key], key == "analyzed_plan")

    def test_sales_types_and_effective_profile(self):
        from unittest.mock import Mock
        cur = Mock()
        cur.fetchall.return_value = [(name, "bigint") for name in q.WIDE]
        with self.assertRaisesRegex(ValueError, "types"):
            q.sales_columns(cur, "catalog_sales", q.WIDE)
        for key in ("lakehouse.parquet_range_gap_bytes", "lakehouse.parquet_whole_group_threshold_bps",
                    "lakehouse.join_key_pruning", "enable_hashjoin", "enable_groupagg", "enable_sort",
                    "enable_eager_aggregate", "geqo_threshold", "lakehouse.telemetry_plan_rows",
                    "lakehouse.telemetry_storage_attempts"):
            with self.assertRaisesRegex(ValueError, "settings"):
                q.check_settings([[k, q.SETTINGS.get(k, "on"), None] for k in q.PROFILE if k != key])

    def test_layout_is_the_only_axis(self):
        self.write("wide_few", self.wide, group_size=4)
        with self.assertRaisesRegex(ValueError, "boundaries"):
            q.verify_layouts(self.cells, 4)
        self.write("wide_few", self.wide, codec="snappy")
        with self.assertRaisesRegex(ValueError, "codec"):
            q.verify_layouts(self.cells, 4)


class Attempts(unittest.TestCase):
    def test_profile_change_between_arms(self):
        from unittest.mock import Mock

        profile = [(k, q.SETTINGS.get(k, "on"), None) for k in sorted(q.PROFILE)]
        pair = q.LayoutPair({"few": {"schema": "few"}})
        cur = Mock()
        cur.fetchone.return_value = (123,)
        cur.fetchall.return_value = [(k, "3500" if k == "lakehouse.parquet_whole_group_threshold_bps"
                                     else v, unit) for k, v, unit in profile]
        with self.assertRaisesRegex(ValueError, "profile"):
            pair.set_arm(cur, "few", {"backend_pid": 123, "settings": profile})

    def test_bound_io(self):
        pair = q.LayoutPair({"many": {"files": list(range(55)), "sales_bytes": 90_000_000}})
        origin = {"range_gets": 440, "range_bytes": 97_000_000, "stream_gets": 5, "stream_bytes": 5924,
                  "whole_gets": 60, "whole_bytes": 200775, "head_gets": 0}

        def check(changes, cache_changes):
            io = dict(origin, **changes)
            cache = {"hits": 1, "misses": io["whole_gets"] + io["range_gets"],
                     "fetched_bytes": io["whole_bytes"] + io["range_bytes"]}
            cache.update(cache_changes)
            return pair.check({}, "many", 0, {"origin": io, "cache": cache})

        self.assertIsNone(check({}, {}))
        for changes in ({"whole_gets": 59, "stream_gets": 6}, {"whole_gets": 59},
                        {"range_gets": 116}, {"range_bytes": 89_999_999},
                        {"range_gets": 117, "range_bytes": 90_000_016},
                        {"stream_bytes": 0}, {"range_bytes": 2**63},
                        {"range_gets": 59}, {"range_bytes": 825}):
            with self.subTest(origin=changes):
                self.assertTrue(check(changes, {}))
        for changes in ({"misses": 0}, {"misses": 499}, {"fetched_bytes": 2**62},
                        {"fetched_bytes": 97_200_774}):
            with self.subTest(cache=changes):
                self.assertTrue(check({}, changes))

    def test_scope_and_alternation(self):
        class Cursor:
            connection = type("Connection", (), {"closed": False})

            def execute(self, statement, args=None):
                if "origin_stats_reset" in statement:
                    order.append(self.arm)

            def fetchone(self):
                return ({"range_gets": 9, "range_bytes": 2**42, "whole_gets": 22,
                         "whole_bytes": 200775, "head_gets": 0, "stream_gets": 5, "stream_bytes": 5924,
                         "extra": "private"},)

        order, record, cur = [], {}, Cursor()
        pair = q.LayoutPair({arm: {"files": [1], "sales_bytes": 1024} for arm in q.ARMS})
        def switch(cursor, mode, record):
            cursor.arm = mode

        def record_plan(cursor, mode, arm, query, analyze=False):
            fixture = q.HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-pullup-sf10.json"
            on = json.loads(fixture.read_text())["queries"]["query35"]["arms"]["on"]
            arm["analyzed" if analyze else "plan"] = q.plan_summary(
                on["analyzed_plan" if analyze else "plan"], analyze)

        with patch.object(pair, "set_arm", switch), patch.object(pair, "record_plan", record_plan), \
             patch.object(q.pinned, "cache_snapshot", side_effect=[(0, 0, 0), (1, 31, 200775 + 2**42)] * 12), \
             patch.object(q.pinned, "attempt", side_effect=lambda *a: {"status": "PASS", "elapsed_seconds": 1}):
            q.pinned.collect_paired_samples(cur, "", {}, 5, True, record, pair)
        self.assertEqual(order, ["few", "many", "many", "few"] * 3)
        self.assertEqual(record["status"], "PASS")
        for arm in record["arms"].values():
            self.assertEqual(len(arm["samples"]), 5)
            self.assertEqual(arm["warmup"]["origin"]["range_bytes"], 2**42)
            self.assertNotIn("extra", arm["warmup"]["origin"])

    def test_unqualified_plan_and_mismatched_digest(self):
        with self.assertRaisesRegex(ValueError, "plan"):
            q.plan_summary([{"Plan": {"Node Type": "Gather"}}], True)
        with self.assertRaisesRegex(ValueError, "digest"):
            q.check_digests({"few": "a", "many": "b"})
