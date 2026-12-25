"""Local controls for the embedded workload decision in module 01b."""

from itertools import permutations
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from urllib.parse import unquote, urlsplit

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import LongType, NestedField

from static_attach_smoke import produce, read_scores


def local_path(uri):
    return Path(unquote(urlsplit(uri).path))


class ResolutionExperiments(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def new_table(self):
        catalog = load_catalog("experiment", type="in-memory", warehouse=self.root.as_uri())
        catalog.create_namespace("sales")
        table = catalog.create_table(
            "sales.orders", Schema(NestedField(1, "score", LongType(), required=False))
        )
        table.append(pa.table({"score": pa.array([10, 20, 20, None], type=pa.int64())}))
        return table

    def test_expiry_at_source_and_access_to_old_metadata(self):
        table = self.new_table()
        parent = table.current_snapshot().snapshot_id
        parent_metadata = table.metadata_location
        table.append(pa.table({"score": [30]}))
        table.maintenance.expire_snapshots().by_id(parent).commit()

        live = StaticTable.from_metadata(table.metadata_location)
        self.assertIsNone(live.snapshot_by_id(parent))
        with self.assertRaisesRegex(ValueError, "Snapshot not found"):
            live.scan(snapshot_id=parent).to_arrow()
        old = StaticTable.from_metadata(parent_metadata)
        self.assertCountEqual(old.scan(snapshot_id=parent).to_arrow()["score"].to_pylist(),
                              [10, 20, 20, None])

    def test_same_field_name_changes_meaning(self):
        table = self.new_table()
        old_pin = table.current_snapshot().snapshot_id
        with table.update_schema() as update:
            update.rename_column("score", "previous_score")
        with table.update_schema() as update:
            update.add_column("score", LongType())
        table.append(pa.table({"previous_score": [40], "score": [99]}))
        live = StaticTable.from_metadata(table.metadata_location)
        field_at_pin = live.scan(snapshot_id=old_pin).projection().find_field("score")
        self.assertEqual(field_at_pin.field_id, live.schema().find_field("previous_score").field_id)
        self.assertNotEqual(field_at_pin.field_id, live.schema().find_field("score").field_id)
        historical = live.scan(snapshot_id=old_pin, selected_fields=("score",)).to_arrow()
        latest = live.scan(selected_fields=("score",)).to_arrow()
        self.assertCountEqual(historical["score"].to_pylist(), [10, 20, 20, None])
        self.assertCountEqual(latest["score"].to_pylist(), [None, None, None, None, 99])

    def test_rewrite_changes_files_with_no_logical_row_changes(self):
        table = self.new_table()
        parent = table.current_snapshot().snapshot_id
        original = table.scan(snapshot_id=parent)
        old_paths = {task.file.file_path for task in original.plan_files()}
        old_rows = original.to_arrow()
        table.overwrite(old_rows)
        current = table.scan()
        new_paths = {task.file.file_path for task in current.plan_files()}
        self.assertTrue(old_paths)
        self.assertTrue(new_paths)
        self.assertTrue(old_paths.isdisjoint(new_paths))
        self.assertNotEqual(parent, table.current_snapshot().snapshot_id)
        self.assertCountEqual(old_rows["score"].to_pylist(), current.to_arrow()["score"].to_pylist())

    def test_copied_tree_depends_on_original_absolute_paths(self):
        original = self.root / "warehouse"
        original.mkdir()
        parent, _ = produce(original)
        copy = self.root / "copy"
        shutil.copytree(original, copy)
        copied_metadata = copy / local_path(parent["metadata_uri"]).relative_to(original)
        descriptor = dict(parent, root=(copy / local_path(parent["root"]).relative_to(original)).as_uri(),
                          metadata_uri=copied_metadata.as_uri())
        self.assertEqual(read_scores(descriptor), [10, 20, 20, None])
        original.rename(self.root / "unmounted")
        with self.assertRaises(FileNotFoundError):
            read_scores(descriptor)

    def test_alias_change_between_two_inputs(self):
        # A revision publishes one immutable (facts, dimensions) pair. W updates
        # one local pointer. F and D represent ordered per-input acquisitions.
        control_mixes = []
        for order in permutations("FWD"):
            if order.index("F") > order.index("D"):
                continue
            with self.subTest(order=order):
                path = self.root / ("".join(order) + ".sqlite")
                writer = sqlite3.connect(path, isolation_level=None)
                reader = sqlite3.connect(path, isolation_level=None)
                self.addCleanup(writer.close)
                self.addCleanup(reader.close)
                writer.executescript("""
                    CREATE TABLE releases(rev INTEGER PRIMARY KEY, facts TEXT, dims TEXT);
                    INSERT INTO releases VALUES (1, 'f1', 'd1'), (2, 'f2', 'd2');
                    CREATE TABLE head(rev INTEGER NOT NULL);
                    INSERT INTO head VALUES (1);
                """)
                for event in order:
                    if event == "W":
                        writer.execute("UPDATE head SET rev=2")
                    elif event == "F":
                        rev, facts = reader.execute(
                            "SELECT rev, facts FROM head JOIN releases USING(rev)"
                        ).fetchone()
                    else:
                        fresh_dims, = reader.execute(
                            "SELECT dims FROM head JOIN releases USING(rev)"
                        ).fetchone()
                        pinned_dims, = reader.execute(
                            "SELECT dims FROM releases WHERE rev=?", (rev,)
                        ).fetchone()
                allowed = {("f1", "d1"), ("f2", "d2")}
                self.assertIn((facts, pinned_dims), allowed)
                if (facts, fresh_dims) not in allowed:
                    control_mixes.append("".join(order))
        self.assertEqual(control_mixes, ["FWD"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
