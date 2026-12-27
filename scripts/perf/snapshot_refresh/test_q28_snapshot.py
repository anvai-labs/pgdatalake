"""Run a local, untimed Iceberg v2 file-refresh control."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.memory import InMemoryCatalog

from q28_snapshot import inventory, refresh


DAYS = frozenset((10, 11))
RETURNS = ((7, 8), (7, 8), (9, 6))
SCHEMA = pa.schema([(name, pa.int64()) for name in ("part", "day", "customer", "item")])


def batch(part, rows):
    return pa.Table.from_arrays([[part] * len(rows), *zip(*rows)], schema=SCHEMA)


class SnapshotRefresh(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        catalog = InMemoryCatalog("replay", warehouse=self.root.as_uri())
        catalog.create_namespace("fixture")
        self.table = catalog.create_table("fixture.sales", SCHEMA,
                                          properties={"format-version": "2"})
        self.table.append(batch(1, [(10, 7, 8), (10, None, 8), (12, 7, 8)]))
        self.table.append(batch(2, [(11, 9, 6), (None, 7, 8), (11, 7, None)]))

    def target(self):
        return inventory(self.table, "reader", DAYS, RETURNS)

    def read(self, path):
        url = urlsplit(path)
        self.assertEqual(url.scheme, "file")
        local = Path(unquote(url.path)).resolve()
        self.assertTrue(local.is_relative_to(self.root))
        data = local.read_bytes()
        tab = pq.read_table(pa.BufferReader(data))
        self.assertEqual(tab.schema.names, SCHEMA.names)
        return len(data), list(zip(*(col.to_pylist() for col in tab.columns)))

    def recount(self, pin):
        rows = self.table.scan(snapshot_id=pin).to_arrow().to_pylist()
        return sum(1 for row in rows for customer, item in RETURNS
                   if row["day"] in DAYS and row["customer"] == customer and row["item"] == item)

    def test_three_changes(self):
        prior = None

        def verify(label, pairs, reads, files):
            nonlocal prior
            target = self.target()
            if prior:
                self.assertNotEqual(prior.pin, target.pin)
            load = Mock(side_effect=self.read)
            result = refresh(prior, target, load)
            self.assertEqual(load.call_count, reads)
            self.assertEqual(result.pin, target.pin)
            self.assertEqual(len(result.entries), files)
            self.assertEqual(result.bounds, (pairs, pairs))
            self.assertEqual(pairs, self.recount(target.pin))
            full = Mock(side_effect=self.read)
            self.assertEqual(result, refresh(None, target, full))
            self.assertEqual(full.call_count, files)
            self.assertEqual(sum(f.size for f, _ in result.entries), sum(f.size for f in target.files))
            if label == "replace":
                removed, = set(dict(prior.entries)) - set(dict(result.entries))
                added, = set(dict(result.entries)) - set(dict(prior.entries))
                self.assertEqual((removed.rows, removed.size), (added.rows, added.size))
                self.assertNotEqual(removed.path, added.path)
            sizes = {f.path: f.size for f in target.files}
            print(label, "refresh/full files", reads, files, "bytes",
                  sum(sizes[c.args[0]] for c in load.call_args_list), sum(sizes.values()),
                  "pairs", pairs)
            prior = result

        verify("initial", 3, 2, 2)
        self.table.append(batch(3, [(10, 7, 8), (11, 7, 8)]))
        verify("append", 7, 1, 3)
        self.table.overwrite(batch(3, [(10, 9, 6), (11, 9, 6)]), overwrite_filter="part = 3")
        verify("replace", 5, 1, 3)
        self.table.delete("part = 2")
        verify("remove", 4, 0, 2)

    def test_refuse_incompatible_or_incomplete_input_before_read(self):
        old = refresh(None, self.target(), self.read)
        self.table.append(batch(3, [(10, 7, 8)]))
        t = self.target()
        refuse = Mock(side_effect=AssertionError("read before validating"))
        for attr, value in (("authorization", "other"), ("table", "other"), ("schema", "other"),
                            ("days", frozenset((10,))), ("returns", ((7, 8),))):
            with self.subTest(attr=attr):
                self.assertIsNone(refresh(old, replace(t, scope=replace(t.scope, **{attr: value})),
                                          refuse))
        altered = tuple(replace(f, size=f.size + 1) if f == old.entries[0][0] else f
                        for f in t.files)
        for invalid in (None, replace(t, deletes=1), replace(t, deletes=None),
                        replace(t, files=altered),
                        replace(t, files=t.files[:-1]), replace(t, rows=t.rows + 1),
                        replace(t, files=(t.files[0],) * 3, rows=3 * t.files[0].rows)):
            self.assertIsNone(refresh(old, invalid, refuse))
        self.assertIsNone(refresh(old, t, lambda path: (0, [])))
        self.assertEqual(old.bounds, (3, 3))

    def test_reordering_cannot_reassign_contributions(self):
        t = self.target()
        state = refresh(None, t, self.read)
        reordered = replace(t, files=t.files[::-1])
        other = refresh(state, reordered, Mock(side_effect=AssertionError()))
        self.assertEqual(dict(other.entries), dict(state.entries))
        self.assertEqual(other, refresh(None, reordered, self.read))

    def test_budget(self):
        self.table.append(batch(3, [(10, 7, 8)] * 7))
        self.assertIsNone(refresh(None, self.target(), Mock(side_effect=AssertionError())))
