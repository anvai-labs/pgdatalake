"""SF10 descriptor fixtures. The oracle and pin tests need no Arrow installation."""

from collections import Counter
from importlib.util import find_spec
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import parquet_descriptor_workloads as workloads


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "build/q99/sf10/web_sales/data.parquet"


class WorkloadsTest(unittest.TestCase):
    def test_nullable_projection(self):
        duplicate = (2451927, 3, None, 41, 5)
        rows = [duplicate, duplicate, (2451932, 9, 10, 11, 12),
                (None, 1, 2, 3, 4), (2451926, 1, 2, 3, 4), (2451933, 1, 2, 3, 4)]
        _, expected = workloads.query_rows("sales_ship_date", rows)
        self.assertCountEqual(expected, [(3, None, 41, 5)] * 2 + [(9, 10, 11, 12)])

    def test_disjoint_ranges(self):
        values = [None, 49999, 50000, 50511, 50512, 149999, 150000, 150000, 150511, 150512]
        _, expected = workloads.query_rows("returns_disjunction", [(n,) for n in values])
        self.assertCountEqual(expected, [(50000,), (50511,), (150000,), (150000,), (150511,)])

    def test_unpinned_sources_rejected_before_decode(self):
        with TemporaryDirectory() as tmp:
            source = Path(tmp, "web_sales/data.parquet")
            for table in ("web_sales", "web_returns"):
                path = Path(tmp, table, "data.parquet")
                path.parent.mkdir()
                path.write_bytes(b"unqualified")
            for layout in workloads.WORKLOADS:
                with self.subTest(layout=layout), self.assertRaisesRegex(ValueError, "pinned SF10"):
                    workloads.prepare(source, Path(tmp), layout, None, None)

    @unittest.skipUnless(SOURCE.exists() and (SOURCE.parents[1] / "web_returns/data.parquet").exists()
                         and find_spec("avro") and find_spec("pyarrow"),
                         "requires the pinned SF10 extracts, Avro and PyArrow")
    def test_pinned_tables(self):
        fixtures = str(ROOT / "src/test/lakehouse/fixtures")
        with patch.object(sys, "path", [fixtures, *sys.path]):
            import embedded_reader_fixture as embedded
        import pyarrow.parquet as pq

        root = "s3://warehouse/ns/events"
        for layout in workloads.WORKLOADS:
            with self.subTest(layout=layout), TemporaryDirectory() as tmp:
                metadata, objects, _, expected, pin, ddl, digest = workloads.prepare(
                    SOURCE, Path(tmp), layout, embedded, root)
                self.assertEqual(digest, workloads.PINS[layout])
                pointer = json.loads(metadata)["metadata-location"].removeprefix("s3:/")
                self.assertEqual(json.loads(objects[pointer])["current-snapshot-id"], int(pin))
                files = sorted(Path(tmp, "data").glob("*.parquet"))
                self.assertEqual(len(files), 8)
                actual = Counter()
                for path in files:
                    parquet = pq.ParquetFile(path)
                    self.assertEqual(parquet.metadata.num_row_groups, 4)
                    self.assertEqual(ddl, ", ".join(f"{name} bigint" for name in parquet.schema.names))
                    group = parquet.metadata.row_group(0)
                    self.assertTrue(group.column(0).has_column_index and group.column(0).has_offset_index)
                    rows = list(zip(*(col.to_pylist() for col in parquet.read().columns)))
                    self.assertEqual(len(rows), 32768)
                    keys = [row[0] for row in rows if row[0] is not None]
                    self.assertEqual(keys, sorted(keys))
                    _, matches = workloads.query_rows(layout, rows)
                    self.assertTrue(matches)
                    actual.update(matches)
                self.assertEqual(actual, Counter(expected))
                if layout == "sales_ship_date":
                    self.assertEqual((len(expected), len(actual)), (1354, 1352))
                    self.assertIn((7993, None, None, None), expected)
                else:
                    self.assertEqual((len(expected), len(actual)), (1230, 721))


if __name__ == "__main__":
    unittest.main()
