"""Exercise the R1 native reference on a disposable stock PostgreSQL 19."""

from datetime import date
from decimal import Decimal
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from stock_reference import FIXTURES, SOURCE, build, expected_tables


class Reference(unittest.TestCase):
    def test_source(self):
        expected = expected_tables(SOURCE.read_bytes())
        self.assertEqual(len(expected), 24)
        self.assertEqual(sum(n for _, n in expected.values()), 191496668)
        self.assertEqual(expected["ship_mode"], ("1782321225831312243", 30))
        self.assertEqual(expected["inventory"], ("2596033857488900221", 133110000))

    def test_receipt(self):
        from hashlib import sha256
        import json
        from uuid import UUID

        record = json.loads((FIXTURES / "stock-native-inputs-sf10.json").read_bytes())
        raw = SOURCE.read_bytes()
        self.assertEqual(record["source_sha256"], sha256(raw).hexdigest())
        self.assertEqual(record["postgres"] // 10000, 19)
        self.assertEqual(record["before"], record["after"])
        expected = expected_tables(raw)
        self.assertEqual(set(record["columns"]), set(expected))
        self.assertEqual(set(record["before"]), set(expected))
        self.assertEqual(record["rows"], {k: n for k, (_, n) in expected.items()})
        self.assertEqual(sum(map(len, record["columns"].values())), 435)
        self.assertEqual(len({UUID(v["uuid"]) for v in record["before"].values()}), 24)
        for name, entry in record["before"].items():
            self.assertEqual(entry["snapshot_id"], expected[name][0])
            self.assertRegex(entry["metadata_location_sha256"], "^[0-9a-f]{64}$")
            self.assertIsInstance(entry["schema_id"], int)
            self.assertEqual(entry["snapshot_schema_id"], entry["schema_id"])
        self.assertEqual(dict(record["columns"]["ship_mode"])["sm_code"], "character varying(10)")


@unittest.skipUnless(os.getenv("R1_TEST_DSN"), "needs a disposable PG19 database")
class Copy(unittest.TestCase):
    def setUp(self):
        import psycopg
        import pyarrow as pa
        from pyiceberg.catalog import load_catalog

        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cat = load_catalog("local", type="sql", uri=f"sqlite:///{tmp.name}/catalog.db",
                                warehouse=Path(tmp.name).as_uri())
        self.cat.create_namespace("fixture")
        self.rows = [(1, "", Decimal("1.50"), date(2001, 2, 3)),
                     (1, None, None, None), (1, None, None, None),
                     (2, 'a,"b"\n\\.é', Decimal("-0.01"), None)]
        arrays = [pa.array(col, type=t) for col, t in zip(zip(*self.rows), (
            pa.int64(), pa.string(), pa.decimal128(7, 2), pa.date32()))]
        self.data = pa.Table.from_arrays(arrays, names=["id", "label", "price", "day"])
        self.table = self.cat.create_table("fixture.sample", schema=self.data.schema)
        self.table.append(self.data)
        self.pin = str(self.table.current_snapshot().snapshot_id)
        self.db = psycopg.connect(os.environ["R1_TEST_DSN"], autocommit=True)
        self.addCleanup(self.db.close)

    def load(self, pin=None, count=4):
        return build(self.cat, "fixture", self.db, {"sample": (pin or self.pin, count)})

    def absent(self):
        self.assertIsNone(self.db.execute("SELECT to_regnamespace('r1_native')").fetchone()[0])

    def test_declared_width(self):
        import pyarrow as pa

        data = pa.table({"sm_code": ["", None, "abc"]})
        table = self.cat.create_table("fixture.ship_mode", schema=data.schema)
        table.append(data)
        with self.db.transaction(force_rollback=True):
            build(self.cat, "fixture", self.db, {"ship_mode": (str(table.current_snapshot().snapshot_id), 3)})
            result = self.db.execute(
                "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
                "WHERE attrelid='r1_native.ship_mode'::regclass AND attname='sm_code'")
            self.assertEqual(result.fetchone(), ("character varying(10)",))

    def test_missing_before_and_after(self):
        from pyiceberg.exceptions import NoSuchTableError
        for replies in [[NoSuchTableError()], [self.table, NoSuchTableError()]]:
            with patch.object(self.cat, "load_table", side_effect=replies):
                with self.assertRaises(NoSuchTableError):
                    self.load()
            self.absent()

    def test_replaced_field(self):
        from pyiceberg.types import StringType

        with self.table.update_schema() as change:
            change.delete_column("label")
        with self.table.update_schema() as change:
            change.add_column("label", StringType())
        with self.table.update_schema() as change:
            change.move_after("label", "id")
        self.assertEqual(str(self.table.current_snapshot().snapshot_id), self.pin)
        self.assertNotEqual(self.table.current_snapshot().schema_id, self.table.schema().schema_id)
        with self.db.transaction(force_rollback=True):
            with self.assertRaisesRegex(ValueError, "snapshot schema"):
                self.load()
            self.absent()

    def test_unknown_snapshot_schema(self):
        snapshot = self.table.current_snapshot().model_copy(update={"schema_id": None})
        with (self.db.transaction(force_rollback=True),
              patch.object(self.cat, "load_table", return_value=self.table),
              patch.object(self.table, "current_snapshot", return_value=snapshot),
              self.assertRaisesRegex(ValueError, "snapshot schema")):
            self.load()
        self.absent()

    def test_one_source_read(self):
        from contextlib import redirect_stdout
        from hashlib import sha256
        from io import StringIO
        import json

        from stock_reference import main

        raw = SOURCE.read_bytes()
        out = StringIO()
        with (patch("stock_reference.SOURCE") as source,
              patch("sys.argv", ["stock_reference.py", "local", "fixture"]),
              patch("pyiceberg.catalog.load_catalog", return_value=self.cat),
              patch("psycopg.connect", return_value=self.db),
              patch("stock_reference.build", return_value={}) as load,
              redirect_stdout(out)):
            source.read_bytes.side_effect = [raw, raw + b" "]
            main()
            self.assertEqual(json.loads(out.getvalue())["source_sha256"], sha256(raw).hexdigest())
            source.read_bytes.assert_called_once_with()
            self.assertEqual(load.call_args.args[-1], expected_tables(raw))

    def test_values(self):
        with self.db.transaction(force_rollback=True):
            receipt = self.load()
            self.assertEqual(receipt["before"], receipt["after"])
            self.assertEqual(receipt["rows"], {"sample": 4})
            self.assertCountEqual(self.db.execute("SELECT * FROM r1_native.sample").fetchall(), self.rows)
            with self.assertRaises(self.db.DatabaseError):
                self.load()
        self.absent()

    def test_wrong_pin_and_count(self):
        for pin, n in [("0", 4), (self.pin, 3)]:
            with self.assertRaises(ValueError):
                self.load(pin, n)
            self.absent()

    def test_changed_after_copy(self):
        original = self.cat.load_table
        calls = []

        def reload(name):
            calls.append(name)
            if len(calls) == 2:
                self.assertEqual(self.db.execute("SELECT count(*) FROM r1_native.sample").fetchone()[0], 4)
                self.table.append(self.data)
            return original(name)

        with patch.object(self.cat, "load_table", reload), self.assertRaises(ValueError):
            self.load()
        self.absent()


if __name__ == "__main__":
    unittest.main()
