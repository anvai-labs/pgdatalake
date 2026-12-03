"""Small full-path regression for a generated single-scale pair."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from layout_experiment import HERE, bind, source_reference


def file_entry(path):
    return {"file": path.name, "size_bytes": path.stat().st_size,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


class LayoutControlTest(unittest.TestCase):
    def test_duckdb_requires_literal_verified_file_paths(self):
        import duckdb

        with TemporaryDirectory() as scratch, duckdb.connect() as db:
            root = Path(scratch)
            verified = root / "trial[1]" / "data.parquet"
            sibling = root / "trial1" / "data.parquet"
            for path, value in ((verified, 18), (sibling, 6)):
                path.parent.mkdir()
                pq.write_table(pa.table({"ss_quantity": [1], "ss_ext_list_price": [value],
                                         "ss_net_profit": [value]}), path)
            # DuckDB can expand a pathname even when passed in a list of one.
            with self.assertRaisesRegex(ValueError, "literal"):
                bind(db, "store_sales", [verified])
            with self.assertRaisesRegex(ValueError, "literal"):
                source_reference(db, [verified])
            bind(db, "store_sales", [sibling])
            self.assertEqual(db.execute("SELECT ss_net_profit FROM store_sales").fetchall(), [(6,)])

    def test_parent_partition_names_cannot_override_verified_columns(self):
        import duckdb
        from fractions import Fraction

        with TemporaryDirectory() as scratch, duckdb.connect() as db:
            path = Path(scratch) / "ss_quantity=13" / "data.parquet"
            path.parent.mkdir()
            pq.write_table(pa.table({"ss_quantity": [42, 17], "ss_ext_list_price": [4, 9],
                                     "ss_net_profit": [100, 30]}), path)
            bind(db, "store_sales", [path])
            self.assertEqual(db.execute("SELECT ss_quantity FROM store_sales ORDER BY 1").fetchall(),
                             [(17,), (42,)])
            self.assertEqual(source_reference(db, [path]), [Fraction(30), None, Fraction(100), None, None])

    def test_prepare_measure_and_input_refusals_with_optimization(self):
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            fact = root / "input/sf1/store_sales/data_0.parquet"
            reason = root / "input/sf1/reason/data_0.parquet"
            fact.parent.mkdir(parents=True)
            reason.parent.mkdir(parents=True)
            # Bucket one exceeds its guard threshold. The other four use profit.
            quantities = [1] * 3690 + [23, 41, 61, 81]
            prices = [8] * 3690 + [900] * 4
            profits = [999] * 3690 + [19, -5, 0, 42]
            pq.write_table(pa.table({"ss_quantity": quantities, "ss_ext_list_price": prices,
                                     "ss_net_profit": profits,
                                     "unprojected": [None, "x"] * (len(quantities) // 2)}),
                           fact, row_group_size=512)
            pq.write_table(pa.table({"r_reason_sk": [1, 2]}), reason)
            oracle = root / "oracle.json"
            oracle.write_text(json.dumps({"version": 1, "rows": {"1": {
                "row_count": 1, "rational_values": ["8", "19", "-5", "0", "42"]
            }}}))
            query = HERE / "guarded-q9.sql"
            manifest = root / "input.json"
            manifest.write_text(json.dumps({
                "version": 1,
                "guarded_sql_sha256": hashlib.sha256(query.read_bytes()).hexdigest(),
                "oracle_sha256": hashlib.sha256(oracle.read_bytes()).hexdigest(),
                "packing": {"uncompact": 2, "compact": 12},
                "inputs": {"1": {"fact_rows": len(quantities), "reason_rows": 2,
                                 "store_sales": [file_entry(fact)], "reason": [file_entry(reason)]}},
            }))
            base = [sys.executable, "-O", str(HERE / "layout_experiment.py"), "--manifest", str(manifest)]
            args = ["--source", str(root / "input"), "--layouts", str(root / "layout")]
            result = subprocess.run([*base, "prepare", *args], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            layout = json.loads(result.stdout)
            self.assertEqual(layout["summary"]["uncompact"]["files"], 4)
            self.assertEqual(layout["summary"]["compact"]["files"], 1)
            self.assertEqual(layout["summary"]["compact"]["rows"], len(quantities))
            measure = [*base, "measure", *args, "--pairs", "1", "--threads", "1", "--oracle", str(oracle)]
            result = subprocess.run(measure, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            events = [json.loads(line) for line in result.stdout.splitlines()]
            samples = [event for event in events if event["kind"] == "sample"]
            self.assertEqual([event["arm"] for event in samples], ["uncompact", "compact"])
            self.assertEqual(samples[0]["rows"], [[8.0, 19.0, -5.0, 0.0, 42.0]])
            self.assertEqual(samples[0]["float_hex_digest"], samples[1]["float_hex_digest"])
            self.assertFalse(events[0]["wire_counts_available"])

            bad_sql = root / "bad.sql"
            bad_sql.write_bytes(query.read_bytes() + b"\n")
            result = subprocess.run([*measure, "--sql", str(bad_sql)], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("SQL SHA-256 mismatch", result.stderr)
            oracle.write_text("{}")
            result = subprocess.run(measure, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("oracle SHA-256 mismatch", result.stderr)
            contents = bytearray(fact.read_bytes())
            contents[10] ^= 1
            fact.write_bytes(contents)
            result = subprocess.run([*base, "prepare", *args], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("file SHA-256 mismatch", result.stderr)


if __name__ == "__main__":
    unittest.main()
