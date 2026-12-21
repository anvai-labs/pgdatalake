"""Guard the local embedded comparison without installing either query engine."""

import json
from pathlib import Path
import tempfile
import unittest

import embedded_projection as demo


class ProjectionTests(unittest.TestCase):
    def test_reader_keeps_recorded_window_policy_for_both_decode_targets(self):
        from unittest.mock import Mock, patch

        pin = dict(root=".", published_root="file:///table", metadata_uri="file:///table/v1",
                   metadata_sha256="a" * 64, table_uuid="t", snapshot_id="1", schema_id=2)
        for target in (None, 65536):
            reader = Mock()
            with self.subTest(target=target), patch.dict("sys.modules", pgdatalake_embedded=reader):
                demo.embedded(pin, 7, sink=lambda stream: stream(None), decode_batch_rows=target)
                reader.scan_local.assert_called_once()
                options = reader.scan_local.call_args.kwargs
                reader.ReadPreferences.assert_called_once_with(window_growth="off", decode_batch_rows=target)
                self.assertIs(options["read_preferences"], reader.ReadPreferences.return_value)
                self.assertNotIn("decode_batch_rows", options)
                self.assertNotIn("read_window_growth", options)

    def test_pin_requires_exact_bytes_and_current_identity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            meta = root / "metadata" / "v1.metadata.json"
            meta.parent.mkdir()
            doc = {"format-version": 2, "location": root.as_uri(), "table-uuid": "t",
                   "current-snapshot-id": 8000000000000000001, "current-schema-id": 2}
            meta.write_text(json.dumps(doc))
            pin = dict(root=str(root), published_root=root.as_uri(), metadata_uri=meta.as_uri(),
                       metadata_sha256=demo.file_digest(meta), table_uuid="t",
                       snapshot_id="8000000000000000001", schema_id=2)
            self.assertEqual(demo.check_pin(pin), meta)
            for change in [dict(metadata_sha256="0" * 64), dict(table_uuid="other"),
                           dict(snapshot_id="8000000000000000000"), dict(schema_id=1),
                           dict(published_root=root.parent.as_uri()),
                           dict(metadata_uri="s3://other/metadata.json")]:
                with self.subTest(change=change), self.assertRaises(ValueError):
                    demo.check_pin({**pin, **change})
            meta.write_text(json.dumps(doc) + " ")
            with self.assertRaises(ValueError):
                demo.check_pin(pin)

    def test_arrow_sink_requires_one_int64_and_is_batch_independent(self):
        import pyarrow as pa

        def feed(*arrays):
            def stream(receive):
                for array in arrays:
                    receive(pa.record_batch([array], names=[demo.COLUMN]))
            return demo.collect(stream)

        values = pa.array([1, None, 1, 0], type=pa.int64())
        self.assertEqual(feed(values.slice(0, 1), values.slice(1)), {1: 2, None: 1, 0: 1})
        with self.assertRaises(ValueError):
            feed(values.cast(pa.int32()))
        with self.assertRaises(ValueError):
            demo.collect(lambda receive: receive(pa.record_batch([values, values], names=["a", "b"])))

    def test_multiset_preserves_nulls_and_duplicates(self):
        expected = {None: 1, 1: 2, -1: 1}
        self.assertEqual(demo.summary(expected), demo.summary({1: 2, -1: 1, None: 1}))
        for changed in [{None: 2, 1: 1, -1: 1}, {0: 1, 1: 2, -1: 1}, {1: 2, -1: 1}]:
            with self.assertRaises(ValueError):
                demo.compare(expected, changed)
        with self.assertRaises(ValueError):
            demo.compare({}, {})


class PairTests(unittest.TestCase):
    def test_decode_target_is_independent_of_the_consumer_window(self):
        import embedded_pairs as pairs
        from unittest.mock import patch

        def child(args, **options):
            self.assertEqual(args[-1], "reader")
            self.assertEqual(json.loads(options["input"]), [{}, 7, 1000000, 65536])
            return pairs.subprocess.CompletedProcess(args, 0, stdout=json.dumps(
                {"affinity": sorted(pairs.os.sched_getaffinity(0))}))

        with patch.object(pairs.subprocess, "run", side_effect=child):
            pairs.launch("reader", {}, 7, window_rows=1000000, decode_batch_rows=65536)

    def test_fixed_consumer_owns_slices_and_flushes_the_tail(self):
        import pyarrow as pa
        import embedded_pairs as pairs

        values = pa.array([1, 2, None, 1, 3, None, 2], type=pa.int64())
        emitted = []

        def capture(batch):
            self.assertNotEqual(batch.column(0).buffers()[1].address, values.buffers()[1].address)
            emitted.append(batch.column(0).to_pylist())

        window = pairs.BatchWindow(3, capture)
        for chunk in (values.slice(0, 1), values.slice(1, 0), values.slice(1)):
            window.push(pa.record_batch([chunk], names=["key"]))
        self.assertEqual(emitted, [[1, 2, None], [1, 3, None]])
        window.finish()
        window.finish()
        self.assertEqual(emitted[-1], [2])
        self.assertEqual(len(emitted), 3)
        with self.assertRaises(ValueError):
            window.push(pa.record_batch([values.cast(pa.int32())], names=["key"]))
        with self.assertRaises(ValueError):
            pairs.BatchWindow(0, capture)

    def test_balanced_order_and_complete_cells_only(self):
        import embedded_pairs as pairs

        orders = list(pairs.schedule())
        self.assertEqual(orders, [("reader", "duck")] +
                         [("reader", "duck"), ("duck", "reader")] * 3)
        expected = demo.summary({None: 1, 7: 1})
        jobs = [dict(pair=i, arm=arm, result=expected, scan_ns=(500 if not i else i),
                     job_ns=700, first_ns=1, batches=1, sink_ns=0)
                for i, order in enumerate(orders) for arm in order]
        self.assertEqual(pairs.medians(expected, jobs)["reader"]["scan_ns"], 3.5)
        for change in [dict(result=demo.summary({7: 2})), dict(error="timeout"),
                       dict(arm="duck"), dict(first_ns=None), dict(batches=0)]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                pairs.medians(expected, [dict(jobs[0], **change)] + jobs[1:])
        for broken in [jobs[:-1], jobs[::-1], jobs + jobs[:1]]:
            with self.assertRaises(ValueError):
                pairs.medians(expected, broken)
        with self.assertRaises(ValueError):
            pairs.medians(demo.summary({}), [dict(j, result=demo.summary({})) for j in jobs])

    def test_failure_kept_and_no_medians_or_extra_launch(self):
        import embedded_pairs as pairs

        def run(arm, pin, field):
            if arm == "reader":
                raise TimeoutError()
            return dict(result=demo.summary({1: 2}), field_id=1)

        cell = {}
        with self.assertRaises(TimeoutError):
            pairs.measure({}, cell, run)
        self.assertEqual(cell["jobs"][-1]["error"], "TimeoutError")
        self.assertNotIn("medians", cell)
        report = pairs.cost(3_000_000_000)
        self.assertEqual(report["billed_seconds"], 60)
        self.assertEqual(report["missing_request_counts"], ["get", "head", "list"])

    def check_receipt(self, record, reference):
        import embedded_pairs as pairs

        self.assertEqual(record["column"], demo.COLUMN)
        bill = record["cost"]
        self.assertEqual(bill, pairs.cost(bill["measured_ns"], bill["profile"]))
        measured = 0
        for cell, old in zip(record["cells"], reference["runs"], strict=True):
            result = cell["oracle"]["result"]
            self.assertEqual(cell["metadata_sha256"], old["after"]["metadata_sha256"])
            self.assertEqual(cell["snapshot_id"], old["after"]["snapshot"])
            self.assertEqual(result, {k: old["after"][k] for k in
                                      ("digest", "rows", "nulls", "distinct")})
            self.assertEqual(cell["medians"], pairs.medians(result, cell["jobs"]))
            measured += sum(job["job_ns"] for job in cell["jobs"])
        self.assertLess(measured, bill["measured_ns"])

    def test_replay_configured_decoder(self):
        import embedded_pairs as pairs

        fixtures = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        records = json.loads((fixtures / "python-decode.json").read_bytes())
        reference = json.loads((fixtures / "embedded-projection.json").read_bytes())
        rows = (fixtures / "python-decode.md").read_text().splitlines()
        self.assertEqual(set(records), {"default", "larger"})
        self.assertEqual(list(pairs.table_rows(records, ("default", "larger"))),
                         [r for r in rows if r.startswith(("| 1 |", "| 10 |"))])
        for name, target in (("default", None), ("larger", 65536)):
            record = records[name]
            self.assertEqual(record["decode_batch_rows"], target)
            bill = record["cost"]
            self.assertIn(f"| {name} | {bill['measured_ns'] / 1e9:.3f} | {bill['billed_seconds']} | "
                          f"{bill['spot']['subtotal_usd']:.6f} | {bill['on_demand']['subtotal_usd']:.6f} |", rows)
            self.assertEqual(record["window_rows"], 1000000)
            for key in ("installed", "column", "cpu", "python"):
                self.assertEqual(record[key], records["default"][key])
            self.check_receipt(record, reference)

        def callbacks(cell):
            return [j["batches"] for j in cell["jobs"] if j["arm"] == "reader"]

        for small, large in zip(records["default"]["cells"], records["larger"]["cells"], strict=True):
            self.assertLess(max(callbacks(large)), min(callbacks(small)))

    def test_replay_batch_experiments(self):
        import embedded_pairs as pairs

        fixtures = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        records = json.loads((fixtures / "embedded-pairs.json").read_bytes())
        reference = json.loads((fixtures / "embedded-projection.json").read_bytes())
        windows = {"pairs": 0, "native": 0, "window": 65536, "both": 65536,
                   "million": 1000000, "large": 1000000}
        self.assertEqual(set(records), set(windows))
        rows = (fixtures / "embedded-pairs.md").read_text().splitlines()
        self.assertEqual(list(pairs.table_rows(records)),
                         [r for r in rows if r.startswith(("| 1 |", "| 10 |"))])
        control = records["pairs"]
        for name, record in records.items():
            self.assertTrue(record["complete"])
            self.assertEqual(record["cpu"], control["cpu"])
            self.assertEqual(record["window_rows"], windows[name])
            for key in ("extensions", "duckdb_sha256", "duckdb"):
                self.assertEqual(record["installed"][key], control["installed"][key])
            binary = record["installed"]["reader_sha256"]
            probe = name in ("native", "both", "large")
            self.assertEqual(binary, records["native" if probe else "pairs"]["installed"]["reader_sha256"])
            self.assertEqual(binary != control["installed"]["reader_sha256"], probe)
            self.check_receipt(record, reference)


if __name__ == "__main__":
    unittest.main()
