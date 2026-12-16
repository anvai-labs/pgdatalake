"""Guard the local embedded comparison without installing either query engine."""

import json
from pathlib import Path
import tempfile
import unittest

import embedded_projection as demo


class ProjectionTests(unittest.TestCase):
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


if __name__ == "__main__":
    unittest.main()
