"""Distribution tests for the Anvai Lake I/O Reader Conformance Kit."""

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from zipfile import ZipFile

import reader_conformance as kit


class Distribution(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.output = self.root / "candidate"
        self.pin = kit.build(self.output)
        self.manifest = self.output / "manifest.json"
        self.dest = self.root / "consumer"

    def test_repeatable_and_independently_extractable(self):
        self.assertEqual(self.pin, kit.build(self.root / "second"))
        self.assertEqual(self.pin, hashlib.sha256(self.manifest.read_bytes()).hexdigest())
        (self.output / kit.ARCHIVES["stock"]).unlink()
        kit.unpack(self.output, self.pin, "reader", self.dest)
        self.assertTrue((self.dest / kit.FIXTURES / "embedded_reader_fixture.py").is_file())
        self.assertFalse((self.dest / kit.LAKE).exists())
        with self.assertRaises(FileExistsError):
            kit.unpack(self.output, self.pin, "reader", self.dest)

    def test_reject_changed_or_missing_inputs_before_extraction(self):
        path = self.output / kit.ARCHIVES["reader"]
        path.write_bytes(path.read_bytes() + b"changed")
        with self.assertRaisesRegex(ValueError, "archive"):
            kit.unpack(self.output, self.pin, "reader", self.dest)
        path.unlink()
        with self.assertRaises(FileNotFoundError):
            kit.unpack(self.output, self.pin, "reader", self.dest)
        self.assertFalse(self.dest.exists())

    def test_reject_unpinned_and_unsupported_manifest(self):
        manifest = json.loads(self.manifest.read_bytes())
        manifest["version"] = 2
        data = json.dumps(manifest).encode()
        self.manifest.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "digest"):
            kit.unpack(self.output, self.pin, "reader", self.dest)
        with self.assertRaisesRegex(ValueError, "version"):
            kit.unpack(self.output, hashlib.sha256(data).hexdigest(), "reader", self.dest)
        self.assertFalse(self.dest.exists())

    def test_workspace_is_usable_without_the_postgres_extension(self):
        (self.output / kit.ARCHIVES["stock"]).unlink()
        kit.unpack(self.output, self.pin, "workspace", self.dest)
        lake = self.dest / kit.LAKE
        self.assertTrue((lake / "core/Cargo.lock").is_file())
        self.assertFalse((lake / "stock").exists())
        self.assertFalse((lake / "tableam.c").exists())

    def test_reject_crate_vector_drift(self):
        with ZipFile(self.output / kit.ARCHIVES["reader"]) as reader:
            with self.assertRaisesRegex(ValueError, "run-request-v1.json"):
                kit.check_vectors(reader, Mock(read=Mock(return_value=b"changed fixture")))

    def test_stock_contains_checker_and_exact_wire_examples(self):
        kit.unpack(self.output, self.pin, "stock", self.dest)
        self.assertTrue((self.dest / "scripts/check_shared_sources.py").is_file())
        for name in ("run-input-v1.json", "run-request-v1.json", "run-wire-cases-v1.json"):
            copy = self.dest / kit.LAKE / "core/pgdatalake-core/tests/fixtures" / name
            source = kit.ROOT / "specs/lakehouse/modules/fixtures" / name
            self.assertEqual(copy.read_bytes(), source.read_bytes())


if __name__ == "__main__":
    unittest.main()
