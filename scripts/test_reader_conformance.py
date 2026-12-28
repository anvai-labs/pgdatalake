"""Distribution tests for the Anvai Lake I/O Reader Conformance Kit."""

import hashlib
import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

import reader_conformance as kit


def names_below(lock, root):
    """The packages that `root` can reach in a parsed Cargo.lock, itself included."""
    versions, edges = {}, {}
    for package in lock["package"]:
        versions.setdefault(package["name"], []).append(package["version"])
        edges[package["name"], package["version"]] = package.get("dependencies", ())
    seen, todo = set(), [root]
    while todo:
        name, *version = todo.pop().split()[:2]
        for key in ((name, v) for v in version or versions[name]):
            if key not in seen:
                seen.add(key)
                todo += edges[key]
    return {name for name, _ in seen}


class Distribution(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.output = self.root / "candidate"
        with patch.dict(os.environ, TZ="UTC"):
            self.pin = kit.build(self.output)
        self.manifest = self.output / "manifest.json"
        self.dest = self.root / "consumer"

    def test_repeatable_and_independently_extractable(self):
        with patch.dict(os.environ, TZ="Asia/Kolkata", GIT_CONFIG_COUNT="1",
                        GIT_CONFIG_KEY_0="core.autocrlf", GIT_CONFIG_VALUE_0="true"):
            self.assertEqual(self.pin, kit.build(self.root / "second"))
        self.assertEqual(self.pin, hashlib.sha256(self.manifest.read_bytes()).hexdigest())
        (self.output / kit.ARCHIVES["stock"]).unlink()
        kit.unpack(self.output, self.pin, "reader", self.dest)
        self.assertTrue((self.dest / kit.FIXTURES / "embedded_reader_fixture.py").is_file())
        self.assertTrue((self.dest / kit.FIXTURES / "validator_restart.py").is_file())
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

    def test_workspace_reproduces_signed_snapshot_boundaries(self):
        kit.unpack(self.output, self.pin, "workspace", self.dest)
        fixtures = self.dest / kit.LAKE / "core/anvai-io-contracts/tests/fixtures"
        recorded = (fixtures / "scan-unit-v1.json").read_bytes()
        regenerated = subprocess.check_output(
            [sys.executable, "-I", "scan_unit_v1.py"], cwd=fixtures
        )
        self.assertEqual(regenerated, recorded)
        vectors = json.loads(recorded)
        for name, snapshot in (("snapshot_min", -(2**63)), ("snapshot_max", 2**63 - 1)):
            unit = json.loads(vectors[name]["unit"])
            self.assertEqual(unit["input"]["snapshot_id"], str(snapshot))

    def test_workspace_is_usable_without_the_postgres_extension(self):
        (self.output / kit.ARCHIVES["stock"]).unlink()
        kit.unpack(self.output, self.pin, "workspace", self.dest)
        lake = self.dest / kit.LAKE
        for path in ("Cargo.toml", "Cargo.lock", "pgdatalake-core/src/lib.rs",
                     "pgdatalake-python/pyproject.toml", "anvai-io-plan/Cargo.toml",
                     "anvai-io-plan/src/lib.rs", "anvai-io-writer/Cargo.toml",
                     "anvai-io-contracts/Cargo.toml", "anvai-io-contracts/src/lib.rs",
                     "anvai-io-writer/src/stream.rs"):
            self.assertTrue((lake / "core" / path).is_file(), path)
        core = tomllib.loads((lake / "core/pgdatalake-core/Cargo.toml").read_text())
        self.assertEqual(core["dependencies"]["anvai-io-plan"]["path"], "../anvai-io-plan")
        writer = core["dependencies"]["anvai-io-writer"]
        self.assertEqual(writer["path"], "../anvai-io-writer")
        self.assertIs(writer["optional"], True)
        self.assertIn("dep:anvai-io-writer", core["features"]["host-integration"])
        plan = tomllib.loads((lake / "core/anvai-io-plan/Cargo.toml").read_text())
        self.assertIs(plan["package"]["publish"], False)
        # Keep even optional and target-specific host features out of this crate.
        for section in ("features", "dependencies", "build-dependencies", "dev-dependencies", "target"):
            self.assertNotIn(section, plan)
        contracts = tomllib.loads((lake / "core/anvai-io-contracts/Cargo.toml").read_text())
        self.assertIs(contracts["package"]["publish"], False)
        # A type that needs more than this belongs above the contracts crate.
        self.assertEqual(set(contracts["dependencies"]), {"serde", "serde_json", "uuid"})
        for section in ("features", "build-dependencies", "dev-dependencies", "target"):
            self.assertNotIn(section, contracts)
        # A feature of a shared dependency can still pull one of these in.
        lock = tomllib.loads((lake / "core/Cargo.lock").read_text())
        below = names_below(lock, "anvai-io-contracts")
        locked = {package["name"] for package in lock["package"]}
        for host in ("arrow", "parquet", "object_store", "tokio", "reqwest", "pgdatalake-core"):
            self.assertIn(host, locked)
            self.assertNotIn(host, below)
        self.assertFalse((lake / "stock").exists())
        self.assertFalse((lake / "tableam.c").exists())

    def test_every_locked_version_is_followed(self):
        def package(name, version, *dependencies):
            return {"name": name, "version": version, "dependencies": list(dependencies)}

        # Cargo names the version only where several are locked.
        lock = {"package": [package("top", "1", "a 1", "b"), package("a", "1", "host"),
                            package("a", "2"), package("b", "1", "a 2"), package("host", "1")]}
        self.assertEqual(names_below(lock, "top"), {"top", "a", "b", "host"})
        self.assertEqual(names_below(lock, "b"), {"b", "a"})

    def test_missing_input_cannot_create_an_incomplete_candidate(self):
        with patch.dict(kit.INPUTS, reader=(*kit.INPUTS["reader"], "absent.py")):
            with self.assertRaisesRegex(ValueError, "absent.py"):
                kit.build(self.dest)
        self.assertFalse(self.dest.exists())

    def test_reject_crate_vector_drift(self):
        with ZipFile(self.output / kit.ARCHIVES["reader"]) as reader:
            with self.assertRaisesRegex(ValueError, "run-request-v1.json"):
                kit.check_vectors(reader, Mock(read=Mock(return_value=b"changed fixture")))

    def test_stock_contains_checker_and_exact_wire_examples(self):
        kit.unpack(self.output, self.pin, "stock", self.dest)
        self.assertTrue((self.dest / "scripts/check_shared_sources.py").is_file())
        self.assertTrue((self.dest / kit.LAKE / "core/anvai-io-plan/src/lib.rs").is_file())
        self.assertTrue((self.dest / kit.LAKE / "core/anvai-io-writer/src/lib.rs").is_file())
        self.assertTrue((self.dest / kit.LAKE / "core/anvai-io-contracts/src/lib.rs").is_file())
        for name in ("run-input-v1.json", "run-request-v1.json", "run-wire-cases-v1.json", "signed-release-v1.json"):
            copy = self.dest / kit.LAKE / "core/pgdatalake-core/tests/fixtures" / name
            source = subprocess.check_output(
                ["git", "show", f"HEAD:specs/lakehouse/modules/fixtures/{name}"], cwd=kit.ROOT
            )
            self.assertEqual(copy.read_bytes(), source)


if __name__ == "__main__":
    unittest.main()
