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


HOST_PACKAGES = {"arrow", "parquet", "object_store", "tokio", "reqwest", "pgdatalake-core"}


def matches_source(package, qualifier):
    source = package.get("source")
    if not source:
        return False
    # A Git source in a package entry also pins the revision.
    origin = source.partition("#")[0] if source.startswith("git+") else source
    return qualifier in (f"({source})", f"({origin})")


def locked_edges(package):
    yield from package.get("dependencies", ())
    if "replace" in package:
        yield package["replace"]


def names_below(lock, root, version):
    """Follow the local package at the declared version, including the root."""
    packages = lock["package"]
    by_name = {}
    for index, package in enumerate(packages):
        by_name.setdefault(package["name"], []).append(index)
    roots = [i for i in by_name.get(root, ())
             if packages[i]["version"] == version and "source" not in packages[i]]
    if len(roots) != 1:
        raise ValueError(f"expected one local package for {root} {version}")
    seen = set(roots)
    todo = list(locked_edges(packages[roots[0]]))
    while todo:
        dependency = todo.pop()
        name, *qualifiers = dependency.split(maxsplit=2)
        matches = by_name.get(name, ())
        if qualifiers:
            matches = [i for i in matches if packages[i]["version"] == qualifiers[0]]
        if len(qualifiers) == 2:
            matches = [i for i in matches if matches_source(packages[i], qualifiers[1])]
        elif qualifiers and len(matches) > 1:
            # Cargo leaves the path dependency unqualified when only its
            # source distinguishes it from a registry or Git package.
            matches = [i for i in matches if "source" not in packages[i]]
        if not matches:
            raise ValueError(f"unresolved locked dependency: {dependency}")
        for index in matches:
            if index not in seen:
                seen.add(index)
                todo.extend(locked_edges(packages[index]))
    return {packages[index]["name"] for index in seen}


def contract_violations(lock, version):
    below = names_below(lock, "anvai-io-contracts", version)
    return {name for name in below if name in HOST_PACKAGES or name.startswith("arrow-")}


class LockGraph(unittest.TestCase):
    def test_every_locked_version_is_followed(self):
        def package(name, version, *dependencies):
            return {"name": name, "version": version, "dependencies": list(dependencies)}

        # Cargo names the version only where several are locked.
        lock = {"package": [package("top", "1", "a 1", "b"), package("a", "1", "host"),
                            package("a", "2"), package("b", "1", "a 2"), package("host", "1")]}
        self.assertEqual(names_below(lock, "top", "1"), {"top", "a", "b", "host"})
        self.assertEqual(names_below(lock, "b", "1"), {"b", "a"})

    def test_arrow_components_without_the_umbrella_crate(self):
        for component in ("arrow-schema", "arrow-array", "arrow-buffer"):
            with self.subTest(component=component):
                root = {"name": "anvai-io-contracts", "version": "1", "dependencies": ["shared"]}
                shared = {"name": "shared", "version": "1"}
                lock = {"package": [root, shared, {"name": component, "version": "1"}]}
                self.assertEqual(contract_violations(lock, "1"), set())
                shared["dependencies"] = [component]
                self.assertEqual(contract_violations(lock, "1"), {component})

    def test_only_the_local_contracts_root_counts(self):
        name = "anvai-io-contracts"
        local = {"name": name, "version": "1"}
        remote = dict(local, source="registry+https://example.org/index")
        arrow = {"name": "arrow-schema", "version": "1"}
        for pair in ((local, remote), (remote, local)):
            lock = {"package": [*pair, arrow]}
            for package, expected in ((remote, set()), (local, {"arrow-schema"})):
                with self.subTest(order=pair[0].get("source"), source=package.get("source")):
                    package["dependencies"] = ["arrow-schema"]
                    self.assertEqual(contract_violations(lock, "1"), expected)
                    del package["dependencies"]

    def test_contracts_root_must_match_the_manifest(self):
        local = {"name": "anvai-io-contracts", "version": "1"}
        remote = dict(local, source="registry+https://example.org/index")
        for packages in ([remote], [local, local], [dict(local, version="2"), remote]):
            with self.subTest(packages=packages), self.assertRaisesRegex(ValueError, "one local"):
                contract_violations({"package": packages}, "1")

    def test_equal_versions_from_different_sources(self):
        first = "registry+https://first.example/index"
        second = "registry+https://second.example/index"
        root = {"name": "anvai-io-contracts", "version": "1"}
        indirect = {"name": "shared", "version": "1.0.0", "source": first,
                    "dependencies": ["tokio"]}
        clean = {"name": "shared", "version": "1.0.0", "source": second}
        for pair in ((indirect, clean), (clean, indirect)):
            lock = {"package": [root, *pair, {"name": "tokio", "version": "1"}]}
            for source, expected in ((first, {"tokio"}), (second, set())):
                with self.subTest(order=pair[0]["source"], source=source):
                    root["dependencies"] = [f"shared 1.0.0 ({source})"]
                    self.assertEqual(contract_violations(lock, "1"), expected)

    def test_path_package_shares_a_registry_version(self):
        registry = "registry+https://example.org/index"
        root = {"name": "anvai-io-contracts", "version": "1"}
        local = {"name": "shared", "version": "1.0.0"}
        remote = dict(local, source=registry, dependencies=["reqwest"])
        lock = {"package": [root, local, remote, {"name": "reqwest", "version": "1"}]}
        root["dependencies"] = ["shared 1.0.0"]
        self.assertEqual(contract_violations(lock, "1"), set())
        root["dependencies"] = [f"shared 1.0.0 ({registry})"]
        self.assertEqual(contract_violations(lock, "1"), {"reqwest"})

    def test_registry_replacement_reaches_the_local_dependencies(self):
        registry = "registry+https://example.org/index"
        root = {"name": "anvai-io-contracts", "version": "1",
                "dependencies": [f"uuid 1.0.0 ({registry})"]}
        original = {"name": "uuid", "version": "1.0.0", "source": registry}
        local = {"name": "uuid", "version": "1.0.0", "dependencies": ["arrow-schema"]}
        lock = {"package": [root, original, local, {"name": "arrow-schema", "version": "1"}]}
        self.assertEqual(contract_violations(lock, "1"), set())
        original["replace"] = "uuid 1.0.0"
        self.assertEqual(contract_violations(lock, "1"), {"arrow-schema"})
        original["replace"] = "uuid 2.0.0"
        with self.assertRaisesRegex(ValueError, "unresolved locked dependency"):
            contract_violations(lock, "1")

    def test_git_source_and_unresolved_edge(self):
        source = "git+https://example.org/shared?branch=stable"
        root = {"name": "anvai-io-contracts", "version": "1"}
        shared = {"name": "shared", "version": "1.0.0", "source": source + "#" + "a" * 40,
                  "dependencies": ["arrow-schema"]}
        lock = {"package": [root, shared, {"name": "arrow-schema", "version": "1"}]}
        root["dependencies"] = [f"shared 1.0.0 ({source})"]
        self.assertEqual(contract_violations(lock, "1"), {"arrow-schema"})
        root["dependencies"] = ["shared 1.0.0 (registry+https://example.org/index)"]
        with self.assertRaisesRegex(ValueError, "unresolved locked dependency"):
            contract_violations(lock, "1")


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
        locked = {package["name"] for package in lock["package"]}
        self.assertEqual(HOST_PACKAGES - locked, set())
        self.assertEqual(contracts["package"]["name"], "anvai-io-contracts")
        version = contracts["package"]["version"]
        if version == {"workspace": True}:
            workspace = tomllib.loads((lake / "core/Cargo.toml").read_text())
            version = workspace["workspace"]["package"]["version"]
        self.assertEqual(contract_violations(lock, version), set())
        self.assertFalse((lake / "stock").exists())
        self.assertFalse((lake / "tableam.c").exists())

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
