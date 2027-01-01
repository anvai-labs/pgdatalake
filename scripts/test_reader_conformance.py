"""Distribution tests for the Anvai Lake I/O Reader Conformance Kit."""

import hashlib
from io import BytesIO
import json
import os
import posixpath
import subprocess
import sys
import tomllib
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

import check_spec_paths
import reader_conformance as kit


CONTRACT_DEPENDENCIES = {"serde", "serde_json", "uuid"}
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


def package_index(packages):
    by_name = {}
    for index, package in enumerate(packages):
        by_name.setdefault(package["name"], []).append(index)
    return by_name


def local_root(packages, by_name, name, version):
    roots = [i for i in by_name.get(name, ())
             if packages[i]["version"] == version and "source" not in packages[i]]
    if len(roots) != 1:
        raise ValueError(f"expected one local package for {name} {version}")
    return roots[0]


def resolve(packages, by_name, dependency):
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
    return matches


def names_below(lock, root, version, *, direct=None):
    """Follow the local package at the declared version, including the root."""
    packages = lock["package"]
    by_name = package_index(packages)
    start = local_root(packages, by_name, root, version)
    seen = {start}
    todo = list(locked_edges(packages[start]))
    if direct is not None:
        expected = sorted(direct)
        names = sorted(edge.split(maxsplit=1)[0] for edge in todo)
        if names != expected:
            raise ValueError(f"{root} direct dependencies: expected {expected}, got {names}")
    while todo:
        for index in resolve(packages, by_name, todo.pop()):
            if index not in seen:
                seen.add(index)
                todo.extend(locked_edges(packages[index]))
    return {packages[index]["name"] for index in seen}


def contract_violations(lock, version, *, direct=None):
    below = names_below(lock, "anvai-io-contracts", version, direct=direct)
    return {name for name in below if name in HOST_PACKAGES or name.startswith("arrow-")}


def check_core_edges(lock, version, required):
    """The local roots we checked must be the ones the packaged core uses."""
    packages = lock["package"]
    by_name = package_index(packages)
    core = local_root(packages, by_name, "pgdatalake-core", version)
    dependencies = packages[core].get("dependencies", ())
    for name, expected in required.items():
        target = local_root(packages, by_name, name, expected)
        edges = [edge for edge in dependencies if edge.split(maxsplit=1)[0] == name]
        if len(edges) != 1 or resolve(packages, by_name, edges[0]) != [target]:
            raise ValueError(f"expected one direct core dependency on local {name} {expected}")


class LockGraph(unittest.TestCase):
    def test_core_requires_the_checked_local_roots(self):
        core = {"name": "pgdatalake-core", "version": "1"}
        required = {"anvai-io-contracts": "2", "anvai-io-plan": "3"}
        registry = "registry+https://example.org/index"
        for name, version in required.items():
            other, = required.keys() - {name}
            local = {"name": name, "version": version}
            lock = {"package": [core, local, dict(local, source=registry),
                                dict(local, version="4", source=registry),
                                {"name": other, "version": required[other]}]}
            direct = f"{name} {version}"
            remote = f"{direct} ({registry})"
            core["dependencies"] = [other, direct]
            check_core_edges(lock, "1", required)
            for edges in ([], [name], [remote], [f"{name} 4"], [direct, remote]):
                with self.subTest(name=name, edges=edges), self.assertRaisesRegex(ValueError, name):
                    core["dependencies"] = [other, *edges]
                    check_core_edges(lock, "1", required)

    def test_direct_dependencies_are_locked_package_names(self):
        # The manifest can call an unrelated package "uuid". Cargo.lock
        # records the actual package, even when its version needs a qualifier.
        root = {"name": "anvai-io-contracts", "version": "1"}
        lock = {"package": [root, {"name": "serde", "version": "1"},
                            {"name": "serde_json", "version": "1"},
                            {"name": "uuid", "version": "1"},
                            {"name": "uuid", "version": "2"},
                            {"name": "substitute", "version": "1"}]}
        for extra in ([], ["substitute"], ["uuid 1", "substitute"], ["uuid 1", "uuid 2"]):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, "direct dependencies"):
                root["dependencies"] = ["serde", "serde_json", *extra]
                contract_violations(lock, "1", direct=CONTRACT_DEPENDENCIES)
        root["dependencies"] = ["uuid 1", "serde_json", "serde"]
        self.assertEqual(contract_violations(lock, "1", direct=CONTRACT_DEPENDENCIES), set())

    def test_planner_has_no_locked_dependencies(self):
        root = {"name": "anvai-io-plan", "version": "1"}
        lock = {"package": [root, {"name": "serde", "version": "1"}]}
        self.assertEqual(names_below(lock, "anvai-io-plan", "1", direct=()), {"anvai-io-plan"})
        root["dependencies"] = ["serde"]
        with self.assertRaisesRegex(ValueError, "direct dependencies"):
            names_below(lock, "anvai-io-plan", "1", direct=())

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


GUIDE = "specs/lakehouse/modules/reader-conformance.md"


def missing_guide_links(text, names):
    """Check relative Markdown links against just one extracted component."""
    members = set(names)
    for name in names:
        members.update(parent.as_posix() for parent in PurePosixPath(name).parents)
    missing = []
    for line, kind, target in check_spec_paths.citations(text):
        if kind == "link":
            path = posixpath.normpath(posixpath.join(posixpath.dirname(GUIDE), target))
            if path not in members:
                missing.append((line, target))
    return missing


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

    def test_guide_links_resolve_inside_each_archive(self):
        for archive in kit.ARCHIVES.values():
            with self.subTest(archive=archive), ZipFile(self.output / archive) as bundle:
                text = bundle.read(GUIDE).decode("utf-8")
                self.assertEqual(missing_guide_links(text, bundle.namelist()), [])

    def test_guide_cannot_borrow_links_from_the_checkout(self):
        # Both referenced modules exist in Git but neither ships with the guide.
        text = """[Here](#local) [Guide](./reader-conformance.md) [Notice](../../../COPYRIGHT)
[Open](06h-lake-io-frame.md#reader-vectors) and [helper][pool].

[pool]: 06m-scan-helpers.md

```text
[Example](not-a-link.md)
```
"""
        self.assertEqual(missing_guide_links(text, [GUIDE, "COPYRIGHT"]), [
            (2, "06h-lake-io-frame.md"), (4, "06m-scan-helpers.md"),
        ])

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

    def check_stream_oracle(self, vector):
        # The driver chooses the fault from the expected status. Pin its meaning
        # independently so that switching the two outcomes cannot switch the test.
        def compare(actual, expected):
            # Python compares False equal to 0. Preserve JSON types.
            self.assertEqual(json.dumps(actual, sort_keys=True, indent=2),
                             json.dumps(expected, sort_keys=True, indent=2))

        fixture = "same-file-two-groups"
        size = 1024
        compare(vector["version"], 1)
        compare(vector["stream_fixture"], {
            "id": fixture, "data_file": "stream.parquet",
            "schema": [{"id": 7, "name": "score", "type": "long", "required": True}],
            "row_groups": [
                {"ordinal": i, "values": {"start_inclusive": i * size,
                                          "stop_exclusive": (i + 1) * size, "step": 1}}
                for i in range(2)
            ],
            "position_deletes": [], "equality_deletes": [], "projection": [7],
            "batch_size": size, "max_in_flight_pulls": 1, "data_read_ahead": False,
        })

        def outcome(status):
            return {
                "delivered_batches": 1, "delivered_row_group_ordinals": [0],
                "delivered_row_count": size, "terminal_status": status,
                "post_terminal_pull_status": status, "complete": False,
                "implicit_replays": 0, "pulls_started_after_terminal": 0,
                "requests_started_after_terminal": 0,
            }

        deliver = {"action": "pull_and_deliver", "row_group_ordinal": 0}
        repeat = {"action": "attempt_pull_after_terminal"}
        compare(vector["stream_cases"], [
            {
                "id": "error-after-first-batch", "fixture": fixture,
                "steps": [deliver, {"action": "pull_and_fail_decode", "row_group_ordinal": 1}, repeat],
                "expected": outcome("error"),
            },
            {
                "id": "cancel-after-first-batch", "fixture": fixture,
                "steps": [deliver, {"action": "pull_and_hold_data_read", "row_group_ordinal": 1},
                          {"action": "cancel"}, repeat],
                "expected": outcome("cancelled") | {"terminal_before_held_read_released": True},
            },
        ])

    def test_embedded_stream_oracle_in_reader_zip(self):
        kit.unpack(self.output, self.pin, "reader", self.dest)
        vector = json.loads((self.dest / kit.VECTORS / "embedded-reader-v1.json").read_bytes())
        self.check_stream_oracle(vector)

        # Keep the IDs and order intact while changing the evidence.
        error, cancel = vector["stream_cases"]
        for defect, first, second in (
            ("swapped outcomes", error | {"expected": cancel["expected"]},
             cancel | {"expected": error["expected"]}),
            ("no pulls", error | {"steps": []}, cancel),
            ("integer completion", error | {"expected": error["expected"] | {"complete": 0}}, cancel),
        ):
            with self.subTest(defect=defect), self.assertRaises(AssertionError):
                self.check_stream_oracle(vector | {"stream_cases": [first, second]})

    def test_governed_observations_replay_from_reader_zip_alone(self):
        kit.unpack(self.output, self.pin, "reader", self.dest)
        suite = self.dest / "scripts/qualification"
        replay = subprocess.run(
            [sys.executable, "-I", "-B", "-m", "unittest", "discover",
             "-s", str(suite), "-p", "test_governed_read.py", "-v"],
            cwd=self.root, capture_output=True, text=True,
            env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"},
        )
        self.assertEqual(replay.returncode, 0, replay.stderr)
        # Some unittest versions report success when no tests are found.
        for case in ("test_file_cli", "test_failures", "test_complete_unordered_evidence"):
            self.assertIn(case, replay.stderr)
        oracle = f"{kit.VECTORS}/governed-read-v1.json"
        self.assertEqual((self.dest / oracle).read_bytes(), kit.git("show", f"HEAD:{oracle}"))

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

    def test_reader_vectors_match_both_source_archives(self):
        # A kit consumer can take the portable inputs without Rust or PostgreSQL.
        kit.unpack(self.output, self.pin, "reader", self.dest)
        inputs = self.dest / kit.VECTORS
        guide = (self.dest / GUIDE).read_text(encoding="utf-8")
        for component in ("workspace", "stock"):
            with ZipFile(self.output / kit.ARCHIVES[component]) as bundle:
                for crate, name in (
                    ("anvai-io-contracts", "scan-unit-v1.json"),
                    ("anvai-io-contracts", "scan_unit_v1.py"),
                    ("anvai-io-contracts", "scan-unit-refusals-v1.json"),
                    ("anvai-io-contracts", "scan-unit-checks-v1.json"),
                    ("anvai-io-contracts", "scan-unit-dispatch-v1.json"),
                    ("anvai-io-contracts", "scan-unit-statement-v1.json"),
                    ("anvai-io-contracts", "scan-unit-versions-v1.json"),
                    ("anvai-io-contracts", "support-record-v1.json"),
                    ("pgdatalake-core", "scan-unit-host-v1.json"),
                    ("pgdatalake-core", "scan-unit-bindings-v1.json"),
                    ("pgdatalake-core", "scan-unit-table-v1.json"),
                    ("pgdatalake-core", "reader-f1-v1.json"),
                    ("pgdatalake-core", "reader-f5-ledger-v1.json"),
                    ("pgdatalake-core", "reader-f5-helper-v1.json"),
                    ("pgdatalake-core", "reader-f6-probe-v1.json"),
                    ("pgdatalake-core", "reader-f6-refund-v1.json"),
                    ("pgdatalake-core", "reader-f5-output-v1.json"),
                    ("pgdatalake-core", "reader-f6-nested-v1.json"),
                    ("pgdatalake-core", "reader-f5-v1.json"),
                    ("pgdatalake-core", "reader-f6-v1.json"),
                    ("pgdatalake-core", "reader-f5-f6-v1.json"),
                    ("pgdatalake-core", "reader-f5-helper-terminal-v1.json"),
                    ("pgdatalake-core", "reader-f6-failed-open-v1.json"),
                    ("pgdatalake-core", "reader-f5-f6-delivery-v1.json"),
                ):
                    with self.subTest(name=name, component=component):
                        self.assertIn(f"`{name}`", guide)
                        source = f"{kit.LAKE}/core/{crate}/tests/fixtures/{name}"
                        copies = [path for path in bundle.namelist()
                                  if path.endswith(f"/tests/fixtures/{name}")]
                        self.assertEqual(copies, [source])
                        self.assertEqual((inputs / name).read_bytes(), bundle.read(source))
        self.assertFalse((self.dest / kit.LAKE).exists())

    def test_reject_duplicate_vector_destinations(self):
        with self.assertRaisesRegex(ValueError, "duplicate archive path"):
            kit.source_zip("HEAD", kit.COMMON, rename={kit.COMMON[0]: kit.COMMON[1]})

    def test_each_archive_reproduces_signed_snapshot_boundaries(self):
        for component in ("reader", "workspace", "stock"):
            with self.subTest(component=component):
                root = self.root / component
                kit.unpack(self.output, self.pin, component, root)
                if component == "reader":
                    fixtures = root / kit.VECTORS
                    self.assertFalse((root / kit.LAKE).exists())
                else:
                    fixtures = root / kit.LAKE / "core/anvai-io-contracts/tests/fixtures"
                recorded = (fixtures / "scan-unit-v1.json").read_bytes()
                generator = fixtures / "scan_unit_v1.py"
                self.assertTrue(generator.is_file(), generator)
                regenerated = subprocess.check_output(
                    [sys.executable, "-I", "-B", generator], cwd=root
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
        self.assertEqual(core["package"]["name"], "pgdatalake-core")
        for name in ("anvai-io-plan", "anvai-io-contracts"):
            dep = core["dependencies"][name]
            self.assertEqual(dep["path"], f"../{name}")
            self.assertEqual(dep.get("package", name), name)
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
        self.assertEqual(set(contracts["dependencies"]), CONTRACT_DEPENDENCIES)
        for section in ("features", "build-dependencies", "dev-dependencies", "target"):
            self.assertNotIn(section, contracts)
        # A feature of a shared dependency can still pull one of these in.
        lock = tomllib.loads((lake / "core/Cargo.lock").read_text())
        locked = {package["name"] for package in lock["package"]}
        self.assertEqual(HOST_PACKAGES - locked, set())
        workspace = tomllib.loads((lake / "core/Cargo.toml").read_text())

        def version(manifest):
            value = manifest["package"]["version"]
            if value == {"workspace": True}:
                return workspace["workspace"]["package"]["version"]
            return value

        self.assertEqual(contracts["package"]["name"], "anvai-io-contracts")
        self.assertEqual(contract_violations(lock, version(contracts), direct=CONTRACT_DEPENDENCIES), set())
        self.assertEqual(plan["package"]["name"], "anvai-io-plan")
        self.assertEqual(names_below(lock, "anvai-io-plan", version(plan), direct=()), {"anvai-io-plan"})
        check_core_edges(lock, version(core), {
            "anvai-io-contracts": version(contracts),
            "anvai-io-plan": version(plan),
        })
        self.assertFalse((lake / "stock").exists())
        self.assertFalse((lake / "tableam.c").exists())

    def test_missing_input_cannot_create_an_incomplete_candidate(self):
        with patch.dict(kit.INPUTS, reader=(*kit.INPUTS["reader"], "absent.py")):
            with self.assertRaisesRegex(ValueError, "absent.py"):
                kit.build(self.dest)
        self.assertFalse(self.dest.exists())

    def test_portable_input_drift_stops_both_source_builds(self):
        # Simulate a divergent crate copy in just one of the two source ZIPs.
        original = kit.source_zip
        name = "scan-unit-v1.json"
        source = f"{kit.LAKE}/core/anvai-io-contracts/tests/fixtures/{name}"

        def diverge(commit, paths, **kwargs):
            data = original(commit, paths, **kwargs)
            if paths != kit.INPUTS[component]:
                return data
            changed = BytesIO()
            with ZipFile(BytesIO(data)) as old, ZipFile(changed, "w") as new:
                for item in old.namelist():
                    new.writestr(item, old.read(item) + (b" " if item == source else b""))
            return changed.getvalue()

        for component in ("workspace", "stock"):
            with self.subTest(component=component), patch.object(kit, "source_zip", diverge):
                target = self.root / component
                with self.assertRaisesRegex(ValueError, name):
                    kit.build(target)
                self.assertFalse(target.exists())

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
