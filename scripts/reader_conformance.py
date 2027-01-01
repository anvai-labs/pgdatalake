#!/usr/bin/env python3
"""Build or unpack a pinned Anvai Lake I/O Reader Conformance Kit candidate."""

import argparse
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import subprocess
from zipfile import ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
LAKE = "src/backend/access/lakehouse"
FIXTURES = "src/test/lakehouse/fixtures"
VECTORS = "specs/lakehouse/modules/fixtures"
WIRE = ("run-request-v1.json", "run-input-v1.json", "run-wire-cases-v1.json", "signed-release-v1.json")
ARCHIVES = {
    "reader": "anvai-lake-io-reader-conformance-v1.zip",
    "workspace": "anvai-lake-io-workspace-source-v1.zip",
    "stock": "pgdatalake-pg19-fdw-source-v1.zip",
}
COMMON = ("COPYRIGHT", "specs/lakehouse/modules/reader-conformance.md")
# Share the crate fixtures with a kit-only consumer without copying files in Git.
PORT_VECTORS = {
    f"{LAKE}/core/{crate}/tests/fixtures/{name}": f"{VECTORS}/{name}"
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
    )
}
INPUTS = {
    "reader": (
        *COMMON, *PORT_VECTORS,
        *(f"{VECTORS}/{name}" for name in (
            *WIRE, "run-input-v1.schema.json", "embedded-reader-v1.json",
            "governed-read-v1.json",
            "catalog-contract-v1.json", "catalog-table-definition-v1.schema.json",
        )),
        *(f"scripts/qualification/{name}" for name in (
            "run_input.py", "test_run_input.py", "governed_read.py", "test_governed_read.py",
        )),
        *(f"{FIXTURES}/{name}" for name in (
            "embedded_reader_fixture.py", "embedded-reader-physical-check.py", "scan_unit_table.py",
            "EmbeddedReaderApacheCheck.java", "local-run-arrow-check.py",
            "embedded-package-check.py", "late_filters_check.py", "glue-emulator-read-check.py",
            "recorded_stream_check.py", "validation_origin.py", "validator_restart.py", "release_selection.py",
        )),
    ),
    "workspace": (*COMMON, f"{LAKE}/core"),
    "stock": (*COMMON, LAKE, "scripts/check_shared_sources.py", "scripts/test_shared_sources.py"),
}


def git(*args, data=None):
    return subprocess.check_output(["git", *args], cwd=ROOT, input=data)


def source_zip(commit, paths, *, rename=None):
    """Read committed blobs without export filters, checkout conversions or local timestamps."""
    entries = []
    destinations = set()
    missing = set(paths)
    tree = git("ls-tree", "-rz", commit, "--", *paths)
    for entry in tree.split(b"\0")[:-1]:
        metadata, raw_name = entry.split(b"\t", 1)
        mode, kind, oid = metadata.split()
        name = raw_name.decode()
        if kind != b"blob" or mode not in (b"100644", b"100755"):
            raise ValueError(f"expected regular source file: {name}")
        missing.discard(name)
        missing.difference_update(str(parent) for parent in Path(name).parents)
        dest = rename.get(name, name) if rename else name
        if dest in destinations:
            raise ValueError(f"duplicate archive path: {dest}")
        destinations.add(dest)
        entries.append((dest, mode, oid))
    if missing:
        raise ValueError(f"missing candidate inputs: {sorted(missing)}")

    # One Git process per batch. Each header precedes exactly size bytes and a newline.
    request = b"".join(oid + b"\n" for _, _, oid in entries)
    blobs = BytesIO(git("cat-file", "--batch", data=request))
    output = BytesIO()
    with ZipFile(output, "w") as bundle:
        for name, mode, oid in entries:
            header = blobs.readline().split()
            if len(header) != 3 or header[:2] != [oid, b"blob"]:
                raise ValueError(f"missing Git blob for {name}")
            body = blobs.read(int(header[2]))
            if blobs.read(1) != b"\n":
                raise ValueError(f"incomplete Git blob for {name}")
            info = ZipInfo(name)  # Fixed ZIP epoch and stored bytes.
            info.create_system = 3
            info.external_attr = int(mode, 8) << 16
            bundle.writestr(info, body)
    return output.getvalue()


def check_vectors(reader, source):
    for name in WIRE:
        if reader.read(f"{VECTORS}/{name}") != source.read(
            f"{LAKE}/core/pgdatalake-core/tests/fixtures/{name}"
        ):
            raise ValueError(f"crate copy differs from specification for {name}")
    for crate_path, kit_path in PORT_VECTORS.items():
        if reader.read(kit_path) != source.read(crate_path):
            raise ValueError(f"portable input differs from crate copy for {kit_path}")


def build(output):
    """Use immutable Git inputs even if the producer has local build outputs."""
    commit = git("rev-parse", "HEAD").decode().strip()
    archives = {
        key: source_zip(commit, paths, rename=PORT_VECTORS if key == "reader" else None)
        for key, paths in INPUTS.items()
    }
    with ZipFile(BytesIO(archives["reader"])) as reader:
        for component in ("workspace", "stock"):
            with ZipFile(BytesIO(archives[component])) as source:
                check_vectors(reader, source)

    manifest = {
        "version": 1,
        "commit": commit,
        "core_tree": git("rev-parse", f"{commit}:{LAKE}/core").decode().strip(),
        "sha256": {ARCHIVES[key]: sha256(data).hexdigest() for key, data in archives.items()},
    }
    data = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    output.mkdir()
    for key, archive in archives.items():
        (output / ARCHIVES[key]).write_bytes(archive)
    (output / "manifest.json").write_bytes(data)
    return sha256(data).hexdigest()


def unpack(source, pin, component, output):
    """Check both pins before creating the consumer's fresh destination."""
    data = (source / "manifest.json").read_bytes()
    if sha256(data).hexdigest() != pin:
        raise ValueError("candidate manifest digest mismatch")
    manifest = json.loads(data)
    if type(manifest.get("version")) is not int or manifest["version"] != 1:
        raise ValueError("unsupported candidate version")
    name = ARCHIVES[component]
    archive = (source / name).read_bytes()
    if sha256(archive).hexdigest() != manifest["sha256"][name]:
        raise ValueError(f"archive digest mismatch for {name}")
    with ZipFile(BytesIO(archive)) as bundle:
        output.mkdir()
        bundle.extractall(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    producer = commands.add_parser("build", help="package committed HEAD and print manifest SHA-256")
    producer.add_argument("output", type=Path, help="new candidate directory")
    consumer = commands.add_parser("unpack", help="extract a verified component without Git")
    consumer.add_argument("source", type=Path, help="candidate directory")
    consumer.add_argument("component", choices=ARCHIVES)
    consumer.add_argument("output", type=Path, help="new destination directory")
    consumer.add_argument("--sha256", required=True, help="trusted candidate manifest SHA-256")
    args = parser.parse_args()
    try:
        if args.command == "build":
            print(build(args.output))
        else:
            unpack(args.source, args.sha256, args.component, args.output)
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
