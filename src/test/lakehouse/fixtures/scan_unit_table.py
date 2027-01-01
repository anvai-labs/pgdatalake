#!/usr/bin/env python3
"""The F2 table and its two units, written and read without the Rust crates.

`scan-unit-table-v1.json` carries the catalog answer, every object of one
Iceberg v2 table and two sealed units over it. The default action decodes
those bytes again and checks the units and the rows of `handoff` in
`scan-unit-host-v1.json`. `write` makes a new table. Avro sync markers
and Parquet writers differ between runs, so a new table has new digests.
"""

import argparse
import hashlib
from io import BytesIO
import json
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import uuid

from avro.datafile import DataFileReader
from avro.io import DatumReader
import pyarrow as pa
import pyarrow.parquet as pq

from embedded_reader_fixture import (
    MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, VECTOR_PATH, write_avro, write_parquet,
)

NAME = "scan-unit-table-v1.json"
HOST = "scan-unit-host-v1.json"
CRATE = Path(__file__).resolve().parents[3] / "backend/access/lakehouse/core/pgdatalake-core/tests/fixtures"
ROOT = "s3://warehouse/ns/events"
TABLE = "2a830328-da37-4b0b-a867-78912e62c620"
SNAPSHOT, SCHEMA = 9007199254740993, 0
FIELDS = [
    {"id": 7, "name": "score", "type": "long", "required": False},
    {"id": 11, "name": "label", "type": "string", "required": False},
    {"id": 17, "name": "prefix", "type": "long", "required": False},
]


def vector(name):
    """The kit keeps the crate inputs beside the specification's."""
    kit = VECTOR_PATH.parent / name
    return json.loads((kit if kit.exists() else CRATE / name).read_bytes())


def number(value):
    return struct.pack(">q", -1 if value is None else value)


def inventory_sha256(data, deletes):
    """06h, "ScanUnit v1": ordered data tasks, then deletes."""

    def file(entry):
        raw = entry["path"].encode()
        return number(len(raw)) + raw + number(entry["size"]) + number(entry["sequence"])

    message = b"anvai-lake-io/scan-inventory/v1\0" + uuid.UUID(TABLE).bytes
    message += number(SNAPSHOT) + number(SCHEMA)
    message += number(len(data)) + b"".join(map(file, data))
    # Neither content offset nor length: these are whole Parquet files.
    message += number(len(deletes)) + b"".join(
        file(entry) + number(None) + number(None) for entry in deletes)
    return hashlib.sha256(message).hexdigest()


def units(data, deletes, witness, field_ids):
    """One unit for each data file, as 06h orders the claims."""
    return [json.dumps({
        "version": 1,
        "audience": "reader-a",
        "statement": "read",
        "epoch": "1",
        "partition": str(start),
        "input": {
            "resolved_by": "catalog", "authority": "trial", "profile": "direct-s3",
            "binding_id": "events", "generation": 1, "table_uuid": TABLE, "ref": "main",
            "field_ids": field_ids, "snapshot_id": str(SNAPSHOT), "schema_id": SCHEMA,
            "metadata_identity": {"kind": "manifest_list_sha256", "value": witness},
        },
        "predicate": None,
        "inventory": inventory_sha256(data, deletes),
        "tasks": str(len(data)),
        "max_files": "1",
        "target_file_bytes": "1048576",
        "start": str(start),
        "end": str(start + 1),
        "expires_at_ms": "1",
    }, separators=(",", ":")) for start in range(len(data))]


def write(root):
    def parquet(name, fields, rows, content, sequence, ids=None):
        write_parquet(root / name, fields, rows)
        return {"status": 1, "snapshot_id": SNAPSHOT, "sequence_number": sequence,
                # The snapshot that added the file. Its rows can be older.
                "file_sequence_number": 2,
                "data_file": {"content": content, "file_path": f"{ROOT}/{name}", "file_format": "PARQUET",
                              "partition": {}, "record_count": len(rows),
                              "file_size_in_bytes": (root / name).stat().st_size, "equality_ids": ids}}

    def renamed(names):
        fields = {field["id"]: field for field in FIELDS}
        return [fields[ident] | {"name": name} for ident, name in names]

    schema = {"type": "struct", "schema-id": SCHEMA, "fields": FIELDS}
    data = [
        parquet("first.parquet", renamed([(17, "old_prefix"), (11, "old_label"), (7, "old_score")]),
                [(10, "erase", 99), (11, None, 20), (12, "keep", 20)], 0, 1),
        parquet("later.parquet", renamed([(7, "score"), (11, "label"), (17, "prefix")]),
                [(99, "erase", 20), (20, None, 21), (None, "keep", 22)], 0, 2),
    ]
    deletes = [parquet("equality.parquet", renamed([(11, "older_label")]), [("erase",)], 2, 2, [11])]
    manifests = []
    for content, name, entries in ((0, "data", data), (1, "deletes", deletes)):
        path = root / f"{name}.avro"
        write_avro(path, MANIFEST_SCHEMA, {
            "schema": json.dumps(schema), "schema-id": str(SCHEMA), "partition-spec": "[]",
            "partition-spec-id": "0", "format-version": "2", "content": name}, entries)
        manifests.append({
            "manifest_path": f"{ROOT}/{path.name}", "manifest_length": path.stat().st_size,
            "partition_spec_id": 0, "content": content, "sequence_number": 2,
            "min_sequence_number": min(e["sequence_number"] for e in entries),
            "added_snapshot_id": SNAPSHOT, "added_files_count": len(entries),
            "existing_files_count": 0, "deleted_files_count": 0,
            "added_rows_count": sum(e["data_file"]["record_count"] for e in entries),
            "existing_rows_count": 0, "deleted_rows_count": 0})
    write_avro(root / "list.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": str(SNAPSHOT), "parent-snapshot-id": "null", "sequence-number": "2",
        "format-version": "2"}, manifests)
    timestamp = 1735689600000  # 2025-01-01 UTC
    (root / "metadata.json").write_text(json.dumps({
        "format-version": 2, "table-uuid": TABLE, "location": ROOT, "last-sequence-number": 2,
        "last-updated-ms": timestamp, "last-column-id": 17, "schemas": [schema],
        "current-schema-id": SCHEMA, "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0, "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0,
        "current-snapshot-id": SNAPSHOT,
        "refs": {"main": {"type": "branch", "snapshot-id": SNAPSHOT}},
        "snapshots": [{"snapshot-id": SNAPSHOT, "schema-id": SCHEMA, "sequence-number": 2,
                       "timestamp-ms": timestamp, "manifest-list": f"{ROOT}/list.avro",
                       "summary": {"operation": "overwrite"}}]}))

    def facts(entries):
        return [{"path": e["data_file"]["file_path"], "size": e["data_file"]["file_size_in_bytes"],
                 "sequence": e["sequence_number"]} for e in entries]

    objects = {path.name: path.read_bytes() for path in sorted(root.iterdir())}
    witness = hashlib.sha256(objects["list.avro"]).hexdigest()
    return {
        "version": 1,
        "catalog": {"path": "/v1/site/namespaces/ns/tables/events",
                    "metadata_location": f"{ROOT}/metadata.json"},
        "location": ROOT,
        "objects": {name: {"sha256": hashlib.sha256(body).hexdigest(), "hex": body.hex()}
                    for name, body in objects.items()},
        "units": units(facts(data), facts(deletes), witness, vector(HOST)["handoff"]["field_ids"]),
    }


def check(table, handoff):
    """Walk from the catalog answer to the rows and refuse any fact that does not fit."""
    assert table["version"] == 1 and table["location"] == ROOT
    assert table["catalog"]["path"] == "/v1/site/namespaces/ns/tables/events"
    objects = {}
    for name, entry in table["objects"].items():
        body = bytes.fromhex(entry["hex"])
        assert hashlib.sha256(body).hexdigest() == entry["sha256"], name
        objects[f"{table['location']}/{name}"] = body
    unread = set(objects)

    def load(uri):
        unread.discard(uri)
        return objects[uri]

    metadata = json.loads(load(table["catalog"]["metadata_location"]))
    assert metadata["table-uuid"] == TABLE and metadata["current-snapshot-id"] == SNAPSHOT
    snapshot, = metadata["snapshots"]
    schema, = metadata["schemas"]
    assert schema["fields"] == FIELDS and snapshot["schema-id"] == schema["schema-id"] == SCHEMA

    def avro(uri):
        with DataFileReader(BytesIO(load(uri)), DatumReader()) as reader:
            return list(reader)

    def rows(uri):
        # A Python file object could outlive the interpreter in an Arrow thread.
        parquet = pq.ParquetFile(pa.BufferReader(load(uri)), pre_buffer=False)
        ids = [int(field.metadata[b"PARQUET:field_id"]) for field in parquet.schema_arrow]
        return [dict(zip(ids, row.values())) for row in parquet.read(use_threads=False).to_pylist()]

    files = {0: [], 1: []}
    for manifest in avro(snapshot["manifest-list"]):
        assert len(objects[manifest["manifest_path"]]) == manifest["manifest_length"]
        for entry in avro(manifest["manifest_path"]):
            file = entry["data_file"]
            read = rows(file["file_path"])
            assert len(objects[file["file_path"]]) == file["file_size_in_bytes"]
            assert len(read) == file["record_count"] and entry["status"] == 1
            assert entry["snapshot_id"] == SNAPSHOT and file["file_format"] == "PARQUET"
            # A v2 file is added by its own snapshot. Only the rows can be older.
            assert entry["sequence_number"] <= entry["file_sequence_number"] == snapshot["sequence-number"]
            # 0 is data and 2 an equality delete. This table has no position delete.
            assert file["content"] == {0: 0, 1: 2}[manifest["content"]]
            assert bool(file["equality_ids"]) == (manifest["content"] == 1)
            files[manifest["content"]].append({
                "path": file["file_path"], "size": file["file_size_in_bytes"],
                "sequence": entry["sequence_number"], "ids": file["equality_ids"], "rows": read})
    assert not unread, unread
    data, deletes = files[0], files[1]
    witness = hashlib.sha256(objects[snapshot["manifest-list"]]).hexdigest()
    assert table["units"] == units(data, deletes, witness, handoff["field_ids"])

    for text, tile in zip(table["units"], handoff["tiles"], strict=True):
        unit = json.loads(text)
        assert (unit["start"], unit["end"]) == (tile["start"], tile["end"])
        visible = []
        for file in data[int(unit["start"]):int(unit["end"])]:
            # An equality delete removes matching rows of older files only.
            gone = [(d["ids"], [row[i] for i in d["ids"]]) for d in deletes
                    if d["sequence"] > file["sequence"] for row in d["rows"]]
            visible += [[row[i] for i in unit["input"]["field_ids"]] for row in file["rows"]
                        if not any([row[i] for i in ids] == key for ids, key in gone)]
        assert visible == tile["rows"], (tile["start"], visible)


def check_vector():
    check(vector(NAME), vector(HOST)["handoff"])
    print("scan unit table: 2 units, 5 rows")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "write"), nargs="?", default="check")
    args = parser.parse_args()
    if args.action == "write":
        with TemporaryDirectory() as directory:
            table = write(Path(directory))
        check(table, vector(HOST)["handoff"])
        target = CRATE / NAME
        target.with_suffix(".new").write_text(json.dumps(table, indent=2) + "\n")
        target.with_suffix(".new").replace(target)
        return
    check_vector()


if __name__ == "__main__":
    main()
