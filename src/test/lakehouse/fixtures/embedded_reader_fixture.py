#!/usr/bin/env python3
"""Materialize the shared vector as a portable Iceberg v2 table and Parquet stream."""

import argparse
import json
from pathlib import Path
from urllib.parse import quote

from avro.datafile import DataFileWriter
from avro.io import DatumWriter
from avro.schema import parse
import pyarrow as pa
import pyarrow.parquet as pq

VECTOR_PATH = (
    Path(__file__).resolve().parents[4]
    / "specs/lakehouse/modules/fixtures/embedded-reader-v1.json"
)
ARROW_TYPES = {"long": pa.int64(), "string": pa.string()}
POSITION_FIELDS = [
    {"id": 2147483546, "name": "file_path", "type": "string", "required": True},
    {"id": 2147483545, "name": "pos", "type": "long", "required": True},
]


# Only the required v2 fields and the optional fields used by the fixture.
# See https://iceberg.apache.org/spec/#manifests and #manifest-lists.
def avro_field(name, field_id, type_, optional=False):
    field = {"name": name, "field-id": field_id, "type": type_}
    if optional:
        field["type"] = ["null", type_]
        field["default"] = None
    return field


def avro_record(name, fields):
    return {"type": "record", "name": name, "fields": fields}


MANIFEST_SCHEMA = avro_record(
    "manifest_entry",
    [
        avro_field("status", 0, "int"),
        avro_field("snapshot_id", 1, "long", optional=True),
        avro_field("sequence_number", 3, "long", optional=True),
        avro_field("file_sequence_number", 4, "long", optional=True),
        avro_field(
            "data_file",
            2,
            avro_record(
                "r2",
                [
                    avro_field("content", 134, "int"),
                    avro_field("file_path", 100, "string"),
                    avro_field("file_format", 101, "string"),
                    avro_field("partition", 102, avro_record("r102", [])),
                    avro_field("record_count", 103, "long"),
                    avro_field("file_size_in_bytes", 104, "long"),
                    avro_field(
                        "equality_ids",
                        135,
                        {"type": "array", "element-id": 136, "items": "int"},
                        optional=True,
                    ),
                ],
            ),
        ),
    ],
)

MANIFEST_LIST_SCHEMA = avro_record(
    "manifest_file",
    [
        avro_field("manifest_path", 500, "string"),
        avro_field("manifest_length", 501, "long"),
        avro_field("partition_spec_id", 502, "int"),
        avro_field("content", 517, "int"),
        avro_field("sequence_number", 515, "long"),
        avro_field("min_sequence_number", 516, "long"),
        avro_field("added_snapshot_id", 503, "long"),
        avro_field("added_files_count", 504, "int"),
        avro_field("existing_files_count", 505, "int"),
        avro_field("deleted_files_count", 506, "int"),
        avro_field("added_rows_count", 512, "long"),
        avro_field("existing_rows_count", 513, "long"),
        avro_field("deleted_rows_count", 514, "long"),
    ],
)


def write_avro(path, schema, metadata, records):
    with DataFileWriter(path.open("xb"), DatumWriter(), parse(json.dumps(schema))) as writer:
        for key, value in metadata.items():
            writer.SetMeta(key, value.encode())
        for record in records:
            writer.append(record)


def parquet_schema(fields):
    return pa.schema(
        [
            pa.field(
                field["name"],
                ARROW_TYPES[field["type"]],
                nullable=not field["required"],
                metadata={b"PARQUET:field_id": str(field["id"]).encode()},
            )
            for field in fields
        ]
    )


def write_parquet(path, fields, rows):
    schema = parquet_schema(fields)
    columns = [[row[index] for row in rows] for index in range(len(schema))]
    table = pa.Table.from_arrays(columns, schema=schema)
    pq.write_table(table, path, compression="NONE", store_schema=False)


def write_stream(root, stream):
    schema = parquet_schema(stream["schema"])
    path = root / stream["data_file"]
    with pq.ParquetWriter(path, schema, compression="NONE", store_schema=False) as writer:
        for group in stream["row_groups"]:
            values = group["values"]
            rows = range(values["start_inclusive"], values["stop_exclusive"], values["step"])
            writer.write_table(pa.Table.from_arrays([list(rows)], schema=schema))


def materialize(vector, root, location=None):
    """Write a fresh fixture directory. Location overrides only the table's URIs."""
    root = root.resolve()
    location = root.as_uri() if location is None else location.rstrip("/")

    def uri(path):
        return f"{location}/{quote(path.relative_to(root).as_posix())}"

    data_dir = root / "data"
    metadata_dir = root / "metadata"
    data_dir.mkdir(parents=True)
    metadata_dir.mkdir()
    pin = vector["table"]
    snapshot_id = int(pin["snapshot_id"])
    schema_id = pin["schema_id"]
    assert pin["format_version"] == 2 and pin["partition_spec"] == []
    fields_by_id = {field["id"]: field for field in vector["schema"]}

    def physical_fields(file):
        return [fields_by_id[field["id"]] | field for field in file["physical_fields"]]

    current_schema = {"type": "struct", "schema-id": schema_id, "fields": vector["schema"]}
    oldest_file = min(vector["data_files"], key=lambda file: file["data_sequence_number"])
    prior_schema = {
        "type": "struct",
        "schema-id": schema_id - 1,
        "fields": physical_fields(oldest_file),
    }
    sequence = max(
        file["data_sequence_number"]
        for kind in ("data_files", "position_deletes", "equality_deletes")
        for file in vector[kind]
    )

    def write_entry(path, content, fields, rows, data_sequence, equality_ids=None):
        write_parquet(path, fields, rows)
        return {
            "status": 1,  # ADDED
            "snapshot_id": snapshot_id,
            # Older contents have their own data age. New contents and all
            # file sequence numbers inherit this snapshot's sequence number.
            "sequence_number": data_sequence if data_sequence != sequence else None,
            "file_sequence_number": None,
            "data_file": {
                "content": content,
                "file_path": uri(path),
                "file_format": "PARQUET",
                "partition": {},
                "record_count": len(rows),
                "file_size_in_bytes": path.stat().st_size,
                "equality_ids": equality_ids,
            },
        }

    data_entries = [
        write_entry(
            data_dir / file["id"],
            0,
            physical_fields(file),
            file["rows"],
            file["data_sequence_number"],
        )
        for file in vector["data_files"]
    ]
    delete_entries = [
        write_entry(
            data_dir / f"position-{index}.parquet",
            1,
            POSITION_FIELDS,
            [(uri(data_dir / delete["data_file"]), pos) for pos in sorted(delete["positions"])],
            delete["data_sequence_number"],
        )
        for index, delete in enumerate(vector["position_deletes"])
    ]
    for index, delete in enumerate(vector["equality_deletes"]):
        ids = delete["equality_ids"]
        delete_entries.append(
            write_entry(
                data_dir / f"equality-{index}.parquet",
                2,
                [fields_by_id[i] for i in ids],
                delete["keys"],
                delete["data_sequence_number"],
                ids,
            )
        )

    manifest_list = metadata_dir / f"snap-{snapshot_id}.avro"
    manifests = []
    for content, name, entries in [(0, "data", data_entries), (1, "deletes", delete_entries)]:
        path = metadata_dir / f"{name}.avro"
        write_avro(
            path,
            MANIFEST_SCHEMA,
            {
                "schema": json.dumps(current_schema),
                "schema-id": str(schema_id),
                "partition-spec": json.dumps(pin["partition_spec"]),
                "partition-spec-id": "0",
                "format-version": "2",
                "content": name,
            },
            entries,
        )
        manifests.append(
            {
                "manifest_path": uri(path),
                "manifest_length": path.stat().st_size,
                "partition_spec_id": 0,
                "content": content,
                "sequence_number": sequence,
                "min_sequence_number": min(
                    sequence if entry["sequence_number"] is None else entry["sequence_number"]
                    for entry in entries
                ),
                "added_snapshot_id": snapshot_id,
                "added_files_count": len(entries),
                "existing_files_count": 0,
                "deleted_files_count": 0,
                "added_rows_count": sum(entry["data_file"]["record_count"] for entry in entries),
                "existing_rows_count": 0,
                "deleted_rows_count": 0,
            }
        )
    write_avro(
        manifest_list,
        MANIFEST_LIST_SCHEMA,
        {
            "snapshot-id": str(snapshot_id),
            "parent-snapshot-id": "null",
            "sequence-number": str(sequence),
            "format-version": "2",
        },
        manifests,
    )

    timestamp = 1735689600000  # 2025-01-01 UTC
    metadata_path = metadata_dir / "v1.metadata.json"
    metadata_path.write_text(
        json.dumps(
            {
                "format-version": pin["format_version"],
                "table-uuid": pin["table_uuid"],
                "location": location,
                "last-sequence-number": sequence,
                "last-updated-ms": timestamp,
                "last-column-id": max(fields_by_id),
                "schemas": [prior_schema, current_schema],
                "current-schema-id": schema_id,
                "partition-specs": [{"spec-id": 0, "fields": pin["partition_spec"]}],
                "default-spec-id": 0,
                "last-partition-id": 999,  # First assignable partition field ID is 1000.
                "sort-orders": [{"order-id": 0, "fields": []}],
                "default-sort-order-id": 0,
                "current-snapshot-id": snapshot_id,
                "refs": {pin["ref"]: {"type": "branch", "snapshot-id": snapshot_id}},
                "snapshots": [
                    {
                        "snapshot-id": snapshot_id,
                        "schema-id": schema_id,
                        "sequence-number": sequence,
                        "timestamp-ms": timestamp,
                        "manifest-list": uri(manifest_list),
                        "summary": {"operation": "overwrite"},
                    }
                ],
                "snapshot-log": [{"snapshot-id": snapshot_id, "timestamp-ms": timestamp}],
            },
            indent=2,
        )
        + "\n"
    )
    write_stream(root, vector["stream_fixture"])
    return metadata_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="directory to receive the fixture")
    parser.add_argument("--location", help="absolute table URI, for example s3://bucket/prefix")
    args = parser.parse_args()
    print(materialize(json.loads(VECTOR_PATH.read_text()), args.output, args.location))


if __name__ == "__main__":
    main()
