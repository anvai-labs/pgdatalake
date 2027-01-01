#!/usr/bin/env python3
"""Materialize portable Iceberg reader fixtures."""

import argparse
from collections import Counter
from copy import deepcopy
import json
import operator
from pathlib import Path
from struct import pack
from urllib.parse import quote
from zlib import crc32

from avro.datafile import DataFileWriter
from avro.io import DatumWriter
from avro.schema import parse
import pyarrow as pa
import pyarrow.parquet as pq

VECTOR_PATH = (
    Path(__file__).resolve().parents[4]
    / "specs/lakehouse/modules/fixtures/embedded-reader-v1.json"
)
ARROW_TYPES = {"date": pa.date32(), "int": pa.int32(), "long": pa.int64(), "float": pa.float32(), "double": pa.float64(),
               "string": pa.string(), "decimal(7, 2)": pa.decimal128(7, 2)}
POSITION_FIELDS = [
    {"id": 2147483546, "name": "file_path", "type": "string", "required": True},
    {"id": 2147483545, "name": "pos", "type": "long", "required": True},
]


def physical_decimals(ty, values):
    # Bypass the Python precision check to exercise malformed input.
    raw = b"".join(v.to_bytes(16, "little", signed=True) for v in values)
    return pa.Array.from_buffers(ty, len(values), [None, pa.py_buffer(raw)])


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

V3_SCHEMA = [{"id": 7, "name": "score", "type": "long", "required": False}]
V3_PARENT = 9_007_199_254_740_993
V3_CHILD = 9_007_199_254_740_994
V3_GRANDCHILD = 9_007_199_254_740_995
V3_UUID = "ed26c8ba-5767-494e-aac6-d06a615d65b6"
V3_PARTITIONED_UUID = "77480d63-e199-4d77-a2cb-2d83d5bb3119"
V3_PARTITION_SPEC = [
    {"source-id": 7, "field-id": 1000, "name": "score_value", "transform": "identity"},
    {"source-id": 7, "field-id": 1001, "name": "score_bucket", "transform": "bucket[1]"},
]


def exact_score_receipt(run, batches):
    """Describe the assignment verified by the worker and the actual Arrow output."""
    item = json.loads(run.record)["inputs"][run.alias]
    assert item["field_ids"] == [7]
    rows = []
    for batch in batches:
        assert batch.num_columns == 1, batch.schema
        field = batch.schema.field(0)
        assert field.metadata[b"PARQUET:field_id"] == b"7", field
        assert field.type == pa.int64() and field.nullable, field
        rows.extend(batch.column(0).to_pylist())
    assert Counter(rows) == Counter([10, 12, 20, 20, 30, None]), rows
    field = batches[0].schema.field(0)
    return {"profile": item["profile"], "table_uuid": item["table_uuid"],
            "schema_id": item["schema_id"], "snapshot": item["snapshot_id"],
            "metadata_identity": item["metadata_identity"], "field_ids": item["field_ids"],
            "type": str(field.type), "nullable": field.nullable, "rows": rows}


def alternate_generation(canonical):
    """A wrong-generation delete can hide behind the two identical scores."""
    control = deepcopy(canonical)
    control["table"]["table_uuid"] = "ddfdf603-c421-4103-a738-a71fa031d4d7"
    control["table"]["snapshot_id"] = "9007199254740995"
    old, = (file for file in control["data_files"] if file["id"] == "old.parquet")
    erase, = (row for row in old["rows"] if row == ["erase", 12])
    erase[1] = 120
    return control


def check_installed_rows(vector, scan):
    """Check the portable v2 row cases using only the installed host API."""
    from pgdatalake_embedded import ReaderAdmission

    schema = {item["id"]: item for item in vector["schema"]}
    counts = {}
    for case in vector["cases"]:
        projection = case["projection"]
        transport = case.get("transport_projection", projection)
        expected = case["expected"]
        assert expected["schema_field_ids"] == projection
        owner = ReaderAdmission(1, 1, 4096 if transport else 0)
        rows = []
        count = 0

        def consume(batch):
            nonlocal count
            assert owner.active_streams == owner.retained_batches == 1
            ids = [int(field.metadata[b"PARQUET:field_id"]) for field in batch.schema]
            assert ids == transport, (case["id"], ids)
            for field, ident in zip(batch.schema, ids):
                spec = schema[ident]
                assert field.name == spec["name"] and field.type == ARROW_TYPES[spec["type"]], field
                assert field.nullable == (not spec["required"]), field
            if not transport:
                assert owner.retained_bytes == 0 and "residual" not in case
                count += batch.num_rows
                return
            for row in batch.to_pylist():
                residual = case.get("residual")
                if residual:
                    value = row[schema[residual["field_id"]]["name"]]
                    test = {"ge": operator.ge, "eq": operator.eq}[residual["op"]]
                    if value is None or not test(value, residual["value"]):
                        continue
                rows.append(tuple(row[schema[i]["name"]] for i in projection))
                count += 1

        # A new pin changes the intent. Do not reuse a committed run ID.
        pin = vector["table"]
        run_id = f"{case['id']}-{pin['table_uuid']}-{pin['snapshot_id']}"
        report = scan(run_id, transport, consume, owner)
        assert report["scan"]["groups"] == {"examined": 2, "pruned": 0}, report
        assert owner.active_streams == owner.retained_batches == owner.retained_bytes == 0
        if projection:
            assert Counter(rows) == Counter(map(tuple, expected["rows_unordered"])), (case["id"], rows)
        assert count == expected["row_count"], (case["id"], count)
        counts[case["id"]] = count
    assert len(counts) == len(vector["cases"]) == 4
    return counts


def decode_fixture():
    """One fixed-width group with a short tail, plus a variable-width projection."""
    from uuid import uuid4

    vector = json.loads(VECTOR_PATH.read_bytes())
    vector["table"]["table_uuid"] = str(uuid4())
    data = vector["data_files"][-1]
    data["rows"] = [[None if i == 1024 else i, "keep"] for i in range(2051)]
    vector.update(data_files=[data], position_deletes=[], equality_deletes=[])
    return vector


def check_decode_batches(vector, host, source, kind, witness, scan, **route):
    from unittest import TestCase
    from pgdatalake_embedded import RecordedRun

    pin = vector["table"]
    values = [row[0] for row in vector["data_files"][0]["rows"]]

    def sizes(fields, authorize=lambda: host.generation, **options):
        run = RecordedRun.exact(host, run_id="sizes", alias="orders", source=source,
                                snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                                field_ids=fields, witness_kind=kind, witness=witness)
        batches = []
        scan(host, run, **route, authorize=authorize, on_batch=batches.append, **options)
        assert [v for b in batches for v in b.column(0).to_pylist()] == values
        return [b.num_rows for b in batches]

    def unexpected():
        raise AssertionError("invalid batch request reached authorization")

    from pgdatalake_embedded import ReadPreferences, read_capabilities
    for invalid in (True, 1024.0, "2048", -1, 1023, 131073, 2**65):
        with TestCase().assertRaises(ValueError):
            sizes([7], unexpected, read_preferences=ReadPreferences(decode_batch_rows=invalid))
    assert sizes([7], read_preferences=ReadPreferences(decode_batch_rows=2048)) == [2048, 3]
    assert sizes([7], read_preferences=ReadPreferences(decode_batch_rows=131072)) == [2051]
    assert sizes([7, 11], read_preferences=ReadPreferences(decode_batch_rows=2048)) == [1024, 1024, 3]
    assert sizes([7]) == sizes([7], read_preferences=ReadPreferences(decode_batch_rows=1024)) == [1024, 1024, 3]

    profile = ReadPreferences(window_growth="bulk", decode_batch_rows=2048, coalescing=False,
                              parallel_small_ranges=True, range_prefetch_concurrency=3,
                              group_gap_bytes=0, whole_group_threshold_bps=9500)
    assert read_capabilities()["version"] == 1
    assert profile.resolved() == dict(window_growth="bulk", decode_batch_rows=2048, coalescing=False,
                                      parallel_small_ranges=True, range_prefetch_concurrency=3,
                                      group_gap_bytes=0, whole_group_threshold_bps=9500)
    assert ReadPreferences(window_growth="bulk").resolved()["coalescing"] is True
    assert sizes([7], read_preferences=profile) == [2048, 3]
    for invalid in (dict(group_gap_bytes=65537), dict(range_prefetch_concurrency=0),
                    dict(parallel_small_ranges=1), dict(whole_group_threshold_bps=-1),
                    dict(window_growth="unknown"), dict(decode_batch_rows=True)):
        with TestCase().assertRaises(ValueError):
            sizes([7], unexpected, read_preferences=ReadPreferences(**invalid))
    with TestCase().assertRaises(TypeError):
        sizes([7], unexpected, read_preferences={})
    with TestCase().assertRaises(ValueError):
        sizes([7], unexpected, read_preferences=ReadPreferences(window_growth={"bulk": None}))
    for old in (dict(read_window_growth="bulk"), dict(decode_batch_rows=1024)):
        with TestCase().assertRaises(TypeError):
            sizes([7], unexpected, read_preferences=profile, **old)

    from pgdatalake_embedded import ReaderAdmission
    for limits in ({"max_range_requests": 2}, {"max_range_bytes": 1024},
                   {"max_range_requests": True, "max_range_bytes": 2},
                   {"max_range_requests": 0, "max_range_bytes": 1}):
        with TestCase().assertRaises(ValueError):
            ReaderAdmission(1, 4, 1 << 20, **limits)
    owner = ReaderAdmission(1, 4, 1 << 20, max_range_requests=1, max_range_bytes=1 << 20)
    assert sizes([7], admission=owner, read_preferences=profile) == [2048, 3]
    assert owner.range_requests_admitted > 0 and owner.peak_range_requests == 1
    assert 0 < owner.peak_range_bytes <= 1 << 20 and owner.active_streams == 0


def check_recorded_coverage(scan, generation, full):
    """Use identical predicates and residuals on the installed local and Glue routes."""
    from pgdatalake_embedded import IntegerComparison, IntegerIn

    def check(terms, bound, pruned, candidates):
        values = []
        def receive(batch):
            values.extend(batch.column(0).to_pylist())
        report = scan(lambda: generation, receive, integer_pruning=terms, observe=True)
        assert report["scan"]["groups"] == {"examined": 2, "pruned": pruned}, report
        # Neither data file has manifest bounds. Only group statistics can exclude rows.
        expected = None if not terms else {"bound": bound, "files_considered": 2, "files_selected": 2}
        assert report["filter"] == expected, report
        assert values == candidates, values
        return values

    check([], None, 0, full)
    above = IntegerComparison(7, "gt", 20)
    rows = check([above], True, 1, [12, 20, 30])
    assert [n for n in rows if n is not None and n > 20] == [30]
    check([IntegerComparison(7, "gt", 30)], True, 2, [])
    check([above, IntegerComparison(11, "eq", 1)], False, 0, full)

    # The enclosing range spans both groups. Only the second contains
    # a possible key. Mutating the caller's list must not change the offer.
    keys = [30, -1, 30]
    sparse = IntegerIn(7, keys)
    keys.clear()
    rows = check([sparse], True, 1, [12, 20, 30])
    assert [n for n in rows if n in sparse.values] == [30]
    check([IntegerIn(7, (-(2**63), 2**63 - 1))], True, 2, [])
    # Each conjunct rules out a different group.
    check([above, IntegerIn(7, (10, 11))], True, 2, [])
    check([sparse, IntegerIn(11, [1])], False, 0, full)
    # The old file has a renamed column, deleted 11 and 12, and a NULL.
    rows = check([IntegerIn(7, [10, 11])], True, 1, [10, 20, None])
    assert [n for n in rows if n in (10, 11)] == [10]
    rows = check([IntegerIn(7, [20] * 64)], True, 0, full)
    assert [n for n in rows if n == 20] == [20, 20]


def manifest_with_bounds():
    manifest_schema = deepcopy(MANIFEST_SCHEMA)
    data_field = next(f for f in manifest_schema["fields"] if f["name"] == "data_file")
    for name, field_id in (("lower_bounds", 125), ("upper_bounds", 128)):
        entries = avro_record(name + "_entry", [avro_field("key", field_id + 1, "int"),
                                                avro_field("value", field_id + 2, "bytes")])
        data_field["type"]["fields"].append(avro_field(name, field_id,
            {"type": "array", "logicalType": "map", "items": entries}, optional=True))
    for name, field_id, key_id in (("column_sizes", 108, 117), ("value_counts", 109, 119),
                                   ("null_value_counts", 110, 121)):
        entries = avro_record(name + "_entry", [avro_field("key", key_id, "int"),
                                                avro_field("value", key_id + 1, "long")])
        data_field["type"]["fields"].append(avro_field(name, field_id,
            {"type": "array", "logicalType": "map", "items": entries}, optional=True))
    return manifest_schema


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


def write_parquet(path, fields, rows, *, row_group_size=None):
    schema = parquet_schema(fields)
    columns = [[row[index] for row in rows] for index in range(len(schema))]
    table = pa.Table.from_arrays(columns, schema=schema)
    pq.write_table(table, path, compression="NONE", store_schema=False, row_group_size=row_group_size)


def stream_groups(stream):
    for group in stream["row_groups"]:
        values = group["values"]
        yield list(range(values["start_inclusive"], values["stop_exclusive"], values["step"]))


def stream_table(vector):
    """Enroll the two-group stream independently of the delete fixture."""
    stream = vector["stream_fixture"]
    groups = list(stream_groups(stream))
    assert len(groups) == 2 and all(len(g) == stream["batch_size"] for g in groups)
    assert not stream["data_read_ahead"] and stream["max_in_flight_pulls"] == 1
    return {
        "table": dict(vector["table"], table_uuid="42e81455-d45f-47f4-b037-71674a46bb87",
                      snapshot_id="9007199254740999"),
        "schema": stream["schema"],
        "data_files": [{"id": stream["data_file"], "data_sequence_number": 1,
                        "physical_fields": stream["schema"], "row_group_size": stream["batch_size"],
                        "rows": [[n] for group in groups for n in group]}],
        "position_deletes": stream["position_deletes"],
        "equality_deletes": stream["equality_deletes"],
    }


def write_stream(root, stream):
    schema = parquet_schema(stream["schema"])
    path = root / stream["data_file"]
    with pq.ParquetWriter(path, schema, compression="NONE", store_schema=False) as writer:
        for rows in stream_groups(stream):
            writer.write_table(pa.Table.from_arrays([rows], schema=schema))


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

    def write_entry(path, content, fields, rows, data_sequence, equality_ids=None, *, row_group_size=None):
        write_parquet(path, fields, rows, row_group_size=row_group_size)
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
            row_group_size=file.get("row_group_size"),
        )
        for file in vector["data_files"]
    ]
    manifest_schema = MANIFEST_SCHEMA
    if any("bounds" in file for file in vector["data_files"]):
        manifest_schema = manifest_with_bounds()
        for file, entry in zip(vector["data_files"], data_entries):
            entry["data_file"].update(file.get("bounds", {}))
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
        if not entries:
            continue
        path = metadata_dir / f"{name}.avro"
        write_avro(
            path,
            manifest_schema,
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
    if "stream_fixture" in vector:
        write_stream(root, vector["stream_fixture"])
    return metadata_path


def materialize_v3(root, location, *, partitioned=False, side=None):
    """Write the first two pins and return a builder for the fixture's replacement manifest."""
    data_dir, metadata_dir = root / "data", root / "metadata"
    data_dir.mkdir()
    metadata_dir.mkdir()

    def uri(path):
        return f"{location}/{path.relative_to(root).as_posix()}"

    a, b = data_dir / "a.parquet", data_dir / "b.parquet"
    fields, suffix = V3_SCHEMA, ()
    if side is not None:
        kind, value = side
        fields = fields + [{"id": 8, "name": "side", "type": kind, "required": False}]
        suffix = (value,)
    write_parquet(a, fields, [(10,) + suffix, (10 if partitioned else 20,) + suffix])
    write_parquet(b, fields, [(20,) + suffix, (20 if partitioned else 30,) + suffix], row_group_size=1)
    partition_spec = V3_PARTITION_SPEC if partitioned else []
    score_by_path = {uri(a): 10, uri(b): 20}

    # One portable Roaring array container with position 1 and high key 0.
    # https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type
    roaring = pack("<IIHHIH", 12346, 1, 0, 0, 16, 1)
    payload = bytes.fromhex("d1 d3 39 64") + pack("<QI", 1, 0) + roaring
    blob = pack(">I", len(payload)) + payload + pack(">I", crc32(payload))
    puffin = data_dir / "shared.puffin"
    footer = json.dumps({"blobs": [
        {"type": "deletion-vector-v1", "fields": [], "snapshot-id": -1, "sequence-number": -1,
         "offset": 4 + index * len(blob), "length": len(blob),
         "properties": {"cardinality": "1", "referenced-data-file": uri(target)}}
        for index, target in enumerate((a, b))
    ]}).encode()
    puffin.write_bytes(b"PFA1" + blob * 2 + b"PFA1" + footer + pack("<II", len(footer), 0) + b"PFA1")

    schema = {"type": "struct", "schema-id": 0, "fields": fields}
    manifest_schema = deepcopy(MANIFEST_SCHEMA)
    manifest_schema["fields"][-1]["type"]["fields"].extend([
        avro_field("first_row_id", 142, "long", optional=True),
        avro_field("referenced_data_file", 143, "string", optional=True),
        avro_field("content_offset", 144, "long", optional=True),
        avro_field("content_size_in_bytes", 145, "long", optional=True),
    ])
    list_schema = deepcopy(MANIFEST_LIST_SCHEMA)
    list_schema["fields"].append(avro_field("first_row_id", 520, "long", optional=True))

    def file_entry(path, count, **fields):
        return {"content": 0, "file_path": uri(path), "file_format": "PARQUET",
                "partition": {}, "record_count": count,
                "file_size_in_bytes": path.stat().st_size, **fields}

    def manifest(name, pin, sequence, content, files, first_row_id, *, removed=None):
        path = metadata_dir / f"{name}.avro"
        # A v3 snapshot can carry a data manifest written before upgrade.
        # Use the actual v2 schema as well as its writer tag for that arm.
        writer_version = 2 if partitioned and content == 0 else 3
        avro_schema = MANIFEST_SCHEMA if writer_version == 2 else manifest_schema
        if partitioned:
            # Both manifests use the same partition IDs. The data manifest's
            # physical names are swapped, while the delete manifest uses the spec names.
            identity_name, bucket_name = (
                ("score_value", "score_bucket") if content else ("score_bucket", "score_value")
            )
            avro_schema = deepcopy(avro_schema)
            partition = next(field for field in avro_schema["fields"][-1]["type"]["fields"]
                             if field["name"] == "partition")
            partition["type"]["fields"] = [
                avro_field(identity_name, 1000, "long", optional=True),
                avro_field(bucket_name, 1001, "int", optional=True),
            ]
            files = [file | {"partition": {
                identity_name: score_by_path[file.get("referenced_data_file", file["file_path"])],
                bucket_name: 0,
            }} for file in files]
        # ADDED entries inherit the manifest's added_snapshot_id from each
        # snapshot's manifest list, including when the child carries data forward.
        entries = [{"status": 1, "snapshot_id": None, "data_file": file} for file in files]
        if removed:
            removed_file, original_sequence = removed
            entries.append({"status": 2, "snapshot_id": pin, "sequence_number": original_sequence,
                            "file_sequence_number": original_sequence, "data_file": removed_file})
        write_avro(path, avro_schema, {
            "schema": json.dumps(schema), "schema-id": "0", "partition-spec": json.dumps(partition_spec),
            "partition-spec-id": "0", "format-version": str(writer_version), "content": "deletes" if content else "data",
        }, entries)
        return {"manifest_path": uri(path), "manifest_length": path.stat().st_size,
                "partition_spec_id": 0, "content": content, "sequence_number": sequence,
                "min_sequence_number": sequence, "added_snapshot_id": pin,
                "added_files_count": len(files), "existing_files_count": 0, "deleted_files_count": int(bool(removed)),
                "added_rows_count": sum(file["record_count"] for file in files),
                "existing_rows_count": 0, "deleted_rows_count": removed[0]["record_count"] if removed else 0,
                "first_row_id": first_row_id}

    data = manifest("data", V3_PARENT, 1, 0, [file_entry(a, 2), file_entry(b, 2)], 0)
    # Applying the unreferenced first blob would remove one of the equal scores.
    delete = file_entry(puffin, 1, content=1, file_format="PUFFIN", referenced_data_file=uri(b),
                        content_offset=4 + len(blob), content_size_in_bytes=len(blob))
    deletes = manifest("deletes", V3_CHILD, 2, 1, [delete], None)
    timestamp = 1735689600000

    def write_snapshot(sequence, pin, parent, manifests):
        path = metadata_dir / f"snap-{pin}.avro"
        first_row_id = 4 if parent else 0
        write_avro(path, list_schema, {
            "snapshot-id": str(pin), "parent-snapshot-id": str(parent) if parent else "null",
            "sequence-number": str(sequence), "format-version": "3", "first-row-id": str(first_row_id),
        }, manifests)
        snapshot = {"snapshot-id": pin, "sequence-number": sequence, "schema-id": 0,
                    "first-row-id": first_row_id, "added-rows": 0 if parent else 4,
                    "timestamp-ms": timestamp + sequence, "manifest-list": uri(path),
                    "summary": {"operation": "delete" if parent else "append"}}
        if parent:
            snapshot["parent-snapshot-id"] = parent
        return snapshot

    snapshots = [write_snapshot(1, V3_PARENT, None, [data]),
                 write_snapshot(2, V3_CHILD, V3_PARENT, [data, deletes])]
    pointer = metadata_dir / "v3.metadata.json"
    pointer.write_text(json.dumps({
        "format-version": 3, "table-uuid": V3_PARTITIONED_UUID if partitioned else V3_UUID,
        "location": location,
        "last-sequence-number": 2, "last-updated-ms": timestamp + 2, "last-column-id": fields[-1]["id"],
        "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": partition_spec}],
        "default-spec-id": 0, "last-partition-id": 1001 if partitioned else 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "next-row-id": 4, "current-snapshot-id": V3_CHILD,
        "refs": {"main": {"type": "branch", "snapshot-id": V3_CHILD}}, "snapshots": snapshots,
        "snapshot-log": [
            {"snapshot-id": snap["snapshot-id"], "timestamp-ms": snap["timestamp-ms"]}
            for snap in snapshots
        ],
    }))
    def replacement_snapshot(prepared, puffin_path):
        assert not partitioned
        assert prepared["table_uuid"] == V3_UUID and prepared["parent_snapshot_id"] == V3_CHILD, prepared
        assert prepared["partition_spec_id"] == 0 and prepared["data_sequence_number"] == 1, prepared
        assert prepared["data_file"] == uri(b) and prepared["cardinality"] == 2, prepared
        assert prepared["superseded"] == {
            "puffin_file": delete["file_path"], "content_offset": delete["content_offset"],
            "content_size_in_bytes": delete["content_size_in_bytes"],
        }, prepared
        replacement = file_entry(
            puffin_path, prepared["cardinality"], content=1, file_format="PUFFIN",
            referenced_data_file=prepared["data_file"], content_offset=prepared["content_offset"],
            content_size_in_bytes=prepared["content_size_in_bytes"],
        )
        new_deletes = manifest("replacement-deletes", V3_GRANDCHILD, 3, 1, [replacement], None,
                               removed=(delete, deletes["sequence_number"]))
        return write_snapshot(3, V3_GRANDCHILD, V3_CHILD, [data, new_deletes])

    return pointer, replacement_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="directory to receive the fixture")
    parser.add_argument("--location", help="absolute table URI, for example s3://bucket/prefix")
    args = parser.parse_args()
    print(materialize(json.loads(VECTOR_PATH.read_text()), args.output, args.location))


if __name__ == "__main__":
    main()
