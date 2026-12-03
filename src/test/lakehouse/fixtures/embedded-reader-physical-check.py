#!/usr/bin/env python3
"""Scan the portable Iceberg v2 fixture independently of its materializer."""

from collections import Counter
import json
import operator
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit

from avro.datafile import DataFileReader
from avro.io import DatumReader
import pyarrow as pa
import pyarrow.parquet as pq

from embedded_reader_fixture import VECTOR_PATH, materialize

POSITION_PATH_ID = 2147483546
POSITION_ORDINAL_ID = 2147483545


def local_path(uri):
    parts = urlsplit(uri)
    assert parts.scheme == "file" and not parts.netloc, uri
    return Path(unquote(parts.path))


def read_avro(path):
    with DataFileReader(path.open("rb"), DatumReader()) as reader:
        return dict(reader.meta), list(reader)


def read_snapshot(metadata_path, pin):
    metadata = json.loads(metadata_path.read_text())
    assert metadata["format-version"] == pin["format_version"]
    assert metadata["table-uuid"] == pin["table_uuid"]
    snapshot_id = int(pin["snapshot_id"])
    assert metadata["current-snapshot-id"] == snapshot_id
    assert metadata["refs"][pin["ref"]]["snapshot-id"] == snapshot_id
    (snapshot,) = (s for s in metadata["snapshots"] if s["snapshot-id"] == snapshot_id)
    assert snapshot["schema-id"] == pin["schema_id"]
    schemas = {s["schema-id"]: s for s in metadata["schemas"]}
    assert metadata["current-schema-id"] == snapshot["schema-id"]
    schema = schemas[snapshot["schema-id"]]
    fields = {field["id"]: field for field in schema["fields"]}

    manifest_list = local_path(snapshot["manifest-list"])
    headers, manifests = read_avro(manifest_list)
    assert headers["snapshot-id"].decode() == pin["snapshot_id"]
    assert int(headers["sequence-number"]) == snapshot["sequence-number"]
    specs = {spec["spec-id"]: spec["fields"] for spec in metadata["partition-specs"]}

    files = []
    for manifest in manifests:
        path = local_path(manifest["manifest_path"])
        assert path.stat().st_size == manifest["manifest_length"]
        assert manifest["added_snapshot_id"] == snapshot_id
        spec_id = manifest["partition_spec_id"]
        assert specs[spec_id] == pin["partition_spec"] == []
        headers, entries = read_avro(path)
        assert headers["format-version"] == b"2"
        assert json.loads(headers["schema"]) == schemas[int(headers["schema-id"])]
        assert int(headers["partition-spec-id"]) == spec_id
        assert json.loads(headers["partition-spec"]) == specs[spec_id]
        assert headers["content"] == {0: b"data", 1: b"deletes"}[manifest["content"]]
        assert len(entries) == manifest["added_files_count"]
        assert sum(e["data_file"]["record_count"] for e in entries) == manifest["added_rows_count"]

        sequences = []
        for entry in entries:
            assert entry["status"] == 1  # The fixture has a single snapshot.
            assert entry["snapshot_id"] in (None, snapshot_id)
            sequence = entry["sequence_number"]
            if sequence is None:
                sequence = manifest["sequence_number"]
            file_sequence = entry["file_sequence_number"]
            if file_sequence is None:
                file_sequence = manifest["sequence_number"]
            assert sequence <= file_sequence <= snapshot["sequence-number"]
            sequences.append(sequence)
            file = entry["data_file"]
            assert bool(file["content"]) == bool(manifest["content"])
            assert file["partition"] == {}
            assert file["file_format"] == "PARQUET"
            assert local_path(file["file_path"]).stat().st_size == file["file_size_in_bytes"]
            files.append((sequence, file))
        assert min(sequences) == manifest["min_sequence_number"]
    return fields, files, schemas


def parquet_fields(parquet):
    # The files leave out the Arrow schema blob. PyArrow gets these field IDs
    # from the native Parquet footer.
    return {int(field.metadata[b"PARQUET:field_id"]): field.name for field in parquet.schema_arrow}


def parquet_rows(file, field_ids):
    parquet = pq.ParquetFile(local_path(file["file_path"]))
    fields = parquet_fields(parquet)
    table = parquet.read(columns=[fields[field_id] for field_id in field_ids])
    assert table.num_rows == file["record_count"], file["file_path"]
    return [
        {field_id: row[fields[field_id]] for field_id in field_ids} for row in table.to_pylist()
    ]


def scan(files, projection, residual):
    transport = list(projection)
    if residual and residual["field_id"] not in transport:
        transport.append(residual["field_id"])

    position_deletes = []
    equality_deletes = []
    for sequence, file in files:
        if file["content"] == 1:
            rows = parquet_rows(file, [POSITION_PATH_ID, POSITION_ORDINAL_ID])
            position_deletes.append(
                (sequence, {(r[POSITION_PATH_ID], r[POSITION_ORDINAL_ID]) for r in rows})
            )
        elif file["content"] == 2:
            ids = file["equality_ids"]
            keys = {tuple(row[i] for i in ids) for row in parquet_rows(file, ids)}
            equality_deletes.append((sequence, ids, keys))

    visible = []
    for sequence, file in files:
        if file["content"] != 0:
            continue
        positions = {
            pos
            for delete_seq, targets in position_deletes
            if sequence <= delete_seq
            for path, pos in targets
            if path == file["file_path"]
        }
        equalities = [
            (ids, keys) for delete_seq, ids, keys in equality_deletes if sequence < delete_seq
        ]
        read_fields = set(transport)
        for ids, _ in equalities:
            read_fields.update(ids)

        for pos, row in enumerate(parquet_rows(file, sorted(read_fields))):
            if pos in positions or any(
                tuple(row[i] for i in ids) in keys for ids, keys in equalities
            ):
                continue
            visible.append({i: row[i] for i in transport})

    if residual:
        compare = {"ge": operator.ge, "eq": operator.eq}[residual["op"]]
        field_id = residual["field_id"]
        visible = [
            row
            for row in visible
            if row[field_id] is not None and compare(row[field_id], residual["value"])
        ]

    return transport, [tuple(row[i] for i in projection) for row in visible]


def check_delete_files(vector, files):
    # The deliberately inapplicable position delete must still be in the
    # physical table. Its absence alone would leave the query results unchanged.
    data_uris = {}
    for _, file in files:
        if file["content"] == 0:
            uri = file["file_path"]
            file_id = local_path(uri).name
            assert file_id not in data_uris, f"ambiguous manifest data file ID: {file_id}"
            data_uris[file_id] = uri
    vector_ids = [file["id"] for file in vector["data_files"]]
    assert len(data_uris) == len(vector_ids) and data_uris.keys() == set(vector_ids)

    positions = Counter()
    equalities = Counter()
    for sequence, file in files:
        if file["content"] == 1:
            for row in parquet_rows(file, [POSITION_PATH_ID, POSITION_ORDINAL_ID]):
                positions[sequence, row[POSITION_PATH_ID], row[POSITION_ORDINAL_ID]] += 1
        elif file["content"] == 2:
            ids = file["equality_ids"]
            for row in parquet_rows(file, ids):
                equalities[sequence, tuple(ids), tuple(row[i] for i in ids)] += 1
    expected_positions = Counter(
        (delete["data_sequence_number"], data_uris[delete["data_file"]], pos)
        for delete in vector["position_deletes"]
        for pos in delete["positions"]
    )
    if positions != expected_positions:
        raise AssertionError(
            f"position delete target mismatch: expected {expected_positions}, got {positions}"
        )
    assert equalities == Counter(
        (delete["data_sequence_number"], tuple(delete["equality_ids"]), tuple(key))
        for delete in vector["equality_deletes"]
        for key in delete["keys"]
    )


def check_misdirected_position_delete(root, vector, files):
    # Redirect the stale delete to a sibling table. Its sequence number already
    # prevents it from changing scan results, so this requires a physical check.
    target = (root / "data" / "new.parquet").as_uri()
    sibling = (root.with_name(root.name + "-unrelated") / "data" / "new.parquet").as_uri()
    for _, file in files:
        if file["content"] != 1:
            continue
        path = local_path(file["file_path"])
        parquet = pq.ParquetFile(path)
        column_name = parquet_fields(parquet)[POSITION_PATH_ID]
        table = parquet.read()
        targets = table[column_name].to_pylist()
        if target not in targets:
            continue
        index = table.schema.get_field_index(column_name)
        wrong_targets = pa.array([sibling if uri == target else uri for uri in targets])
        table = table.set_column(index, table.schema.field(index), wrong_targets)
        pq.write_table(table, path, store_schema=False)
        break
    else:
        raise AssertionError("fixture lacks the stale delete for new.parquet")

    try:
        check_delete_files(vector, files)
    except AssertionError as error:
        if not str(error).startswith("position delete target mismatch:"):
            raise
        return
    raise AssertionError("position delete targeting a sibling path was accepted")


def check_stream_file(root, spec):
    parquet = pq.ParquetFile(root / spec["data_file"])
    assert parquet.num_row_groups == len(spec["row_groups"])
    assert parquet_fields(parquet) == {f["id"]: f["name"] for f in spec["schema"]}
    for group in spec["row_groups"]:
        (column,) = parquet.read_row_group(group["ordinal"]).columns
        values = group["values"]
        assert column.to_pylist() == list(
            range(values["start_inclusive"], values["stop_exclusive"], values["step"])
        )


def main():
    vector = json.loads(VECTOR_PATH.read_text())
    with TemporaryDirectory(prefix="embedded-reader-") as tmp:
        root = Path(tmp).resolve()
        metadata_path = materialize(vector, root)
        fields, files, schemas = read_snapshot(metadata_path, vector["table"])
        assert list(fields.values()) == vector["schema"]
        oldest_data = min(vector["data_files"], key=lambda file: file["data_sequence_number"])
        prior_schema_id = vector["table"]["schema_id"] - 1
        assert schemas[prior_schema_id]["fields"] == [
            fields[field["id"]] | field for field in oldest_data["physical_fields"]
        ]
        assert {
            local_path(file["file_path"]).name: (
                sequence,
                list(parquet_fields(pq.ParquetFile(local_path(file["file_path"]))).items()),
            )
            for sequence, file in files
            if file["content"] == 0
        } == {
            file["id"]: (
                file["data_sequence_number"],
                [(f["id"], f["name"]) for f in file["physical_fields"]],
            )
            for file in vector["data_files"]
        }
        check_delete_files(vector, files)
        for case in vector["cases"]:
            projection = case["projection"]
            transport, rows = scan(files, projection, case.get("residual"))
            expected = case["expected"]
            assert [fields[i]["id"] for i in projection] == expected["schema_field_ids"], case[
                "id"
            ]
            assert transport == case.get("transport_projection", projection), case["id"]
            assert len(rows) == expected["row_count"], (case["id"], rows)
            expected_rows = expected.get("rows_unordered", [[]] * expected["row_count"])
            assert Counter(rows) == Counter(map(tuple, expected_rows)), (case["id"], rows)
            print(f"{case['id']}: {len(rows)} rows")
        check_stream_file(root, vector["stream_fixture"])
        print("same-file-two-groups: 2 physical row groups")
        check_misdirected_position_delete(root, vector, files)
        print("stale-position-delete: rejected sibling table URI")


if __name__ == "__main__":
    main()
