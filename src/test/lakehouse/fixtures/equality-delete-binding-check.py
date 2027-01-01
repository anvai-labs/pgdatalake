#!/usr/bin/env python3
"""An equality delete names its columns by field ID, not by their names.

The manifest gives the field IDs of the key (`equality_ids`), and the delete
file stores a field ID with each column. Another engine may rename a column, and
yet another may still write its deletes with the old names. Then the name of a
key in the delete file can be that of another column of the table.

PyArrow writes one data file with the names that the table has now, and a newer
delete file with the names from before. Each delete means the row with id 1. By
its names it would take the row with id 2, or fail. Each table is read as a
foreign table, as one bound to its identity, and as a managed table where the
server has them. A fake catalog and object origin serve the tables, no storage
stack. Runs on the fork and on stock PostgreSQL 17 to 19.
"""
import json
import os
import sys
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
from publication_fixture import sql_recorded as sql  # noqa: E402
from pushdown_fixture import fixture, pruning  # noqa: E402

HIGH, LOW = [20, 10, 5], [10, 20, 5]
# The columns of the table now, with their field IDs and values, then those of
# the delete file, with its row, then the key.
CASES = {
    "swapped": ({"a": (3, HIGH), "b": (2, LOW)}, {"a": (2, 10), "b": (3, 20)}, [2]),
    "swapped_other": ({"a": (3, HIGH), "b": (2, LOW)}, {"a": (2, 10), "b": (3, 20)}, [3]),
    "swapped_both": ({"a": (3, HIGH), "b": (2, LOW)}, {"a": (2, 10), "b": (3, 20)}, [2, 3]),
    "used_again": ({"a": (4, HIGH)}, {"a": (2, 10), "b": (4, 20)}, [4]),
    "renamed": ({"b": (2, HIGH)}, {"a": (2, 20)}, [2]),
    # Whole rows from before `b` was dropped and `a` took its name.
    "renamed_onto": ({"b": (2, HIGH)}, {"id": (1, 1), "a": (2, 20), "b": (3, 10)}, [2]),
    "name_elsewhere": ({"a": (2, HIGH)}, {"a": (9, 10), "z": (2, 20)}, [2]),
    "without_ids": ({"a": (2, HIGH)}, {"a": (None, 20), "b": (None, 10)}, [2]),
    "without_key": ({"a": (2, HIGH)}, {"a": (2, 20)}, None),
}


def build(root, namespace):
    identities = {}
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, (columns, gone, key) in CASES.items():
        directory = root / name
        directory.mkdir()
        location = f"s3://warehouse/{namespace}/{name}"
        columns = {"id": (1, [1, 2, 3]), **columns}
        pruning.write_iceberg_table(
            directory, location, identities.setdefault(name, uuid4()),
            [pruning.fid(column, pa.int64(), number) for column, (number, _) in columns.items()],
            [{"id": number, "name": column, "required": False, "type": "long"}
             for column, (number, _) in columns.items()],
            [("rows.parquet", [pa.array(values, pa.int64()) for _, values in columns.values()], None)])
        deletes = directory / "deletes.parquet"
        fields = [pa.field(column, pa.int64()) if number is None else pruning.fid(column, pa.int64(), number)
                  for column, (number, _) in gone.items()]
        pq.write_table(pa.table([pa.array([value], pa.int64()) for _, value in gone.values()],
                                schema=pa.schema(fields)), deletes)
        metadata = json.loads((directory / "metadata.json").read_text())
        manifest = directory / "deletes.avro"
        write_avro(manifest, MANIFEST_SCHEMA, {
            "schema": json.dumps(metadata["schemas"][0]), "schema-id": "0", "partition-spec": "[]",
            "partition-spec-id": "0", "format-version": "2", "content": "deletes",
        }, [{"status": 1, "snapshot_id": 1, "data_file": {
            "content": 2, "file_path": f"{location}/{deletes.name}", "file_format": "PARQUET", "record_count": 1,
            "partition": {}, "file_size_in_bytes": deletes.stat().st_size, "equality_ids": key}}])

        def entry(path, content, rows):
            return {"manifest_path": f"{location}/{path.name}", "manifest_length": path.stat().st_size,
                    "partition_spec_id": 0, "content": content, "sequence_number": content + 1,
                    "min_sequence_number": content + 1, "added_snapshot_id": 1, "added_files_count": 1,
                    "existing_files_count": 0, "deleted_files_count": 0, "added_rows_count": rows,
                    "existing_rows_count": 0, "deleted_rows_count": 0}

        (directory / "snap.avro").unlink()
        write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
            "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "2", "format-version": "2",
        }, [entry(directory / "data.avro", 0, 3), entry(manifest, 1, 1)])
        metadata["last-sequence-number"] = metadata["snapshots"][0]["sequence-number"] = 2
        (directory / "metadata.json").write_text(json.dumps(metadata))
        for path in directory.iterdir():
            objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
        objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata.json", "metadata": metadata}).encode()
    return objects, identities


def tables(db, name, declared, identity, managed):
    """Every kind of table that reads `name`, by its local name."""
    remote = f"{db}.{name}"
    endpoint = sql(db, "SELECT option_value FROM pg_foreign_server, pg_options_to_table(srvoptions)"
                       " WHERE srvname = 'catalog' AND option_name = 'endpoint'")
    sql(db, f"""
        CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{remote}');
        CREATE SERVER bound_{name} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}', catalog_prefix 'enrolled',
             s3_region 'us-east-1', storage_root 's3://warehouse/{db}/{name}', expected_table_uuid '{identity}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER bound_{name} OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE bound_{name} ({declared}) SERVER bound_{name} OPTIONS (table '{remote}', snapshot_id '1');
    """)
    if managed:
        sql(db, f"CREATE TABLE managed_{name} ({declared}) USING lakehouse;"
                f" SELECT lakehouse.attach_table('managed_{name}', '{remote}', 'catalog')")
    return [name, f"bound_{name}", *([f"managed_{name}"] if managed else [])]


def main():
    wrong, reads = [], 0
    with fixture("equality_binding", build) as (db, (identities,)):
        if sql(db.name, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1":
            sql(db.name, "CREATE EXTENSION lakehouse_managed")
        managed = sql(db.name, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1"
        for name, (columns, _, key) in CASES.items():
            declared = ", ".join(f"{column} bigint" for column in ("id", *columns))
            # The key is read for the delete, also where the query leaves it out.
            for table in tables(db.name, name, declared, identities[name], managed):
                for what in ("id", ", ".join(("id", *columns))):
                    query = f"SELECT json_agg(id ORDER BY id) FROM (SELECT {what} FROM {table}) AS kept"
                    try:
                        got = db.scalar("", query)
                    except Exception as error:
                        got = str(error).splitlines()[0]
                    reads += 1
                    right = "has no equality_ids" in str(got) if key is None else got == [2, 3]
                    if not right:
                        wrong.append((table, what, got))
    assert not wrong, "\n".join(map(str, wrong))
    print(f"equality delete binding: ok, {reads} reads, managed tables: {managed}")


if __name__ == "__main__":
    main()
