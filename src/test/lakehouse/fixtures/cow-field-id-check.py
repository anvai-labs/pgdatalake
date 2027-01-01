"""An UPDATE, DELETE or MERGE copies the columns that a read of the table gives.

A column of an Iceberg table is its field ID. Another engine may drop a column
and add one of the same name, swap two names, or rename a column to the name of
a dropped one. The rewrite of a managed table once went by the name alone, so it
stored the values of the dropped column in the rows that the statement did not
touch, for good. Here each change runs after such a change of the schema. The
other rows have to read as before, or the statement fails as the read does and
leaves the table as it was.

Run on the Lakekeeper/SeaweedFS smoke stack with the publisher off and PyArrow
installed. --stock uses the extension pair of an unmodified PostgreSQL 19.
"""
import argparse
from contextlib import contextmanager
import importlib
import os
import subprocess

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

lake = importlib.import_module("writer-emission-check")
sql, catalog = lake.sql, lake.catalog

SQL_TYPES = {"long": "bigint", "string": "text", "binary": "bytea"}
VALUES = {"long": "{0}", "string": "'old {0}'", "binary": "'\\x6f6c6{0}'"}
# What happened to the columns beside `id`, and the ID, name and type of each
# before and after that.
ADDED_AGAIN = "dropped and added again"
CASES = {
    "text": (ADDED_AGAIN, [(2, "a", "string")], [(4, "a", "string")]),
    "text_over_bytes": (ADDED_AGAIN, [(2, "a", "binary")], [(4, "a", "string")]),
    "bytes_over_text": (ADDED_AGAIN, [(2, "a", "string")], [(4, "a", "binary")]),
    "number": (ADDED_AGAIN, [(2, "a", "long")], [(4, "a", "long")]),
    "number_over_text": (ADDED_AGAIN, [(2, "a", "string")], [(4, "a", "long")]),
    "beside_another": (ADDED_AGAIN, [(2, "a", "string"), (3, "b", "string")],
                       [(4, "a", "string"), (3, "b", "string")]),
    "added": ("added", [(2, "a", "string")], [(2, "a", "string"), (4, "b", "string")]),
    "no_ids": ("without IDs in the files", [(2, "a", "string")], [(4, "a", "string")]),
    "swapped": ("renamed", [(2, "a", "string"), (3, "b", "string")], [(3, "a", "string"), (2, "b", "string")]),
    "onto_dropped": ("renamed", [(2, "a", "string"), (3, "b", "string")], [(3, "a", "string")]),
    "renamed": ("renamed", [(2, "a", "string")], [(2, "b", "string")]),
}
# What a read gives for a row of the old file, if not NULL in the one column.
WANT = {"beside_another": '({0},,"old {1}")', "added": '({0},"old {1}",)', "no_ids": '({0},"old {1}")'}
CHANGES = {
    "delete": "DELETE FROM {t} WHERE id = 3",
    "update": "UPDATE {t} SET id = 30 WHERE id = 3",
    "merge": "MERGE INTO {t} USING (VALUES (3::bigint)) AS s(id) ON {t}.id = s.id"
             " WHEN MATCHED THEN DELETE",
}


def schema(columns):
    fields = [(1, "id", "long"), *columns]
    return {"type": "struct", "fields": [
        {"id": number, "name": name, "type": kind, "required": False} for number, name, kind in fields]}


@contextmanager
def remote(tables, name, columns):
    catalog("POST", tables, {"name": name, "schema": schema(columns), "properties": {"format-version": "2"}})
    try:
        yield f"{tables}/{name}"
    finally:
        catalog("DELETE", f"{tables}/{name}?purge=true")


def evolve(path, columns):
    """Another engine changes the schema. That commits no snapshot."""
    metadata = catalog("GET", path)["metadata"]
    number = max(old["schema-id"] for old in metadata["schemas"]) + 1
    catalog("POST", path, {
        "requirements": [{"type": "assert-table-uuid", "uuid": metadata["table-uuid"]}],
        "updates": [{"action": "add-schema", "schema": {**schema(columns), "schema-id": number}},
                    {"action": "set-current-schema", "schema-id": number}]})
    now = catalog("GET", path)["metadata"]
    current, = [one for one in now["schemas"] if one["schema-id"] == now["current-schema-id"]]
    assert [(f["id"], f["name"]) for f in current["fields"][1:]] == [c[:2] for c in columns], current


def attach(db, local, remote_name, columns, mode, *, stock):
    options = "" if stock else f" WITH (write_mode={mode})"
    columns = ", ".join(["id bigint", *(f"{name} {SQL_TYPES[kind]}" for _, name, kind in columns)])
    sql(db, f"CREATE TABLE {local}({columns}) USING lakehouse{options};"
            f" SELECT lakehouse.attach_table('{local}', '{db}.{remote_name}', 'fixture')")
    if stock and mode == "staged":
        sql(db, f"SELECT lakehouse.set_table_option('{local}', 'write_mode', 'staged')")


def insert(db, local, values, mode):
    sql(db, f"INSERT INTO {local} VALUES {values}")
    if mode == "staged":
        sql(db, f"SELECT lakehouse.publish_staged('{local}')")


def state(db, local, path):
    files = sql(db, f"SELECT file_path FROM lakehouse.data_files('{local}') ORDER BY 1").split()
    return catalog("GET", path)["metadata"]["current-snapshot-id"], files


def strip_ids(s3, key):
    """Store the same rows at the same length, without field IDs."""
    size = s3.get_file_info(key).size
    with s3.open_input_file(key) as source:
        rows = pq.ParquetFile(source).read()
    rows = pa.Table.from_arrays(rows.columns, names=rows.column_names)

    def write(padding):
        sink = pa.BufferOutputStream()
        with pq.ParquetWriter(sink, rows.schema, compression="zstd", store_schema=False,
                              use_dictionary=False) as writer:
            writer.write_table(rows)
            writer.add_key_value_metadata({"padding": "x" * padding})
        return sink.getvalue()

    # The length of the padding takes up to two bytes more than that of none.
    padding = size - write(0).size
    data = next(data for data in map(write, range(padding, padding - 4, -1)) if data.size == size)
    with s3.open_output_stream(key) as sink:
        sink.write(data)
    with s3.open_input_file(key) as source:
        stored = pq.ParquetFile(source).schema_arrow
        assert not any("PARQUET:field_id" in (field.metadata or {}) for field in stored)


def rows(db, local, where="true"):
    return sql(db, f"SELECT {local} FROM {local} WHERE {where} ORDER BY id").splitlines()


def check(db, tables, case, change, mode, s3, *, stock):
    kind, before, after = CASES[case]
    name = f"{case}_{change}_{mode}"
    with remote(tables, name, before) as path:
        attach(db, f"{name}_old", name, before, "cow", stock=stock)
        old = ", ".join("({})".format(", ".join([str(i), *(VALUES[c[2]].format(i) for c in before)]))
                        for i in (1, 2, 3))
        insert(db, f"{name}_old", old, "cow")
        if case == "no_ids":
            file, = state(db, f"{name}_old", path)[1]
            strip_ids(s3, file.removeprefix("s3://"))
        evolve(path, after)
        attach(db, name, name, after, mode, stock=stock)
        statement = CHANGES[change].format(t=name)
        # A staged table reads the files of the others once it has published.
        new = ", ".join(["9", *(VALUES[c[2]].format(9) for c in after)])
        insert(db, name, f"({new})", mode)
        if kind == "renamed":
            was = state(db, name, path)
            for what in (f"SELECT {name} FROM {name}", statement):
                done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-d", db, "-c", what],
                                      text=True, capture_output=True, timeout=180)
                assert "this read resolves columns by name" in done.stderr, (name, what, done)
            assert state(db, name, path) == was, name
            return
        read = rows(db, name, "id <> 3")
        row = WANT.get(case, "({0},)")
        assert read[:2] == [row.format(1, 1), row.format(2, 2)] and len(read) == 3, (name, read)
        sql(db, statement)
        assert rows(db, name, "id NOT IN (3, 30)") == read, (name, read, rows(db, name))
        assert sql(db, f"SELECT count(*) FROM {name} WHERE id = 3") == "0", name
        moved = rows(db, name, "id = 30")
        assert moved == ([row.format(30, 3)] if change == "update" else []), (name, moved)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", action="store_true", help="use the stock PostgreSQL 19 extension pair")
    stock = parser.parse_args().stock
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    failed = []
    with lake.scratch() as (db, tables):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            {"CREATE EXTENSION lakehouse_managed;" if stock else ""}
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        for mode in lake.MODES:
            for case in CASES:
                for change in CHANGES:
                    try:
                        check(db, tables, case, change, mode, s3, stock=stock)
                    except (AssertionError, RuntimeError) as error:
                        failed.append(f"{case} {change} {mode}: {error}")
    assert not failed, "\n".join(failed)
    print(f"cow field IDs: ok, {len(lake.MODES) * len(CASES) * len(CHANGES)} changes")


if __name__ == "__main__":
    main()
