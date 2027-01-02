"""An UPDATE, DELETE or MERGE copies the rows it keeps as they are.

A managed table rewrites each file it changes a row of. Another engine may
have written a string column without marking it as text. The rewrite once
stored the bytes of 'c' as the text '\\x63' then, for good. It has to store
the text, or to fail and leave the table as it was if the bytes are no text.
The same holds for a column marked as JSON, which the Parquet library takes for
text without a check.

Run on the Lakekeeper/SeaweedFS smoke stack with the publisher off and PyArrow
installed. --stock uses the extension pair of an unmodified PostgreSQL 19.
"""
import argparse
import importlib
import os
import subprocess

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

lake = importlib.import_module("writer-emission-check")
sql, catalog = lake.sql, lake.catalog

ROWS = ["1|a", "2|b", "3|c", "4|", "5|Zoë \\x62"]
CHANGES = {
    "delete": "DELETE FROM {t} WHERE id = 3",
    "update": "UPDATE {t} SET id = 30 WHERE id = 3",
    "merge": "MERGE INTO {t} USING (VALUES (3::bigint), (9)) AS s(id) ON {t}.id = s.id"
             " WHEN MATCHED THEN UPDATE SET val = 'z' WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'n')",
    "every row of the file": "DELETE FROM {t} WHERE id > 2",
    "the second of two files": "BEGIN; DELETE FROM {t} WHERE id = 1; DELETE FROM {t} WHERE id = 3; COMMIT",
    "with an insert": "BEGIN; INSERT INTO {t} VALUES (8, 'h'); DELETE FROM {t} WHERE id = 3; COMMIT",
}


def script(db, text):
    """One session that goes on after an error: what it prints, and its errors.

    Those of statements in a transaction that has failed already are left out."""
    done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-d", db], input=text, text=True,
                          capture_output=True, timeout=180)
    return done.stdout.split(), [line for line in done.stderr.splitlines()
                                 if "ERROR:" in line and "current transaction is aborted" not in line]


def unmark(s3, key, kind):
    """Store the same rows at the same length, `val` without its annotation, or
    marked as JSON.

    A `broken` kind makes the last value one that is no text, and `number`
    stores numbers in place of the strings."""
    size = s3.get_file_info(key).size
    with s3.open_input_file(key) as source:
        rows = pq.ParquetFile(source).read()
    fields = [field.with_type(pa.binary()) if field.name == "val" else field for field in rows.schema]
    rows = pa.Table.from_arrays([column.cast(field.type) for column, field in zip(rows.columns, fields)],
                                schema=pa.schema(fields))
    values = rows["val"].to_pylist()
    if "broken" in kind:
        values[-1] = b"Zo\xeb"
    values = pa.array(values, pa.binary())
    if "json" in kind:
        text = pa.Array.from_buffers(pa.string(), len(values), values.buffers())
        values = pa.ExtensionArray.from_storage(pa.json_(pa.string()), text)
    if kind == "number":
        values = pa.array([3, None, 5], pa.int64())
    rows = rows.set_column(1, rows.schema.field("val").with_type(values.type), values)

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
        column = pq.ParquetFile(source).schema.column(1)
        mark = "JSON" if "json" in kind else "None"
        held = "INT64" if kind == "number" else "BYTE_ARRAY"
        assert (column.name, column.physical_type, str(column.logical_type)) == ("val", held, mark)


def files(db, name):
    return sql(db, f"SELECT file_path FROM lakehouse.data_files('{name}') ORDER BY 1").split()


def stored(db, name, s3):
    """The rows in the files themselves, and the types that hold `val`."""
    rows, types = [], set()
    for path in files(db, name):
        with s3.open_input_file(path.removeprefix("s3://")) as source:
            table = pq.ParquetFile(source).read()
        types.add(str(table.schema.field("val").type))
        rows += zip(*(table.column(name).to_pylist() for name in ("id", "val")))
    return sorted(rows), types


def attach(db, name, mode, *, stock, column="text"):
    options = "" if stock else f" WITH (write_mode={mode})"
    sql(db, f"CREATE TABLE {name}(id bigint, val {column}) USING lakehouse{options};"
            f" SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'fixture')")
    if stock and mode == "staged":
        sql(db, f"SELECT lakehouse.set_table_option('{name}', 'write_mode', 'staged')")


def create(db, name, mode, s3, *, kind, stock):
    """Two files, the second with or without the mark."""
    attach(db, name, mode, stock=stock)
    first = []
    for values in ("(1, 'a'), (2, 'b')", "(3, 'c'), (4, NULL), (5, 'Zoë \\x62')"):
        sql(db, f"INSERT INTO {name} VALUES {values}")
        if mode == "staged":
            sql(db, f"SELECT lakehouse.publish_staged('{name}')")
        new = [path for path in files(db, name) if path not in first]
        assert len(new) == 1, new
        first += new
    if kind != "marked":
        unmark(s3, first[1].removeprefix("s3://"), kind)


def rows(db, name):
    return sql(db, f"SELECT id, val FROM {name} ORDER BY id").splitlines()


def compact(name, path):
    pin = catalog("GET", path)["metadata"]["current-snapshot-id"]
    return (f"SELECT status FROM lakehouse.rewrite_data_files('{name}', {pin},"
            " dry_run => false, min_input_files => 2)")


def refuses(db, name, path, s3):
    """Each change of a file with bytes that are no text fails and changes nothing."""
    def state():
        return catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)

    before = state()
    for what, change in {**CHANGES, "compaction": compact(name, path)}.items():
        _, errors = script(db, change.format(t=name) + ";")
        assert len(errors) == 1, (name, what, errors)
        says = ("could not verify the pinned replacement" if what == "compaction" else
                'field "val" is an Iceberg String and holds bytes that are not valid UTF-8')
        assert says in errors[0], (name, what, errors)
        assert state() == before, (name, what)

    # The session goes on, and a savepoint takes the change back.
    printed, errors = script(db, f"""
        DELETE FROM {name} WHERE id = 3;
        BEGIN; INSERT INTO {name} VALUES (6, 'e'); SAVEPOINT s; DELETE FROM {name} WHERE id = 3; ROLLBACK TO s; COMMIT;
        SELECT id FROM {name} ORDER BY id;
    """)
    assert len(errors) == 2 and printed == ["1", "2", "3", "4", "5", "6"], (name, printed, errors)


def refuses_numbers(db, name, path, s3):
    """A file that stores the string as numbers can be read, and not copied."""
    assert rows(db, name) == ["1|a", "2|b", "3|3", "4|", "5|5"], rows(db, name)
    before = catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)
    for what, change in CHANGES.items():
        _, errors = script(db, "\\set VERBOSITY verbose\n" + change.format(t=name) + ";")
        assert len(errors) == 1 and "0A000" in errors[0], (name, what, errors)
        assert 'column "val" is String in the table and Int64 in this file' in errors[0], (name, what, errors)
        assert (catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)) == before, (name, what)


def copies(db, name, path, s3):
    """The rows that stay keep their text, in the files too, which then mark it."""
    assert rows(db, name) == ROWS, (name, rows(db, name))
    sql(db, CHANGES["update"].format(t=name))
    sql(db, CHANGES["the second of two files"].format(t=name).replace("id = 3", "id = 30"))
    assert rows(db, name) == ["2|b", "4|", ROWS[4]], (name, rows(db, name))
    assert stored(db, name, s3) == ([(2, "b"), (4, None), (5, "Zoë \\x62")], {"string"}), (name, stored(db, name, s3))


def compacts(db, name, path, s3):
    """A rewrite of the two files into one stores the text."""
    status = sql(db, compact(name, path))
    want = [(1, "a"), (2, "b"), (3, "c"), (4, None), (5, "Zoë \\x62")]
    assert len(files(db, name)) == 1 and rows(db, name) == ROWS, (name, status, rows(db, name))
    assert stored(db, name, s3) == (want, {"string"}), (name, stored(db, name, s3))


def finds(db, tables, *, stock):
    """Each search that the release notes give finds what the rewrite used to store."""
    for column in ("text", "varchar(100)", "char(100)", "name"):
        name = "damaged_" + column.split("(")[0]
        with lake.remote(tables, name):
            attach(db, name, "cow", stock=stock, column=column)
            sql(db, f"""INSERT INTO {name} VALUES (1, '\\x62'), (2, '\\x'), (3, '\\x6263'),
                (4, 'b'), (5, 'Zo\ufffd'), (6, 'x62'), (7, '\\x6g'), (8, NULL), (9, ''), (10, 'a\\x62'),
                (11, '\\x{"6a" * 31}')""")
            digits = "[0-9a-f]*" if column == "name" else "([0-9a-f]{2})*"
            # By the bytes, as SQL_ASCII knows no character U+FFFD.
            replaced = r"position('\xefbfbd'::bytea IN convert_to(val::text, 'UTF8')) > 0"
            for search, want in ((rf"val::text ~ '^\\x{digits}$'", "4"), (replaced, "1")):
                found = sql(db, f"SELECT count(*) FROM {name} WHERE {search}")
                assert found == want, (column, found, search)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", action="store_true", help="use the stock PostgreSQL 19 extension pair")
    stock = parser.parse_args().stock
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with lake.scratch() as (db, tables):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            {"CREATE EXTENSION lakehouse_managed;" if stock else ""}
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        finds(db, tables, stock=stock)
        for mode in lake.MODES:
            for check, kind in ((copies, "marked"), (copies, "unmarked"), (copies, "json"),
                                (compacts, "unmarked"), (compacts, "json"),
                                (refuses, "broken"), (refuses, "broken_json"),
                                (refuses_numbers, "number")):
                name = f"{mode}_{check.__name__}_{kind}"
                with lake.remote(tables, name) as path:
                    create(db, name, mode, s3, kind=kind, stock=stock)
                    check(db, name, path, s3)
    print("cow stored types: ok")


if __name__ == "__main__":
    main()
