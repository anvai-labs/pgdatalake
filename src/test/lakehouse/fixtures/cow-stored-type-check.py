"""An UPDATE, DELETE or MERGE copies the rows it keeps, or refuses the file.

A managed table rewrites each file it changes a row of. Another engine may
have written a string column without marking it as text. The rewrite would then
store the bytes of 'c' as the text '\\x63', for good. It has to fail instead,
and leave the table as it was.

Run on the Lakekeeper/SeaweedFS smoke stack with the publisher off and PyArrow
installed. --stock uses the extension pair of an unmodified PostgreSQL 19.
"""
import argparse
import importlib
import os
from pathlib import Path
import re
import subprocess

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

lake = importlib.import_module("writer-emission-check")
sql, catalog = lake.sql, lake.catalog

ROWS = ["1|a", "2|b", "3|c", "4|"]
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
    """One session that goes on after an error: what it prints, and its errors."""
    done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-d", db], input=text, text=True,
                          capture_output=True, timeout=180)
    return done.stdout.split(), [line for line in done.stderr.splitlines() if "ERROR:" in line]


def unmark(s3, key):
    """Store the same rows at the same length, `val` without its annotation."""
    size = s3.get_file_info(key).size
    with s3.open_input_file(key) as source:
        rows = pq.ParquetFile(source).read()
    fields = [field.with_type(pa.binary()) if field.name == "val" else field for field in rows.schema]
    rows = pa.Table.from_arrays([column.cast(field.type) for column, field in zip(rows.columns, fields)],
                                schema=pa.schema(fields))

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
        assert (column.name, column.physical_type, str(column.logical_type)) == ("val", "BYTE_ARRAY", "None")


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


def create(db, name, mode, s3, *, marked, stock):
    """Two files of two rows each, the second with or without the mark."""
    attach(db, name, mode, stock=stock)
    first = []
    for values in ("(1, 'a'), (2, 'b')", "(3, 'c'), (4, NULL)"):
        sql(db, f"INSERT INTO {name} VALUES {values}")
        if mode == "staged":
            sql(db, f"SELECT lakehouse.publish_staged('{name}')")
        new = [path for path in files(db, name) if path not in first]
        assert len(new) == 1, new
        first += new
    if not marked:
        unmark(s3, first[1].removeprefix("s3://"))


def rows(db, name):
    return sql(db, f"SELECT id, val FROM {name} ORDER BY id").splitlines()


def refuses(db, name, path, mode):
    """Each change of the unmarked file fails and changes nothing."""
    def state():
        head = catalog("GET", path)["metadata"]["current-snapshot-id"]
        return head, files(db, name), rows(db, name)

    before = state()
    assert [row.split("|")[0] for row in before[2]] == ["1", "2", "3", "4"], before
    for what, change in CHANGES.items():
        _, errors = script(db, change.format(t=name) + ";")
        assert len(errors) == 1, (mode, what, errors)
        for part in ("COW rewrite could not open s3://", 'column "val" is String in the table and '
                     "Binary in this file", "writes the string annotation"):
            assert part in errors[0], (mode, what, errors)
        assert state() == before, (mode, what)

    # The session goes on, a savepoint takes the change back, and the other
    # file can be rewritten.
    printed, errors = script(db, f"""
        DELETE FROM {name} WHERE id = 3;
        INSERT INTO {name} VALUES (5, 'e');
        BEGIN; SAVEPOINT s; DELETE FROM {name} WHERE id = 3; ROLLBACK TO s;
        DELETE FROM {name} WHERE id = 1; COMMIT;
        SELECT id FROM {name} ORDER BY id;
    """)
    assert len(errors) == 1 and printed == ["2", "3", "4", "5"], (mode, printed, errors)


def copies(db, name, mode, s3):
    """The control: the same changes of a file that marks its text."""
    assert rows(db, name) == ROWS, (mode, rows(db, name))
    sql(db, CHANGES["update"].format(t=name))
    sql(db, CHANGES["the second of two files"].format(t=name).replace("id = 3", "id = 30"))
    assert rows(db, name) == ["2|b", "4|"], (mode, rows(db, name))
    assert stored(db, name, s3) == ([(2, "b"), (4, None)], {"string"}), (mode, stored(db, name, s3))


def finds(db, tables, *, stock):
    """The search in the release notes finds what the rewrite used to store."""
    notes = Path(__file__).resolve().parents[4] / "src/backend/access/lakehouse/RELEASE-NOTES.md"
    search, = re.findall(r"`(SELECT count\(\*\) FROM t WHERE c\b[^`]*)`", notes.read_text())
    for column in ("text", "varchar(10)", "char(10)"):
        name = "damaged_" + column.split("(")[0]
        with lake.remote(tables, name):
            attach(db, name, "cow", stock=stock, column=column)
            sql(db, f"""INSERT INTO {name} VALUES (1, '\\x62'), (2, '\\x'), (3, '\\x6263'),
                (4, 'b'), (5, '\\x6'), (6, 'x62'), (7, '\\x6g'), (8, NULL), (9, '')""")
            found = sql(db, re.sub(r"\bc\b", "val", search.replace("FROM t ", f"FROM {name} ")))
            assert found == "3", (column, found, search)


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
            for name in (f"{mode}_marked", f"{mode}_unmarked"):
                with lake.remote(tables, name) as path:
                    marked = name.endswith("_marked")
                    create(db, name, mode, s3, marked=marked, stock=stock)
                    if marked:
                        copies(db, name, mode, s3)
                    else:
                        refuses(db, name, path, mode)
    print("cow stored types: ok")


if __name__ == "__main__":
    main()
