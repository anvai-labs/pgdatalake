"""An UPDATE, DELETE or MERGE keeps every stored value of the rows it does not touch.

A managed table rewrites each file it changes a row of. The file of another
engine can hold more than the column of PostgreSQL shows: microseconds under a
timestamp(0), or a string that char(n) pads. A read rounds or pads such a value.
A copied row is no assignment, so its stored value has to stay as it is. Only
the rows that the statement changes take the precision of their columns.

A value that the column cannot hold at all fails the statement and leaves the
table as it was. The values are read from the data files with PyArrow.

Run on the Lakekeeper/SeaweedFS smoke stack with the publisher off and PyArrow
installed. --stock uses the extension pair of an unmodified PostgreSQL 19.
"""
import argparse
from contextlib import contextmanager
from datetime import datetime, time, timezone
from decimal import Decimal
import importlib
import os
import subprocess
import uuid

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

lake = importlib.import_module("writer-emission-check")
sql, catalog = lake.sql, lake.catalog

UTC = timezone.utc
WIDE = pa.decimal128(18, 2)
# A column: its type here, in Iceberg and in the file, the values of two rows
# that stay and of one that changes, and what the first two read as. A copy keeps
# each value as it is, only a UUID in text becomes its bytes.
COLUMNS = {
    "ts": ("timestamp(0)", "timestamp", pa.timestamp("us"),
           [datetime(2026, 1, 1, 12, 0, 0, 700000), datetime(2026, 1, 1, 12, 0, 0, 1), datetime(2026, 1, 1, 1, 1, 1, 600000)],
           ["2026-01-01 12:00:01", "2026-01-01 12:00:00"]),
    "tz": ("timestamptz(3)", "timestamptz", pa.timestamp("us", "UTC"),
           [datetime(2026, 1, 1, 12, 0, 0, 123456, UTC), datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 1, 1, 1, 1, 5, UTC)],
           ["2026-01-01 12:00:00.123+00", "2026-01-01 00:00:00+00"]),
    "ti": ("time(0)", "time", pa.time64("us"),
           [time(10, 0, 0, 500000), time(23, 0, 0, 499999), time(1, 1, 1, 1)], ["10:00:01", "23:00:00"]),
    "ch": ("char(5)", "string", pa.string(), ["ab", "ab   ", "c"], ["ab   ", "ab   "]),
    "vc": ("varchar(5)", "string", pa.string(), ["abcde", "", "c"], ["abcde", ""]),
    # A file may declare more digits. Its values decide.
    "nu": ("numeric(9,2)", "decimal(9,2)", WIDE,
           [Decimal("1234567.89"), Decimal("-0.01"), Decimal("1.00")], ["1234567.89", "-0.01"]),
    "sc": ("numeric(9,2)", "decimal(9,2)", pa.decimal128(8, 1),
           [Decimal("1234567.8"), Decimal("-0.1"), Decimal("1.0")], ["1234567.80", "-0.10"]),
    "na": ("name", "string", pa.string(), ["n" * 63, "é" * 31, "c"], ["n" * 63, "é" * 31]),
    "uu": ("uuid", "uuid", pa.string(), ["A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", "0" * 32, "1" * 32],
           ["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000"]),
}
CHANGES = {
    "delete": "DELETE FROM {t} WHERE id = 3",
    "update": "UPDATE {t} SET ch = 'z' WHERE id = 3",
    "merge": "MERGE INTO {t} USING (VALUES (3::bigint)) AS s(id) ON {t}.id = s.id"
             " WHEN MATCHED THEN UPDATE SET ch = 'z'",
}
# One column beside `id`, a value of row 1 that it cannot hold, and what the copy
# of that row does: an error with this code, or it keeps the value.
TOO_LARGE = {
    "digits": ("numeric(9,2)", "decimal(9,2)", WIDE, Decimal("12345678.90"), Decimal("1.00"), "22000"),
    "digits_of_an_integer": ("numeric(9,2)", "decimal(9,2)", pa.int64(), 12345678, 1, "22000"),
    "digits_after_the_point": ("numeric(9,2)", "decimal(9,2)", pa.decimal128(9, 1), Decimal("12345678.9"), Decimal("1.0"), "22000"),
    "int": ("int", "int", pa.int64(), 2**31, 1, "22003"),
    "smallint": ("smallint", "int", pa.int32(), 2**15, 1, "22003"),
    "name": ("name", "string", pa.string(), "n" * 64, "c", "0A000"),
    "name_of_many_bytes": ("name", "string", pa.string(), "é" * 32, "c", "0A000"),
    "varchar": ("varchar(5)", "string", pa.string(), "abcdef", "c", None),
    "char": ("char(5)", "string", pa.string(), "abcdef", "c", None),
    "uuid": ("uuid", "uuid", pa.string(), "b", "1" * 32, "22P02"),
}
# A stored type with values that the column would round or cut: refused by type.
OTHER_TYPES = {
    "float_from_int": ("real", "float", pa.int32(), 16777217),
    "float_from_long": ("real", "float", pa.int64(), 16777217),
    "float_from_decimal": ("real", "float", WIDE, Decimal("16777217.01")),
    "double_from_long": ("float8", "double", pa.int64(), 2**53 + 1),
    "double_from_decimal": ("float8", "double", WIDE, Decimal("9007199254740993.01")),
    "time_from_timestamp": ("time", "time", pa.timestamp("us"), datetime(2026, 1, 1, 12, 0, 0, 5)),
    "decimal_from_text": ("numeric(9,2)", "decimal(9,2)", pa.string(), "1.239"),
    "decimal_from_scale": ("numeric(9,2)", "decimal(9,2)", pa.decimal128(9, 3), Decimal("1.239")),
    "float_from_text": ("real", "float", pa.string(), "16777217"),
    "double_from_text": ("float8", "double", pa.string(), "9007199254740993"),
    "date_from_text": ("date", "date", pa.string(), "2026-01-01 12:00:00"),
    "time_from_text": ("time", "time", pa.string(), "12:00:00.1234567"),
    "timestamp_from_text": ("timestamp", "timestamp", pa.string(), "2026-01-01 12:00:00.1234567"),
    "timestamptz_from_date": ("timestamptz", "timestamptz", pa.date32(), datetime(2026, 1, 1).date()),
}


@contextmanager
def table(db, tables, name, columns, mode, *, stock, extra=""):
    """A managed table over a new Iceberg table."""
    catalog("POST", tables, {"name": name, "properties": {"format-version": "2"}, "schema": {
        "type": "struct", "fields": [
            {"id": number, "name": column, "type": kind, "required": False} for number, (column, kind) in
            enumerate([("id", "long"), *((column, kind) for column, (_, kind) in columns.items())], 1)]}})
    try:
        declared = ", ".join(["id bigint", *(f"{column} {here}" for column, (here, _) in columns.items())])
        options = "" if stock else f" WITH (write_mode={mode})"
        sql(db, f"CREATE TABLE {name}({declared}{extra}) USING lakehouse{options};"
                f" SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'fixture')")
        if stock and mode == "staged":
            sql(db, f"SELECT lakehouse.set_table_option('{name}', 'write_mode', 'staged')")
        yield f"{tables}/{name}"
    finally:
        catalog("DELETE", f"{tables}/{name}?purge=true")


def files(db, name):
    return [path.removeprefix("s3://") for path in
            sql(db, f"SELECT file_path FROM lakehouse.data_files('{name}') ORDER BY 1").split()]


def insert(db, name, values, mode):
    sql(db, f"INSERT INTO {name} VALUES {values}")
    if mode == "staged":
        sql(db, f"SELECT lakehouse.publish_staged('{name}')")


def put(s3, key, columns):
    """Store these columns at the length of the file, which the table records."""
    size = s3.get_file_info(key).size
    fields = [pa.field(name, kind, metadata={"PARQUET:field_id": str(number)})
              for number, (name, (kind, _)) in enumerate(columns.items(), 1)]
    rows = pa.Table.from_arrays([pa.array(values, kind) for kind, values in columns.values()], schema=pa.schema(fields))

    def write(padding):
        sink = pa.BufferOutputStream()
        with pq.ParquetWriter(sink, rows.schema, compression="zstd", store_schema=False, use_dictionary=False,
                              write_statistics=False) as writer:
            writer.write_table(rows)
            writer.add_key_value_metadata({"padding": "x" * padding})
        return sink.getvalue()

    # The length of the padding takes up to two bytes more than that of none.
    padding = size - write(0).size
    assert padding > 0, (key, padding)
    data = next(data for data in map(write, range(padding, padding - 4, -1)) if data.size == size)
    with s3.open_output_stream(key) as sink:
        sink.write(data)


def stored(s3, keys):
    """The rows of these files by `id`, as the files hold them."""
    found = {}
    for key in keys:
        with s3.open_input_file(key) as source:
            for row in pq.ParquetFile(source).read().to_pylist():
                number = row.pop("id")
                assert number not in found, (key, number, row)
                found[number] = {name: uuid.UUID(bytes=value) if isinstance(value, bytes) else value
                                 for name, value in row.items()}
    return found


def shown(db, name, columns, where):
    return sql(db, f"SET timezone = 'UTC'; SELECT id, {', '.join(columns)} FROM {name} WHERE {where} ORDER BY id")


def keeps(db, tables, change, mode, s3, *, stock):
    """The two other rows keep their stored values, and read as before."""
    name = f"{change}_{mode}"
    declared = {column: spec[:2] for column, spec in COLUMNS.items()}
    # It holds for what a read shows of the rows, and not for what is stored.
    rule = ", CHECK (date_trunc('second', ts) = ts)"
    with table(db, tables, name, declared, mode, stock=stock, extra=rule) as path:
        # Long texts leave room for the padding of the file that replaces it.
        insert(db, name, ", ".join(
            f"({i}, '2026-01-01', '2026-01-01', '10:00', 'a', 'a', {i}, {i}, md5('{i}') || md5('{i}a'), md5('{i}')::uuid)"
            for i in (1, 2, 3)), mode)
        key, = files(db, name)
        put(s3, key, {"id": (pa.int64(), [1, 2, 3]), **{c: (spec[2], spec[3]) for c, spec in COLUMNS.items()}})
        insert(db, name, "(9, '2026-01-01', '2026-01-01', '10:00', 'a', 'a', 9, 9, 'a', NULL)", mode)
        want = {i: {c: uuid.UUID(spec[3][i - 1]) if c == "uu" else spec[3][i - 1] for c, spec in COLUMNS.items()}
                for i in (1, 2)}
        read = shown(db, name, COLUMNS, "id < 3")
        assert read.splitlines() == ["|".join([str(i), *(spec[4][i - 1] for spec in COLUMNS.values())])
                                     for i in (1, 2)], (name, read)
        # The statement itself sees what a read shows, and so does RETURNING.
        told = sql(db, CHANGES[change].format(t=name) + f" RETURNING {name}.ts")
        assert told == "2026-01-01 01:01:02", (name, told)
        assert shown(db, name, COLUMNS, "id < 3") == read, (name, shown(db, name, COLUMNS, "id < 3"))
        now = stored(s3, files(db, name))
        wrong = {i: {c: (now[i][c], value) for c, value in row.items() if now[i][c] != value} for i, row in want.items()}
        assert not any(wrong.values()), (name, wrong)
        if change == "delete":
            assert 3 not in now, name
        else:
            # A changed row is written as it was read, also in the other columns.
            assert (now[3]["ts"], now[3]["ch"]) == (datetime(2026, 1, 1, 1, 1, 2), "z    "), (name, now[3])
        # The rewrite of data files never knew the types of the columns.
        insert(db, name, "(10, '2026-01-01', '2026-01-01', '10:00', 'a', 'a', 9, 9, 'a', NULL)", mode)
        was = files(db, name)
        pin = catalog("GET", path)["metadata"]["current-snapshot-id"]
        sql(db, f"SELECT status FROM lakehouse.rewrite_data_files('{name}', {pin}, dry_run => false, min_input_files => 2)")
        assert not set(was) & set(files(db, name)), (name, was, files(db, name))
        now = stored(s3, files(db, name))
        assert {i: now[i] for i in want} == want, (name, now)


def keeps_hidden_rows(db, tables, mode, s3, *, stock):
    """A policy decides by what a read shows, and the hidden rows keep their values."""
    name, role = f"policy_{mode}", f"copied_{os.getpid()}"
    with table(db, tables, name, {"ts": ("timestamp(0)", "timestamp")}, mode, stock=stock):
        insert(db, name, ", ".join(f"({i}, '2026-01-01')" for i in range(1, 400)), mode)
        key, = files(db, name)
        times = [datetime(2026, 1, 1, 12, 0, 0, 700000), datetime(2026, 1, 1, 12, 0, 0, 400000)]
        put(s3, key, {"id": (pa.int64(), range(1, 400)), "ts": (pa.timestamp("us"), [times[i % 2] for i in range(1, 400)])})
        sql(db, f"""CREATE ROLE {role}; GRANT SELECT, DELETE ON {name} TO {role};
            ALTER TABLE {name} ENABLE ROW LEVEL SECURITY;
            CREATE USER MAPPING FOR {role} SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
            CREATE POLICY p ON {name} TO {role} USING (ts = '2026-01-01 12:00:01')""")
        try:
            gone = sql(db, f"SET ROLE {role}; DELETE FROM {name} WHERE id < 5 RETURNING id, ts")
            assert gone.splitlines() == ["2|2026-01-01 12:00:01", "4|2026-01-01 12:00:01"], (name, gone)
            # The list of files is refused for a table with policies.
            sql(db, f"ALTER TABLE {name} DISABLE ROW LEVEL SECURITY")
            now = stored(s3, files(db, name))
            assert {i: row["ts"] for i, row in now.items()} == {
                i: times[i % 2] for i in range(1, 400) if i not in (2, 4)}, name
        finally:
            sql(db, f"DROP OWNED BY {role}; DROP ROLE {role}")


def change_then(db, statement, then):
    """The errors of a transaction that waits for `then` before it commits."""
    with subprocess.Popen([os.getenv("PSQL", "psql"), "-XqAt", "-v", "VERBOSITY=verbose", "-d", db], text=True,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as session:
        session.stdin.write(f"BEGIN;\n{statement};\n\\! echo done\n")
        session.stdin.flush()
        assert session.stdout.readline() == "done\n"
        then()
        _, errors = session.communicate("COMMIT;\n", timeout=180)
    return [line for line in errors.splitlines() if "ERROR:" in line]


def refuses(db, tables, case, change, moment, mode, s3, *, stock):
    """A value that the column cannot hold: no other value is stored for it.

    The scan of the statement reads every row of the file and stops at most of
    these. The copy must not rely on that. It reads the file again at COMMIT, so
    the file with the value comes only before that in some of these runs."""
    here, kind, held, large, small, code = TOO_LARGE[case]
    name = f"{case}_{change}_{moment}_{mode}"
    first = "md5('1')::uuid" if here == "uuid" else "'1'"
    with table(db, tables, name, {"val": (here, kind), "ch": ("text", "string")}, mode, stock=stock) as path:
        insert(db, name, ", ".join(f"({i}, {first}, md5('{i}') || md5('{i}a'))" for i in (1, 2, 3)), mode)
        key, = files(db, name)
        insert(db, name, "(9, NULL, 'a')", mode)
        was = catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)

        def replace():
            put(s3, key, {"id": (pa.int64(), [1, 2, 3]), "val": (held, [large, small, small]),
                          "ch": (pa.string(), ["x", "y", "z"])})

        if moment == "first":
            replace()
        errors = change_then(db, CHANGES[change].format(t=name), replace if moment == "late" else lambda: None)
        now = catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)
        if errors:
            # In the scan: out of range, too long, or too long for a name.
            codes = [code] if moment == "late" else [code, "22003", "22001", "42622"]
            assert now == was and len(errors) == 1 and any(f" {one}:" in errors[0] for one in codes), (
                name, codes, errors, was, now)
        else:
            value = stored(s3, now[1])[1]["val"]
            assert now != was and code is None and value == large, (name, code, value)


def refuses_type(db, tables, case, mode, s3, *, stock):
    here, kind, held, value = OTHER_TYPES[case]
    name = f"{case}_{mode}"
    with table(db, tables, name, {"val": (here, kind), "ch": ("text", "string")}, mode, stock=stock) as path:
        insert(db, name, ", ".join(f"({i}, NULL, md5('{i}') || md5('{i}a'))" for i in (1, 2, 3)), mode)
        key, = files(db, name)
        put(s3, key, {"id": (pa.int64(), [1, 2, 3]), "val": (held, [value] * 3), "ch": (pa.string(), ["x", "y", "z"])})
        insert(db, name, "(9, NULL, 'a')", mode)
        was = catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)
        done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-v", "VERBOSITY=verbose", "-d", db, "-c",
                               CHANGES["delete"].format(t=name)], text=True, capture_output=True, timeout=180)
        now = catalog("GET", path)["metadata"]["current-snapshot-id"], files(db, name)
        if done.returncode == 0:
            raise AssertionError(f"{name} stored {stored(s3, now[1]).get(1)} for {value}")
        assert now == was and "0A000" in done.stderr and "in this file, so a rewrite could" in done.stderr, (
            name, was, now, done.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stock", action="store_true", help="use the stock PostgreSQL 19 extension pair")
    stock = parser.parse_args().stock
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    failed, done = [], 0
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
            checks = [(keeps, (change,)) for change in CHANGES] + [(keeps_hidden_rows, ())]
            checks += [(refuses, (case, *what)) for case in TOO_LARGE for what in
                       (*((change, "first") for change in CHANGES), ("delete", "late"))]
            checks += [(refuses_type, (case,)) for case in OTHER_TYPES]
            for check, what in checks:
                try:
                    check(db, tables, *what, mode, s3, stock=stock)
                    done += 1
                except (AssertionError, RuntimeError) as error:
                    failed.append(f"{check.__name__} {what} {mode}: {error}")
    assert not failed, "\n".join(failed)
    print(f"cow copied values: ok, {done} checks")


if __name__ == "__main__":
    main()
