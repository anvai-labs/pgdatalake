#!/usr/bin/env python3
"""The int, float and date columns of a file, in every type that can show them.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 17, 18 and 19). Python computes each answer from what PyArrow reads
back from the files.

  numbers   three files of several row groups with NULLs: an int over its whole
            range, an int that fits smallint but for deleted rows, a float of
            many bit patterns and a date from PostgreSQL's first day to its last
  beyond    an int past smallint and a date past either end, in live rows

Pins:
  1. An int reads as integer, bigint, smallint, numeric and text, a float as
     real, double precision and text, and a date as date and text, with equal
     answers in a serial plan, in a parallel one and with scan helpers.
  2. Every NaN of a float is the one NaN of real. Double precision keeps the
     sign and the payload of each.
  3. Conditions, DISTINCT, GROUP BY and a join of an integer to a bigint give
     the same answers.
  4. A value past smallint and a date out of range raise the same error as
     before, the live row's own, and a deleted row with one raises none.
"""
import json
import os
import struct
import sys
from uuid import uuid4

import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import materialize  # noqa: E402
from pushdown_fixture import fixture  # noqa: E402

FIRST_DAY, LAST_DAY = -2440588, 2145042905      # 4714-11-24 BC and 5874897-12-31
FIELDS = [{"id": i, "name": name, "type": kind, "required": False} for i, (name, kind) in enumerate(
    [("id", "int"), ("n", "int"), ("small", "int"), ("f", "float"), ("d", "date")], 1)]
ROWS, GROUP = 2600, 700
# Zero, the ends of the subnormals and of the numbers, infinity and two NaNs.
FLOATS = [0x0, 0x1, 0x7fffff, 0x800000, 0x3dcccccd, 0x4b800001, 0x7f7fffff, 0x7f800000, 0x7fc00000, 0x7fd23456]
FLOATS += [bits | 1 << 31 for bits in FLOATS]
INTS = [-(1 << 31), (1 << 31) - 1, 0, -1, 1, 1 << 16, -(1 << 16) - 1]
SMALL = [-(1 << 15), (1 << 15) - 1, 0, -1]
DAYS = [FIRST_DAY, LAST_DAY, 0, -1, 10957, 10956, -719162]
# Positions in each file, one in a row group of its own among them.
DELETED = [0, 5, 699, 700, 2599]
SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")


def real(bits):
    return struct.unpack("<f", struct.pack("<I", bits))[0]


def row(number, position):
    """One row of `numbers`. A deleted one holds what no column may show."""
    mixed = number * 2654435761 % (1 << 32)     # every bit varies, and none is random
    if position in DELETED:
        return (number, mixed - (1 << 31), 40000, real(0x3fc00000), LAST_DAY + 1)
    bits = FLOATS[number % 64] if number % 64 < len(FLOATS) else mixed
    if bits & 0x7fffffff > 0x7f800000:
        bits |= 0x400000                        # Python has no signalling NaN
    return (number,
            None if number % 7 == 3 else INTS[number % 50] if number % 50 < len(INTS) else mixed - (1 << 31),
            None if number % 11 == 4 else SMALL[number % 30] if number % 30 < len(SMALL) else mixed % 65536 - 32768,
            None if number % 13 == 5 else real(bits),
            None if number % 17 == 6 else DAYS[number % 40] if number % 40 < len(DAYS) else mixed % 60000 - 30000)


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    beyond = [(1, 1, 32768, 1.5, 1), (2, 2, -32769, None, None), (3, 3, (1 << 31) - 1, 2.5, LAST_DAY + 1),
              (4, 4, -(1 << 31), 0.5, FIRST_DAY - 1), (5, 5, 32767, 0.25, LAST_DAY), (6, 6, -32768, -0.5, FIRST_DAY)]
    tables = {
        "numbers": [[row(part * ROWS + i, i) for i in range(ROWS)] for part in range(3)],
        "beyond": [beyond],
    }
    for name, files in tables.items():
        location = f"s3://warehouse/{namespace}/{name}"
        vector = {
            "table": {"table_uuid": str(uuid4()), "snapshot_id": "7", "schema_id": 1, "ref": "main",
                      "format_version": 2, "partition_spec": []},
            "schema": FIELDS,
            "data_files": [{"id": f"part-{i}.parquet", "physical_fields": FIELDS, "data_sequence_number": 1,
                            "row_group_size": GROUP, "rows": rows} for i, rows in enumerate(files)],
            "position_deletes": [] if name == "beyond" else [
                {"data_file": f"part-{i}.parquet", "positions": DELETED, "data_sequence_number": 2}
                for i in range(len(files))],
            "equality_deletes": [],
        }
        pointer = materialize(vector, root / name, location)
        for path in (root / name).rglob("*"):
            if path.is_file():
                objects[f"/warehouse/{namespace}/{name}/{path.relative_to(root / name)}"] = path.read_bytes()
        objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata/{pointer.name}",
            "metadata": json.loads(pointer.read_text())}).encode()

    # What the files hold, and not what was asked of the writer.
    live = []
    for part in range(3):
        file = pq.ParquetFile(root / "numbers" / "data" / f"part-{part}.parquet")
        assert [file.schema.column(i).physical_type for i in range(5)] == ["INT32"] * 3 + ["FLOAT", "INT32"]
        assert file.num_row_groups == 4
        table = file.read()
        days = table["d"].cast("int32").to_pylist()
        rows = list(zip(*(table[name].to_pylist() for name in ("id", "n", "small", "f")), days))
        assert all(rows[i][2] == 40000 and rows[i][4] == LAST_DAY + 1 for i in DELETED)
        live += [r for i, r in enumerate(rows) if i not in DELETED]
    return objects, live


def real_hex(value):
    return "7fc00000" if value != value else struct.pack(">f", value).hex()


def lines(db, settings, table, columns, where="true"):
    parts = ", ".join(f"coalesce(({c})::text, '-')" for c in columns)
    return db.scalar(settings, f"SELECT string_agg(concat_ws('|', {parts}), E'\\n' ORDER BY id) "
                               f"FROM {table} WHERE {where}").split("\n")


def shown(rows, *formats):
    return ["|".join("-" if r[i] is None else str(f(r[i])) for i, f in formats) for r in rows]


def refused(db, settings, query, code, message):
    import psycopg2

    try:
        db.scalar(settings, query)
    except psycopg2.Error as error:
        assert (error.pgcode, error.diag.message_primary) == (code, message), (query, error)
    else:
        raise AssertionError(f"no error: {query}")


def check(db, live):
    def table(name, source, columns):
        db.cursor.execute(f"CREATE FOREIGN TABLE {name} ({columns}) SERVER catalog "
                          f"OPTIONS (table '{db.name}.{source}', snapshot_id '7')")

    table("stored", "numbers", "id integer, n integer, small smallint, f real, d date")
    table("widened", "numbers", "id bigint, n bigint, small integer, f double precision, d date")
    table("converted", "numbers", "id integer, n numeric, small text, f text, d text")
    table("beyond", "beyond", "id integer, small smallint, d date")
    table("beyond_wide", "beyond", "id integer, small bigint, d text")
    settings = [SERIAL, PARALLEL]
    db.cursor.execute("SELECT count(*) FROM pg_settings WHERE name = 'lakehouse.scan_helpers'")
    if db.cursor.fetchone() == (1,):
        settings.append(SERIAL + "SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ")

    assert sum(r[3] is not None and r[3] != r[3] for r in live) > 100
    days = "d - date '1970-01-01'"
    as_stored = shown(live, (0, int), (1, int), (2, int), (3, real_hex), (4, int))
    as_double = shown(live, (0, int), (1, int), (2, int), (3, lambda v: struct.pack(">d", v).hex()), (4, int))
    for how in settings:
        assert lines(db, how, "stored", ["id", "n", "small", "encode(float4send(f), 'hex')", days]) == as_stored, how
        assert lines(db, how, "widened", ["id", "n", "small", "encode(float8send(f), 'hex')", days]) == as_double, how
        assert lines(db, how, "converted", ["n", "small"]) == shown(live, (1, int), (2, int)), how
        # The text of a date and of a float reads back as the same value.
        assert lines(db, how, "converted", ["encode(float8send(f::float8), 'hex')", "d::date - date '1970-01-01'"],
                     "f <> 'NaN' OR f IS NULL") == [
            line.split("|", 3)[3] for line, r in zip(as_double, live) if r[3] is None or r[3] == r[3]], how
        assert db.scalar(how, "SELECT string_agg(DISTINCT f, ',') FROM converted WHERE f = 'NaN'") == "NaN"
        assert db.scalar(how, "SELECT min(d) || ' ' || max(d) FROM stored") == "4714-11-24 BC 5874897-12-31"

        # Conditions, groups and joins on the same columns.
        for condition, column, test in [
                ("n = -2147483648", 1, lambda v: v == -(1 << 31)), ("n > 2147483646", 1, lambda v: v == (1 << 31) - 1),
                ("small <= -32768", 2, lambda v: v == -(1 << 15)), ("small >= 32767", 2, lambda v: v == (1 << 15) - 1),
                ("d < '1970-01-01'", 4, lambda v: v < 0), ("d = '1970-01-01'", 4, lambda v: v == 0),
                ("f = 0", 3, lambda v: v == 0), ("f = 'NaN'", 3, lambda v: v != v)]:
            expected = [str(r[0]) for r in live if r[column] is not None and test(r[column])]
            assert expected, condition
            for name in ("stored", "widened"):
                assert lines(db, how, name, ["id"], condition) == expected, (how, name, condition)
        known = [r[1] for r in live if r[1] is not None]
        small = [r[2] for r in live if r[2] is not None]
        for name in ("stored", "widened"):
            assert db.scalar(how, f"SELECT count(DISTINCT n) || ' ' || sum(n) || ' ' || count(DISTINCT small) "
                                  f"|| ' ' || sum(small) FROM {name}") == (
                f"{len(set(known))} {sum(known)} {len(set(small))} {sum(small)}"), (how, name)
            assert db.scalar(how, f"SELECT count(*) FROM (SELECT small FROM {name} GROUP BY small) g") == (
                len(set(small)) + 1), (how, name)
        pairs = {value: small.count(value) for value in SMALL}
        assert db.scalar(how, "SELECT count(*) FROM stored a JOIN widened b ON a.small = b.small "
                              "WHERE a.small IN (-32768, 32767, 0, -1)") == sum(n * n for n in pairs.values()), how

        for ident, value in [(1, 32768), (2, -32769), (3, (1 << 31) - 1), (4, -(1 << 31))]:
            refused(db, how, f"SELECT small FROM beyond WHERE id = {ident}", "22003",
                    f'value "{value}" is out of range for type smallint')
            assert db.scalar(how, f"SELECT small FROM beyond_wide WHERE id = {ident}") == value
        for ident in (3, 4):
            refused(db, how, f"SELECT d FROM beyond WHERE id = {ident}", "22008",
                    'lakehouse: date value out of range for column "d"')
        # A row beside them is read.
        assert lines(db, how, "beyond", ["small", "d"], "id >= 5") == [
            "32767|5874897-12-31", "-32768|4714-11-24 BC"], how
        assert lines(db, how, "beyond", ["d"], "id < 3") == ["1970-01-02", "-"], how


def main():
    with fixture("narrow_kinds", build) as (db, (live,)):
        db.cursor.execute("SET datestyle = 'ISO, YMD'")
        check(db, live)
    print("narrow kinds passed")


if __name__ == "__main__":
    main()
