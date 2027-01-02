#!/usr/bin/env python3
"""The uuid, time and wide decimal columns of a file, in the types that show them.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 17, 18 and 19). Python computes each answer from what PyArrow reads
back from the files.

  wide    three files of several row groups with NULLs: a uuid, a time and
          decimals of scale 0, 2, 18 and 38. The decimals of the first file fit
          64 bits, those of the second do now and then, and of the last seldom
  beyond  times outside a day, and the decimals at both ends, in live rows, each
          in a row group of its own, so that no other value sends it to the text

Pins:
  1. A uuid reads as uuid and text, a time as time, time(0) to time(6),
     interval and text, a decimal as numeric with and without a typmod, double
     precision and text, with equal answers in a serial plan, in a parallel one
     and with scan helpers.
  2. A numeric has the digits, the scale and the stored form that numeric_in
     gives the text. A typmod of another scale rounds as it does there.
  3. Conditions, DISTINCT, GROUP BY, ORDER BY and joins give the same answers.
  4. A live time outside a day and a decimal past its typmod raise the error of
     the type's input function, and a deleted row with one raises none.
"""
import json
import os
import sys
from decimal import Context, Decimal
from functools import reduce
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
import embedded_reader_fixture  # noqa: E402
from pushdown_fixture import fixture  # noqa: E402

SCALES = [0, 2, 18, 38]
DECIMALS = [f"d{scale}" for scale in SCALES]
embedded_reader_fixture.ARROW_TYPES.update({"uuid": pa.binary(16), "time": pa.time64("us")} | {
    f"decimal(38, {scale})": pa.decimal128(38, scale) for scale in SCALES})
FIELDS = [{"id": i, "name": name, "type": kind, "required": False} for i, (name, kind) in enumerate(
    [("id", "int"), ("u", "uuid"), ("t", "time")]
    + [(f"d{scale}", f"decimal(38, {scale})") for scale in SCALES] + [("few", "decimal(38, 2)")], 1)]
ROWS, GROUP, DAY = 2600, 700, 86_400_000_000
NINES = 10**38 - 1
MIXED = 0x0123456789ABCDEF00FF102030405060
UUIDS = [0, (1 << 128) - 1, MIXED, 1, 1 << 127]
TIMES = [0, DAY - 1, DAY, 1, 499_999, 500_000, DAY - 500_000, DAY - 500_001, 43_200_000_005, 3_723_045_000]
FIT = [0, 1, -1, 10**18 - 1, 10**18, 10**18 + 1, -10**18, 9999, 10000, (1 << 63) - 1, -(1 << 63)]
WIDE = [1 << 63, -(1 << 63) - 1, 10**19, NINES, -NINES, 10**37, 10**20 + 1, -(10**36), 1 << 64, 10**18 * 12345]
# Positions in each file, one in a row group of its own among them.
DELETED = [0, 5, 699, 700, 2599]
EXACT = Context(prec=80)
SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")


def scaled(unscaled, scale):
    return Decimal(unscaled).scaleb(-scale, EXACT)


def unscaled(part, number):
    """Some 1 to 38 digits, which fit 64 bits in the first file."""
    mixed = pow(number + 7, 9, 10**38 - 57) * (-1 if number % 3 == 0 else 1)
    if part == 0:
        return FIT[number % 40] if number % 40 < len(FIT) else mixed // 10**20
    if number % 4 < 3 * (2 - part):
        return FIT[number % len(FIT)]
    edge = number // 4 % 30
    return WIDE[edge] if edge < len(WIDE) else int(mixed / 10 ** (number % 20))


def row(part, position):
    """One row of `wide`. A deleted one holds what no column may show."""
    number = part * ROWS + position
    if position in DELETED:
        return (number, b"\x55" * 16, [-1, DAY + 1, 1 << 62, -DAY, -(1 << 62)][DELETED.index(position)],
                *(scaled(NINES, scale) for scale in SCALES), scaled(NINES, 2))
    spread = number * 2654435761 * 11400714819323198485 % (1 << 128)
    value = unscaled(part, number)
    return (number,
            None if number % 7 == 3 else (UUIDS[number % 50] if number % 50 < 5 else spread).to_bytes(16, "big"),
            None if number % 11 == 4 else TIMES[number % 30] if number % 30 < len(TIMES) else spread % DAY,
            *(None if number % 13 == scale % 13 else scaled(value, scale) for scale in SCALES),
            None if number % 17 == 6 else scaled(value % 10**20, 2))


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    ends = [(NINES, NINES), (-NINES, -NINES), (10**20, 10**20 - 1), (-(10**20), 1 - 10**20), (0, 0), (None, None)]
    beyond = [(i, None, time, *(None if wide is None else scaled(wide, scale) for scale in SCALES),
               None if few is None else scaled(few, 2))
              for i, (time, (wide, few)) in enumerate(zip([-1, DAY + 1, -DAY, 1 << 62, DAY, None], ends), 1)]
    tables = {"wide": [[row(part, i) for i in range(ROWS)] for part in range(3)], "beyond": [beyond]}
    for name, files in tables.items():
        location = f"s3://warehouse/{namespace}/{name}"
        vector = {
            "table": {"table_uuid": str(uuid4()), "snapshot_id": "7", "schema_id": 1, "ref": "main",
                      "format_version": 2, "partition_spec": []},
            "schema": FIELDS,
            "data_files": [{"id": f"part-{i}.parquet", "physical_fields": FIELDS, "data_sequence_number": 1,
                            "row_group_size": 1 if name == "beyond" else GROUP, "rows": rows} for i, rows in enumerate(files)],
            "position_deletes": [] if name == "beyond" else [
                {"data_file": f"part-{i}.parquet", "positions": DELETED, "data_sequence_number": 2}
                for i in range(len(files))],
            "equality_deletes": [],
        }
        pointer = embedded_reader_fixture.materialize(vector, root / name, location)
        for path in (root / name).rglob("*"):
            if path.is_file():
                objects[f"/warehouse/{namespace}/{name}/{path.relative_to(root / name)}"] = path.read_bytes()
        objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata/{pointer.name}",
            "metadata": json.loads(pointer.read_text())}).encode()

    # What the files hold, and not what was asked of the writer.
    live = []
    for part in range(3):
        file = pq.ParquetFile(root / "wide" / "data" / f"part-{part}.parquet")
        assert [file.schema.column(i).physical_type for i in range(8)] == (
            ["INT32", "FIXED_LEN_BYTE_ARRAY", "INT64"] + ["FIXED_LEN_BYTE_ARRAY"] * 5)
        assert file.num_row_groups == 4
        table = file.read()
        columns = [table[f["name"]].cast("int64") if f["name"] == "t" else table[f["name"]] for f in FIELDS]
        rows = list(zip(*(column.to_pylist() for column in columns)))
        assert [rows[i][2] for i in DELETED] == [-1, DAY + 1, 1 << 62, -DAY, -(1 << 62)]
        alive = [r for i, r in enumerate(rows) if i not in DELETED]
        wide = sum(r[3] is not None and not -(1 << 63) <= r[3] < 1 << 63 for r in alive)
        assert wide == 0 if part == 0 else 200 < wide < 2400, (part, wide)
        live += alive
    return objects, live


def lines(db, settings, table, columns, where="true"):
    parts = ", ".join(f"coalesce(({c})::text, '-')" for c in columns)
    return db.scalar(settings, f"SELECT string_agg(concat_ws('|', {parts}), E'\\n' ORDER BY id) "
                               f"FROM {table} WHERE {where}").split("\n")


def shown(rows, *formats):
    return ["|".join("-" if r[i] is None else str(f(r[i])) for i, f in formats) for r in rows]


def refused(db, settings, query, code, message, detail=None):
    import psycopg2

    try:
        db.scalar(settings, query)
    except psycopg2.Error as error:
        found = (error.pgcode, error.diag.message_primary, error.diag.message_detail)
        assert found == (code, message, detail), (query, found)
    else:
        raise AssertionError(f"no error: {query}")


def digits(value):
    return format(value, "f")


def rounded(scale):
    """numeric(38, scale) and round(): half away from zero."""
    def text(value):
        value = value.quantize(Decimal(1).scaleb(-scale), "ROUND_HALF_UP", EXACT)
        return digits(value or abs(value))      # no negative zero
    return text


def micros(precision):
    unit = 10 ** (6 - precision)
    return lambda time: (time + unit // 2) // unit * unit


def check(db, live):
    def table(name, source, columns):
        db.cursor.execute(f"CREATE FOREIGN TABLE {name} (id integer, {columns}) SERVER catalog "
                          f"OPTIONS (table '{db.name}.{source}', snapshot_id '7')")

    def decimals(kind):
        return ", ".join(f"d{scale} {kind.format(scale)}" for scale in SCALES)

    table("plain", "wide", f"u uuid, t time, {decimals('numeric')}, few numeric")
    table("exact", "wide", f"u uuid, t time(6), {decimals('numeric(38, {})')}, few numeric(20, 2)")
    table("as_text", "wide", f"u text, t text, {decimals('text')}, few text")
    table("other", "wide", "u varchar(36), t interval, d0 double precision, d2 numeric(38, 1), "
                           "d18 numeric(38, 4), d38 numeric(38, 20), few numeric(30, 5)")
    for precision in range(6):
        table(f"time{precision}", "wide", f"t time({precision})")
    for name, kind in [("beyond", "numeric(38, 2)"), ("beyond_few", "numeric(20, 2)"), ("beyond_half", "numeric(20, 1)")]:
        table(name, "beyond", f"t time, d2 numeric(38, 2), d38 numeric, few {kind}")
    table("beyond_text", "beyond", "t text, few text")
    settings = [SERIAL, PARALLEL]
    db.cursor.execute("SELECT count(*) FROM pg_settings WHERE name = 'lakehouse.scan_helpers'")
    if db.cursor.fetchone() == (1,):
        settings.append(SERIAL + "SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ")
        for name in ("plain", "exact", "as_text"):
            plan = db.scalar(settings[-1], f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {name}")[0]["Plan"]
            assert plan.get("Lakehouse Helpers Started", 0) > 0, plan

    def uuid(value):
        return UUID(bytes=value)

    clock = "(extract(epoch FROM t) * 1000000)::bigint"
    numbers = [(3 + i, digits) for i in range(5)]
    as_stored = shown(live, (0, int), (1, uuid), (2, int), *numbers)
    for how in settings:
        for name in ("plain", "exact"):
            assert lines(db, how, name, ["id", "u", clock, *DECIMALS, "few"]) == as_stored, (how, name)
            # The stored form is the one that numeric_in makes of the text.
            for column in [*DECIMALS, "few"]:
                assert db.scalar(how, f"""SELECT count(*) FROM (SELECT {column} AS a, {column}::text::numeric AS b
                    FROM {name} OFFSET 0) v WHERE numeric_send(a) <> numeric_send(b)
                    OR pg_column_size(a) <> pg_column_size(b) OR scale(a) <> scale(b)""") == 0, (how, name, column)
        text = ["t::time - time '00:00'" if c == "t" else c for c in ["u", *DECIMALS, "few"]]
        assert lines(db, how, "as_text", text) == shown(live, (1, uuid), *numbers), how
        assert lines(db, how, "as_text", ["t"]) == shown(
            live, (2, lambda v: f"{v // 3600000000:02}:{v // 60000000 % 60:02}:{v // 1000000 % 60:02}.{v % 1000000:06}"))
        assert lines(db, how, "other", ["u", clock, "d2", "d18", "d38", "few"]) == shown(
            live, (1, uuid), (2, int), (4, rounded(1)), (5, rounded(4)), (6, rounded(20)), (7, rounded(5))), how
        assert lines(db, how, "other", ["encode(float8send(d0), 'hex')"]) == lines(
            db, how, "plain", ["encode(float8send(d0::float8), 'hex')"]), how
        for precision in range(6):
            assert lines(db, how, f"time{precision}", [clock]) == shown(live, (2, micros(precision))), (how, precision)

        # Conditions, groups, orders and joins on the same columns.
        for condition, column, test in [
                ("u = '00000000-0000-0000-0000-000000000000'", 1, lambda v: v == bytes(16)),
                ("u > 'ffffffff-ffff-ffff-ffff-fffffffffffe'", 1, lambda v: v == b"\xff" * 16),
                (f"u IN ('{UUID(int=MIXED)}', '{UUID(int=1)}')", 1, lambda v: int.from_bytes(v, "big") in (MIXED, 1)),
                ("t = '24:00'", 2, lambda v: v == DAY), ("t < '00:00:00.000002'", 2, lambda v: v < 2),
                ("t BETWEEN '12:00' AND '12:00:01'", 2, lambda v: DAY // 2 <= v <= DAY // 2 + 1000000),
                ("d0 = 9223372036854775808", 3, lambda v: v == 1 << 63), ("d0 > 1e37", 3, lambda v: v > 10**37),
                ("d2 < -999999999999999999999999999999999999", 4, lambda v: v < -(10**36 - 1)),
                ("d18 = 1", 5, lambda v: v == 1), ("d38 = 0", 6, lambda v: v == 0)]:
            expected = [str(r[0]) for r in live if r[column] is not None and test(r[column])]
            assert expected, condition
            for name in ("plain", "exact"):
                assert lines(db, how, name, ["id"], condition) == expected, (how, name, condition)
        for column, name in enumerate(["u", "t", *DECIMALS], 1):
            values = [r[column] for r in live if r[column] is not None]
            assert db.scalar(how, f"SELECT count(DISTINCT {name}) FROM exact") == len(set(values)), (how, name)
            assert db.scalar(how, f"SELECT count(*) FROM (SELECT {name} FROM exact GROUP BY {name}) g") == (
                len(set(values)) + 1), (how, name)
            first = db.scalar(how, f"SELECT {name}::text FROM exact WHERE {name} IS NOT NULL "
                                   f"ORDER BY {name} DESC, id LIMIT 1")
            assert first == {1: str(uuid(max(values))) if column == 1 else None,
                             2: "24:00:00"}.get(column) or digits(max(values)), (how, name)
            total = sum(values.count(v) ** 2 for v in set(values[:40]))
            picked = ", ".join(f"'{uuid(v) if column == 1 else v}'" for v in set(values[:40]))
            if column != 2:
                assert db.scalar(how, f"SELECT count(*) FROM exact a JOIN plain b USING ({name}) "
                                      f"WHERE {name} IN ({picked})") == total, (how, name)
        for name in DECIMALS:
            values = [r[3 + DECIMALS.index(name)] for r in live]
            total = reduce(EXACT.add, (v for v in values if v is not None))
            assert db.scalar(how, f"SELECT sum({name})::text FROM exact") == digits(total), (how, name)

        for ident, code, message in [
                (2, "22008", 'date/time field value out of range: "24:00:00.000001"'),
                (3, "22009", 'time zone displacement out of range: "-24:00:00.000000"'),
                (4, "22008", 'date/time field value out of range: "1281023894:00:27.387904"')]:
            refused(db, how, f"SELECT t FROM beyond WHERE id = {ident}", code, message)
            assert db.scalar(how, f"SELECT count(t) FROM beyond_text WHERE id = {ident}") == 1
        assert lines(db, how, "beyond", ["t"], "id >= 5") == ["24:00:00", "-"], how
        # The input function takes the sign in "00:00:00.-00001" for a time zone.
        assert lines(db, how, "beyond", ["t"], "id = 1") == ["00:00:00"], how
        for ident in (1, 2):
            refused(db, how, f"SELECT few FROM beyond_few WHERE id = {ident}", "22003", "numeric field overflow",
                    "A field with precision 20, scale 2 must round to an absolute value less than 10^18.")
        assert lines(db, how, "beyond_few", ["few"], "id >= 3") == [
            "999999999999999999.99", "-999999999999999999.99", "0.00", "-"], how
        assert lines(db, how, "beyond_half", ["few"], "id >= 3") == [
            "1000000000000000000.0", "-1000000000000000000.0", "0.0", "-"], how
        assert lines(db, how, "beyond", ["d2", "d38", "few"], "id < 3") == [
            f"{sign}{'9' * 36}.99|{sign}0.{'9' * 38}|{sign}{'9' * 36}.99" for sign in ("", "-")], how


def main():
    with fixture("wide_kinds", build) as (db, (live,)):
        db.cursor.execute("SET datestyle = 'ISO, YMD'")
        check(db, live)
    print("wide kinds passed")


if __name__ == "__main__":
    main()
