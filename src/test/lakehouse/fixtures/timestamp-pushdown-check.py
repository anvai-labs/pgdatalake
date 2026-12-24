#!/usr/bin/env python3
"""Timestamp comparisons in every layer of the reader, against a heap table.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 19). A heap table with the same rows gives each answer.

  unit    one table pair for each unit a file may count a timestamp in:
          microseconds, milliseconds and nanoseconds, all declared `timestamp`,
          and microseconds in a time zone, declared `timestamptz`; one more
          pair holds whole seconds, which pyarrow writes as milliseconds, since
          Parquet has no such unit
  spread  a unit's rows in files of three rows, with manifest bounds in
          microseconds: files are pruned
  one     the same rows in one file of row groups of three rows, without
          bounds: the statistics of a row group and the row filter decide

Pins:
  1. A timestamp column against a finite constant of its own kind reaches the
     reader: `spread` skips files, and on `one` PostgreSQL's own condition
     removes NULL rows only.
  2. Every answer equals the heap table's, for each operator in both orders,
     under two time zones and two date styles, serially, in a parallel plan and
     with scan helpers where the server has them. What the host makes of a
     nanosecond value is cut toward zero, before 1970 as after.
  3. infinity, a constant near the top of the range and a comparison of one
     kind with the other stay local: no file and no row group is skipped.
  4. A column declared `timestamp(0)` over the microseconds stays local too:
     PostgreSQL rounds each value to the second before it compares.
"""
import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "fdw_join_pruning", Path(__file__).with_name("fdw-join-pruning-check.py"))
pruning = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pruning)

EPOCH = datetime(1970, 1, 1)
MIN_I64 = -(2 ** 63)
MAX_I64 = 2 ** 63 - 1
SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")
OPS = ("=", "<", "<=", ">", ">=")
SETTINGS = ("SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; ",
            "SET TimeZone = 'Asia/Kathmandu'; SET DateStyle = 'ISO, DMY'; ")
TOP = "294276-12-31 23:59:59.999999"
LOWEST = "4713-01-01 BC 00:00:00"

# Microseconds since 1970 of the rows every unit holds that can.
COMMON = [-62_135_596_800_000_000, -2_208_988_800_000_000, -1_000_000, 0,
          946_684_800_000_000, 1_709_164_496_000_000, 253_402_300_799_000_000]
# What a file counts: stored values, and what the host makes of one.
UNITS = {
    "us": ([*COMMON, -1, 1, 946_684_800_000_001, 1_709_164_496_789_012, None], lambda v: v),
    "ms": ([v // 1000 for v in COMMON] + [-1000, 1, 946_684_800_001, 1_709_164_496_789, None],
           lambda v: v * 1000),
    "s": ([v // 1_000_000 for v in COMMON] + [-1, 1, 946_684_801, 1_709_164_530, None],
          lambda v: v * 1_000_000),
    # Nanoseconds count 292 years either way, not year 1 nor 9999.
    "ns": ([-2_208_988_800_000_000_000, MIN_I64 // 1000, -2000, -1999, -1001, -1000, -999, -1,
            None, 0, 1, 999, 1000, 1001, 1999, 2000, 1_709_164_496_000_000_000,
            1_709_164_496_789_012_345, MAX_I64 // 1000],
           lambda v: -(-v // 1000) if v < 0 else v // 1000),
}
UNITS["zoned"] = (list(UNITS["us"][0]), UNITS["us"][1])
ARROW = {"us": pa.timestamp("us"), "ms": pa.timestamp("ms"), "s": pa.timestamp("s"),
         "ns": pa.timestamp("ns"), "zoned": pa.timestamp("us", tz="UTC")}


def text(micros):
    """A literal of `micros` since 1970, in ISO form."""
    return str(EPOCH + timedelta(microseconds=micros))


def constants(unit):
    """Literals to compare with, and whether the planner may hand each to the
    reader: it does for a finite constant it can count from 1970 in 64 bits.
    Around year 1, 1970, 2000 and 9999, the ends of the range, both infinities."""
    moments = [COMMON[0], COMMON[0] + 1, COMMON[1], -1, 0, 1, COMMON[4], COMMON[4] + 1,
               COMMON[4] + 789_012, COMMON[6]]
    literals = [(text(micros), True) for micros in moments]
    # The last moment of 1 BC, and PostgreSQL's lowest timestamp.
    literals += [("0001-12-31 23:59:59.999999 BC", True), (LOWEST, True), (NEAR_TOP, True),
                 # The top of the range is a few days beyond what 64 bits hold from 1970.
                 (TOP, False), ("infinity", False), ("-infinity", False)]
    if unit == "ns":
        literals += [(text(MIN_I64 // 1000 - 1), True), (text(MAX_I64 // 1000), True)]
    return sorted(literals, key=lambda pair: (not pair[1], pair[0]))


def write(root, namespace, objects, name, fields, ice, files, groups=None):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files,
                                 row_group_size=groups)
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    tables = {}
    for unit, (stored, host) in UNITS.items():
        kind = "timestamptz" if unit == "zoned" else "timestamp"
        fields = [pruning.fid("ts", ARROW[unit], 1), pruning.fid("i", pa.int32(), 2)]
        ice = [{"id": 1, "name": "ts", "required": False, "type": kind},
               {"id": 2, "name": "i", "required": False, "type": "int"}]
        column = pa.array(stored, type=ARROW[unit])
        numbers = pa.array(range(len(stored)), type=pa.int32())
        # Files of three rows in order, each with the bounds of its rows. The
        # first holds the NULL row too, which no bound speaks for.
        known = sorted((value, number) for number, value in enumerate(stored) if value is not None)
        known[:0] = [(None, stored.index(None))]
        files = []
        for part, start in enumerate(range(0, len(known), 3)):
            rows = known[start:start + 3]
            moments = [host(value) for value, _ in rows if value is not None]
            files.append((f"p{part}.parquet",
                          [pa.array([value for value, _ in rows], type=ARROW[unit]),
                           pa.array([number for _, number in rows], type=pa.int32())],
                          ({1: pruning.enc_i64(min(moments))}, {1: pruning.enc_i64(max(moments))})))
        write(root, namespace, objects, f"spread_{unit}", fields, ice, files)
        write(root, namespace, objects, f"one_{unit}", fields, ice,
              [("one.parquet", [column, numbers], None)], groups=3)
        tables[unit] = dict(kind=kind, stored=stored, host=host)
    return objects, tables


def civil(days):
    """The year, month and day of a count of days since 1970-01-01."""
    z = days + 719468
    era = (z if z >= 0 else z - 146096) // 146097
    doe = z - era * 146097
    yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    mp = (5 * doy + 2) // 153
    month, day = (mp + 3, doy - (153 * mp + 2) // 5 + 1) if mp < 10 else (mp - 9, doy - (153 * mp + 2) // 5 + 1)
    year = yoe + era * 400 + (month <= 2)
    return year, month, day


def near_top():
    """The last moment PostgreSQL can count from 1970 in 64 bits."""
    days, rest = divmod(MAX_I64, 86_400_000_000)
    seconds, micros = divmod(rest, 1_000_000)
    hour, minute, second = (seconds // 3600, seconds % 3600 // 60, seconds % 60)
    year, month, day = civil(days)
    return f"{year:04d}-{month:02d}-{day:02d} {hour:02d}:{minute:02d}:{second:02d}.{micros:06d}"


NEAR_TOP = near_top()


def rows(db, table, predicate, plan=SERIAL, settings=SETTINGS[0]):
    statement = f"SELECT coalesce(string_agg(i::text, ',' ORDER BY i), '') FROM {table} WHERE {predicate}"
    return sql(db, settings + plan + statement)


def scan(db, table, predicate, settings):
    """Files pruned, row groups pruned, and rows PostgreSQL's own condition removed."""
    plan = json.loads(sql(db, settings + SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT i FROM {table} WHERE {predicate}"))
    node = next(n for n in pruning.iter_plans(plan[0]["Plan"]) if "Iceberg files examined" in n)
    return (int(node.get("Iceberg files pruned", 0)), int(node.get("Iceberg row groups pruned", 0)),
            int(node.get("Rows Removed by Filter", 0)))


def create(db, namespace, unit, table):
    kind = table["kind"]
    stored, host = table["stored"], table["host"]
    # A row of a zoned table is an instant: the heap table takes it in UTC,
    # whatever zone the server starts sessions in.
    zone = "+00" if kind == "timestamptz" else ""
    values = ", ".join(f"('{text(host(v))}{zone}', {i})" if v is not None else f"(NULL, {i})"
                       for i, v in enumerate(stored))
    sql(db, f"""
        CREATE TABLE heap_{unit} (ts {kind}, i int);
        INSERT INTO heap_{unit} VALUES {values};
        CREATE FOREIGN TABLE spread_{unit} (ts {kind}, i int) SERVER catalog OPTIONS (table '{namespace}.spread_{unit}');
        CREATE FOREIGN TABLE one_{unit} (ts {kind}, i int) SERVER catalog OPTIONS (table '{namespace}.one_{unit}');
    """)


def exercise(db, unit, table, settings, helpers, every):
    """Compare with the heap table under `settings`; `every` picks all constants or a few."""
    kind = table["kind"]
    other = "timestamptz" if kind == "timestamp" else "timestamp"
    total, nulls = len(table["stored"]), table["stored"].count(None)
    checked = pruned = 0
    literals = constants(unit)
    if not every:
        few = {text(COMMON[1]), text(-1), text(0), text(COMMON[4]), text(COMMON[6]), "infinity"}
        literals = [pair for pair in literals if pair[0] in few]
    for value, decided in literals:
        constant = f"'{value}'::{kind}"
        for op in OPS:
            for predicate in (f"ts {op} {constant}", f"{constant} {op} ts"):
                want = rows(db, f"heap_{unit}", predicate, settings=settings)
                for shape in ("spread", "one"):
                    got = rows(db, f"{shape}_{unit}", predicate, settings=settings)
                    assert got == want, (unit, shape, predicate, got, want)
                    checked += 1
                skipped = scan(db, f"one_{unit}", predicate, settings)
                matching = len(want.split(",")) if want else 0
                if decided:
                    # Every row PostgreSQL receives and rejects is NULL.
                    assert skipped[2] <= nulls, (unit, predicate, skipped)
                else:
                    assert skipped == (0, 0, total - matching), (unit, predicate, skipped)
            # Files are skipped where the bounds of a file exclude it.
            pruned += scan(db, f"spread_{unit}", f"ts {op} {constant}", settings)[0] > 0
    assert pruned > len(literals), ("files were rarely pruned", unit, pruned)

    moment, late = text(COMMON[4]), text(COMMON[6])
    # The last three have no condition the reader may decide.
    mixed = [
        f"ts BETWEEN '{moment}'::{kind} AND '{late}'::{kind}",
        f"ts >= '{moment}'::{kind} AND i < 9",
        f"ts >= '{LOWEST}'::{kind} AND ts < '{late}'::{kind}",
        f"ts <> '{moment}'::{kind}",
        f"ts < '{moment}'::{kind} OR i = 13",
        "ts IS NULL",
        f"ts = NULL::{kind}",
        # The other kind goes through the session's time zone.
        f"ts < '2000-01-01 00:00'::{other}",
        f"'2024-02-29 12:00'::{other} >= ts",
    ]
    plans = [SERIAL, PARALLEL] + ([SERIAL + "SET lakehouse.scan_helpers = 4; "] if helpers else [])
    for number, predicate in enumerate(mixed):
        want = rows(db, f"heap_{unit}", predicate, settings=settings)
        for plan in plans:
            for shape in ("spread", "one"):
                got = rows(db, f"{shape}_{unit}", predicate, plan, settings)
                assert got == want, (unit, shape, predicate, got, want)
                checked += 1
        if number >= 7:
            assert scan(db, f"one_{unit}", predicate, settings)[:2] == (0, 0), (unit, predicate)
    return checked


def rounded(db, namespace, table):
    """A column declared with fewer digits than it stores: PostgreSQL rounds
    every value before it compares, so none of its comparisons may skip a
    file, a row group or a row. The heap twin is declared the same way."""
    stored, host = table["stored"], table["host"]
    values = ", ".join(f"('{text(host(v))}', {n})" if v is not None else f"(NULL, {n})"
                       for n, v in enumerate(stored))
    sql(db, f"""
        CREATE FOREIGN TABLE rounded_us (ts timestamp(0), i int) SERVER catalog OPTIONS (table '{namespace}.one_us');
        CREATE TABLE heap_rounded_us (ts timestamp(0), i int);
        INSERT INTO heap_rounded_us VALUES {values};
    """)
    total = len(stored)
    checked = 0
    for value in ("0001-01-01 00:00:00", "0001-01-01 00:00:00.000001", "1969-12-31 23:59:59",
                  "1970-01-01 00:00:00", "2000-01-01 00:00:00", "9999-12-31 23:59:59"):
        for op in OPS:
            for predicate in (f"ts {op} TIMESTAMP '{value}'", f"TIMESTAMP '{value}' {op} ts"):
                want = rows(db, "heap_rounded_us", predicate)
                got = rows(db, "rounded_us", predicate)
                assert got == want, (predicate, got, want)
                checked += 1
                matching = len(want.split(",")) if want else 0
                assert scan(db, "rounded_us", predicate, SETTINGS[0]) == (0, 0, total - matching), predicate
    return checked


if __name__ == "__main__":
    name = f"moments_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            objects, tables = build(Path(directory), name)
            with pruning.delayed_origins(objects, {}) as (endpoint, _calls):
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """)
                helpers = sql(name, "SELECT count(*) FROM pg_settings WHERE name = 'lakehouse.scan_helpers'").strip() == "1"
                for unit, table in tables.items():
                    create(name, name, unit, table)
                checked = sum(exercise(name, unit, table, settings, helpers, every)
                              for settings, every in ((SETTINGS[0], True), (SETTINGS[1], False))
                              for unit, table in tables.items())
                checked += rounded(name, name, tables["us"])
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "timestamp-pushdown", "answers_checked": checked,
                      "near_top": NEAR_TOP, "all_checks_passed": True}), flush=True)
