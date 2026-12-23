#!/usr/bin/env python3
"""Date comparisons in every layer of the reader, against a heap table.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 19). A heap table with the same rows gives each answer.

  spread  one file per range of days, with manifest bounds: files are pruned
  one     the same rows in one file, one row group: the row filter decides alone
  other   a timestamp field read by a date constant and a string field declared
          as date: no layer may decide for them

Pins:
  1. A date column against a finite date constant reaches the reader: `spread`
     skips files, and on `one` PostgreSQL's own condition removes only rows
     whose date is NULL.
  2. infinity, a timestamp or timestamptz constant, and a timestamp or
     timestamptz column against a date constant stay local. Such a column over
     the date field of `spread` skips no file.
  3. Every answer equals the heap table's, with days before 1970 and before
     2000, year 1 and year 9999 among them, serial and in a parallel plan.
"""
import importlib.util
import json
import os
import sys
from datetime import date, datetime, timedelta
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

EPOCH = date(1970, 1, 1)
# Days since 1970: around both epochs, a leap day, and the ends PostgreSQL and
# Python both write.
RANGES = [
    [-719162, -719161],
    [-25567, -366, -2],
    [-1, 0, 1, None],
    [10956, 10957, 10958, 11016],
    [20000, 20001, None],
    [2932895, 2932896],
]
SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")
OPS = ("=", "<", "<=", ">", ">=")


def write(root, namespace, objects, name, fields, ice, files):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files)
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    fields = [pruning.fid("d", pa.date32(), 1), pruning.fid("i", pa.int32(), 2)]
    ice = [{"id": 1, "name": "d", "required": False, "type": "date"},
           {"id": 2, "name": "i", "required": False, "type": "int"}]
    number, files = 0, []
    for part, days in enumerate(RANGES):
        known = [day for day in days if day is not None]
        files.append((f"p{part}.parquet", [pa.array(days, type=pa.date32()),
                                         pa.array(range(number, number + len(days)), type=pa.int32())],
                      ({1: pruning.enc_i32(min(known))}, {1: pruning.enc_i32(max(known))})))
        number += len(days)
    write(root, namespace, objects, "spread", fields, ice, files)
    days = [day for part in RANGES for day in part]
    write(root, namespace, objects, "one", fields, ice,
          [("one.parquet", [pa.array(days, type=pa.date32()), pa.array(range(len(days)), type=pa.int32())], None)])
    other = [pruning.fid("ts", pa.timestamp("us"), 1), pruning.fid("s", pa.string(), 2),
             pruning.fid("i", pa.int32(), 3)]
    other_ice = [{"id": 1, "name": "ts", "required": False, "type": "timestamp"},
                 {"id": 2, "name": "s", "required": False, "type": "string"},
                 {"id": 3, "name": "i", "required": False, "type": "int"}]
    middle = [day for day in days if day is not None and -30000 < day < 30000]
    stamps = [datetime(1970, 1, 1) + timedelta(days=day, hours=5) for day in middle]
    write(root, namespace, objects, "other", other, other_ice,
          [("other.parquet", [pa.array(stamps, type=pa.timestamp("us")),
                              pa.array([str(EPOCH + timedelta(days=day)) for day in middle]),
                              pa.array(range(len(middle)), type=pa.int32())], None)])
    return objects, days, middle, stamps


def literal(day):
    return "NULL" if day is None else f"'{EPOCH + timedelta(days=day)}'"


def rows(db, table, predicate, plan=SERIAL):
    return sql(db, plan + f"SELECT coalesce(string_agg(i::text, ',' ORDER BY i), '') FROM {table} WHERE {predicate}")


def scan(db, table, predicate):
    """Files pruned, and rows PostgreSQL's own condition removed."""
    plan = json.loads(sql(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT i FROM {table} WHERE {predicate}"))
    node = next(n for n in pruning.iter_plans(plan[0]["Plan"]) if "Iceberg files examined" in n)
    return int(node.get("Iceberg files pruned", 0)), int(node.get("Rows Removed by Filter", 0))


def exercise(db, endpoint, namespace, days, middle, stamps):
    values = ", ".join(f"({literal(day)}, {i})" for i, day in enumerate(days))
    others = ", ".join(f"('{stamp}', {literal(day)}, {i})" for i, (stamp, day) in enumerate(zip(stamps, middle)))
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE spread (d date, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE FOREIGN TABLE one (d date, i int) SERVER catalog OPTIONS (table '{namespace}.one');
        CREATE FOREIGN TABLE stamped (ts timestamp, i int) SERVER catalog OPTIONS (table '{namespace}.other');
        CREATE FOREIGN TABLE texted (s date, i int) SERVER catalog OPTIONS (table '{namespace}.other');
        CREATE FOREIGN TABLE midnight (d timestamp, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE FOREIGN TABLE zoned (d timestamptz, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE TABLE heap (d date, i int); INSERT INTO heap VALUES {values};
        CREATE TABLE heap_other (ts timestamp, s date, i int); INSERT INTO heap_other VALUES {others};
    """)
    nulls = days.count(None)
    checked = pushed = 0
    known = sorted({day for day in days if day is not None})
    constants = sorted({day + step for day in known for step in (-1, 0, 1) if -719162 <= day + step <= 2932896})
    for day in constants:
        for op in OPS:
            for predicate in (f"d {op} {literal(day)}::date", f"{literal(day)}::date {op} d"):
                want = rows(db, "heap", predicate)
                for table in ("spread", "one"):
                    got = rows(db, table, predicate)
                    assert got == want, (table, predicate, got, want)
                checked += 2
            pruned, removed = scan(db, "spread", f"d {op} {literal(day)}")
            local = scan(db, "one", f"d {op} {literal(day)}")[1]
            # None at all where the statistics exclude the only row group.
            possible = rows(db, "heap", f"d {op} {literal(day)}") != ""
            assert local == nulls or local == 0 and not possible, (
                "the row filter left more than the NULLs", op, literal(day), local)
            pushed += pruned > 0
    assert pushed > len(constants), ("files were rarely pruned", pushed)
    for predicate in ("d BETWEEN '1969-12-31' AND '2000-01-01'", "d > '1970-01-01' AND i < 9", "d <> '1970-01-01'",
                      "d < '2000-01-01' OR i = 13", "d IS NULL", "d = NULL::date", "d >= '4713-01-01 BC'"):
        for plan in (SERIAL, PARALLEL):
            for table in ("spread", "one"):
                assert rows(db, table, predicate, plan) == rows(db, "heap", predicate), (table, predicate, plan)
                checked += 1

    # What stays local: PostgreSQL removes every row it rejects itself.
    for predicate in ("d < 'infinity'", "d > '-infinity'", "d = 'infinity'", "d < '2000-01-01 12:00'::timestamp",
                      "d >= '1970-01-01 00:00+00'::timestamptz"):
        want = rows(db, "heap", predicate)
        for table in ("spread", "one"):
            assert rows(db, table, predicate) == want, (table, predicate)
            pruned, removed = scan(db, table, predicate)
            assert (pruned, removed) == (0, len(days) - len(want.split(",") if want else [])), (table, predicate)
            checked += 1
    for table, column in (("stamped", "ts"), ("texted", "s")):
        for day in ("1969-12-31", "1970-01-01", "2000-01-01", "2024-10-04"):
            for op in OPS:
                predicate = f"{column} {op} '{day}'::date"
                want = rows(db, "heap_other", predicate)
                assert rows(db, table, predicate) == want, (table, predicate)
                pruned, removed = scan(db, table, predicate)
                assert (pruned, removed) == (0, len(middle) - len(want.split(",") if want else [])), (table, predicate)
                checked += 1
    for table in ("midnight", "zoned"):
        for day in ("1969-12-31", "1970-01-01", "2000-01-01"):
            for op in OPS:
                predicate = f"d {op} '{day}'::date"
                want = rows(db, "heap", predicate)
                assert rows(db, table, predicate) == want, (table, predicate)
                pruned, removed = scan(db, table, predicate)
                assert (pruned, removed) == (0, len(days) - len(want.split(",") if want else [])), (table, predicate)
                checked += 1
    return dict(answers_checked=checked, comparisons_that_pruned_files=pushed, constants=len(constants))


if __name__ == "__main__":
    name = f"dates_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            objects, days, middle, stamps = build(Path(directory), name)
            with pruning.delayed_origins(objects, {}) as (endpoint, _calls):
                receipt = exercise(name, endpoint, name, days, middle, stamps)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "date-pushdown", **receipt, "all_checks_passed": True}), flush=True)
