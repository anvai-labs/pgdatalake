#!/usr/bin/env python3
"""Decimal comparisons in every layer of the reader, against a heap table.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 17 to 19). A heap table with the same rows gives each answer.

  shape    a decimal(9,2) column, one decimal(18,4), one decimal(30,6) and
           one decimal(38,38)
  spread   each column's rows in files of three rows, with manifest bounds:
           files are pruned
  one      the same rows in one file of row groups of three rows, without
           bounds: the statistics of a row group and the row filter decide.
           These two store every decimal in fixed bytes, as pyarrow does
           by default. Row groups of `one` are skipped only when the pyarrow at
           hand calls such bounds exact, as it does from 22.0 on
  bare     the file of `one` whose bounds do not say that they are exact, as
           other writers leave them: no row group is skipped
  ints     the rows of `one` stored as INT32 and INT64, as other writers do up
           to 18 digits; the other two columns are too wide for it

Pins:
  1. A numeric column against a finite numeric constant reaches the reader:
     `spread` skips files, and on the other shapes PostgreSQL's own condition
     removes NULL rows only. That holds for a column declared without a scale and for
     one declared with the scale the file counts.
  2. Every answer equals the heap table's, for each operator in both orders,
     serially, in a parallel plan and with scan helpers where the server has
     them.
  3. Nothing is skipped where the reader cannot count the constant: it has
     more digits behind the point than the column, it does not fit 128 bits at
     the column's scale, or the column is declared another scale, which makes
     PostgreSQL round every value before it compares. NaN and the infinities
     stay local too.
"""
import importlib.util
import json
import os
import re
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "fdw_join_pruning", Path(__file__).with_name("fdw-join-pruning-check.py"))
pruning = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pruning)

SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")
OPS = ("=", "<", "<=", ">", ">=")
MANY = 3 * len(OPS) + 1
# From this release on pyarrow marks its bounds in bytes as exact.
MARKED_EXACT = int(pa.__version__.split(".")[0]) >= 22
WORDS = ("NaN", "Infinity", "-Infinity")

# For each column: its type, the digits it stores, and constants to compare with.
COLUMNS = {
    "cents": (9, 2, [999999, 999998, 10505, 1234, 100, 1, 0, -1, -100, -99999, None],
              ["0", "-0", "1", "-1", "0.01", "-0.01", "12.34", "12.3", "12.345", "99.99",
               "100.00", "9999.99", "-999.99", "1000", "999999999999", "9" * 37, *WORDS]),
    "fine": (18, 4, [9999999999999999, 123456789, 10000, 1, 0, -1, -9999999999999999, None],
             ["0", "0.0001", "-0.0001", "12.3456", "12.34567", "1", "999999999999.9999",
              "-999999999999.9999", "9" * 34, *WORDS]),
    # 24 digits before the point and 6 behind: 30, where 38 fit in all.
    "fat": (30, 6, [10**30 - 1, 10**18, 10**6, 1, 0, -1, -(10**30 - 1), None],
            ["0", "0.000001", "-0.000001", "1", "1000000000000", "999999999999999999999999.999999",
             "-999999999999999999999999.999999", "1" + "0" * 30, "9" * 38, *WORDS]),
    # Every digit behind the point: PostgreSQL prints a zero before it, a 39th digit.
    "small": (38, 38, [10**38 - 1, 5 * 10**37, 10**30, 1, 0, -1, -(10**38 - 1), None],
              ["0", "0." + "9" * 38, "-0." + "9" * 38, "0.5", "0." + "0" * 37 + "1", "1", "-1",
               "0." + "9" * 39, *WORDS]),
}


def single(name):
    """The shapes that hold a column's rows in one file."""
    return ("one", "bare", "ints") if COLUMNS[name][0] <= 18 else ("one", "bare")


def exact(unscaled, scale):
    """`unscaled` divided by `10^scale`, digit for digit. Scaling a Decimal
    would round it to the 28 digits of Python's default context."""
    sign = "-" if unscaled < 0 else ""
    whole, fraction = divmod(abs(unscaled), 10 ** scale)
    return Decimal(f"{sign}{whole}.{fraction:0{scale}d}")


def text(unscaled, scale):
    """A constant as PostgreSQL prints it: no exponent, every digit of its scale."""
    return f"{exact(unscaled, scale):f}"


def decides(constant, scale, declared):
    """Whether every layer may count this constant on a column of `scale` digits."""
    if constant in WORDS:
        return False
    if declared is not None and declared != scale:
        return False
    whole, _, fraction = constant.lstrip("-").partition(".")
    kept = fraction.rstrip("0")
    return (len(kept) <= scale
            and abs(int(whole + kept) * 10 ** (scale - len(kept))) < 2 ** 127)


def without_marks(parquet):
    """The same file, whose bounds in fixed bytes no longer say that they are exact."""
    end = len(parquet) - 8
    start = end - int.from_bytes(parquet[end:end + 4], "little")
    footer, column = parquet[start:end], pq.ParquetFile(pa.BufferReader(parquet)).metadata
    for group in range(column.num_row_groups):
        stats = column.row_group(group).column(0).statistics
        if stats is not None and stats.has_min_max:
            # The minimum and its length, two marks that are true, the end of the statistics.
            least = bytes([len(stats.min_raw)]) + stats.min_raw
            footer = footer.replace(least + b"\x11\x11\0", least + b"\x12\x12\0")
            assert least + (b"\x12\x12\0" if MARKED_EXACT else b"\0") in footer, (group, least)
    return parquet[:start] + footer + parquet[end:]


def write(root, namespace, objects, name, fields, ice, files, groups=None, integers=False, marks=True):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files,
                                 row_group_size=groups, decimal_as_integer=integers)
    if not marks:
        for file, _, _ in files:
            (directory / file).write_bytes(without_marks((directory / file).read_bytes()))
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, (precision, scale, stored, _) in COLUMNS.items():
        kind = pa.decimal128(precision, scale)
        fields = [pruning.fid("v", kind, 1), pruning.fid("i", pa.int32(), 2)]
        ice = [{"id": 1, "name": "v", "required": False, "type": f"decimal({precision},{scale})"},
               {"id": 2, "name": "i", "required": False, "type": "int"}]
        values = [None if v is None else exact(v, scale) for v in stored]
        numbers = pa.array(range(len(stored)), type=pa.int32())
        # Files of three rows in order, each with the bounds of its rows. The
        # first holds the NULL row too, which no bound speaks for. Iceberg
        # writes a decimal bound in as few bytes as its value needs.
        bound = lambda v: v.to_bytes((v if v >= 0 else ~v).bit_length() // 8 + 1, "big", signed=True)
        known = sorted((v, n) for n, v in enumerate(stored) if v is not None)
        known[:0] = [(None, stored.index(None))]
        files = []
        for part, start in enumerate(range(0, len(known), 3)):
            rows = known[start:start + 3]
            moments = [v for v, _ in rows if v is not None]
            files.append((f"p{part}.parquet",
                          [pa.array([None if v is None else exact(v, scale) for v, _ in rows], type=kind),
                           pa.array([n for _, n in rows], type=pa.int32())],
                          ({1: bound(min(moments))}, {1: bound(max(moments))})))
        write(root, namespace, objects, f"spread_{name}", fields, ice, files)
        for shape in single(name):
            write(root, namespace, objects, f"{shape}_{name}", fields, ice,
                  [("one.parquet", [pa.array(values, type=kind), numbers], None)],
                  groups=3, integers=shape == "ints", marks=shape != "bare")
            stored_as = pq.ParquetFile(root / f"{shape}_{name}" / "one.parquet").schema.column(0).physical_type
            assert stored_as == ("FIXED_LEN_BYTE_ARRAY" if shape != "ints" else
                                 "INT32" if precision <= 9 else "INT64"), (name, shape, stored_as)
    return objects


def rows(db, table, predicate, plan=SERIAL):
    statement = f"SELECT coalesce(string_agg(i::text, ',' ORDER BY i), '') FROM {table} WHERE {predicate}"
    return sql(db, plan + statement)


def scan(db, table, predicate):
    """Files pruned, row groups pruned, and rows PostgreSQL's own condition removed."""
    plan = json.loads(sql(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT i FROM {table} WHERE {predicate}"))
    for node in pruning.iter_plans(plan[0]["Plan"]):
        if "Iceberg files examined" in node:
            return (int(node.get("Iceberg files pruned", 0)), int(node.get("Iceberg row groups pruned", 0)),
                    int(node.get("Rows Removed by Filter", 0)))
    # A condition PostgreSQL proves false without reading plans no scan at all.
    return (0, 0, 0)


def create(db, namespace, name, declaration):
    """A foreign table and a heap twin; the heap rows go in as text, as the reader gives them."""
    _, scale, stored, _ = COLUMNS[name]
    column = f"numeric({declaration[0]},{declaration[1]})" if declaration else "numeric"
    tag = "plain" if declaration is None else f"typed{declaration[1]}"
    values = ", ".join(f"('{text(v, scale)}', {n})" if v is not None else f"(NULL, {n})"
                       for n, v in enumerate(stored))
    for shape in ("spread", *single(name)):
        sql(db, f"CREATE FOREIGN TABLE {shape}_{name}_{tag} (v {column}, i int) SERVER catalog OPTIONS (table '{namespace}.{shape}_{name}');")
    sql(db, f"CREATE TABLE heap_{name}_{tag} (v {column}, i int); INSERT INTO heap_{name}_{tag} VALUES {values};")
    return tag


def exercise(db, name, tag, declared, helpers):
    _, scale, stored, constants = COLUMNS[name]
    total, nulls = len(stored), stored.count(None)
    checked = pruned = 0
    grouped = dict.fromkeys(single(name), 0)
    for constant in constants:
        literal = f"'{constant}'::numeric"
        decided = decides(constant, scale, declared)
        for op in OPS:
            for predicate in (f"v {op} {literal}", f"{literal} {op} v"):
                want = rows(db, f"heap_{name}_{tag}", predicate)
                for shape in ("spread", *single(name)):
                    got = rows(db, f"{shape}_{name}_{tag}", predicate)
                    assert got == want, (name, tag, shape, predicate, got, want)
                    checked += 1
                matching = len(want.split(",")) if want else 0
                for shape in single(name):
                    skipped = scan(db, f"{shape}_{name}_{tag}", predicate)
                    if decided:
                        # Every row PostgreSQL receives and rejects is NULL.
                        assert skipped[2] <= nulls, (name, tag, shape, predicate, skipped)
                        grouped[shape] += skipped[1] > 0
                    else:
                        assert skipped == (0, 0, total - matching), (name, tag, shape, predicate, skipped)
            pruned += scan(db, f"spread_{name}_{tag}", f"v {op} {literal}")[0] > 0
    # A column declared another scale never prunes; every other one does.
    if declared is None or declared == scale:
        assert pruned > 3 * len(OPS), ("files were rarely pruned", name, tag, pruned)
        for shape, count in grouped.items():
            if shape == "ints" or shape == "one" and MARKED_EXACT:
                assert count >= MANY, ("row groups were rarely pruned", name, tag, shape, count)
            else:
                assert count == 0, ("unmarked bounds pruned a row group", name, tag, shape, count)
    if tag != "plain":
        return checked
    low, high = text(0, scale), text(10**6, scale)
    mixed = [
        f"v BETWEEN {low}::numeric AND {high}::numeric",
        f"v >= {low}::numeric AND i < 9",
        f"v <> {low}::numeric",
        f"v < {low}::numeric OR i = 13",
        "v IS NULL",
        "v = NULL::numeric",
        f"v > {low}::numeric AND v < {text(10**6 + 10 ** scale // 100, scale)}::numeric",
    ]
    plans = [SERIAL, PARALLEL] + ([SERIAL + "SET lakehouse.scan_helpers = 4; "] if helpers else [])
    for number, predicate in enumerate(mixed):
        want = rows(db, f"heap_{name}_{tag}", predicate)
        for plan in plans:
            for shape in ("spread", *single(name)):
                got = rows(db, f"{shape}_{name}_{tag}", predicate, plan)
                assert got == want, (name, shape, predicate, got, want)
                checked += 1
        # PostgreSQL proves a comparison with NULL false without a scan.
        if number == 5:
            assert scan(db, f"one_{name}_{tag}", predicate)[:2] == (0, 0), (name, predicate)
    return checked


if __name__ == "__main__":
    name = f"decimals_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            objects = build(Path(directory), name)
            with pruning.delayed_origins(objects, {}) as (endpoint, _calls):
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """)
                helpers = sql(name, "SELECT count(*) FROM pg_settings WHERE name = 'lakehouse.scan_helpers'").strip() == "1"
                checked = 0
                for column, (precision, scale, _, _) in COLUMNS.items():
                    # Without a scale, with the stored one, and with others.
                    for declaration in [None, (precision, scale)] + ([(9, 1), (12, 4)] if column == "cents" else []):
                        tag = create(name, name, column, declaration)
                        checked += exercise(name, column, tag, None if declaration is None else declaration[1], helpers)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "decimal-pushdown", "answers_checked": checked, "all_checks_passed": True}), flush=True)
