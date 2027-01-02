#!/usr/bin/env python3
"""OR, IN, NULL tests and boolean columns in every layer, against a heap table.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 17 to 19). A heap table with the same rows gives each answer.

  shape    a column of each type the reader compares, one it does not (a
           double) and the row's number; each of them NULL in some rows
  spread   the rows in files of four, with manifest bounds and null counts
  one      the rows in one file of row groups of four, without either: the
           statistics of a row group and the row filter decide
  bare     a file from before every column but `i` was added: they read NULL
  wide     three files of 20,000 rows, for the requests a scan sends
  pairs    texts that a column of a composite type reads

Pins:
  1. Every answer equals the heap table's for random conditions nested up to
     three deep, serially, in a parallel plan and with scan helpers where the
     server has them. Some parts of them the reader cannot know.
  2. Each form reaches the reader: the files and row groups it skips, and the
     rows PostgreSQL still removes, are counted.
  3. An OR with one part the reader cannot know skips nothing at all.
  4. A condition nested deeper than the reader takes stays with PostgreSQL.
  5. A serial scan whose rows the reader drops sends no more requests than one whose
     rows PostgreSQL drops.
  6. A composite value of NULLs, which IS NULL holds for, is not lost.
"""
import importlib.util
import json
import os
import random
import struct
import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402
from scan_helper_checks import answers_at_once, has_helpers  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "fdw_join_pruning", Path(__file__).with_name("fdw-join-pruning-check.py"))
pruning = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pruning)

SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")
ROWS = 48
GROUP = 4
CONDITIONS = 400
DAY = date(2020, 1, 1)
MOMENT = datetime(2020, 1, 1)


def signed(value):
    return value.to_bytes((value if value >= 0 else ~value).bit_length() // 8 + 1, "big", signed=True)


# For each column: Arrow type, Iceberg type, SQL type, the value of a small
# number, the bytes of its bound, and how PostgreSQL reads the value.
COLUMNS = {
    "a": (pa.int32(), "int", "int", lambda n: n, lambda n: struct.pack("<i", n), str),
    "b": (pa.int64(), "long", "bigint", lambda n: n * 10**10, lambda n: struct.pack("<q", n * 10**10), str),
    "t": (pa.string(), "string", "text", lambda n: f"k{n:02d}", lambda n: b"k%02d" % n, lambda v: f"'{v}'"),
    "d": (pa.date32(), "date", "date", lambda n: DAY + timedelta(n),
          lambda n: struct.pack("<i", (DAY - date(1970, 1, 1)).days + n), lambda v: f"'{v}'::date"),
    "ts": (pa.timestamp("us"), "timestamp", "timestamp", lambda n: MOMENT + timedelta(hours=n),
           lambda n: struct.pack("<q", ((MOMENT - datetime(1970, 1, 1)) // timedelta(hours=1) + n) * 3_600_000_000),
           lambda v: f"'{v}'::timestamp"),
    "m": (pa.decimal128(9, 2), "decimal(9,2)", "numeric(9,2)", lambda n: Decimal(n) / 4,
          lambda n: signed(n * 25), lambda v: f"{v}::numeric"),
    "f": (pa.bool_(), "boolean", "boolean", lambda n: n % 2 == 1, None, str),
    "x": (pa.float64(), "double", "double precision", lambda n: n / 2, None, str),
}
IDS = {name: number for number, name in enumerate(COLUMNS, 1)}
ORDERED = ("a", "b", "t", "d", "ts", "m")


def data():
    """`a` rises, so that files and row groups hold ranges of it; the others
    follow at random. The first rows are NULL in `a`, and `t` is never NULL in
    some files and nothing else in one."""
    rng = random.Random(5)
    rows = []
    for number in range(ROWS):
        row = {name: None if rng.random() < 0.2 else rng.randrange(12) for name in COLUMNS}
        row["a"] = None if number < 6 else number // 4
        group = number // GROUP
        row["t"] = None if group == 3 else rng.randrange(12) if group % 2 else row["t"]
        rows.append(row)
    return rows


def write(root, namespace, objects, name, names, files, groups=None):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    fields = [pruning.fid(c, COLUMNS[c][0], IDS[c]) for c in names] + [pruning.fid("i", pa.int32(), 20)]
    ice = [{"id": IDS[c], "name": c, "required": False, "type": COLUMNS[c][1]} for c in COLUMNS]
    ice.append({"id": 20, "name": "i", "required": False, "type": "int"})
    pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files, row_group_size=groups)
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


def arrays(rows, first):
    columns = [pa.array([None if r[c] is None else COLUMNS[c][3](r[c]) for r in rows], type=COLUMNS[c][0])
               for c in COLUMNS]
    return columns + [pa.array(range(first, first + len(rows)), type=pa.int32())]


def build(root, namespace, rows):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    files = []
    for first in range(0, ROWS, GROUP):
        part = rows[first:first + GROUP]
        low, high = {}, {}
        for c in ORDERED:
            known = [r[c] for r in part if r[c] is not None]
            if known:
                low[IDS[c]], high[IDS[c]] = COLUMNS[c][4](min(known)), COLUMNS[c][4](max(known))
        values = {IDS[c]: len(part) for c in COLUMNS}
        nulls = {IDS[c]: sum(r[c] is None for r in part) for c in COLUMNS}
        files.append((f"p{first:02d}.parquet", arrays(part, first), (low, high, values, nulls)))
    write(root, namespace, objects, "spread", COLUMNS, files)
    write(root, namespace, objects, "one", COLUMNS, [("one.parquet", arrays(rows, 0), None)], groups=GROUP)
    wide = [[pa.array([(n * 7919 + file) % 60000 * 2 for n in range(20000)], type=pa.int64()),
             pa.array(range(file * 20000, (file + 1) * 20000), type=pa.int32())] for file in range(3)]
    write(root, namespace, objects, "wide", ["b"], [(f"part-{n}.parquet", part, None) for n, part in enumerate(wide)])
    pairs = [pa.array(["(1,2)", "(,)", None, "(,3)"]), pa.array(range(4), type=pa.int32())]
    write(root, namespace, objects, "pairs", ["t"], [("pairs.parquet", pairs, None)])
    write(root, namespace, objects, "bare", [], [("bare.parquet", [pa.array(range(ROWS), type=pa.int32())], None)])
    return objects


def literal(name, n):
    return COLUMNS[name][5](COLUMNS[name][3](n))


def leaf(rng):
    kind = rng.randrange(10)
    name = rng.choice(ORDERED)
    if kind < 3:
        return f"{name} {rng.choice(('=', '<', '<=', '>', '>='))} {literal(name, rng.randrange(12))}"
    if kind < 5:
        items = [literal(name, rng.randrange(14)) for _ in range(rng.randrange(1, 5))]
        if rng.random() < 0.3:
            items.append("NULL")
        return f"{name} IN ({', '.join(items)})"
    if kind < 7:
        return f"{rng.choice(tuple(COLUMNS))} IS {rng.choice(('', 'NOT '))}NULL"
    if kind == 7:
        return rng.choice(("f", "NOT f", "f = true", "f = false", "f IS TRUE", "f IS NOT TRUE", "f IS UNKNOWN"))
    if kind == 8:
        return f"{name} BETWEEN {literal(name, rng.randrange(6))} AND {literal(name, rng.randrange(6, 12))}"
    # What the reader is not told.
    return rng.choice((f"x > {rng.randrange(6)}", f"a + 0 = {rng.randrange(12)}", "i % 7 = 3",
                       f"{name} <> {literal(name, rng.randrange(12))}",
                       f"{name} NOT IN ({literal(name, 3)}, {literal(name, 5)})", "a = NULL", "a * 2 = b"))


def condition(rng, depth):
    if depth == 0 or rng.random() < 0.25:
        return leaf(rng)
    parts = [condition(rng, depth - 1) for _ in range(rng.randrange(2, 5))]
    text = f" {rng.choice(('OR', 'OR', 'AND'))} ".join(f"({p})" for p in parts)
    return f"NOT ({text})" if rng.random() < 0.1 else text


def answers(db, table, conditions, plan):
    """The rows each condition admits, one line for each."""
    listed = "coalesce(string_agg(i::text, ',' ORDER BY i), 'none')"
    lines = []
    for first in range(0, len(conditions), 50):
        # One call has a time limit, which a busy host can reach.
        part = [f"SELECT {listed} FROM {table} WHERE {c}" for c in conditions[first:first + 50]]
        lines += answers_at_once(partial(sql, db), plan, part)
    assert len(lines) == len(conditions), (table, len(lines))
    return lines


def scan(db, table, predicate):
    """Files pruned, row groups pruned, and rows PostgreSQL's own condition removed."""
    plan = json.loads(sql(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT i FROM {table} WHERE {predicate}"))
    for node in pruning.iter_plans(plan[0]["Plan"]):
        if "Iceberg files examined" in node:
            return (int(node.get("Iceberg files pruned", 0)), int(node.get("Iceberg row groups pruned", 0)),
                    int(node.get("Rows Removed by Filter", 0)))
    return None


def reaches(db, rows):
    """What each form skips. A case says for each row whether its condition is
    true, false or NULL (`None`)."""
    either = lambda *v: True if True in v else None if None in v else False
    eq = lambda v, *k: None if v is None else v in k
    cases = [
        ("a = 3 OR a = 9", lambda r: eq(r["a"], 3, 9)),
        ("a IN (3, 9)", lambda r: eq(r["a"], 3, 9)),
        ("a IN (3, NULL, 9)", lambda r: eq(r["a"], 3, 9)),
        ("a IS NULL", lambda r: r["a"] is None),
        ("a IS NOT NULL", lambda r: r["a"] is not None),
        ("t IS NOT NULL", lambda r: r["t"] is not None),
        ("a = 5 OR a IS NULL", lambda r: either(eq(r["a"], 5), r["a"] is None)),
        ("(a = 5 AND i > 0) OR (a = 7 AND a + 0 = 7)", lambda r: eq(r["a"], 5, 7)),
    ]
    first = {"a": 3, "t": 4, "d": 5, "ts": 6, "m": 7}
    for name, n in first.items():
        if name != "a":
            cases.append((f"{name} IN ({literal(name, n)}, {literal(name, 40)})", lambda r, c=name, n=n: eq(r[c], n)))
    cases += [("f", lambda r: None if r["f"] is None else r["f"] % 2 == 1),
              ("NOT f", lambda r: None if r["f"] is None else r["f"] % 2 == 0)]
    for text, holds in cases:
        verdicts = [holds(r) for r in rows]
        files, _, removed = scan(db, "spread", text)
        _, groups, one_removed = scan(db, "one", text)
        unknown = sum(v is None for v in verdicts)
        assert removed <= unknown and one_removed <= unknown, (text, removed, one_removed, unknown)
        # A file or row group goes when no row can make the condition true. One
        # whose rows are all NULL has no bounds to compare, and stays.
        parts = [verdicts[n:n + GROUP] for n in range(0, ROWS, GROUP)]
        certain = sum(True not in part and False in part for part in parts)
        if text.startswith(("a", "t IS", "(a")):
            assert certain > 0 and files == groups == certain, (text, files, groups, certain)
    for text in ("a = 3 OR x = 1", "a IS NULL OR i % 7 = 3", "a = 3 OR (x = 1 AND i % 7 = 3)",
                 f"d IN ({literal('d', 3)}, 'infinity')", "NOT (a = 3 OR i % 7 = 3)",
                 f"a = 3 OR a IN ({', '.join(str(n) for n in range(100, 165))}) OR x = 1"):
        for table in ("spread", "one"):
            matching = len(answers(db, "heap", [text], SERIAL)[0].split(","))
            assert scan(db, table, text) == (0, 0, ROWS - matching), (table, text)
    # A list without an item that can match is never true, and asks the reader nothing.
    for text in ("a = ANY ('{}'::int[])", "t IN (NULL, NULL)", "a = ANY ('{}'::int[]) OR a = 3",
                 "a < ANY ('{}'::bigint[]) OR t IN (NULL, NULL)", "a < ANY ('{4,2,NULL}')", "a > ALL ('{4,2}')",
                 "d >= ANY (ARRAY[DATE '2020-01-05', NULL])"):
        want = answers(db, "heap", [text], SERIAL)
        for table in ("spread", "one"):
            assert answers(db, table, [text], SERIAL) == want, (table, text)
    assert scan(db, "spread", "a < ANY ('{4,2,NULL}')")[0] > 0 and scan(db, "spread", "a > ALL ('{4,2}')")[0] == 0
    # A list longer than the reader takes stays with PostgreSQL.
    long = f"t IN ({', '.join(literal('t', n) for n in range(5, 75))})"
    assert scan(db, "spread", long)[0] == 0
    # A column its files lack is NULL in every row, which no count says.
    assert scan(db, "bare", "a IS NULL") == (0, 0, 0)
    assert scan(db, "bare", "a IS NOT NULL OR t IS NOT NULL")[2] == 0


def nested(levels):
    text = "a = 3"
    for n in range(levels):
        text = f"({text}) {'AND' if n % 2 else 'OR'} a {'<>' if n % 2 else '='} {n % 9 + 3}"
    return text


def requests(db, calls, condition, plan):
    calls.clear()
    assert sql(db, plan + f"SELECT count(*) FROM wide WHERE {condition}").split()[-1] == "0", condition
    return pruning.count_data_gets(calls, db, "wide")


if __name__ == "__main__":
    name = f"conditions_{os.getpid()}"
    rows = data()
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            objects = build(Path(directory), name, rows)
            with pruning.delayed_origins(objects, {}) as (endpoint, calls):
                columns = ", ".join(f"{c} {COLUMNS[c][2]}" for c in COLUMNS) + ", i int"
                value = lambda r, c: "NULL" if r[c] is None else literal(c, r[c])
                heap = ", ".join(f"({', '.join(value(r, c) for c in COLUMNS)}, {n})" for n, r in enumerate(rows))
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                        (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                    CREATE TABLE heap ({columns}); INSERT INTO heap VALUES {heap};
                    CREATE TABLE heap_bare ({columns}); INSERT INTO heap_bare (i) SELECT generate_series(0, {ROWS - 1});
                """)
                for table in ("spread", "one", "bare", "wide"):
                    sql(name, f"CREATE FOREIGN TABLE {table} ({columns}) SERVER catalog OPTIONS (table '{name}.{table}')")
                reaches(name, rows)
                helpers = has_helpers(lambda query: sql(name, query))
                rng = random.Random(11)
                conditions = [condition(rng, 3) for _ in range(CONDITIONS)]
                checked = 0
                sql(name, f"CREATE TYPE pair AS (x int, y int); "
                          f"CREATE FOREIGN TABLE pairs (t pair, i int) SERVER catalog OPTIONS (table '{name}.pairs')")
                assert answers(name, "pairs", ["t IS NULL", "t IS NOT NULL"], SERIAL) == ["1,2", "0"]
                plans = [(SERIAL, conditions), (PARALLEL, conditions[:60])]
                if helpers:
                    plans.append((SERIAL + "SET lakehouse.scan_helpers = 4; ", conditions[:60]))
                deep = [nested(n) for n in (5, 16, 17, 40, 63, 64, 200)]
                deep_want = answers(name, "heap", deep, SERIAL)
                # Nothing but the reader drops rows of the first two, nothing but PostgreSQL those of the last.
                # In other plans the requests depend on how many processes or threads come to share the files.
                sent = [requests(name, calls, c, SERIAL) for c in ("b IN (7, 9)", "b < 0 OR b = 11", "b + 0 = 7")]
                assert max(sent[:2]) <= sent[2], sent
                for plan, _ in plans:
                    for table in ("spread", "one"):
                        assert answers(name, table, deep, plan) == deep_want, (table, plan)
                        checked += len(deep)
                assert scan(name, "one", nested(5))[1] > 0 and scan(name, "one", nested(40))[1] == 0
                for twin, tables in (("heap", ("spread", "one")), ("heap_bare", ("bare",))):
                    want = answers(name, twin, conditions, SERIAL)
                    # Conditions that admit every row, or none, prove little.
                    some = sum(w != "none" and w.count(",") < ROWS - 1 for w in want)
                    assert twin != "heap" or some > CONDITIONS / 2, some
                    for table in tables:
                        for plan, asked in plans:
                            for c, w, got in zip(asked, want, answers(name, table, asked, plan)):
                                assert got == w, (table, c, got, w)
                                checked += 1
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "condition-pushdown", "answers_checked": checked, "all_checks_passed": True}), flush=True)
