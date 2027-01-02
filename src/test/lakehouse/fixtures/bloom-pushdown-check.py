#!/usr/bin/env python3
"""Bloom filters that another writer put into a file decide which row groups are
read, and never which rows are returned.

PyArrow writes one set of rows into three files of four row groups: with Bloom
filters on a text column, on an integer column, and with none. A fake catalog
and object origin serve both (no storage stack), a heap table holds the truth.
The bounds of every group hold every constant asked for, so nothing but a
filter can skip a group.

Pins:
  1. Every condition returns the rows of the heap table, from each file, as a foreign table and, on PostgreSQL 19,
     as a managed one; serial and parallel.
  2. An equality and an IN on a column with filters skip every group that holds
     none of the values. The same condition skips none in the other files.
  3. An OR with a part the filters do not speak of skips no group by them.
  4. A value in no group costs fewer requests than without filters.
  5. Large filters of other columns between those of the column asked about, as
     writers place them, do not keep the reader from using them.

Needs a PyArrow that writes Bloom filters; without one it fails.
"""

import inspect
import json
import os
import sys
from functools import partial
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from publication_fixture import sql_recorded as sql  # noqa: E402
from scan_helper_checks import answer, managed_tables  # noqa: E402

spec = spec_from_file_location("pruning", HERE / "fdw-join-pruning-check.py")
pruning = module_from_spec(spec)
spec.loader.exec_module(pruning)

GROUPS, GROUP = 4, 20000
SERIAL = "SET max_parallel_workers_per_gather = 0; SET lakehouse.instance_cache = off; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
            "SET max_parallel_workers_per_gather = 2; ")
COLUMNS = {"t": (pa.string(), "string", "text"), "b": (pa.int64(), "long", "bigint"),
           "bare": (pa.string(), "string", "text")}


def rows(groups=GROUPS, size=GROUP):
    """Each group holds its own even numbers, from end to end of one range, and
    as text the same; every hundredth row holds NULLs."""
    found = []
    for n in range(groups * size):
        group, place = divmod(n, size)
        value = ((place * 7919) % size * groups + group) * 2
        if place < 2:
            value = place * (groups * size * 2 + 10) - 2 * (1 - place)
        text = f"k{value + 10:09d}"
        found.append((text, value, text) if n % 100 != 99 else (None, None, text))
    return found


def write(root, namespace, objects, name, data, filters, size=GROUP):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    fields = [pruning.fid(c, COLUMNS[c][0], n) for n, c in enumerate(COLUMNS, 1)]
    ice = [{"id": n, "name": c, "required": False, "type": COLUMNS[c][1]} for n, c in enumerate(COLUMNS, 1)]
    arrays = [pa.array([row[n] for row in data], field.type) for n, field in enumerate(fields)]
    plain = pq.write_table
    pq.write_table = lambda table, path, **options: plain(
        table, path, **options, use_dictionary=False, compression="none",
        bloom_filter_options={c: {"ndv": size, "fpp": fpp} for c, fpp in filters.items()} or None)
    try:
        pruning.write_iceberg_table(directory, location, uuid4(), fields, ice,
                                    [(f"part-{name}.parquet", arrays, None)], row_group_size=size)
    finally:
        pq.write_table = plain
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()


def scan(db, table, condition):
    text = sql(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {table} WHERE {condition}")
    for node in pruning.iter_plans(json.loads(text)[0]["Plan"]):
        if "Iceberg files examined" in node:
            return int(node.get("Iceberg row groups pruned", 0))
    raise AssertionError((table, condition, text))


def no_row(got):
    return got.startswith("0|")


def text_of(value):
    return f"'k{value + 10:09d}'"


def main(db, directory):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    data = rows()
    files = {"with_t": {"t": 0.01}, "with_b": {"b": 0.01}, "plain": {}}
    for name, filters in files.items():
        write(Path(directory), db, objects, name, data, filters)
    # Three groups whose filters are too far apart for one read: `bare` has
    # large ones, by a low rate of false answers.
    size = 100_000
    apart = rows(3, size)
    write(Path(directory), db, objects, "apart", apart, {"t": 0.01, "b": 0.01, "bare": 1e-6}, size)
    declared = ", ".join(f"{c} {COLUMNS[c][2]}" for c in COLUMNS)
    with pruning.delayed_origins(objects, {}) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in (*files, "apart"))}
            CREATE TABLE heap AS SELECT * FROM plain;""")
        assert sql(db, "SELECT count(*), count(t) FROM heap") == f"{len(data)}|{sum(r[0] is not None for r in data)}"
        tables = list(files)
        cow = managed_tables(lambda query: sql(db, query))
        if cow is not None:
            for table in tuple(tables):
                sql(db, f"CREATE TABLE managed_{table} ({declared}) USING lakehouse {cow}; "
                        f"SELECT lakehouse.attach_table('managed_{table}', '{db}.{table}', 'catalog');")
                tables.append(f"managed_{table}")
        # Values of the first, second and third group, and odd ones, which none holds.
        one, two, three = (data[g * GROUP + 5][1] for g in range(3))
        odd, other = one + 1, two + 3
        asked = []
        for column, form in (("t", text_of), ("b", str)):
            asked += [
                (column, f"{column} = {form(odd)}", 4), (column, f"{column} = {form(one)}", 3),
                (column, f"{column} IN ({form(odd)}, {form(other)})", 4), (column, f"{column} IN ({form(one)}, {form(odd)})", 3),
                (column, f"{column} IN ({form(one)}, {form(two)}, {form(three)})", 1),
                (column, f"{column} = {form(two)} AND bare = {text_of(two)}", 3),
                (column, f"{column} = {form(odd)} OR bare = {text_of(one)}", 0),
                (column, f"{column} = {form(odd)} OR {column} IS NULL", 0),
                (column, f"{column} <> {form(one)} AND {column} < {form(200)}", 0),
                (column, f"{column} = {form(-2)}", 0),
            ]
        # `every` marks what the bounds decide, in each file.
        asked += [("t", f"t = {text_of(one)} OR b = {odd}", 0), ("t", f"bare = {text_of(one)}", 0), ("every", "t = 'k'", 4),
                  ("t", f"bare = {text_of(one)} AND t = {text_of(odd)}", 4), ("b", f"t = {text_of(one)} AND b = {odd}", 4)]
        checked = 0
        for column, condition, skipped in asked:
            want = sql(db, f"SELECT count(*), sum(b), min(t) FROM heap WHERE {condition}")
            for table in tables:
                for plan in (SERIAL, PARALLEL):
                    got = answer(partial(sql, db), plan, f"SELECT count(*), sum(b), min(t) FROM {table} WHERE {condition}", empty=no_row)
                    assert got == want, (table, condition, got, want)
                    checked += 1
                found = scan(db, table, condition)
                others = 3 if condition.startswith("t = ") and table.endswith("with_t") and column == "b" else 0
                expected = skipped if column == "every" or table.endswith(f"with_{column}") else others
                assert found == expected, (table, condition, found, expected)
        sent = []
        for table in ("with_t", "plain"):
            calls.clear()
            sql(db, SERIAL + f"SELECT * FROM {table} WHERE t = {text_of(odd)}")
            sent.append(pruning.count_data_gets(calls, db, table))
        assert 0 < sent[0] < sent[1], sent
        some = apart[size + 5][1]
        for value, skipped in ((some, 2), (some + 1, 3)):
            want = [r for r in apart if r[1] == value]
            condition = f"t = {text_of(value)}"
            for plan in (SERIAL, PARALLEL):
                got = answer(partial(sql, db), plan, f"SELECT count(*), coalesce(sum(b), 0) FROM apart WHERE {condition}", empty=no_row)
                assert got == f"{len(want)}|{sum(r[1] for r in want)}", (value, got)
            found = scan(db, "apart", condition)
            assert found == skipped, (value, found, skipped)
    return {"answers_checked": checked, "requests_with_and_without_filters": sent}


if __name__ == "__main__":
    assert "bloom_filter_options" in inspect.signature(pq.write_table).parameters, f"PyArrow {pa.__version__} writes no Bloom filters"
    name = f"blooms_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            result = main(name, directory)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "bloom-pushdown", **result, "all_checks_passed": True}), flush=True)
