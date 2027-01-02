#!/usr/bin/env python3
"""The bounds of single pages decide what is read of a row group, and never
which rows are returned.

PyArrow writes one set of rows into two files of three row groups with small
pages: one with page indexes, one without. A fake catalog and object origin
serve both (no storage stack), a heap table holds the truth.

Pins:
  1. Every condition returns the rows of the heap table, from each file, as a foreign table and, on PostgreSQL 19,
     as a managed one; serial, parallel and with scan helpers.
  2. A condition on a column in order leaves pages out where the file has
     indexes, and none in the other file.
  3. A condition on a column without order leaves none out.
  4. One value of an ordered column costs fewer requests than without indexes.
  5. The bounds of a join reach the pages, and a scan they leave without a
     row is not taken for an empty table.
  6. Without page indexes, the columns of a condition are read first in a large
     row group, and the others only for the rows that are left, where those come
     in few runs: same rows, fewer requests.
"""

from functools import partial
import inspect
import json
import os
import sys
from datetime import date, datetime, timedelta
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from publication_fixture import sql_recorded as sql  # noqa: E402
from scan_helper_checks import answer, answers_at_once, has_helpers, managed_tables  # noqa: E402
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
spec = spec_from_file_location("pruning", HERE / "fdw-join-pruning-check.py")
pruning = module_from_spec(spec)
spec.loader.exec_module(pruning)

GROUPS, GROUP = 3, 30000
ROWS = GROUPS * GROUP
SERIAL = "SET max_parallel_workers_per_gather = 0; SET lakehouse.instance_cache = off; "
MODES = {
    "serial": SERIAL,
    "parallel": "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
                "SET max_parallel_workers_per_gather = 2; ",
    # Without workers in the plan. No workers per Gather would refuse helpers too.
    "helpers": "SET parallel_setup_cost = 1e12; SET lakehouse.instance_cache = off; SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ",
}
COLUMNS = {"up": (pa.int64(), "long", "bigint"), "near": (pa.int32(), "int", "integer"),
           "any_order": (pa.int64(), "long", "bigint"), "gaps": (pa.int64(), "long", "bigint"),
           "day": (pa.date32(), "date", "date"), "moment": (pa.timestamp("us"), "timestamp", "timestamp"),
           "step": (pa.int32(), "int", "integer"), "t": (pa.string(), "string", "text")}
KEYS = {"up": COLUMNS["up"], "step": COLUMNS["step"], "one": COLUMNS["near"]}
# Long runs of equal `run`, in no order; two larger row groups and a short one.
LARGE = 40000
RUNS = {"run": COLUMNS["near"], "alone": COLUMNS["near"], "gaps": COLUMNS["gaps"], "n": COLUMNS["up"], "t": COLUMNS["t"]}
# Tables read as the build side of a join: (up, step, one).
BUILDS = {"wanted": [(15000, 5, 1)], "nothing": [(-1, 50000, 1), (15000, 50000, 1)], "ends": [(None, 0, 1), (None, 150000, 1)]}


def rows():
    """`near` ascends roughly and `gaps` holds long runs of NULL. `step` jumps in
    each row group, between two pages: one holds 1024 of its rows."""
    found = []
    for n in range(ROWS):
        mixed = n * 7919 % ROWS
        found.append((n // 3, n + mixed % 900, None if mixed % 11 == 0 else mixed,
                      None if n // 7000 % 3 == 1 or n % 13 == 0 else n,
                      date(2020, 1, 1) + timedelta(days=n // 300), datetime(2020, 1, 1) + timedelta(seconds=n),
                      n % GROUP + (0 if n % GROUP < 16384 else 100000),
                      f"{n:09d}{mixed:040d}"))
    return found


def run_rows():
    return [(n // 800 * 37 % 100, n * 7919 % 100, None if n // 9000 % 3 == 1 else n // 3000, n, f"{n:09d}{n * 7919 % 99991:040d}")
            for n in range(2 * LARGE + 5000)]


def delete_rows(directory, location, gone, count):
    """Add a position delete file for these rows of the one data file."""
    data = next(directory.glob("part-*"))
    positions = pa.schema([pa.field("file_path", pa.string(), False, {"PARQUET:field_id": "2147483546"}),
                           pa.field("pos", pa.int64(), False, {"PARQUET:field_id": "2147483545"})])
    deletes = directory / "deletes.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([f"{location}/{data.name}"] * len(gone)), pa.array(gone)],
                                        schema=positions), deletes, store_schema=False)
    metadata = json.loads((directory / "metadata.json").read_text())
    manifest = directory / "deletes.avro"
    write_avro(manifest, MANIFEST_SCHEMA, {
        "schema": json.dumps(metadata["schemas"][0]), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "deletes",
    }, [{"status": 1, "snapshot_id": 1, "data_file": {
        "content": 1, "file_path": f"{location}/{deletes.name}", "file_format": "PARQUET", "record_count": len(gone),
        "partition": {}, "file_size_in_bytes": deletes.stat().st_size}}])

    def entry(path, content, rows):
        return {"manifest_path": f"{location}/{path.name}", "manifest_length": path.stat().st_size,
                "partition_spec_id": 0, "content": content, "sequence_number": content + 1,
                "min_sequence_number": content + 1, "added_snapshot_id": 1, "added_files_count": 1,
                "existing_files_count": 0, "deleted_files_count": 0, "added_rows_count": rows,
                "existing_rows_count": 0, "deleted_rows_count": 0}

    (directory / "snap.avro").unlink()
    write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "2", "format-version": "2",
    }, [entry(directory / "data.avro", 0, count), entry(manifest, 1, len(gone))])
    metadata["last-sequence-number"] = metadata["snapshots"][0]["sequence-number"] = 2
    (directory / "metadata.json").write_text(json.dumps(metadata))


def write(root, namespace, objects, name, columns, data, indexes, gone=(), group=GROUP):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    fields = [pruning.fid(c, columns[c][0], n) for n, c in enumerate(columns, 1)]
    ice = [{"id": n, "name": c, "required": False, "type": columns[c][1]} for n, c in enumerate(columns, 1)]
    arrays = [pa.array([row[n] for row in data], field.type) for n, field in enumerate(fields)]
    plain = pq.write_table
    pq.write_table = lambda table, path, **options: plain(
        table, path, **options, use_dictionary=False, compression="none", data_page_size=4096,
        write_batch_size=1024, write_page_index=indexes)
    try:
        pruning.write_iceberg_table(directory, location, uuid4(), fields, ice,
                                    [(f"part-{name}.parquet", arrays, None)], row_group_size=group)
    finally:
        pq.write_table = plain
    if gone:
        delete_rows(directory, location, gone, len(data))
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()


def proved(db, mode, query, declines=()):
    """The answer of a query, in a mode that its plan shows."""
    return answer(lambda text: sql(db, text), mode, query, declines, lambda got: got == "" or got.startswith("0|"))


def skipped(db, table, condition, mode=SERIAL, by="page"):
    """Rows left unread by the bounds of their pages, or by the filter columns."""
    text = sql(db, mode + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {table} WHERE {condition}")
    for node in pruning.iter_plans(json.loads(text)[0]["Plan"]):
        if "Iceberg files examined" in node:
            return int(node.get(f"Iceberg rows skipped by {by}", 0))
    # A plain scan of a managed table takes no condition and has no counters.
    assert table.startswith("managed_"), (table, condition, text)
    return 0


def check_filter_columns(db, modes, faces, calls):
    """Pin 6. The tables: "runs", and "deleted_runs" without every third row."""
    checked = 0
    total = "count(*), sum(run), sum(alone), count(gaps), sum(n), min(t)"
    # Whether the rows that match come in few runs, with enough behind the last.
    # None where the statistics of the groups leave nothing to read.
    asked = [("run = 37", True), ("run = 1000", None), ("run < 20", True), ("run IN (3, 37) AND alone < 90", False),
             ("run = 37 AND alone < 50", False), ("alone = 5", False), ("run < 95", False), ("gaps IS NULL", True),
             ("gaps = 4", False), ("n BETWEEN 30000 AND 30100 OR run = 37", True), ("run = 37 AND t > '00005'", False)]
    for face in faces:
        for name, truth in (("runs", "true"), ("deleted_runs", "n % 3 <> 0")):
            table = face + name
            for condition, pays in asked:
                want = sql(db, f"SELECT {total} FROM run_heap WHERE {truth} AND ({condition})")
                for mode in modes.values():
                    got = proved(db, mode, f"SELECT {total} FROM {table} WHERE {condition}")
                    assert got == want, (table, mode, condition, got, want)
                    checked += 1
                found = skipped(db, table, condition, by="filter columns")
                # A plain scan of a managed table has no counters.
                if not face and pays:
                    assert found > 0, (table, condition)
                if condition in ("alone = 5", "run < 95"):
                    assert found == 0, (table, condition, found)
        # What is not needed for the condition is not held back from it.
        assert sql(db, SERIAL + f"SELECT count(*) FROM (SELECT n FROM {face}runs WHERE run = 37 LIMIT 5) q") == "5"
    if "helpers" in modes and len(os.sched_getaffinity(0)) > 3:
        assert skipped(db, "runs", "run = 37", modes["helpers"], by="filter columns") == skipped(
            db, "runs", "run = 37", by="filter columns")
    # A scan that stops early reports what it left out before it stopped. The
    # first group holds none that match, or its first rows do and it looks no further.
    for condition, found in (("run = 20", True), ("run = 37", False)):
        text = sql(db, SERIAL + f"EXPLAIN (ANALYZE) SELECT * FROM runs WHERE {condition} LIMIT 1")
        assert ("Iceberg rows skipped by filter columns" in text) == found, text
    sent = []
    for condition in ("run = 37", "run < 95"):
        calls.clear()
        sql(db, SERIAL + f"SELECT * FROM runs WHERE {condition}")
        sent.append(pruning.count_data_gets(calls, db, "runs"))
    assert 0 < sent[0] < sent[1], sent
    return checked, sent


def check_limits(db, modes, faces):
    """A LIMIT stops a scan. What it returns are rows that match, as many as
    the limit allows and none twice; in a serial scan the first of the file,
    and with an order the first of that order."""
    # Rows in a run, alone, scattered and many: wherever the first one lies.
    asked = ["run = 37", "run = 20", "run = 1000", "run < 20", "alone = 5",
             "gaps = 4", "n BETWEEN 30000 AND 30300", "run < 95"]
    ordered_limits = (1, 20, 150)
    checked = 0
    for name, truth in (("runs", "true"), ("deleted_runs", "n % 3 <> 0")):
        for condition in asked:
            # Both faces and all modes read the same immutable rows. Any
            # matching key can appear without ORDER BY in a parallel scan.
            where = f"WHERE {truth} AND ({condition}) ORDER BY n"
            heap = sql(db, f"SELECT n FROM run_heap {where}")
            expected = [int(row) for row in heap.splitlines()]
            allowed = set(expected)
            assert len(allowed) == len(expected), (name, condition, "duplicate heap key")
            ordered = sql(db, f"SELECT * FROM run_heap {where} LIMIT {max(ordered_limits)}").splitlines()
            assert len(ordered) == min(max(ordered_limits), len(expected)), (name, condition)
            for face in faces:
                table = face + name
                for name_of_mode, mode in modes.items():
                    limits = (1, 2, 20, 150, 1000)
                    asked_once = ([f"SELECT n FROM {table} WHERE {condition} LIMIT {limit}" for limit in limits]
                                  + [f"SELECT * FROM {table} {where} LIMIT {limit}" for limit in ordered_limits])
                    # A LIMIT may return other rows when workers read alone: both answers are checked.
                    found_all = [found for alone in ((False, True) if name_of_mode == "parallel" else (None,))
                                 for found in answers_at_once(partial(sql, db), mode, asked_once, alone=alone)]
                    ways = [found_all[at:at + len(asked_once)] for at in range(0, len(found_all), len(asked_once))]
                    for limit, found in ((limit, found) for way in ways for limit, found in zip(limits, way)):
                        keys = [int(row) for row in found.splitlines()]
                        assert len(keys) == min(limit, len(expected)), (
                            table, name_of_mode, condition, limit, keys, len(expected))
                        assert len(set(keys)) == len(keys), (table, name_of_mode, condition, limit, "a row twice")
                        if name_of_mode == "serial":
                            assert keys == expected[:limit], (table, condition, limit, keys, expected[:limit])
                        else:
                            assert allowed.issuperset(keys), (table, name_of_mode, condition, limit, keys)
                        checked += 1
                    # With an order, the rows are the first of it, whole.
                    for limit, got in ((limit, got) for way in ways for limit, got in zip(ordered_limits, way[len(limits):])):
                        assert got.splitlines() == ordered[:limit], (table, name_of_mode, condition, limit)
                        checked += 1
    return checked


def main(db, directory):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    data = rows()
    files = {"indexed": True, "plain": False}
    for name, indexes in files.items():
        write(Path(directory), db, objects, name, COLUMNS, data, indexes)
    # Every row of the first two pages of each row group is deleted.
    write(Path(directory), db, objects, "deleted_indexed", COLUMNS, data, True,
          [n for n in range(ROWS) if n % GROUP < 2048])
    runs = run_rows()
    write(Path(directory), db, objects, "runs", RUNS, runs, False, group=LARGE)
    write(Path(directory), db, objects, "deleted_runs", RUNS, runs, False, list(range(0, len(runs), 3)), group=LARGE)
    for name, keys in BUILDS.items():
        write(Path(directory), db, objects, name, KEYS, keys, False)
    declared = ", ".join(f"{c} {COLUMNS[c][2]}" for c in COLUMNS)
    run_columns = ", ".join(f"{c} {RUNS[c][2]}" for c in RUNS)
    key_columns = ", ".join(f"{c} {KEYS[c][2]}" for c in KEYS)
    with pruning.delayed_origins(objects, {}) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in (*files, "deleted_indexed"))}
            {"".join(f"CREATE FOREIGN TABLE {name} ({key_columns}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in BUILDS)}
            {"".join(f"CREATE FOREIGN TABLE {name} ({run_columns}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in ("runs", "deleted_runs"))}
            CREATE TABLE heap AS SELECT * FROM plain;
            CREATE TABLE run_heap AS SELECT * FROM runs;""")
        assert sql(db, "SELECT count(*), sum(run) FROM run_heap") == f"{len(runs)}|{sum(r[0] for r in runs)}"
        assert sql(db, "SELECT count(*), count(gaps) FROM heap") == f"{ROWS}|{sum(r[3] is not None for r in data)}"
        tables = list(files)
        cow = managed_tables(lambda query: sql(db, query))
        if cow is not None:
            for table in (*files, "deleted_indexed"):
                sql(db, f"CREATE TABLE managed_{table} ({declared}) USING lakehouse {cow}; "
                        f"SELECT lakehouse.attach_table('managed_{table}', '{db}.{table}', 'catalog');")
                if table in files:
                    tables.append(f"managed_{table}")
            for table in ("runs", "deleted_runs"):
                sql(db, f"CREATE TABLE managed_{table} ({run_columns}) USING lakehouse {cow}; "
                        f"SELECT lakehouse.attach_table('managed_{table}', '{db}.{table}', 'catalog');")
            for build in BUILDS:
                sql(db, f"CREATE TABLE managed_{build} ({key_columns}) USING lakehouse {cow}; "
                        f"SELECT lakehouse.attach_table('managed_{build}', '{db}.{build}', 'catalog');")
        modes = dict(MODES)
        if not has_helpers(lambda query: sql(db, query)):
            del modes["helpers"]
        faces = ("", "managed_") if len(tables) > len(files) else ("",)
        first, first_sent = check_filter_columns(db, modes, faces, calls)
        limits = check_limits(db, modes, faces)
        # Whether pages can be left out of the groups that are read.
        asked = [
            ("up = 15000", True), ("up BETWEEN 15000 AND 15300", True), ("up IN (15000, 15001, 29999)", True),
            ("near = 47000", True), ("near < 700 OR near > 89500", True), ("day = '2020-03-01'", True),
            ("day < '2020-01-10'", True), ("moment >= '2020-01-01 10:00' AND moment < '2020-01-01 10:05'", True),
            ("up = 15000 AND any_order = 45001", True), ("up = 15000 AND t > '0'", True),
            ("gaps BETWEEN 45000 AND 45100", True), ("up = 15000 OR near = 100", True),
            ("any_order = 45001", False), ("any_order IS NULL", False), ("up > 5", False),
            ("up = 15000 OR any_order = 45001", False), ("up = 15000 OR t = 'x'", False), ("near <> 5", False),
            ("gaps IS NULL", None), ("gaps IS NOT NULL AND up < 20000", None), ("up = -1", False),
        ]
        if "helpers" in modes and len(os.sched_getaffinity(0)) > 3:
            for face in faces:
                plan = sql(db, modes["helpers"] + f"EXPLAIN (ANALYZE) SELECT * FROM {face}indexed WHERE step = 5")
                assert "Lakehouse Helpers Started: 0" not in plan and "Lakehouse Helpers Started" in plan, plan
                assert "Iceberg rows skipped by page" in plan, plan
        checked = 0
        total = "count(*), sum(up), sum(near), count(gaps), min(t), max(moment)"
        for condition, leaves_out in asked:
            want = sql(db, f"SELECT {total} FROM heap WHERE {condition}")
            for table in tables:
                for mode in modes.values():
                    got = proved(db, mode, f"SELECT {total} FROM {table} WHERE {condition}")
                    assert got == want, (table, mode, condition, got, want)
                    checked += 1
                found = skipped(db, table, condition)
                if not table.endswith("indexed"):
                    assert found == 0, (table, condition, found)
                elif leaves_out is not None:
                    assert (found > 0) == leaves_out, (table, condition, found)
        # The bounds of the build side reach the pages of the probe side. The key
        # of "nothing" lies in every row group and in no page.
        for table in tables:
            face = "managed_" if table.startswith("managed_") else ""
            for name, mode in modes.items():
                for build, on in (("wanted", "p.up = b.up"), ("wanted", "p.step = b.step"), ("nothing", "p.step = b.step"),
                                  ("ends", "p.step = b.step"), ("nothing", "p.up = b.up AND p.step = b.step")):
                    query = f"SELECT count(*), min(p.near) FROM {{}} p JOIN {face}{build} b ON {on}"
                    got = proved(db, mode, query.format(table))
                    want = sql(db, query.format("heap"))
                    assert got == want, (table, name, build, got, want)
                    checked += 1
                # The lower join looks at the probe before it reads its own build
                # side, whose error must not be lost with the pages.
                fixed = mode + ("SET join_collapse_limit = 1; SET enable_hashagg = off; SET enable_mergejoin = off; "
                                "SET enable_nestloop = off; ")
                lower = f"(SELECT one, max(1 / (one - one)) AS m FROM {face}wanted GROUP BY one) g ON p.near = g.one"
                query = f"FROM ({table} p JOIN {lower}) JOIN {face}nothing b ON p.step = b.step"
                sql(db, fixed + "SELECT p.near, g.m " + query, error="22012")
                if name == "serial":
                    text = sql(db, fixed + "EXPLAIN (ANALYZE, FORMAT JSON) SELECT p.near, g.m " + query.replace(
                        "1 / (one - one)", "one"))
                    probe = [node for node in pruning.iter_plans(json.loads(text)[0]["Plan"])
                             if node.get("Alias") == "p" and "Iceberg files examined" in node]
                    assert len(probe) == 1, text
                    again = probe[0].get("Iceberg retried empty bound probe")
                    assert again is table.endswith("indexed"), (table, name, again, text)
        # The rows of the pages that are left are all deleted, those of the
        # others are not: the table is not empty either, and the lower build runs.
        ordered = ("SET join_collapse_limit = 1; SET enable_hashagg = off; SET enable_mergejoin = off; "
                            "SET enable_nestloop = off; ")
        for face in ("", "managed_") if len(tables) > len(files) else ("",):
            lower = f"(SELECT one, max(1 / (one - one)) AS m FROM {face}wanted GROUP BY one) g ON p.near = g.one"
            query = (f"FROM ({face}deleted_indexed p JOIN {lower}) JOIN {face}wanted b ON p.step = b.step")
            for mode in modes.values():
                sql(db, ordered + mode + "SELECT p.near, g.m " + query, error="22012")
            for condition in ("up = 15000", "near < 5000", "step = 5", "step BETWEEN 2000 AND 2100", "gaps IS NULL"):
                for mode in modes.values():
                    want = sql(db, f"SELECT {total} FROM heap WHERE step NOT BETWEEN 0 AND 2047 AND {condition}")
                    got = proved(db, mode, f"SELECT {total} FROM {face}deleted_indexed WHERE {condition}")
                    assert got == want, (face, mode, condition, got, want)
                    checked += 1
            assert skipped(db, f"{face}deleted_indexed", "step = 5") > 0
        sent = []
        for table in files:
            calls.clear()
            sql(db, SERIAL + f"SELECT * FROM {table} WHERE up = 15000")
            sent.append(pruning.count_data_gets(calls, db, table))
        assert 0 < sent[0] < sent[1], sent
    return {"answers_checked": checked + first + limits, "limit_answers_checked": limits, "requests_with_few_and_many_rows": first_sent, "requests_with_and_without_indexes": sent}


if __name__ == "__main__":
    assert "write_page_index" in inspect.signature(pq.write_table).parameters, f"PyArrow {pa.__version__} writes no page indexes"
    name = f"pages_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            result = main(name, directory)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "page-skipping", **result, "all_checks_passed": True}), flush=True)
