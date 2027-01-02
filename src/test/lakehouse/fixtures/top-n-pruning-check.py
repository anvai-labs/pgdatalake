#!/usr/bin/env python3
"""ORDER BY key LIMIT n skips the files that cannot reach its result.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py. Python sorts the rows written for each answer, and
the origin's own log says which data files were read.

Pins:
  1. Every answer is the sorted rows' own, with the setting on and off: both
     directions, integer and date keys, NULLs, ties broken by a second column,
     OFFSET, filters, a position delete, and a file without bounds. Serial, in
     parallel, with scan helpers and with files opened ahead.
  2. Files strictly beyond the cutoff are not read. A file that touches it is.
     Files with the best keys are read first, also ahead of need. The rows keep
     their addresses.
  3. WITH TIES, no LIMIT, a bound above the limit of kept keys, an expression
     key and an expression or filter that can fail read every file.
  4. A rescan begins again: with another bound, another OFFSET or another filter,
     and, in a build with assertions, with no key left over from a parallel pass.
  5. Workers share the tightest cutoff, and take none where the leader has none.
  6. A managed scan that projects or filters takes the cutoff. A change
     by its own transaction prevents this only when the scan can see it.
  7. A cursor and a cached plan keep their answers; the setting is off by default.
  8. NULLS FIRST: a NULL takes one of the n places, and a file or row group that
     may hold one is read. Once NULLs fill the places, only those are. A file
     without the column is one of them.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from datetime import date, timedelta
from functools import partial
from importlib import import_module
from itertools import product
import json
import os
import random
from pathlib import Path
import struct
import sys
import time
from tempfile import TemporaryDirectory
from threading import Lock
from unittest.mock import patch

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402
from scan_helper_checks import NO_ROW, claimed, happened, has_helpers, is_fork, managed_tables  # noqa: E402

pages = import_module("page-skipping-check")
write = import_module("date-pushdown-check").write

COLUMNS = {"i": (pa.int32(), "int", "integer"), "l": (pa.int64(), "long", "bigint"),
           "d": (pa.date32(), "date", "date"), "u": (pa.int32(), "int", "integer")}
NAMES = list(COLUMNS)
FIELDS = [pruning.fid(c, COLUMNS[c][0], n) for n, c in enumerate(NAMES, 1)]
ICE = [{"id": n, "name": c, "required": False, "type": COLUMNS[c][1]} for n, c in enumerate(NAMES, 1)]
PARTS, ROWS, BIG = 8, 40, 2**63 - 1
ON = "SET lakehouse.top_n_pruning = on; "
COLD = "SET lakehouse.instance_cache = off; "
ALONE = "SET lakehouse.file_open_concurrency = 1; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
            "SET max_parallel_workers_per_gather = 2; ")
SERIAL = "SET max_parallel_workers_per_gather = 0; "
MODES = {"serial": SERIAL + ALONE, "ahead": SERIAL + "SET lakehouse.file_open_concurrency = 4; ",
         "helpers": "SET parallel_setup_cost = 1e12; SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ", "parallel": PARALLEL}
SAYS = "Iceberg files skipped by top N"
CUT = "Iceberg rows skipped by top N"
DEEP = 9000
FIRST = "Iceberg top N best files first"
# Only a server that names its storage opens files ahead.
ROOTED = ("up", "down", "scattered", "holes")
BARE = {"up": "unbounded", "holes": "unbounded_holes"}


def rising():
    """Files of rising keys. Each begins with the key the one before ends with."""
    files = []
    for part in range(PARTS):
        rows = []
        for n in range(ROWS):
            key = part * (ROWS - 1) + (n * 7) % ROWS
            rows.append((key - 100, (key - 100) * 2**40, key - 50, part * ROWS + n))
        files.append(rows)
    return files


UP = rising()
# The key is NULL in every fifth row and in all of the third file.
NULLS = [[(None if n % 5 == 0 or part == 2 else i, l, d, u) for n, (i, l, d, u) in enumerate(rows)]
         for part, rows in enumerate(UP)]
ENDS = [[(1, BIG, 1, 0), (2, -BIG - 1, 2, 1)], [(3, BIG - 1, 3, 2), (4, -BIG, 4, 3)], [(5, 0, 5, 4)]]
TABLES = {"up": UP, "down": UP[::-1], "nulls": NULLS, "nulls_down": NULLS[::-1], "blind": UP, "ends": ENDS,
          "deleted": UP}


def scattered():
    """Files over random, overlapping stretches of keys, in no order."""
    rng, files = random.Random(8), []
    for part in range(16):
        low, wide = rng.randrange(1000), rng.choice([5, 60, 400])
        files.append([(key, key * 2**40, key, part * 25 + n)
                      for n, key in enumerate(rng.randrange(low, low + wide) for _ in range(25))])
    return files


TABLES["scattered"] = scattered()
# Some files hold a few NULLs, some none, one nothing else.
TABLES["holes"] = [[(None, None, None, row[3]) if part == 9 or part % 3 == 1 and n % 6 == 0 else row
                    for n, row in enumerate(rows)] for part, rows in enumerate(TABLES["scattered"])]
# Two files are from before `i` was added. Those of `renewed` hold a dropped
# column of that name, whose statistics say nothing about the new one.
WITHOUT = (1, 4)
TABLES["added"] = TABLES["renewed"] = [[(None, *row[1:]) if part in WITHOUT else row for row in rows]
                                       for part, rows in enumerate(UP)]
GONE = [0, 1, 2, 3, 4, 5]


def wide():
    """Files of more rows than are handed over at once, over overlapping stretches of keys."""
    rng, files = random.Random(5), []
    for part in range(12):
        low = rng.randrange(3000)
        files.append([(None,) * 3 + (part * 300 + n,) if part in (1, 5, 9, 10, 11) and n % 9 == 0 else
                      (key, key * 2**40, key, part * 300 + n)
                      for n, key in enumerate(rng.randrange(low, low + 900) for _ in range(300))])
    return files


TABLES["wide"] = wide()


def bounds_of(rows):
    lower, upper, values, nulls = {}, {}, {}, {}
    for n, name in enumerate(NAMES, 1):
        known = [row[n - 1] for row in rows if row[n - 1] is not None]
        values[n], nulls[n] = len(rows), len(rows) - len(known)
        if known:
            code = "<q" if COLUMNS[name][1] == "long" else "<i"
            lower[n], upper[n] = struct.pack(code, min(known)), struct.pack(code, max(known))
    return lower, upper, values, nulls


def older(name, write_table, table, path, **options):
    """Write the files of WITHOUT as their time left them."""
    if int(Path(path).stem.split("-")[1]) in WITHOUT:
        if name == "added":
            table = table.drop_columns(["i"])
        else:
            dropped = pa.field("i", pa.int32(), metadata={"PARQUET:field_id": "9"})
            table = table.set_column(0, dropped, pa.array(range(500, 500 + len(table)), pa.int32()))
    write_table(table, path, **dict(options, row_group_size=10))


def left(table):
    """Each file's rows but the deleted ones."""
    files = [list(rows) for rows in TABLES[table]]
    if table == "deleted":
        files[0] = [row for n, row in enumerate(files[0]) if n not in GONE]
    return files


def live(table):
    return [row for rows in left(table) for row in rows]


def ordered(rows, key, descending, nulls_first=False):
    """By the key, then by `u`, which no two rows share."""
    at = NAMES.index(key)
    known = sorted((row for row in rows if row[at] is not None),
                   key=lambda row: (-row[at] if descending else row[at], row[3]))
    empty = sorted((row for row in rows if row[at] is None), key=lambda row: row[3])
    return empty + known if nulls_first else known + empty


def visit_key(table, part, key, descending, nulls_first):
    """Files whose best key is better are read first."""
    at, sign = NAMES.index(key), -1 if descending else 1
    rows = TABLES[table][part]
    known = sorted(sign * row[at] for row in rows if row[at] is not None)
    untold = (table, part) == ("blind", 5) or table in ("added", "renewed") and part in WITHOUT and key == "i"
    # Without metrics a file may hold a NULL, and its keys are unknown.
    best = (untold or not known, *([] if untold else known[:1] + known[-1:]))
    return not (nulls_first and (untold or len(known) < len(rows))), best, part


def needed(table, limit, key, descending, nulls_first=False):
    """The files a serial scan has to read: each but those beyond the keys before it.
    The metrics speak of every row in a file, the keys held only of those not deleted.
    Files whose best key is better are read first."""
    at, sign, held, read = NAMES.index(key), -1 if descending else 1, [], []

    def ranks(rows):
        known = [(1, sign * row[at]) for row in rows if row[at] is not None]
        return sorted(known + [(0, 0)] * (nulls_first * (len(rows) - len(known))))

    files = list(zip(TABLES[table], left(table), strict=True))
    for part in sorted(range(len(files)), key=lambda part: visit_key(table, part, key, descending, nulls_first)):
        rows, kept = files[part]
        stored = ranks(rows)
        # Without bounds, or of NULLs alone, there is nothing to compare.
        if stored and (table, part) != ("blind", 5) and len(held) == limit and stored[0] > held[-1]:
            continue
        read.append(part)
        held = sorted(held + ranks(kept))[:limit]
    return sorted(read)


def passing(table, limit, key, descending, nulls_first=False):
    """The rows a serial scan hands over, and those it cuts from the files it reads."""
    at, sign = NAMES.index(key), -1 if descending else 1
    read = needed(table, limit, key, descending, nulls_first)
    files = left(table)

    def rank(row):
        return (0 if nulls_first else 2, 0) if row[at] is None else (1, sign * row[at])

    held, came = [], 0
    for part in sorted(read, key=lambda part: visit_key(table, part, key, descending, nulls_first)):
        rows = [rank(row) for row in files[part]]
        kept = [one for one in rows if len(held) < limit or one <= held[-1]]
        came += len(kept)
        # NULL last never fills a place.
        held = sorted(held + [one for one in kept if one[0] < 2])[:limit]
    return came, sum(len(files[part]) for part in read) - came


def text(rows, key):
    def show(value):
        if value is None:
            return ""
        return str(date(1970, 1, 1) + timedelta(days=value)) if key == "d" else str(value)
    return [f"{show(row[NAMES.index(key)])}|{row[3]}" for row in rows]


class Delays(dict):
    """Seconds to wait by path. With a pair of paths set, the first one waits until the second was asked for, and the
    second one until the first had half a second without a request: two processes read them, and in that order. All
    holds end five seconds after the first request, if one process reads both."""
    pair = ()
    asked = {}

    def turns(self, *pair):
        self.asked = {}
        self.pair = pair

    def get(self, path, default=None):
        if path not in self.pair:
            return super().get(path, default)
        fast, slow = self.pair
        asked = self.asked
        limit = asked.setdefault("limit", time.monotonic() + 5)
        asked[path] = time.monotonic()
        while time.monotonic() < limit and (
                slow not in asked if path == fast else time.monotonic() - asked.get(fast, limit) < 0.5):
            time.sleep(0.01)
        asked[path] = time.monotonic()
        return 0


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, files in TABLES.items():
        written = []
        for part, rows in enumerate(files):
            bounds = ({}, {}, {}, {}) if name == "blind" and part == 5 else bounds_of(rows)
            if name in ("added", "renewed") and part in WITHOUT:
                for metric in bounds:
                    metric.pop(1, None)
            written.append((f"part-{part}.parquet", [pa.array([row[n] for row in rows], field.type)
                                                     for n, field in enumerate(FIELDS)], bounds))
        if name in ("added", "renewed"):
            with patch.object(pruning.pq, "write_table", partial(older, name, pruning.pq.write_table)):
                write(root, db, objects, name, FIELDS, ICE, written)
        else:
            write(root, db, objects, name, FIELDS, ICE, written)
        if name in BARE:
            # No file bounds. Only Parquet row groups can be pruned.
            groups = [(file, arrays, None) for file, arrays, _ in written]
            with patch.object(pruning, "write_iceberg_table", partial(pruning.write_iceberg_table, row_group_size=10)):
                write(root, db, objects, BARE[name], FIELDS, ICE, groups)
    # More rows than the most keys kept.
    long = [[(part * 6000 + n, 0, 0, part * 6000 + n) for n in range(6000)] for part in range(3)]
    write(root, db, objects, "long", FIELDS, ICE, [
        (f"part-{part}.parquet", [pa.array([row[n] for row in rows], field.type) for n, field in enumerate(FIELDS)],
         bounds_of(rows)) for part, rows in enumerate(long)])
    # One file of several batches.
    deep = [(n, n, 0, n) for n in range(DEEP)]
    write(root, db, objects, "deep", FIELDS, ICE, [
        ("part-0.parquet", [pa.array([row[n] for row in deep], field.type) for n, field in enumerate(FIELDS)], bounds_of(deep))])
    # The second file holds rows that a LIMIT of 90 needs, and the last one the best key.
    write(root, db, objects, "regrown", FIELDS, ICE, [
        (f"part-{part}.parquet", [pa.array([key if n != 2 else 0 for key in keys], field.type) for n, field in enumerate(FIELDS)],
         bounds_of([(key, key, 0, key) for key in keys]))
        for part, keys in enumerate((range(145, 44, -1), range(74, 29, -1), [*range(10**8, 10**8 + 600_000), 1]))])
    # The second file falls: each of its batches moves a cutoff of its own rows, which cuts none of them.
    write(root, db, objects, "falls", FIELDS, ICE, [
        (f"part-{part}.parquet", [pa.array([row[n] for row in rows], field.type) for n, field in enumerate(FIELDS)], bounds_of(rows))
        for part, rows in enumerate((deep, [(n, -1, 0, n) for n in reversed(range(DEEP, 5 * DEEP))]))])
    location = f"s3://warehouse/{db}/deleted"
    # The helper takes the first data file it finds.
    found = Path.glob
    with patch.object(Path, "glob", lambda self, pattern: iter(sorted(found(self, pattern)))):
        pages.delete_rows(root / "deleted", location, GONE, PARTS * ROWS)
    for path in (root / "deleted").iterdir():
        objects[f"/warehouse/{db}/deleted/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/deleted"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((root / "deleted" / "metadata.json").read_bytes())}).encode()

    delays = Delays()
    with pruning.delayed_origins(objects, delays) as (endpoint, calls):
        declared = ", ".join(f"{c} {COLUMNS[c][2]}" for c in NAMES)
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in (*TABLES, "long", "deep", "falls", "regrown", *BARE.values()))}""")
        for name in ROOTED:
            metadata = json.loads((root / name / "metadata.json").read_bytes())
            sql(db, f"""
                CREATE SERVER rooted_{name} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                    (endpoint '{endpoint}', warehouse 'smoke', catalog_prefix 'enrolled', s3_endpoint '{endpoint}', s3_region 'us-east-1',
                     storage_root '{metadata["location"]}', expected_table_uuid '{metadata["table-uuid"]}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER rooted_{name} OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE FOREIGN TABLE r_{name} ({declared}) SERVER rooted_{name} OPTIONS (table '{db}.{name}', snapshot_id '1')""")

        cow = managed_tables(lambda query: sql(db, query))
        fork = is_fork(lambda query: sql(db, query))
        if not has_helpers(lambda query: sql(db, query)):
            del MODES["helpers"]

        one_at_a_time = Lock()

        def run(settings, query, table, *declines):
            """The rows, and the files of the table read. No two threads share a table."""
            before, mode = len(calls), claimed(settings)
            # Each scan can need both worker slots or the full helper allowance.
            with one_at_a_time if mode in ("helpers", "workers") else nullcontext():
                got = sql(db, COLD + settings + query).splitlines()
                read = sorted({int(path.split("part-")[1].split(".")[0]) for _, path in calls[before:]
                               if f"/{table}/part-" in path})
                if mode != "neither" and ";" not in query:
                    happened(sql(db, COLD + settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query), mode, declines if got else (*declines, *NO_ROW))
            return got, read

        # Pin 1.
        def answers(table):
            checked, rows, every = 0, live(table), list(range(len(TABLES[table])))
            limits = ((1, 0), (2, 0), (3, 0)) if table == "ends" else ((1, 0), (7, 0), (3, 45), (400, 0))
            for key in ("i", "l", "d"):
                for way in ("ASC", "DESC"):
                    for nulls in ("LAST", "FIRST"):
                        want = text(ordered(rows, key, way == "DESC", nulls == "FIRST"), key)
                        for limit, offset in limits:
                            query = (f"SELECT {key}, u FROM {table} ORDER BY {key} {way} NULLS {nulls}, u "
                                     f"LIMIT {limit} OFFSET {offset}")
                            for mode, settings in MODES.items():
                                if mode != "serial" and (key == "l" or limit == 1) and table != "ends":
                                    continue
                                got, read = run(settings + ON, query, table)
                                assert got == want[offset:offset + limit], (query, mode, got)
                                if mode == "serial":
                                    files = needed(table, limit + offset, key, way == "DESC", nulls == "FIRST")
                                    assert read == files, (query, read, files)
                                checked += 1
                            # The reference is Python's: with the setting off, one limit is enough.
                            if limit in (3, 7) and offset == 0:
                                got, read = run(MODES["serial"], query, table)
                                assert got == want[offset:offset + limit] and read == every, (query, got, read)
            return checked

        with ThreadPoolExecutor(4) as pool:
            checked = sum(pool.map(answers, TABLES))

        # Pin 2. Forty rows a file; the next file begins with the last key.
        for query, table, want in (
                ("SELECT i, u FROM up ORDER BY i, u LIMIT 39", "up", [0]),
                ("SELECT i, u FROM up ORDER BY i, u LIMIT 40", "up", [0, 1]),
                ("SELECT i, u FROM up ORDER BY i, u LIMIT 3 OFFSET 36", "up", [0]),
                ("SELECT d, u FROM up ORDER BY d, u LIMIT 5", "up", [0]),
                ("SELECT l, u FROM down ORDER BY l DESC NULLS LAST, u LIMIT 39", "down", [0]),
                ("SELECT l, u FROM down ORDER BY l DESC NULLS LAST, u LIMIT 40", "down", [0, 1]),
                ("SELECT i, u FROM nulls ORDER BY i, u LIMIT 5", "nulls", [0, 2]),  # NULLs alone have no bounds
                ("SELECT i, u FROM blind ORDER BY i, u LIMIT 5", "blind", [0, 5]),
                ("SELECT i, u FROM deleted ORDER BY i, u LIMIT 34", "deleted", [0, 1]),
                ("SELECT i, u FROM up WHERE u >= 38 ORDER BY i, u LIMIT 3", "up", [0, 1]),
                # A list with a row in every file. The cutoff alone leaves files out.
                (f"SELECT i, u FROM up WHERE u IN ({', '.join(str(part * 40 + 5) for part in range(PARTS))}) ORDER BY i, u LIMIT 1", "up", [0]),
                # The planner computes this above the Sort, for the result alone.
                ("SELECT i, random() >= 0 FROM up ORDER BY i, u LIMIT 5", "up", [0]),
                # The plan has the worst keys first. The best file is read first all the same.
                ("SELECT i, u FROM down ORDER BY i, u LIMIT 5", "down", [PARTS - 1]),
                ("SELECT i, u FROM up ORDER BY i DESC, u LIMIT 39", "up", [PARTS - 1])):
            got, read = run(MODES["serial"] + ON, query, table)
            assert read == want, (query, read, want)
            assert got == run(MODES["serial"], query, table)[0], query
        for mode, settings in MODES.items():
            # In the order of the plan, one of the two would read every file.
            for way, best in (("ASC", 0), ("DESC", PARTS - 1)):
                for table in ("up", "down"):
                    _, read = run(settings + ON, f"SELECT i, u FROM {table} ORDER BY i {way} NULLS LAST, u LIMIT 5", table)
                    at = best if table == "up" else PARTS - 1 - best
                    assert at in read and len(read) < PARTS, (mode, way, table, read)
        plan = json.loads(sql(db, COLD + MODES["serial"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                  "SELECT i, u FROM up ORDER BY i, u LIMIT 5"))[0]["Plan"]
        assert [node[SAYS] for node in pruning.iter_plans(plan) if SAYS in node] == [PARTS - 1], plan
        plan = json.loads(sql(db, COLD + PARALLEL + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                  "SELECT i, u FROM up ORDER BY i, u LIMIT 5"))[0]["Plan"]
        nodes = list(pruning.iter_plans(plan))
        assert any(node["Node Type"] == "Gather Merge" and node["Workers Launched"] > 0 for node in nodes), plan
        assert [node[SAYS] > 0 for node in nodes if SAYS in node] == [True], plan

        # Each file is read once, in any order and by any process. A limit above the
        # rows keeps every key, so nothing is skipped and a file lost would show.
        for table in ("down", "scattered", "nulls_down"):
            total = len(live(table))
            for mode, settings in MODES.items():
                for way in ("ASC", "DESC"):
                    got, read = run(settings + ON, f"SELECT i, u FROM {table} ORDER BY i {way}, u LIMIT {total + 1}", table)
                    assert got == text(ordered(live(table), "i", way == "DESC", way == "DESC"), "i"), (table, mode, way)
                    assert read == list(range(len(TABLES[table]))), (table, mode, way, read)
        for mode, settings in MODES.items():
            for way, first in (("ASC", True), ("DESC", False)):
                plan = json.loads(sql(db, COLD + settings + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                          f"SELECT i, u FROM down ORDER BY i {way} NULLS LAST, u LIMIT 5"))[0]["Plan"]
                assert [node[FIRST] for node in pruning.iter_plans(plan) if FIRST in node] == [first], (mode, way, plan)

        # No bound to use, no other order.
        for settings in (MODES["serial"], PARALLEL):
            for limit in ("", "LIMIT 10001"):
                plan = json.loads(sql(db, COLD + settings + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                          f"SELECT i, u FROM down ORDER BY i, u {limit}"))[0]["Plan"]
                nodes = list(pruning.iter_plans(plan))
                assert [node[FIRST] for node in nodes if FIRST in node] == [False], (limit, plan)
                assert any(node["Node Type"] == "Gather Merge" for node in nodes) == (settings == PARALLEL), plan
        # Files are opened ahead alike, whichever way they are visited.
        ahead = []
        for table, way in (("up", "ASC"), ("up", "DESC"), ("down", "ASC"), ("down", "DESC")):
            plan = json.loads(sql(db, COLD + MODES["ahead"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                      f"SELECT i, u FROM r_{table} ORDER BY i {way} NULLS LAST, u LIMIT 400"))[0]["Plan"]
            scan, = (node for node in pruning.iter_plans(plan) if FIRST in node)
            # How many are reused depends on how fast they come.
            ahead.append(scan["Iceberg footer lookahead started"])
        assert ahead[0] > 0 and len(set(ahead)) == 1, ahead
        for table in ROOTED:
            for way in ("ASC", "DESC"):
                for nulls in ("LAST", "FIRST"):
                    rows = text(ordered(live(table), "i", way == "DESC", nulls == "FIRST"), "i")
                    for limit in (1, 5, 30, 90, 300):
                        got, _ = run(MODES["ahead"] + ON, f"SELECT i, u FROM r_{table} ORDER BY i {way} NULLS {nulls}, u LIMIT {limit}", table)
                        assert got == rows[:limit], (table, way, nulls, limit, got)

        for limit in (1, 2, 3, 7, 10, 24, 25, 26, 60, 110):
            for way in ("ASC", "DESC"):
                got, read = run(MODES["serial"] + ON, f"SELECT i, u FROM scattered ORDER BY i {way} NULLS LAST, u LIMIT {limit}",
                                "scattered")
                assert got == text(ordered(live("scattered"), "i", way == "DESC"), "i")[:limit], (limit, way, got)
                assert read == needed("scattered", limit, "i", way == "DESC"), (limit, way, read)

        # Keys reach the reader 128 at a time. One lost moves the cutoff by a rank, which
        # shows only at the limits where another file is needed.
        def handed_over(way, nulls):
            rows = text(ordered(live("wide"), "i", way == "DESC", nulls == "FIRST"), "i")
            files = {limit: needed("wide", limit, "i", way == "DESC", nulls == "FIRST") for limit in range(129, 1101)}
            turns = [limit for limit in range(130, 1101) if files[limit] != files[limit - 1]]
            assert turns, (way, nulls)
            for limit in (127, 128, *sorted({n for turn in turns for n in (turn - 1, turn)})):
                query = f"SELECT i, u FROM wide ORDER BY i {way} NULLS {nulls}, u LIMIT {limit}"
                got, read = run(MODES["serial"] + ON, query, "wide")
                assert got == rows[:limit], query
                assert read == needed("wide", limit, "i", way == "DESC", nulls == "FIRST"), (query, read)

        for way in ("ASC", "DESC"):
            for nulls in ("LAST", "FIRST"):
                handed_over(way, nulls)
                # A parallel pass can end with keys not handed over, most of all when it reads
                # every file. The next one must not count them: the filter asserts it has none.
                if fork:
                    passes = (300, 5000, 90, 5000, 700, 5000, 60, 5000, 420)
                    got, _ = run(MODES["parallel"] + ON, f"SELECT o, q.* FROM unnest(ARRAY{list(passes)}) WITH ORDINALITY x (n, o), LATERAL "
                                 f"(SELECT i, u FROM wide ORDER BY i {way} NULLS {nulls}, u LIMIT n) q ORDER BY o, i {way} NULLS {nulls}, u", "wide")
                    rows = text(ordered(live("wide"), "i", way == "DESC", nulls == "FIRST"), "i")
                    assert got == [f"{o}|{row}" for o, n in enumerate(passes, 1) for row in rows[:n]], (way, nulls)
        for limit, want in ((10000, [0, 1]), (10001, [0, 1, 2])):
            got, read = run(MODES["serial"] + ON, f"SELECT i, u FROM long ORDER BY i, u LIMIT {limit}", "long")
            assert len(got) == limit and got[-1] == f"{limit - 1}|{limit - 1}" and read == want, (limit, len(got), read)
        if "helpers" in MODES:
            plan = json.loads(sql(db, COLD + MODES["helpers"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) "
                                      "SELECT i, u FROM up ORDER BY i, u LIMIT 5"))[0]["Plan"]
            ran = [node for node in pruning.iter_plans(plan) if SAYS in node]
            assert len(ran) == 1 and ran[0]["Lakehouse Helpers Started"] > 0 and ran[0][SAYS] == PARTS - 1, plan

        # A file that is open gives no row beyond the cutoff either, from its next batch on.
        def rows_of(settings, query):
            plan = json.loads(sql(db, COLD + settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query))[0]["Plan"]
            scan, = (node for node in pruning.iter_plans(plan) if CUT in node)
            return round(scan["Actual Rows"] * scan["Actual Loops"]), scan[CUT], plan

        for mode, settings in MODES.items():
            came, cut, plan = rows_of(settings + ON, "SELECT i, u FROM deep ORDER BY i, u LIMIT 5")
            # Helpers can have decoded the whole file before its first row is seen, but not each time.
            for _ in range(20 * (mode == "helpers")):
                if cut > 0:
                    break
                came, cut, plan = rows_of(settings + ON, "SELECT i, u FROM deep ORDER BY i, u LIMIT 5")
            assert cut > 0 and came + cut == DEEP, (mode, came, cut, plan)
            # The scan ends with its worst keys: each batch moves the cutoff, and none is cut.
            came, cut, plan = rows_of(settings + ON, "SELECT i, u FROM deep ORDER BY i DESC, u LIMIT 5")
            assert (came, cut) == (DEEP, 0), (mode, came, cut, plan)
        # What workers cut is counted without the leader's help too. Two of them make a parallel plan cheaper.
        if fork:
            came, cut, plan = rows_of(PARALLEL + "SET parallel_leader_participation = off; "
                                      "SET lakehouse.stats_source = recorded; SET lakehouse.plan_rows_mode = metadata; " + ON, "SELECT i, u FROM long ORDER BY i, u LIMIT 5")
            scan, = (node for node in pruning.iter_plans(plan) if CUT in node)
            launched = [node["Workers Launched"] for node in pruning.iter_plans(plan) if "Workers Launched" in node]
            assert launched and launched[0] > 0 and scan["Parallel Aware"], plan
            assert cut > 0 and came + cut == scan["Iceberg rows (parquet metadata)"] * (3 - scan[SAYS]) // 3, (came, cut, plan)
            # Two workers, a file each. The one with the slow file leaves out rows by the keys of the other one. This
            # needs four CPUs, as every parallel plan here, and two free worker slots.
            alone = PARALLEL + "SET parallel_leader_participation = off; SET lakehouse.stats_source = recorded; SET lakehouse.plan_rows_mode = metadata; "
            pair = [f"/warehouse/{db}/falls/part-{part}.parquet" for part in range(2)]
            assert all(path in objects for path in pair)
            # The filter drops every row of the slow file, in PostgreSQL: that worker never has a key of its own.
            for where, way, limit in (("", "ASC NULLS LAST", 5), ("", "ASC NULLS FIRST", 5), ("", "ASC", 1000), ("WHERE l >= i", "ASC", 5)):
                query = f"SELECT i, u FROM falls {where} ORDER BY i {way}, u LIMIT {limit}"
                # On a busy machine a single worker can read both files. It skips the second one.
                for _ in range(5):
                    delays.turns(*pair)
                    came, cut, plan = rows_of(alone + ON, query)
                    if cut > DEEP:
                        break
                scan, = (node for node in pruning.iter_plans(plan) if CUT in node)
                launched = [node["Workers Launched"] for node in pruning.iter_plans(plan) if "Workers Launched" in node]
                assert launched == [2], ("two workers have to start", launched, plan)
                assert scan["Parallel Aware"] and scan[SAYS] == 0 and cut > DEEP, (query, came, cut, plan)
                delays.turns()
                assert sql(db, COLD + alone + ON + query).splitlines() == [f"{n}|{n}" for n in range(limit)], query
        # A parallel scan whose LIMIT can change between passes. Workers of an unmodified PostgreSQL keep the first one, so
        # there the scan takes no cutoff at all. A LIMIT that is the same in each pass has one, and so has a serial scan.
        mixed = (PARALLEL + "SET max_parallel_workers_per_gather = 1; SET lakehouse.stats_source = recorded; "
                 "SET lakehouse.plan_rows_mode = metadata; " + ON)
        twice = "SELECT n, q.* FROM (VALUES (5), (7)) v (n), LATERAL (SELECT i, u FROM long ORDER BY i, u LIMIT {}) q"
        for limit, varies in (("n", True), ("5 OFFSET n", True), ("(SELECT n)", True), ("(SELECT 5)", True),
                              ("5 + (random() * 0)::int", True), ("length(current_setting('port'))", True), ("5", False), ("NULL", False), ("$1", False)):
            for settings in (mixed, mixed + "SET max_parallel_workers_per_gather = 0; "):
                query = twice.format(limit)
                if limit == "$1":
                    settings += f"SET plan_cache_mode = force_generic_plan; PREPARE same (bigint) AS {query}; "
                    query = "EXECUTE same (5)"
                plan = json.loads(sql(db, COLD + settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query))[0]["Plan"]
                scan, = (node for node in pruning.iter_plans(plan) if "Iceberg files examined" in node)
                parallel = settings.startswith(mixed) and "per_gather = 0" not in settings
                assert scan["Parallel Aware"] == parallel, (limit, parallel, plan)
                assert (CUT in scan) == (fork or not (varies and parallel)), (limit, parallel, plan)
        # The workers of the fork get the new LIMIT, so no row is missing. An unmodified PostgreSQL can lose rows here
        # with any setting, by which process reads which file, so there only the plans above count.
        if fork:
            query = ("SELECT n, count(*), sum(i) FROM (SELECT n, q.* FROM unnest(ARRAY[3, 90]) n, "
                     "LATERAL (SELECT i, u FROM regrown ORDER BY i, u LIMIT n) q) z GROUP BY n ORDER BY n")
            best = sorted([1, *range(45, 146), *range(30, 75)])
            assert "Gather Merge" in sql(db, mixed + "EXPLAIN (COSTS OFF) " + query)
            delays[f"/warehouse/{db}/regrown/part-0.parquet"] = 0.02
            got = sql(db, COLD + mixed + query).splitlines()
            assert got == [f"{n}|{n}|{sum(best[:n])}" for n in (3, 90)], got
            delays.clear()
        # Every pass has its own cutoff, also after one that had none to use.
        once = rows_of(MODES["serial"] + ON, "SELECT i, u FROM deep ORDER BY i, u LIMIT 5")[1]
        for settings in (MODES["serial"], PARALLEL) if fork else (MODES["serial"],):
            _, cut, plan = rows_of(settings + ON, "SELECT n, q.* FROM (VALUES (5), (NULL), (5)) v (n), LATERAL "
                                                  "(SELECT i, u FROM deep ORDER BY i, u LIMIT n) q")
            assert cut == 2 * once if settings != PARALLEL else cut > 0, (cut, once, plan)
        # Nor does a pass that never fills its bound leave its file state to the next one.
        _, cut, plan = rows_of(MODES["serial"] + ON, "SELECT n, q.* FROM (VALUES (9999), (5)) v (n), LATERAL "
                                                     "(SELECT i, u FROM deep ORDER BY i, u LIMIT n) q")
        assert cut == once > 0, (cut, once, plan)
        # A serial scan gives exactly the rows that could still count. These files hold one batch each.
        seen = 0
        for table in TABLES:
            for way, nulls, limit in product(("ASC", "DESC"), ("LAST", "FIRST"), (5, 30, 70)):
                came, cut, plan = rows_of(MODES["serial"] + ON, f"SELECT i, u FROM {table} ORDER BY i {way} NULLS {nulls}, u LIMIT {limit}")
                want = passing(table, limit, "i", way == "DESC", nulls == "FIRST")
                # The footer of the file without bounds can rule out its rows first.
                assert came == want[0] and (cut == want[1] or table == "blind" and cut < want[1]), (table, way, nulls, limit, came, cut, want)
                seen += cut > 0
        assert seen > 30, seen

        # Pin 3.
        for query in ("SELECT i, u FROM up ORDER BY i, u", "SELECT i, u FROM up ORDER BY i FETCH FIRST 5 ROWS WITH TIES",
                      "SELECT i, u FROM up ORDER BY i + 0, u LIMIT 5",
                      "SELECT i, u FROM up ORDER BY i, u LIMIT NULL",
                      "SELECT i, 1000 / (u + 1) FROM up ORDER BY i, u LIMIT 5",
                      # A filter that can raise an error.
                      "SELECT i, u FROM up WHERE u % 40 < 30 ORDER BY i, u LIMIT 5",
                      "SELECT DISTINCT ON (i) i, u FROM up ORDER BY i, u LIMIT 5",
                      "SELECT i, count(*) FROM up GROUP BY i ORDER BY i LIMIT 5",
                      "SELECT i, row_number() OVER (ORDER BY i, u) FROM up ORDER BY i, u LIMIT 5"):
            got, read = run(MODES["serial"] + ON, query, "up")
            assert read == list(range(PARTS)), (query, read)
            assert got == run(MODES["serial"], query, "up")[0], query
        assert run(MODES["serial"] + ON, "SELECT i FROM up ORDER BY i LIMIT 0", "up") == ([], [])

        # An order of integers that is not theirs.
        sql(db, """CREATE FUNCTION turned(int, int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT btint4cmp($2, $1)';
            CREATE OPERATOR <~ (LEFTARG = int, RIGHTARG = int, FUNCTION = int4gt);
            CREATE OPERATOR <=~ (LEFTARG = int, RIGHTARG = int, FUNCTION = int4ge);
            CREATE OPERATOR >=~ (LEFTARG = int, RIGHTARG = int, FUNCTION = int4le);
            CREATE OPERATOR >~ (LEFTARG = int, RIGHTARG = int, FUNCTION = int4lt);
            CREATE OPERATOR CLASS turned_ops FOR TYPE int USING btree AS OPERATOR 1 <~, OPERATOR 2 <=~, OPERATOR 3 =,
                OPERATOR 4 >=~, OPERATOR 5 >~, FUNCTION 1 turned(int, int)""")
        for operator, descending in (("<~", True), (">~ NULLS LAST", False)):
            got, read = run(MODES["serial"] + ON, f"SELECT i, u FROM up ORDER BY i USING {operator}, u LIMIT 5", "up")
            assert got == text(ordered(live("up"), "i", descending), "i")[:5] and read == list(range(PARTS)), (operator, got, read)
        # The switch of all file skipping.
        got, read = run(MODES["serial"] + ON + "SET lakehouse.rowgroup_pruning = off; ",
                        "SELECT i, u FROM up ORDER BY i, u LIMIT 5", "up")
        assert got == text(ordered(live("up"), "i", False), "i")[:5] and read == list(range(PARTS)), (got, read)

        # Pin 8. The limits lie on both sides of the number of NULLs.
        holes = [part for part, rows in enumerate(TABLES["holes"]) if any(row[0] is None for row in rows)]
        nothing = sum(row[0] is None for row in live("holes"))
        for limit in (1, 2, 4, 5, 6, 24, 25, nothing - 1, nothing, nothing + 1, 100, 200):
            for way in ("ASC", "DESC"):
                query = f"SELECT i, u FROM {{}} ORDER BY i {way} NULLS FIRST, u LIMIT {limit}"
                want = text(ordered(live("holes"), "i", way == "DESC", True), "i")[:limit]
                for mode, settings in MODES.items():
                    got, read = run(settings + ON, query.format("holes"), "holes")
                    assert got == want, (query, mode, got)
                    assert set(holes) <= set(read), (query, mode, read)
                    if mode == "serial":
                        assert read == needed("holes", limit, "i", way == "DESC", True), (query, read)
                    got, _ = run(settings + ON, query.format("unbounded_holes"), "unbounded_holes")
                    assert got == want, (query, mode, "row groups", got)
        assert needed("holes", 5, "i", False, True) == holes, holes
        # Rows that tie on NULL in a file read late come first by `u DESC`.
        for name, table in (("holes", "holes"), ("holes", "unbounded_holes"), ("added", "added"), ("renewed", "renewed")):
            rows = sorted(live(name), key=lambda row: (row[0] is not None, row[0] or 0, -row[3]))
            for limit in (1, 5, 30, 79, 85):
                got, _ = run(MODES["serial"] + ON, f"SELECT i, u FROM {table} ORDER BY i NULLS FIRST, u DESC LIMIT {limit}", table)
                assert got == text(rows[:limit], "i"), (table, limit, got)
        # Which key a NULL puts out shows in the files read alone.
        for limit in range(26, 110, 3):
            for way in ("ASC", "DESC"):
                _, read = run(MODES["serial"] + ON, f"SELECT i, u FROM holes ORDER BY i {way} NULLS FIRST, u LIMIT {limit}", "holes")
                assert read == needed("holes", limit, "i", way == "DESC", True), (limit, way, read)
        for column, query in (("Iceberg row groups pruned", "unbounded_holes"), (SAYS, "holes")):
            plan = json.loads(sql(db, COLD + MODES["serial"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) SELECT d, u FROM "
                                  f"{query} ORDER BY d DESC, u LIMIT 5"))[0]["Plan"]
            scan, = (node for node in pruning.iter_plans(plan) if SAYS in node)
            assert scan["Iceberg top N cutoff"] and scan[column] > 0, plan
        # DESC says NULLS FIRST by itself. No NULL: the same files as NULLS LAST.
        assert run(MODES["serial"] + ON, "SELECT i, u FROM down ORDER BY i DESC, u LIMIT 5", "down")[1] == [0]
        # A pass starts without the NULLs of the last one.
        passes = (9, nothing + 10, nothing + 10, 9)
        got, _ = run(MODES["serial"] + ON, f"SELECT n, q.* FROM unnest(ARRAY{list(passes)}) n, LATERAL "
                     "(SELECT i, u FROM holes ORDER BY i DESC, u LIMIT n) q", "holes")
        want = text(ordered(live("holes"), "i", True, True), "i")
        assert got == [f"{n}|{row}" for n in passes for row in want[:n]], got

        # Pin 4.
        want = text(ordered(live("up"), "i", False), "i")
        sql(db, "CREATE TABLE loc AS SELECT * FROM (VALUES (1, 3, 0), (2, 90, 0), (3, 2, 100), (4, 3, 0)) v (id, n, o); ANALYZE loc")
        for mode, settings in MODES.items():
            # Workers of an unmodified PostgreSQL keep the first pass's bound, over any table.
            if mode == "parallel" and not fork:
                continue
            got, _ = run(settings + ON, "SELECT id, q.* FROM loc, LATERAL (SELECT i, u FROM up ORDER BY i, u LIMIT n OFFSET o) q "
                                        "ORDER BY id, i, u", "up")
            assert got == [f"{n}|{row}" for n, (limit, offset) in enumerate(((3, 0), (90, 0), (2, 100), (3, 0)), 1)
                           for row in want[offset:offset + limit]], got
        for settings in MODES.values():
            query = ("SELECT id, q.* FROM loc, LATERAL (SELECT i, u FROM up WHERE u >= loc.id * 60 ORDER BY i, u LIMIT 4) q "
                     "ORDER BY id, i, u")
            # Workers can scan loc alone. This compares answers and gives no credit
            # for a parallel scan of the lateral input.
            got, want_all = (run(how, query, "up", "parallel local input")[0] for how in (settings + ON, settings))
            assert got == want_all, query

        # Ninety rows reach the third file. Keys kept from an earlier pass would count twice.
        got, _ = run(MODES["serial"] + ON, "SELECT n, q.* FROM (VALUES (90), (45), (90)) v (n), LATERAL "
                     "(SELECT i, u FROM up ORDER BY i, u LIMIT n) q", "up")
        assert got == [f"{n}|{row}" for n in (90, 45, 90) for row in want[:n]], got

        # A pass without a limit between two with one.
        got, _ = run(MODES["serial"] + ON, "SELECT id, q.* FROM (VALUES (1, 3), (2, NULL), (3, 7)) v (id, n), LATERAL "
                     "(SELECT i, u FROM up ORDER BY i, u LIMIT n) q ORDER BY id, i, u", "up")
        assert got == [f"{n}|{row}" for n, limit in ((1, 3), (2, None), (3, 7)) for row in want[:limit]], len(got)
        # The first pass with a bound gets the order, whatever came before it.
        for settings in (MODES["serial"], PARALLEL) if fork else (MODES["serial"],):
            for first in ("NULL::int", "10001"):
                plan = json.loads(sql(db, COLD + settings + ON + "EXPLAIN (ANALYZE, FORMAT JSON) SELECT n, q.* FROM "
                                      f"(VALUES ({first}), (5), (5)) v (n), LATERAL (SELECT i, u FROM down ORDER BY i, u LIMIT n) q"))[0]["Plan"]
                scan, = (node for node in pruning.iter_plans(plan) if SAYS in node)
                assert scan[FIRST] and (scan[SAYS] == 2 * (PARTS - 1) if settings != PARALLEL else scan[SAYS] > 0), plan
        # Every pass skips.
        plan = json.loads(sql(db, COLD + MODES["serial"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) SELECT n, q.* FROM "
                              "(VALUES (3), (4), (5)) v (n), LATERAL (SELECT i, u FROM up ORDER BY i, u LIMIT n) q"))[0]["Plan"]
        assert [node[SAYS] for node in pruning.iter_plans(plan) if SAYS in node] == [3 * (PARTS - 1)], plan

        # Only the first pass installs a cutoff. Neither pass can skip a file.
        plan = json.loads(sql(db, COLD + MODES["serial"] + ON + "EXPLAIN (ANALYZE, FORMAT JSON) SELECT n, q.* FROM "
                              "(VALUES (5), (400)) v (n), LATERAL (SELECT i, u FROM unbounded ORDER BY i, u LIMIT n) q"))[0]["Plan"]
        scans = [node for node in pruning.iter_plans(plan) if SAYS in node]
        assert len(scans) == 1 and scans[0]["Actual Loops"] == 2 and scans[0][SAYS] == 0, plan
        assert scans[0]["Iceberg row groups pruned"] > 0 and scans[0]["Iceberg top N cutoff"], plan

        # Pin 5.
        # A plan kept from before the leader stopped taking part: its worker reads alone.
        for table, limit, skipped, cutoff in (("up", 5, PARTS - 1, True), ("unbounded", 5, 0, True),
                                              ("unbounded", 400, 0, False)):
            output = sql(db, COLD + PARALLEL + ON + "SET plan_cache_mode = force_generic_plan; "
                         f"PREPARE alone AS SELECT i, u FROM {table} ORDER BY i, u LIMIT {limit}; "
                         "EXPLAIN (COSTS OFF, SUMMARY OFF) EXECUTE alone; SET parallel_leader_participation = off; "
                         "EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE alone")
            plan = json.loads("[" + output.split("\n[", 1)[1])[0]["Plan"]
            nodes = list(pruning.iter_plans(plan))
            assert [node["Workers Launched"] for node in nodes if node["Node Type"] == "Gather Merge"] == [1], plan
            scans = [node for node in nodes if SAYS in node]
            assert [node[SAYS] for node in scans] == [skipped], plan
            if table == "unbounded":
                # The row-group counter is local to the idle leader. Actual Rows includes the worker.
                assert scans[0]["Actual Rows"] == (ROWS if cutoff else PARTS * ROWS), plan
            assert scans[0]["Iceberg top N cutoff"] is cutoff, plan
        sql(db, """CREATE TABLE guarded AS SELECT 1 AS k; ALTER TABLE guarded ENABLE ROW LEVEL SECURITY;
            CREATE POLICY p ON guarded USING (true);
            CREATE FUNCTION secured() RETURNS SETOF int LANGUAGE sql STABLE PARALLEL SAFE AS 'SELECT k FROM guarded'""")
        # A worker follows the leader, which takes no cutoff here. So does the rule for a LIMIT that can change, above.
        query = "SELECT i, u, k FROM (SELECT i, u FROM up ORDER BY i, u LIMIT 5) q, secured() k ORDER BY 1, 2, 3"
        for settings, gather in ((MODES["serial"], False), (PARALLEL, True)):
            plan = sql(db, COLD + settings + "EXPLAIN " + query)
            assert ("Gather Merge" in plan) == gather, plan
            got, read = run(settings + ON, query, "up")
            assert got == [f"{row}|1" for row in want[:5]] and read == list(range(PARTS)), (settings, got, read)

        # Pin 6.
        if cow is not None:
            sql(db, COLD + MODES["serial"] + ON + "SET lakehouse.telemetry = on; SELECT i, u FROM up ORDER BY i, u LIMIT 5")
            scan = json.loads(sql(db, "SELECT reader_event FROM lakehouse.query_stats ORDER BY captured_at DESC LIMIT 1"))["scans"][0]
            assert scan["policy"]["top_n_pruning"] and scan["files"]["top_n_skipped"] == PARTS - 1, scan
            for name in ("up", "down", "nulls", "deleted"):
                sql(db, f"CREATE TABLE m_{name} ({declared}) USING lakehouse {cow}; "
                        f"SELECT lakehouse.attach_table('m_{name}', '{db}.{name}', 'catalog')")
            for name, way, nulls in (("up", "ASC", "LAST"), ("down", "DESC", "LAST"), ("nulls", "ASC", "LAST"), ("nulls", "DESC", "LAST"),
                                     ("deleted", "ASC", "LAST"), ("nulls", "ASC", "FIRST"), ("nulls", "DESC", "FIRST"), ("down", "DESC", "FIRST")):
                for key in ("i", "d"):
                    rows = text(ordered(live(name), key, way == "DESC", nulls == "FIRST"), key)
                    for limit, offset in ((5, 0), (30, 45), (400, 0)):
                        query = f"SELECT {key}, u FROM m_{name} ORDER BY {key} {way} NULLS {nulls}, u LIMIT {limit} OFFSET {offset}"
                        for mode, settings in MODES.items():
                            got, read = run(settings + ON, query, name)
                            assert got == rows[offset:offset + limit], (query, mode, got)
                            checked += 1
            for query, table in (("SELECT i, u FROM m_up ORDER BY i, u LIMIT 5", "up"),
                                 ("SELECT i, u FROM m_down ORDER BY i DESC NULLS LAST, u LIMIT 5", "down"),
                                 ("SELECT i, u FROM m_down ORDER BY i DESC, u LIMIT 5", "down")):
                assert run(MODES["serial"] + ON, query, table)[1] == [0], query
                assert run(MODES["serial"], query, table)[1] == list(range(PARTS)), query
            # A row keeps its address, whichever file is read first.
            for mode, settings in MODES.items():
                place = "SELECT ctid, i, u FROM m_down"
                every = set(sql(db, COLD + MODES["serial"] + place).splitlines())
                for limit in (5, 90):
                    # A system column makes it PostgreSQL's own scan, which neither helpers nor workers join.
                    got, _ = run(settings + ON, f"{place} ORDER BY i, u LIMIT {limit}", "down", "no scan")
                    assert len(got) == limit and set(got) <= every, (mode, got)
                    found = sql(db, COLD + settings + f"SELECT i, u FROM m_down WHERE ctid = '{got[0].split('|')[0]}'")
                    assert found == got[0].split("|", 1)[1], (mode, found, got[0])
            got, read = run(MODES["serial"] + ON, "BEGIN; INSERT INTO m_down VALUES (-7000, 0, '2000-01-01', 9001), (7000, 0, '2000-01-01', 9002); "
                            "SELECT i, u FROM m_down ORDER BY i DESC NULLS LAST, u LIMIT 2; ROLLBACK", "down")
            assert got == ["7000|9002", text(ordered(live("down"), "i", True), "i")[0]], got
            assert read == list(range(PARTS)), read
            # A change that the cursor does not see leaves it its cutoff. The rows that set
            # the cutoff are in its answer, whatever the transaction did to them later.
            best = text(ordered(live("down"), "i", True), "i")[:2]
            top = "SELECT i, u FROM m_down ORDER BY i DESC NULLS LAST, u LIMIT 2"
            insert = "INSERT INTO m_down VALUES (7000, 0, '2000-01-01', 9002); "
            first = f"WHERE i = {best[0].split('|')[0]}; "

            def requests(statements):
                before = len(calls)
                got = sql(db, COLD + MODES["serial"] + statements).splitlines()
                return got, Counter(path for _, path in calls[before:] if "/down/part-" in path)

            for change in (insert, f"DELETE FROM m_down {first}", f"UPDATE m_down SET i = -7000 {first}",
                           f"SAVEPOINT s; {insert}ROLLBACK TO s; ", f"SAVEPOINT s; DELETE FROM m_down {first}ROLLBACK TO s; {insert}"):
                # A DELETE and an UPDATE read every file themselves. The others are the cursor's.
                _, own = requests(f"BEGIN; {change}ROLLBACK")
                for setting, parts in ((ON, 1), ("", PARTS)):
                    got, read = requests(setting + f"BEGIN; DECLARE c CURSOR FOR {top}; {change}FETCH ALL FROM c; ROLLBACK")
                    assert got == best and len(read - own) == parts, (setting, change, got, own, read)
            # A staged table takes no cutoff at all: rows that are not published have no bounds.
            sql(db, f"CREATE TABLE s_down ({declared}) USING lakehouse; "
                    f"SELECT lakehouse.attach_table('s_down', '{db}.down', 'catalog'); "
                    "SELECT lakehouse.set_table_option('s_down', 'write_mode', 'staged'); "
                    "SELECT lakehouse.adopt_base('s_down')")
            for change in ("", insert, f"SAVEPOINT s; {insert}ROLLBACK TO s; "):
                got, read = run(MODES["serial"] + ON, f"BEGIN; DECLARE c CURSOR FOR {top}; {change}FETCH ALL FROM c; ROLLBACK"
                                .replace("m_down", "s_down"), "down")
                assert got == best and read == list(range(PARTS)), (change, got, read)
            # One that it sees ends the cutoff: from before the cursor, or from before its first
            # FETCH if a function runs the query. Each pass may take its own view of an undone one.
            twice = top.replace("LIMIT 2", "LIMIT 2 + 0 * k")
            sql(db, f"""CREATE FUNCTION best() RETURNS SETOF text LANGUAGE sql VOLATILE AS
                'SELECT i || ''|'' || u FROM generate_series(1, 2) k, LATERAL ({twice}) q'""")
            new = ["7000|9002", best[0]]
            for query, want_seen in ((f"{insert}DECLARE c CURSOR FOR {top}; ", new), (f"DECLARE c CURSOR FOR SELECT best(); {insert}", new * 2),
                                     (f"DECLARE c CURSOR FOR SELECT best(); SAVEPOINT s; {insert}FETCH 1 FROM c; ROLLBACK TO s; ", new + best)):
                got, read = run(MODES["serial"] + ON, f"BEGIN; {query}FETCH ALL FROM c; ROLLBACK", "down")
                assert got == want_seen and read == list(range(PARTS)), (query, got, read)
            # A row can appear after the first pass has used a cutoff: the one before in a running INSERT.
            sql(db, f"""CREATE FUNCTION peek() RETURNS trigger LANGUAGE plpgsql AS $$
                DECLARE c refcursor := 'c'; r record; BEGIN
                IF NEW.u = 9001 THEN OPEN c FOR SELECT q.* FROM generate_series(1, 2) k, LATERAL ({twice}) q; END IF;
                FOR n IN 1..2 LOOP
                    FETCH c INTO r;
                    PERFORM set_config('peek.seen', current_setting('peek.seen', true) || r.i || '|' || r.u || ' ', true);
                END LOOP;
                RETURN NEW; END$$;
                CREATE TRIGGER peek BEFORE INSERT ON m_down FOR EACH ROW WHEN (NEW.u > 9000) EXECUTE FUNCTION peek()""")
            for rows, seen, parts in ((1, best, [0]), (2, [*best, "7000|9001", best[0]], list(range(PARTS)))):
                got, read = run(MODES["serial"] + ON, "BEGIN; SET LOCAL peek.seen = ''; INSERT INTO m_down SELECT 7000, 0, '2000-01-01', 9000 + g "
                                f"FROM generate_series(1, {rows}) g; SELECT current_setting('peek.seen'); ROLLBACK", "down")
                assert got[-1].split() == seen and read == parts, (rows, got, read)
            sql(db, "DROP TRIGGER peek ON m_down")
            got, _ = run(MODES["serial"] + ON, "SELECT id, q.* FROM loc, LATERAL (SELECT i, u FROM m_up ORDER BY i, u "
                         "LIMIT n OFFSET o) q ORDER BY id, i, u", "up")
            assert len(got) == 98 and got[0] == f"1|{want[0]}" and got[-1] == f"4|{want[2]}", got

        # Pin 7.
        got, _ = run(MODES["serial"] + ON, """BEGIN; DECLARE c SCROLL CURSOR FOR SELECT i, u FROM up ORDER BY i, u LIMIT 45;
            FETCH 2 c; MOVE ABSOLUTE 44 IN c; FETCH 1 c; FETCH BACKWARD 1 c; MOVE ABSOLUTE 0 IN c; FETCH 1 c; COMMIT;""", "up")
        assert got == want[:2] + [want[44], want[43], want[0]], got
        got, _ = run(MODES["serial"] + ON + "SET plan_cache_mode = force_generic_plan; ",
                     "PREPARE q(int) AS SELECT i, u FROM up ORDER BY i, u LIMIT $1; "
                     "EXECUTE q(2); EXECUTE q(50); EXECUTE q(1);", "up")
        assert got == want[:2] + want[:50] + want[:1], got
        assert sql(db, "SELECT count(*) FROM up; SHOW lakehouse.top_n_pruning").splitlines()[-1] == "off"
    print(json.dumps({"top_n_pruning": "ok", "answers": checked}), flush=True)


if __name__ == "__main__":
    name = f"top_n_pruning_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        with TemporaryDirectory() as directory:
            main(name, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
