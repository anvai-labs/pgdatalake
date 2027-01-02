#!/usr/bin/env python3
"""GROUP BY k HAVING count(DISTINCT v) > 1 converts only the rows that decide it.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py. Python forms the groups for each answer.

Pins:
  1. Answers are Python's own with the setting on and off, over int and bigint
     columns both ways round: runs over batches and files, one file of each key's
     values, shuffled keys, NULL keys and values, and values that differ only
     above bit 31. Rows deleted by position are no witnesses.
  2. Runs are reduced, and other batches pass whole with the reason.
  3. Other shapes read every row: another test, aggregate, output, filter,
     join, expression or column type, scan helpers, and a role that row security
     holds, in a serial scan and in one that workers share.
  4. The outer side of a semijoin over the same table keeps its duplicates.
  5. LIMIT above the aggregate, with the cutoff of a top N on as well, a rescan,
     a cursor and a cached plan.
  6. Managed tables, of the fork and of the PostgreSQL 19 package: the same answers and the same reduction, and
     none with rows this transaction staged, deleted or truncated. A cursor that
     was declared before gives its own answer. Reduced again after the rollback.
  7. On by default.
  8. A cached plan is decided anew after the relation, its row security or the
     role changed. A cancelled or failed read leaves the session able to ask again.
 11. A parallel read that fails with files open in its processes leaves the
     server and the session alive, also within an exception block.
     Such a statement has no plan to show that workers took part. A planted fault
     does: a close that uses the shared state crashes the server here.
 10. In a parallel scan every process reduces its rows, below a Gather Merge or a
     Gather: with or without the leader, without a worker, in a Gather that runs
     again, and with a plan from the cache.
  9. A stored value that its column cannot take raises an error in a row that is
     kept, and none in one that is left out.
"""
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402
from scan_helper_checks import claimed, happened, has_helpers, managed_tables  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402

pages = import_module("page-skipping-check")
write = import_module("date-pushdown-check").write

COLUMNS = {"k": (pa.int32(), "int", "integer"), "v": (pa.int64(), "long", "bigint"),
           "f": (pa.float64(), "double", "double precision")}
NAMES = list(COLUMNS)
FIELDS = [pruning.fid(c, COLUMNS[c][0], n) for n, c in enumerate(NAMES, 1)]
ICE = [{"id": n, "name": c, "required": False, "type": COLUMNS[c][1]} for n, c in enumerate(NAMES, 1)]
SERIAL = "SET max_parallel_workers_per_gather = 0; "
ON = SERIAL    # by default
OFF = SERIAL + "SET lakehouse.membership_reduction = off; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
            "SET max_parallel_workers_per_gather = 2; ")
GATHER_MERGE, GATHER = PARALLEL, PARALLEL + "SET enable_gathermerge = off; "
# A serial plan by its cost, since a limit of no workers also leaves no helper.
HELPERS = ("SET parallel_setup_cost = 1e12; SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ")
READ, KEPT = "Iceberg membership rows read", "Iceberg membership rows kept"
REDUCED, DECLINED = "Iceberg membership batches reduced", "Iceberg membership batches declined"
WHY = "Iceberg membership first decline"
# Why no worker starts for a managed table that this transaction has changed.
OWN = "only the leader sees what its own transaction changed"
FAR = 1 << 32
# Reduced before the row security, under it neither for the owner nor for a role, and after it for both.
CACHED = [True, False, False, True, True]


def runs(files, rows, length, second):
    """Runs of one key that go on over batches and files."""
    out = []
    for part in range(files):
        out.append([(n // length, second(n), 0.5) for n in range(part * rows, (part + 1) * rows)])
    return out


TABLES = {
    # Every fourth key has a second value, somewhere in its run.
    "runs": runs(3, 2500, 9, lambda n: 7 + (FAR if n // 9 % 4 == 0 and n % 9 == 5 else 0)),
    # Only the two files together give a key two values.
    "split": [[(n // 8, part, 0.5) for n in range(1200)] for part in range(2)],
    "nulls": [[(None if n % 50 == 0 else n // 9, None if n % 31 == 0 else n % 3, 0.5) for n in range(2000)]],
    # The NULL group passes the test, and nothing else does.
    "null_key": [[(None if n < 20 else n // 9, n if n < 20 else 1, 0.5) for n in range(1500)]],
    # Each key has its two values before one that no integer column takes.
    "large": [[(n // 8, FAR if n % 8 == 5 else n % 2, 0.5) for n in range(2048)]],
    "deleted": [[(n // 300, 2 if n in (4, 1000) else 1, 0.5) for n in range(1500)]],
}
mixed = [row for rows in TABLES["runs"] for row in rows]
random.Random(3).shuffle(mixed)
TABLES["shuffled"] = [mixed[:4000], mixed[4000:]]
GONE = {"deleted": {4}}
REDUCES = ("runs", "split", "large")


def groups(name, key="k", value="v"):
    at, by = NAMES.index(value), NAMES.index(key)
    seen = {}
    for part, rows in enumerate(TABLES[name]):
        for n, row in enumerate(rows):
            if part == 0 and n in GONE.get(name, ()):
                continue
            seen.setdefault(row[by], set()).update([row[at]] if row[at] is not None else [])
    return sorted("NULL" if k is None else str(k) for k, values in seen.items() if len(values) > 1)


def ask(table, key="k", value="v", where=None):
    where = f"{key} IS NOT NULL" if where is None else where
    return f"SELECT {key} FROM {table} {'WHERE ' + where if where else ''} GROUP BY {key} HAVING count(DISTINCT {value}) > 1"


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, files in TABLES.items():
        write(root, db, objects, name, FIELDS, ICE, [
            (f"part-{part}.parquet", [pa.array([row[n] for row in rows], field.type) for n, field in enumerate(FIELDS)], None)
            for part, rows in enumerate(files)])
    location = f"s3://warehouse/{db}/deleted"
    found = Path.glob
    with patch.object(Path, "glob", lambda self, pattern: iter(sorted(found(self, pattern)))):
        pages.delete_rows(root / "deleted", location, sorted(GONE["deleted"]), len(TABLES["deleted"][0]))
    for path in (root / "deleted").iterdir():
        objects[f"/warehouse/{db}/deleted/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/deleted"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((root / "deleted" / "metadata.json").read_bytes())}).encode()

    def session(statements):
        """One session that goes on after an error: its output, and its errors."""
        done = subprocess.run(["psql", "-XqAt", "-d", db], input=statements, text=True, capture_output=True, timeout=120)
        return done.stdout.strip(), done.stderr.strip()

    class LaterReads(dict):
        """Delays that spare the first `spare` reads of a path, so that a file opens and then waits."""
        spare, seen = 0, {}

        def get(self, path, default=None):
            self.seen[path] = self.seen.get(path, 0) + 1
            return super().get(path, default) if self.seen[path] > self.spare else default

    delays = LaterReads()
    with pruning.delayed_origins(objects, delays) as (endpoint, _):
        declared = ", ".join(f"{c} {COLUMNS[c][2]}" for c in NAMES)
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in TABLES)}
            CREATE TABLE loc AS SELECT * FROM generate_series(1, 3) id""")
        options = managed_tables(lambda query: sql(db, query))
        managed = options is not None
        helpers = has_helpers(lambda query: sql(db, query))
        faces = [""]
        if managed:
            for name in TABLES:
                sql(db, f"CREATE TABLE m_{name} ({declared}) USING lakehouse {options}; "
                        f"SELECT lakehouse.attach_table('m_{name}', '{db}.{name}', 'catalog')")
            faces.append("m_")

        def report(settings, query, before="", alone=None):
            """What each scan of the statement says of its rows. What the settings ask for must take
            part (scan_helper_checks.happened), unless `alone` names why one process reads alone."""
            text = sql(db, settings + before + "SELECT 'plan'; EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) " + query)
            plan = json.loads(text.split("plan\n")[-1].split("\nROLLBACK")[0])
            happened(plan, "neither" if alone else claimed(settings))
            out, nodes = [], [plan[0]["Plan"]]
            while nodes:
                node = nodes.pop()
                nodes += node.get("Plans", [])
                if "Relation Name" in node and node["Relation Name"] != "loc":
                    out.append(node)
            return out

        def whole(settings, query, before="", count=1, alone=None):
            nodes = report(settings, query, before, alone)
            assert len(nodes) >= count and not any(READ in node for node in nodes), (query, nodes)

        # Pins 1, 2, 6 and 7.
        def answers(name):
            checked = 0
            for face in faces:
                table = face + name
                for key, value in (("k", "v"), ("v", "k")):
                    want = groups(name, key, value)
                    for where in (None, f"{key} IS NOT NULL AND {value} IS NOT NULL", ""):
                        query = ask(table, key, value, where)
                        kept = want if where == "" else [one for one in want if one != "NULL"]
                        for settings in (ON, OFF, PARALLEL):
                            # A trailing empty line would be lost.
                            got = sorted(sql(db, settings + f"SELECT coalesce({key}::text, 'NULL') FROM ({query}) q").split("\n"))
                            assert got == (kept or [""]), (query, settings, got[:5], kept[:5])
                            checked += 1
                node, = report(ON, ask(table))
                if name in REDUCES:
                    rows = sum(map(len, TABLES[name]))
                    assert node[READ] == rows and node["Actual Rows"] == node[KEPT] < rows / 2, node
                    assert node[REDUCED] > 0 == node[DECLINED] and node[WHY] == "none", node
                    assert node["Iceberg membership peak scratch"] >= 4096, node
                elif name == "deleted":
                    # The batch with the deleted row has a gap. The second batch is reduced.
                    assert node[WHY] == "gaps" and node[REDUCED] == node[DECLINED] == 1, node
                else:
                    assert node[DECLINED] > 0, node
                    assert name != "shuffled" or (node[WHY], node[READ]) == ("no saving", node[KEPT]), node
                whole(OFF, ask(table))
            return checked

        with ThreadPoolExecutor(4) as pool:
            checked = sum(pool.map(answers, TABLES))

        def parallel_reduced(settings, more, table, merges, launched):
            """A scan that workers share returns few rows, and the answer stays. The plan is older than "more"."""
            kind = "Gather Merge" if merges else "Gather"
            settings += f"SET plan_cache_mode = force_generic_plan; PREPARE q AS {ask(table)}; EXPLAIN EXECUTE q; {more}SELECT 'plan'; "
            text = sql(db, settings + "EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) EXECUTE q").split("plan\n")[-1]
            nodes, seen = [json.loads(text)[0]["Plan"]], []
            while nodes:
                seen.append(nodes.pop())
                nodes += seen[-1].get("Plans", [])
            gather, = (node for node in seen if node["Node Type"].startswith("Gather"))
            scan, = (node for node in seen if "Relation Name" in node)
            assert gather["Node Type"] == kind and scan["Parallel Aware"], text
            assert (gather["Workers Launched"] > 0) == launched, text
            assert scan.get(READ) == 7500 and scan[KEPT] < 3750 and scan[REDUCED] > 0 == scan[DECLINED], (settings, scan)
            assert gather["Actual Rows"] == scan[KEPT] or not merges, text
            assert scan[WHY] == "none" and scan["Iceberg membership peak scratch"] >= 4096, scan
            assert sorted(sql(db, settings + "EXECUTE q").split("plan\n")[-1].split("\n")) == groups(table.removeprefix("m_")), settings

        # Pin 3.
        def other(face):
            t = face + "runs"
            for query in (
                f"SELECT k FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 2",
                f"SELECT k FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(v) > 1",
                f"SELECT k, count(*) FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k, count(DISTINCT v) FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1 AND min(v) < 8",
                f"SELECT k FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) FILTER (WHERE v > 7) > 1",
                # Nothing proves that the key is not NULL.
                f"SELECT k FROM {t} GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE v IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE k > 3 GROUP BY k HAVING count(DISTINCT v) > 1",
                # The key is proved, and only the other condition is in the way.
                f"SELECT k FROM {t} WHERE k IS NOT NULL AND k > 3 GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE k IS NOT NULL AND v <> 7 GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE k IS NOT NULL GROUP BY k, v HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE k IS NOT NULL AND tableoid <> 0 GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} x WHERE k IS NOT NULL AND x IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} WHERE f > 0 GROUP BY k HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} GROUP BY k, f HAVING count(DISTINCT v) > 1",
                f"SELECT k + 1 FROM {t} GROUP BY k + 1 HAVING count(DISTINCT v) > 1",
                f"SELECT k FROM {t} GROUP BY k HAVING count(DISTINCT v % 5) > 1",
                f"SELECT k FROM {t} GROUP BY k HAVING count(DISTINCT f) > 1",
                f"SELECT k FROM {t} GROUP BY GROUPING SETS ((k), ()) HAVING count(DISTINCT v) > 1",
                f"SELECT a.k FROM {t} a JOIN loc ON id = a.k GROUP BY a.k HAVING count(DISTINCT v) > 1",
            ):
                want = sql(db, OFF + query)
                whole(ON, query)
                assert sql(db, ON + query) == want, query
                # Nor does a worker leave out a row that the leader has not proved useless.
                whole(PARALLEL, query, alone="PostgreSQL's own scan" if face and ("tableoid" in query or "x IS" in query) else None)
                assert sorted(sql(db, PARALLEL + query).split("\n")) == sorted(want.split("\n")), query
            # Every process reduces what it reads, also if the leader only waits, or reads alone.
            for more in ("", "SET parallel_leader_participation = off; ", "SET max_parallel_workers = 0; "):
                for shape in (GATHER_MERGE, GATHER):
                    parallel_reduced(shape, more, t, shape == GATHER_MERGE, "workers = 0" not in more)
            # Workers alone say why a batch passed whole.
            text = sql(db, f"{GATHER_MERGE}SET plan_cache_mode = force_generic_plan; PREPARE q AS {ask(face + 'nulls')}; EXPLAIN EXECUTE q; "
                           "SET parallel_leader_participation = off; EXPLAIN (ANALYZE, VERBOSE) EXECUTE q")
            assert f"{WHY}: NULL" in text and f"{READ}: 1960" in text, text
            # A Gather that runs again, read by workers alone: every key counts in every pass.
            want = [int(k) for k in groups("split")]
            again = (f"SELECT id, q.* FROM loc, LATERAL (SELECT count(*), sum(k) FROM ({ask(face + 'split')} OFFSET 0) s WHERE k > id * 4) q")
            text = sql(db, GATHER_MERGE + "SET enable_material = off; SET plan_cache_mode = force_generic_plan; "
                       f"PREPARE q AS {again}; EXPLAIN EXECUTE q; SET parallel_leader_participation = off; SELECT 'plan'; EXECUTE q; "
                       "SELECT 'plan'; EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, TIMING OFF) EXECUTE q").split("plan\n")
            assert sorted(text[1].split()) == [f"{i}|{len(past)}|{sum(past)}" for i in (1, 2, 3) for past in [[k for k in want if k > i * 4]]], text[1]
            assert any("Gather Merge" in line and "loops=3" in line for line in text[2].split("\n")) and f"{READ}: {3 * 2400}" in text[2], text[2]
            # One sort on the key alone, if PostgreSQL does not sort for the DISTINCT.
            node, = report(ON + "SET enable_presorted_aggregate = off; ", ask(t))
            assert node[REDUCED] > 0, node
            # Constants beside the key are fine, and so is the other spelling.
            node, = report(ON, f"SELECT 5, k FROM {t} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) >= 2")
            assert node[REDUCED] > 0, node
            if face == "":
                # A declared NOT NULL proves it, and the reader checks what nobody enforces.
                sql(db, f"CREATE FOREIGN TABLE strict ({declared}) SERVER catalog OPTIONS (table '{db}.nulls'); "
                        "ALTER FOREIGN TABLE strict ALTER k SET NOT NULL")
                node, = report(ON, ask("strict", where=""))
                assert node[DECLINED] > 0 and node[WHY] == "NULL key", node
                got = sql(db, ON + f"SELECT coalesce(k::text, 'NULL') FROM ({ask('strict', where='')}) q").split("\n")
                assert sorted(got) == groups("nulls"), got[:5]
            # A plan whose scan has no such aggregate, read by workers alone: a sort, and rows that are only counted.
            rows = sorted(row[:2] for part in TABLES["runs"] for row in part)
            for query, want in ((f"SELECT k, v FROM {t} WHERE k IS NOT NULL ORDER BY k, v", "\n".join(f"{k}|{v}" for k, v in rows)),
                                (f"SELECT count(*), sum(v) FROM (SELECT k, v FROM {t} WHERE k IS NOT NULL OFFSET 0) q",
                                 f"{len(rows)}|{sum(v for _, v in rows)}")):
                assert sql(db, f"{GATHER_MERGE}SET plan_cache_mode = force_generic_plan; PREPARE q AS {query}; EXPLAIN EXECUTE q; "
                               "SET parallel_leader_participation = off; SELECT 'plan'; EXECUTE q").split("plan\n")[-1] == want, query
            # Pin 4. Each side is its own scan.
            query = f"SELECT count(*), sum(o.v) FROM {t} o WHERE o.k IN ({ask(t)})"
            rows = [row for part in TABLES["runs"] for row in part if str(row[0]) in set(groups("runs"))]
            for settings in (ON, OFF, ON + "SET enable_hashjoin = off; ", ON + "SET enable_mergejoin = off; ", PARALLEL,
                             PARALLEL + "SET enable_hashjoin = off; "):
                assert sql(db, settings + query) == f"{len(rows)}|{sum(row[1] for row in rows)}", settings
            for settings in (ON, PARALLEL):
                nodes = report(settings + "SET lakehouse.join_key_pruning = off; ", query)
                assert sorted(READ in node for node in nodes) == [False, True], nodes
                node = next(node for node in nodes if READ not in node)
                assert round(node["Actual Rows"] * node["Actual Loops"]) == 7500, nodes
            # Two scans below one Gather: no aggregate can prove either. Managed tables are not shared there.
            both = f"SELECT k FROM (SELECT k, v FROM {t} UNION ALL SELECT k, v + 1 FROM {t}) q WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1"
            whole(PARALLEL, both, count=2, alone="below UNION ALL" if face else None)
            assert sorted(sql(db, PARALLEL + both).split("\n")) == sorted({str(row[0]) for part in TABLES["runs"] for row in part}), both

            # Pin 5.
            want = sorted(map(int, groups("runs")))
            best = ON + "SET lakehouse.top_n_pruning = on; "
            for settings in (best, ON, OFF):
                for way in ("ASC", "DESC"):
                    got = sql(db, settings + f"{ask(t)} ORDER BY k {way} LIMIT 5").split("\n")
                    assert got == [str(k) for k in (want if way == "ASC" else want[::-1])[:5]], (settings, got)
            got = sql(db, ON + f"SELECT id, q.k FROM loc, LATERAL (SELECT k FROM ({ask(t)} OFFSET 0) s "
                               f"WHERE k > id * 4 ORDER BY k LIMIT 2) q ORDER BY id, k").split("\n")
            assert got == [f"{i}|{k}" for i in (1, 2, 3) for k in [k for k in want if k > i * 4][:2]], got
            got = sql(db, ON + f"BEGIN; DECLARE c SCROLL CURSOR FOR {ask(t)} ORDER BY k; FETCH 2 c; MOVE ABSOLUTE 0 IN c; "
                               "FETCH 1 c; COMMIT").split("\n")
            assert got == [str(k) for k in want[:2] + want[:1]], got
            got = sql(db, ON + f"SET plan_cache_mode = force_generic_plan; PREPARE q AS {ask(t)} ORDER BY k; EXECUTE q; "
                               "SET lakehouse.membership_reduction = off; EXECUTE q").split("\n")
            assert got == [str(k) for k in want] * 2, len(got)

        # A proof on one face may need both parallel worker slots.
        for face in faces:
            other(face)
        # One at a time: a server may allow no more helpers than one scan asks for.
        for face in faces if helpers else ():
            query = ask(face + "runs")
            assert sorted(sql(db, HELPERS + query).split("\n")) == groups("runs")
            node, = report(HELPERS, query)
            assert node["Lakehouse Helpers Started"] > 0 and READ not in node, node
            # A group can lose a row and stay. So every row counts too.
            query = f"SELECT count(*), sum(k), sum(v) FROM (SELECT k, v FROM {face}runs WHERE k IS NOT NULL OFFSET 0) q"
            rows = [row for part in TABLES["runs"] for row in part]
            for settings in (HELPERS, PARALLEL):
                got = sql(db, settings + query)
                report(settings, query)
                assert got == f"{len(rows)}|{sum(row[0] for row in rows)}|{sum(row[1] for row in rows)}", (settings, got)

        # Pin 6. Key 2 has one value, and key 9000 no row.
        if managed:
            t, base = "m_runs", groups("runs")
            own = f"INSERT INTO {t} VALUES (2, 99, 0), (9000, 1, 0), (9000, 2, 0); "
            for settings in (ON, PARALLEL):
                got = sorted(sql(db, settings + f"BEGIN; {own}{ask(t)}; ROLLBACK").split("\n"))
                assert got == sorted(base + ["2", "9000"]), got[:5]
                whole(settings, ask(t), before=f"BEGIN; {own}", alone=OWN)
            # Without the row that gives key 0 its second value, the group goes.
            gone = f"DELETE FROM {t} WHERE k = 0 AND v > 7; "
            for settings in (ON, PARALLEL):
                got = sorted(sql(db, settings + f"BEGIN; {gone}{ask(t)}; ROLLBACK").split("\n"))
                assert got == [k for k in base if k != "0"], got[:5]
                whole(settings, ask(t), before=f"BEGIN; {gone}", alone=OWN)
                assert sql(db, settings + f"BEGIN; TRUNCATE {t}; {ask(t)}; ROLLBACK") == ""
            # The cursor was declared first and does not see them.
            for change in (own, gone):
                got = sql(db, ON + f"BEGIN; DECLARE c CURSOR FOR {ask(t)} ORDER BY k; {change}FETCH ALL FROM c; ROLLBACK").split("\n")
                assert sorted(got) == base, (change, got[:5])
            node, = report(ON, ask(t), before=f"BEGIN; {own}ROLLBACK; ")
            assert node[REDUCED] > 0, node

        # A view that holds its own filter back, and row security.
        for face in faces:
            sql(db, f"CREATE VIEW {face}barrier WITH (security_barrier) AS SELECT k, v FROM {face}runs WHERE k < 100")
            for settings in (ON, PARALLEL):
                whole(settings, ask(f"{face}barrier"))
        if managed:
            role = f"held_{os.getpid()}"
            assert report(ON, ask("m_split"))[0][REDUCED] > 0
            sql(db, f"CREATE ROLE {role}; GRANT SELECT ON m_split TO {role}; GRANT USAGE ON FOREIGN SERVER catalog TO {role}; "
                    f"CREATE USER MAPPING FOR {role} SERVER catalog OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret'); "
                    f"ALTER TABLE m_split ENABLE ROW LEVEL SECURITY; "
                    f"CREATE POLICY p ON m_split USING (k IS NOT NULL)")
            try:
                whole(ON, ask("m_split"))
                for settings in (ON, PARALLEL):
                    whole(settings + f"SET ROLE {role}; ", ask("m_split"))
                    assert sorted(sql(db, settings + f"SET ROLE {role}; " + ask("m_split")).split("\n")) == groups("split")
            finally:
                sql(db, f"DROP POLICY p ON m_split; DROP OWNED BY {role}; DROP ROLE {role}")
        assert sql(db, "SELECT count(*) FROM runs; SHOW lakehouse.membership_reduction").splitlines()[-1] == "on"

        # Pin 9.
        sql(db, f"CREATE FOREIGN TABLE narrow (k int, v int) SERVER catalog OPTIONS (table '{db}.large'); "
                f"CREATE FOREIGN TABLE witness (k int, v int) SERVER catalog OPTIONS (table '{db}.runs')")
        assert sorted(sql(db, ON + ask("narrow")).split("\n")) == groups("large")
        for settings, table in ((OFF, "narrow"), (ON, "witness"), (OFF, "witness")):
            _, failed = session(settings + ask(table) + ";")
            assert "out of range" in failed, (settings, table, failed)

        # Pin 8. One session keeps its plan.
        def decided(statements, want):
            """Which scans of the explained statements were reduced, in order."""
            seen, failed = session(SERIAL + "SET plan_cache_mode = force_generic_plan; " + statements)
            assert not failed, failed
            got = [READ in text for text in seen.split("plan\n")[1:]]
            assert got == want, (statements, got, seen)

        tell = "SELECT 'plan'; EXPLAIN (ANALYZE, VERBOSE) EXECUTE q; "
        decided("SET lakehouse.instance_cache = on; PREPARE q AS " + ask("strict", where="") + f"; {tell}"
                f"ALTER FOREIGN TABLE strict ALTER k DROP NOT NULL; {tell}"
                f"ALTER FOREIGN TABLE strict ALTER k SET NOT NULL; {tell}", [True, False, True])
        if managed:
            role = f"cached_{os.getpid()}"
            sql(db, f"CREATE ROLE {role}; GRANT SELECT ON m_split TO {role}; GRANT USAGE ON FOREIGN SERVER catalog TO {role}; "
                    f"CREATE USER MAPPING FOR {role} SERVER catalog OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret'); "
                    "ALTER TABLE m_split DISABLE ROW LEVEL SECURITY; CREATE POLICY p ON m_split USING (k < 10)")
            try:
                decided(f"PREPARE q AS {ask('m_split')}; {tell} ALTER TABLE m_split ENABLE ROW LEVEL SECURITY; {tell}"
                        f"SET ROLE {role}; {tell} RESET ROLE; ALTER TABLE m_split DISABLE ROW LEVEL SECURITY; {tell}"
                        f"SET ROLE {role}; {tell}", CACHED)
                seen, failed = session(SERIAL + f"SET plan_cache_mode = force_generic_plan; PREPARE q AS {ask('m_split')}; "
                                       f"SET ROLE {role}; EXECUTE q; RESET ROLE; REVOKE SELECT ON m_split FROM {role}; SET ROLE {role}; "
                                       "SELECT 'revoked'; EXECUTE q;")
                assert sorted(seen.split("\nrevoked")[0].split("\n")) == groups("split") and seen.endswith("revoked"), seen
                assert "permission denied" in failed, failed
            finally:
                sql(db, f"DROP POLICY p ON m_split; DROP OWNED BY {role}; DROP ROLE {role}")

        # The last file answers late, and then not at all. Nothing of it is in a cache.
        cold = SERIAL + "SET lakehouse.instance_cache = off; SET lakehouse.range_cache_memory_kb = 0; "
        last = f"/warehouse/{db}/runs/part-2.parquet"
        for face in faces:
            delays[last] = 2
            seen, failed = session(cold + f"SET statement_timeout = '700ms'; {ask(face + 'runs')}; SET statement_timeout = 0; "
                                   f"SELECT 'again'; {ask(face + 'runs')};")
            assert "statement timeout" in failed, (face, failed)
            assert sorted(seen.split("again\n")[1].split("\n")) == groups("runs"), (face, seen[:200])
            delays.clear()
            kept = objects.pop(last)
            try:
                seen, failed = session(cold + ask(face + "runs") + ";")
                assert not seen and "part-2.parquet" in failed, (face, seen[:200], failed)
            finally:
                objects[last] = kept
            assert sorted(sql(db, cold + ask(face + "runs")).split("\n")) == groups("runs"), face

        # Pin 11. PostgreSQL releases the memory that processes share before the scan closes its
        # file, so no close may use it. The footers are whole: a file opens, then its pages fail or wait.
        # The top N filter shares that memory as well.
        cold = GATHER_MERGE + "SET lakehouse.instance_cache = off; SET lakehouse.range_cache_memory_kb = 0; "
        paths = [f"/warehouse/{db}/runs/part-{part}.parquet" for part in range(3)]
        for face in faces:
            t = face + "runs"
            for query in (ask(t), f"SELECT k, v FROM {t} ORDER BY k, v LIMIT 3"):
                want = sql(db, OFF + query)
                for more in ("", "SET parallel_leader_participation = off; ", "SET max_parallel_workers = 0; "):
                    start = f"{cold}SET plan_cache_mode = force_generic_plan; PREPARE q AS {query}; EXPLAIN EXECUTE q; {more}"

                    def ends(failing, *reasons):
                        seen, failed = session(f"{start}{failing}; SET statement_timeout = 0; SELECT 'alive', count(*) FROM loc;")
                        assert "Gather Merge" in seen and "Parallel" in seen, (query, seen)
                        assert seen.endswith("alive|3") and any(reason in failed for reason in reasons), (query, more, failing, seen[-200:], failed)

                    kept = {path: objects[path] for path in paths}
                    try:
                        objects.update({path: data[:4] + bytes(300) + data[304:] for path, data in kept.items()})
                        ends("EXECUTE q", "row read failed")
                        ends("DO $$ BEGIN EXECUTE 'EXECUTE q'; EXCEPTION WHEN OTHERS THEN RAISE WARNING 'caught %', SQLERRM; END $$", "caught lakehouse: row read failed")
                    finally:
                        objects.update(kept)
                    ends(f"SELECT 1 / (k - k) FROM ({query}) q", "division by zero")
                    delays.update(dict.fromkeys(paths, 2))

                    def cancel_read(app):
                        """Cancel this round's session once it has opened the file and requested a page."""
                        for _ in range(600):
                            if any(delays.seen.get(path, 0) > delays.spare for path in paths):
                                sent = sql(db, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                                               f"WHERE datname = current_database() AND application_name = '{app}' "
                                               "AND query LIKE 'EXECUTE q%' AND state = 'active' AND backend_type = 'client backend'")
                                if sent == "t":
                                    return
                            time.sleep(0.1)
                        raise AssertionError(("no active reader to cancel", app))

                    for failing, reason in (("SET statement_timeout = '400ms'; EXECUTE q", "statement timeout"), ("EXECUTE q", "user request")):
                        delays.seen.clear()
                        delays.spare = 2    # both belong to the open
                        if reason == "user request":
                            with ThreadPoolExecutor(1) as other_session:
                                app = "reduce_" + uuid4().hex
                                cancelled = other_session.submit(cancel_read, app)
                                ends(f"SET application_name = '{app}'; {failing}", reason)
                                cancelled.result()
                        else:
                            ends(failing, reason)
                    delays.clear()
                    delays.spare = 0
                assert sorted(sql(db, cold + query).split("\n")) == sorted(want.split("\n")), query
    print(json.dumps({"membership_reduction": "ok", "answers": checked, "faces": len(faces)}), flush=True)


if __name__ == "__main__":
    name = f"membership_reduction_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        with TemporaryDirectory() as directory:
            main(name, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
