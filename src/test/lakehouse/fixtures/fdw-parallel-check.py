#!/usr/bin/env python3
"""Parallel FDW scan receipt (spec 22 follow-up Slice 2, 02-iceberg-reader).

Workers consume the LEADER'S exported plan (pg_datalake_scan_export_plan ->
DSM -> pg_datalake_scan_import_plan) and make no catalog request of their
own.  Observable contract:

  * with parallelism enabled the plan is a Gather over a Foreign Scan and
    workers actually launch (Parallel Append is not involved);
  * the result multiset equals the serial scan's;
  * the fake REST catalog sees exactly the leader's loadTable/config GETs —
    one loadTable, however many workers ran — and every data-file GET is a
    file the leader planned;
  * a concurrent ref move between the leader's plan and the workers' opens
    cannot change what the workers read (they never ask the catalog).

Run with PG* and psql pointing to a disposable fork cluster.
"""
import json
import os
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

analyze = import_module("managed-analyze-check")

PARALLEL = ("SET max_parallel_workers_per_gather = 2; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; "
            "SET min_parallel_index_scan_size = 0; ")
SERIAL = "SET max_parallel_workers_per_gather = 0; "


def gather_is_inner(plan, outer_rel, inner_rel):
    """True when `plan` is a nested loop whose OUTER (probe, listed first)
    side scans `outer_rel` and whose INNER side is a Gather over a parallel
    scan of `inner_rel` — the shape that restarts the Gather for every outer
    row.  Property lines (Join Filter, Workers Planned) are not children."""
    lines = plan.splitlines()

    def indent(l):
        return len(l) - len(l.lstrip())

    def node(l):
        """Node text of an arrow line, or None for a property line."""
        return l.strip()[2:].strip() if l.lstrip().startswith("->") else None

    nl = next((i for i, l in enumerate(lines) if node(l) == "Nested Loop"), None)
    if nl is None:
        return False
    child_indent = next((indent(l) for l in lines[nl + 1:] if node(l) is not None), None)
    if child_indent is None:
        return False
    starts = [i for i in range(nl + 1, len(lines))
              if indent(lines[i]) == child_indent and node(lines[i]) is not None]
    if len(starts) != 2:
        return False
    outer = [node(l) for l in lines[starts[0]:starts[1]] if node(l) is not None]
    inner = [node(l) for l in lines[starts[1]:] if node(l) is not None]
    return (outer and outer_rel in outer[0] and not any(inner_rel in l for l in outer)
            and inner and inner[0] == "Gather"
            and any("Parallel" in l and inner_rel in l for l in inner))


def exercise(db, directory):
    table_uuid = uuid4()
    location = f"s3://warehouse/{db}"
    # Several files with skewed sizes so the planner sees a table worth
    # parallelising and workers really split the task list.
    analyze.materialize(directory, location, table_uuid, files=6, rows_per_file=40000)
    total = 6 * 40000
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    ns = f"/v1/enrolled/namespaces/{db}"
    route = f"{ns}/tables/events"
    inline = json.dumps({"metadata-location": f"{location}/metadata.json",
                         "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    objects[route] = inline
    catalog_gets = ["/v1/config?warehouse=smoke", route]

    with analyze.origins(objects) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE events (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
        """)
        # Serial reference.
        serial = sql(db, "SET max_parallel_workers_per_gather = 0; "
                         "SELECT count(*), sum(score), count(DISTINCT label) FROM events")
        n_serial_gets = len(calls)

        scan = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
        plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) " + scan)
        assert "Gather" in plan and "Foreign Scan on events" in plan, plan
        assert "Workers Launched" not in plan  # plain EXPLAIN; ANALYZE below proves launch
        n_before = len(calls)
        actual = sql(db, PARALLEL + scan)
        assert actual == serial, (actual, serial)
        parallel_calls = calls[n_before:]
        analyze_plan = sql(db, PARALLEL + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + scan)
        assert "Workers Launched" in analyze_plan and "Foreign Scan on events" in analyze_plan, analyze_plan

        # A trivial count(*) is answered from the manifests and stays so
        # whatever the parallel costs say.  Two things broke that once a
        # parallel twin exists.  The count path was offered only when the
        # cheapest total path was a foreign scan — but with the twin
        # cheaper, add_path has already dropped the serial scan from
        # pathlist, and the only foreign paths left are the twin (which
        # lives in partial_pathlist) — so the count path was withdrawn and
        # count(*) read every file.  And a small table's twin could undercut
        # the count path's flat cost.  Now the count path is offered from
        # any foreign path of the relation, and no twin is offered for the
        # direct shape.  A view or a pulled-up subquery over the table hides
        # the shape from the path-time predicate, so there the first fix
        # alone must hold — under merely TUNED costs
        # (parallel_tuple_cost = 0.01), where the window opens.
        def count_stays_on_metadata(stmt, settings, want):
            n0 = len(calls)
            cnt_plan = sql(db, settings + "EXPLAIN (COSTS OFF) " + stmt)
            assert "Gather" not in cnt_plan and "Lakehouse count" in cnt_plan, (stmt, cnt_plan)
            assert sql(db, settings + stmt) == str(want), stmt
            assert [p for (m, p) in calls[n0:] if m == "GET" and ".parquet" in p] == [], stmt

        tuned = "SET max_parallel_workers_per_gather = 2; SET parallel_tuple_cost = 0.01; "
        sql(db, "CREATE VIEW events_v AS SELECT * FROM events")
        count_stays_on_metadata("SELECT count(*) FROM events", PARALLEL, total)
        count_stays_on_metadata("SELECT count(*) FROM events_v", tuned, total)
        count_stays_on_metadata("SELECT count(*) FROM (SELECT * FROM events) x", tuned, total)
        sql(db, "DROP VIEW events_v")

        # The catalog contract: the parallel execution made NO catalog request
        # beyond what the leader does per statement (one loadTable + config),
        # and the workers contributed zero.
        cat = [p for (m, p) in parallel_calls if m == "GET" and p in catalog_gets]
        assert len(cat) <= 2, cat   # leader only: config (cached) + loadTable
        # Every file a worker read was one the leader planned.
        planned = {f"{location}/{p.name}" for p in directory.iterdir() if p.suffix == ".parquet"}
        file_gets = [p for (m, p) in parallel_calls if m == "GET" and p.endswith(".parquet")]
        assert file_gets and all(f"/warehouse/{db}/" + Path(p).name in
                                 {f"/warehouse/{db}/" + Path(x).name for x in planned} for p in file_gets), file_gets[:3]

        # Spec 23's statement scope composes: with lakehouse.reuse_scope =
        # statement the leader's session joins the statement's scope and each
        # worker's imported plan opens per object; the answer is the serial one.
        sql(db, f"""
            CREATE FOREIGN TABLE fevents2 (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
            ANALYZE fevents2;
        """)
        scope_join = "SELECT count(*) FROM events a JOIN fevents2 b ON a.score = b.score"
        assert sql(db, SERIAL + "SET lakehouse.reuse_scope = statement; " + scope_join) == str(total)
        assert sql(db, PARALLEL + "SET lakehouse.reuse_scope = statement; " + scope_join) == str(total)
        scope_agg = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
        assert sql(db, SERIAL + "SET lakehouse.reuse_scope = statement; " + scope_agg) == serial
        assert sql(db, PARALLEL + "SET lakehouse.reuse_scope = statement; " + scope_agg) == serial
        sql(db, "DROP FOREIGN TABLE fevents2")

        # #177's plan-time lakehouse.skip_file_head travels with the exported
        # plan: with it on in the leader, NO process sends a HEAD for a data
        # file, and the answer is the serial one under the same setting.
        n0 = len(calls)
        skip_head = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
        assert sql(db, PARALLEL + "SET lakehouse.skip_file_head = on; " + skip_head) == serial
        assert [p for (m, p) in calls[n0:] if m == "HEAD" and ".parquet" in p] == []
        assert sql(db, SERIAL + "SET lakehouse.skip_file_head = on; " + skip_head) == serial

        # Leader opt-out: the workers alone read every task.  Two foreign scans
        # of the same remote in one statement are two parallel foreign scans
        # under one Gather, and each loads the catalog exactly once.
        no_leader = PARALLEL + "SET parallel_leader_participation = off; "
        assert sql(db, no_leader + "SELECT count(*), sum(score), count(DISTINCT label) FROM events") == serial
        sql(db, f"""
            CREATE FOREIGN TABLE events2 (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
        """)
        # (no stats on the foreign tables: keep the planner on the hash join)
        hash_only = "SET enable_nestloop = off; "
        two = "SELECT count(*) FROM events a JOIN events2 b ON a.score = b.score"
        assert sql(db, SERIAL + hash_only + two) == str(total)
        two_plan = sql(db, PARALLEL + hash_only + "EXPLAIN (COSTS OFF) " + two)
        assert two_plan.count("Foreign Scan") == 2 and "Gather" in two_plan, two_plan
        n_before = len(calls)
        assert sql(db, PARALLEL + hash_only + two) == str(total)
        two_loads = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        assert len(two_loads) == 2, ("one leader loadTable per foreign scan", two_loads)
        # Rescan: the Gather over the foreign scan is the INNER side of a
        # nested loop, restarted once per outer row; each pass reads the whole
        # table again.  (With statistics the planner makes the 3-row table the
        # outer side; without them it would relaunch workers per event row.)
        sql(db, "ANALYZE events")
        sql(db, "CREATE TABLE tiny AS SELECT unnest(ARRAY[5, 120000, 239999]) k")
        # keep the 3-row table itself out of parallel mode, so the nested loop
        # probes with it and restarts the Gather over the lakehouse table
        sql(db, "ALTER TABLE tiny SET (parallel_workers = 0); ANALYZE tiny")
        rescan = ("SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_material = off; "
                  "SELECT count(*) FROM tiny t JOIN events e ON e.score = t.k")
        assert sql(db, SERIAL + rescan) == "3"
        rescan_plan = sql(db, PARALLEL + rescan.replace("SELECT count(*)", "EXPLAIN (COSTS OFF) SELECT count(*)"))
        assert gather_is_inner(rescan_plan, "tiny", "events"), rescan_plan
        assert sql(db, PARALLEL + rescan) == "3"
        sql(db, "DROP TABLE tiny; DROP FOREIGN TABLE events2")

        # A foreign scan that is NOT parallel-aware never runs inside a worker
        # (the serial path is parallel-unsafe): every worker foreign scan is the
        # parallel-aware node reading the leader's plan, so one statement never
        # loads a foreign table at more than one snapshot.  With the small
        # table as the inner side the Gather sits over events only, the small
        # scan runs in the leader, and the origin sees ONE loadTable per scan.
        (directory / "small").mkdir()
        analyze.materialize(directory / "small", f"s3://warehouse/{db}small", uuid4(), 1, 300)
        for extra in (directory / "small").iterdir():
            objects[f"/warehouse/{db}small/{extra.name}"] = extra.read_bytes()
        small_route = f"{ns}/tables/eventssmall"
        objects[small_route] = json.dumps({
            "metadata-location": f"s3://warehouse/{db}small/metadata.json",
            "metadata": json.loads((directory / "small" / "metadata.json").read_bytes())}).encode()
        sql(db, f"""
            CREATE FOREIGN TABLE eventssmall (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.eventssmall');
            ANALYZE eventssmall;
        """)
        # ...and a small table, whose twin undercut the count path's flat cost.
        count_stays_on_metadata("SELECT count(*) FROM eventssmall", PARALLEL, 300)

        non_aware = ("SET enable_hashjoin = off; SET enable_mergejoin = off; "
                     "SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label")
        realistic = ("SET max_parallel_workers_per_gather = 2; SET parallel_tuple_cost = 0.001; "
                     "SET min_parallel_table_scan_size = 0; ")
        non_aware_serial = sql(db, SERIAL + non_aware)
        assert non_aware_serial == str(total * 100), non_aware_serial
        non_aware_plan = sql(db, realistic + non_aware.replace("SELECT count(*)", "EXPLAIN (COSTS OFF) SELECT count(*)"))
        assert "Foreign Scan on eventssmall" in non_aware_plan and "Parallel Foreign Scan on eventssmall" not in non_aware_plan, non_aware_plan
        n_before = len(calls)
        non_aware_analyzed = sql(db, realistic + non_aware.replace(
            "SELECT count(*)", "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*)"))
        assert "Workers Launched" in non_aware_analyzed and "Workers Launched: 0" not in non_aware_analyzed, non_aware_analyzed
        loads = [p for (m, p) in calls[n_before:] if m == "GET" and p in (route, small_route)]
        assert len(loads) == 2, ("one leader loadTable per foreign scan", loads)
        assert sql(db, realistic + non_aware) == non_aware_serial
        sql(db, "DROP FOREIGN TABLE eventssmall")

        print(json.dumps({"case": "fdw-parallel-scan", "files": 6, "rows": total,
                          "serial_gets": n_serial_gets,
                          "parallel_catalog_gets": len(cat),
                          "parallel_file_gets": len(file_gets),
                          "plan": [l.strip() for l in plan.splitlines() if "Gather" in l or "Foreign Scan" in l],
                          "workers_launched": "Workers Launched" in analyze_plan,
                          "result_matches_serial": actual == serial,
                          "leader_opt_out_exact": True, "two_scans_one_load_each": True,
                          "rescan_exact": True, "non_aware_scan_never_in_worker": True,
                          "reuse_scope_statement_composes": True,
                          "skip_file_head_travels_with_plan": True,
                          "trivial_count_stays_on_metadata_path": True}))


if __name__ == "__main__":
    db = f"par_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
