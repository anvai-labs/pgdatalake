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
            ANALYZE events;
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
        # whatever the parallel costs say.  With a parallel twin present and
        # cheaper than the serial scan, the cheapest total path is the
        # Gather over it; the count path used to be offered only when the
        # cheapest total path was a foreign scan, so it was withdrawn and
        # count(*) read every file — and a one-page table's twin undercuts
        # the count path's flat cost outright.  Now the count path is
        # offered from any foreign path of the relation, and no twin is
        # offered at all when the statement's FROM is exactly this table —
        # directly or through a pulled-up view or subquery.  Each assertion
        # below is RED on the base (the twin wins or the count path is
        # withdrawn) and needs at least one of the two rules.
        def count_stays_on_metadata(stmt, settings, want):
            n0 = len(calls)
            cnt_plan = sql(db, settings + "EXPLAIN (COSTS OFF) " + stmt)
            assert "Gather" not in cnt_plan and "Lakehouse count" in cnt_plan, (stmt, cnt_plan)
            assert sql(db, settings + stmt) == str(want), stmt
            assert [p for (m, p) in calls[n0:] if m == "GET" and ".parquet" in p] == [], stmt

        # With statistics the window opens under merely TUNED costs (the
        # Gather beats the serial scan long before the costs are zeroed).
        tuned = "SET max_parallel_workers_per_gather = 2; SET parallel_tuple_cost = 0.01; "
        sql(db, "CREATE VIEW events_v AS SELECT * FROM events")
        count_stays_on_metadata("SELECT count(*) FROM events", PARALLEL, total)
        count_stays_on_metadata("SELECT count(*) FROM events", tuned, total)
        count_stays_on_metadata("SELECT count(*) FROM events_v", tuned, total)
        count_stays_on_metadata("SELECT count(*) FROM events_v", PARALLEL, total)
        count_stays_on_metadata("SELECT count(*) FROM (SELECT * FROM events) x", tuned, total)
        count_stays_on_metadata("SELECT count(*) FROM (SELECT * FROM events) x", PARALLEL, total)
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

        # Spec 23's statement scope composes: the leader's session joins the
        # statement's scope and each worker's imported plan opens per object;
        # the answer is the serial one. `statement` is the default (spec 23
        # §9), so these statements set nothing; with the scope off it is the
        # serial one too.
        sql(db, f"""
            CREATE FOREIGN TABLE fevents2 (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
            ANALYZE fevents2;
        """)
        scope_join = "SELECT count(*) FROM events a JOIN fevents2 b ON a.score = b.score"
        assert sql(db, SERIAL + scope_join) == str(total)
        assert sql(db, PARALLEL + scope_join) == str(total)
        scope_agg = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
        assert sql(db, SERIAL + scope_agg) == serial
        assert sql(db, PARALLEL + scope_agg) == serial
        scope_off = "SET lakehouse.reuse_scope = off; "
        assert sql(db, SERIAL + scope_off + scope_join) == str(total)
        assert sql(db, PARALLEL + scope_off + scope_join) == str(total)
        assert sql(db, PARALLEL + scope_off + scope_agg) == serial
        sql(db, "DROP FOREIGN TABLE fevents2")

        # #177's plan-time lakehouse.skip_file_head travels with the exported
        # plan, both ways. On, the default (spec 23 §9), NO process sends a
        # HEAD for a data file. Off in the leader, a HEAD is sent for each file
        # the scan opens, and with the leader opted out of reading the workers
        # alone read: those HEADs are the workers', sent on the leader's
        # setting. Either way the answer is the serial one.
        skip_head = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
        n0 = len(calls)
        assert sql(db, PARALLEL + skip_head) == serial
        assert [p for (m, p) in calls[n0:] if m == "HEAD" and ".parquet" in p] == []
        assert sql(db, SERIAL + skip_head) == serial
        heads_off = ("SET lakehouse.skip_file_head = off; "
                     "SET parallel_leader_participation = off; ")
        assert sql(db, PARALLEL + heads_off + skip_head) == serial
        n0 = len(calls)
        # The execution whose HEADs are counted is analyzed, so that same
        # execution shows workers ran: with the leader opted out, its scan
        # node runs only when none did, and then it would send the six.
        launched = sql(db, PARALLEL + heads_off + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, "
                        "SUMMARY OFF) " + skip_head)
        heads = [p for (m, p) in calls[n0:] if m == "HEAD" and ".parquet" in p]
        assert len(heads) == 6, ("one HEAD per data file, all from workers: the leader's "
                                 "setting travels with its exported plan", heads)
        assert "Workers Launched" in launched and "Workers Launched: 0" not in launched, launched

        # Leader opt-out: the workers alone read every task.  Two foreign scans
        # of the same remote in one statement are two parallel foreign scans
        # under one Gather.  With the statement scope, the default (spec 23 §4,
        # §9), the leader's two scans share one observation and load the
        # catalog once; with the scope off each scan loads it once.
        no_leader = PARALLEL + "SET parallel_leader_participation = off; "
        assert sql(db, no_leader + "SELECT count(*), sum(score), count(DISTINCT label) FROM events") == serial
        sql(db, f"""
            CREATE FOREIGN TABLE events2 (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
        """)
        # (events2 has no statistics: keep the planner on the hash join)
        hash_only = "SET enable_nestloop = off; "
        # A trivial count never takes part in a parallel plan: a UNION ALL of
        # two counts is a plain Append of two manifest counts in the leader.
        # The count path is parallel-unsafe like the serial scan — it is not
        # the plan-importing node, so a worker running it would issue its
        # own catalog load, and a delete-bearing snapshot's fallback read of
        # the data files belongs in the leader.  (Under ZEROED parallel costs
        # this otherwise planned a Parallel Append over two count nodes,
        # launched workers, and ran a count in a worker; with the default
        # setup cost two cost-10 counts are a plain Append anyway.)
        union_counts = "SELECT count(*) FROM events UNION ALL SELECT count(*) FROM events2"
        n0 = len(calls)
        uc_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) " + union_counts)
        assert uc_plan.count("Lakehouse count") == 2 and "Gather" not in uc_plan, uc_plan
        assert sql(db, PARALLEL + union_counts).split() == [str(total)] * 2
        assert [p for (m, p) in calls[n0:] if m == "GET" and ".parquet" in p] == []
        two = "SELECT count(*) FROM events a JOIN events2 b ON a.score = b.score"
        assert sql(db, SERIAL + hash_only + two) == str(total)
        two_plan = sql(db, PARALLEL + hash_only + "EXPLAIN (COSTS OFF) " + two)
        assert two_plan.count("Foreign Scan") == 2 and "Gather" in two_plan, two_plan
        n_before = len(calls)
        assert sql(db, PARALLEL + hash_only + two) == str(total)
        one_load = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        assert len(one_load) == 1, ("one leader loadTable for two scans of one table"
                                    " under the defaults", one_load)
        n_before = len(calls)
        assert sql(db, PARALLEL + hash_only + "SET lakehouse.reuse_scope = off; " + two) == str(total)
        two_loads = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        assert len(two_loads) == 2, ("one leader loadTable per foreign scan with the scope off",
                                     two_loads)
        # Rescan: the Gather over the foreign scan is the INNER side of a
        # nested loop, restarted once per outer row; each pass reads the whole
        # table again.  (With statistics the planner makes the 3-row table the
        # outer side; without them it would relaunch workers per event row.)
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
        # ...and a small table, where the Gather undercut the SERIAL scan and
        # the count path was withdrawn outright.
        count_stays_on_metadata("SELECT count(*) FROM eventssmall", PARALLEL, 300)
        # A one-page table is where a twin undercuts the count path's flat
        # cost of 10 by itself (Aggregate -> Gather at 6.51), so there the
        # twin must be withheld: for the direct shape, and through a view —
        # whose dead subquery entry in the range table must not defeat the
        # path-time predicate (it keys on the FROM, not the range table).
        # Without that rule this reads the file.
        (directory / "tiny").mkdir()
        analyze.materialize(directory / "tiny", f"s3://warehouse/{db}tiny", uuid4(), 1, 100)
        for extra in (directory / "tiny").iterdir():
            objects[f"/warehouse/{db}tiny/{extra.name}"] = extra.read_bytes()
        objects[f"{ns}/tables/eventstiny"] = json.dumps({
            "metadata-location": f"s3://warehouse/{db}tiny/metadata.json",
            "metadata": json.loads((directory / "tiny" / "metadata.json").read_bytes())}).encode()
        sql(db, f"""
            CREATE FOREIGN TABLE eventstiny (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.eventstiny');
            ANALYZE eventstiny;
            CREATE VIEW eventstiny_v AS SELECT * FROM eventstiny;
        """)
        assert sql(db, "SELECT relpages FROM pg_class WHERE relname = 'eventstiny'") == "1"
        count_stays_on_metadata("SELECT count(*) FROM eventstiny", PARALLEL, 100)
        count_stays_on_metadata("SELECT count(*) FROM eventstiny_v", PARALLEL, 100)
        sql(db, "DROP VIEW eventstiny_v; DROP FOREIGN TABLE eventstiny")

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

        # Spec 23 §6's validated reuse composes: with
        # lakehouse.reuse_metadata = validate the leader's walk reads each
        # stored metadata object, asked about first (this origin ignores
        # If-None-Match, so each probe is answered 206 and followed by the
        # read behind If-Match), and no worker reads a metadata object. The
        # store is a backend's own, so the serial statement that fills it
        # and the parallel statement share one session: three whole fetches,
        # then, with workers launched, the leader's two GETs per object and
        # nothing more. The workers read data files from the leader's
        # exported plan.
        metadata = tuple(f"/{location.removeprefix('s3://')}/{name}"
                         for name in ("metadata.json", "snap.avro", "data.avro"))
        validate = "SET lakehouse.reuse_metadata = 'validate'; "
        n0 = len(calls)
        analyzed_validate = sql(db, SERIAL + validate + skip_head + "; " + PARALLEL + validate +
                                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + skip_head)
        assert analyzed_validate.startswith(serial + "\n"), analyzed_validate[:200]
        assert "Workers Launched" in analyzed_validate and \
            "Workers Launched: 0" not in analyzed_validate, analyzed_validate[-600:]
        walked = [p for (m, p) in calls[n0:] if m == "GET" and p in metadata]
        assert walked == list(metadata) + [p for p in metadata for _ in range(2)], \
            ("a worker read a metadata object, or the leader's walk is not one probe and one "
             "refetch per stored object", walked)
        assert sql(db, PARALLEL + validate + skip_head) == serial

        print(json.dumps({"case": "fdw-parallel-scan", "files": 6, "rows": total,
                          "serial_gets": n_serial_gets,
                          "parallel_catalog_gets": len(cat),
                          "parallel_file_gets": len(file_gets),
                          "plan": [l.strip() for l in plan.splitlines() if "Gather" in l or "Foreign Scan" in l],
                          "workers_launched": "Workers Launched" in analyze_plan,
                          "result_matches_serial": actual == serial,
                          "leader_opt_out_exact": True,
                          "two_scans_one_load_under_defaults": True,
                          "two_scans_two_loads_scope_off": True,
                          "rescan_exact": True, "non_aware_scan_never_in_worker": True,
                          "reuse_scope_composes_on_and_off": True,
                          "skip_file_head_travels_with_plan_both_ways": True,
                          "workers_head_each_file_when_the_leader_sets_it_off": len(heads),
                          "trivial_count_stays_on_count_path": True}))


if __name__ == "__main__":
    db = f"par_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
