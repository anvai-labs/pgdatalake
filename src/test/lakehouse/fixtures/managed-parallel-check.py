#!/usr/bin/env python3
"""Parallel managed-scan receipt (spec 22 follow-up Slice 2).

`LakehouseManagedScan` is a parallel-aware CustomScan: the leader opens the
scan once (the only catalog load of the plan), exports its planned read into
DSM, and every process — the leader included — claims whole tasks from one
counter (spec 02-iceberg-reader: workers consume the leader's authorized
immutable task list).  Observable contract:

  * with parallelism enabled the plan is a Gather over the Custom Scan and
    workers actually launch; the result equals the serial scan's, with or
    without a pushed predicate;
  * the fake REST catalog sees exactly the leader's loadTable — one, however
    many workers ran;
  * a commit between the leader's plan and the workers' opens changes neither
    the rows nor the files they read;
  * a managed shape the CustomScan declines (a system column reference) never
    gets a parallel plan: core's partial SeqScan over this AM would fail at
    executor start instead of running;
  * a statement in which a managed table carries state only the leader can
    see — this transaction's staged rows or tombstones, a truncate intent —
    runs WITHOUT parallelism for that execution (even when its plan holds a
    Parallel Hash Join, and with leader participation off), because inside a
    parallel-aware parent the leader is merely one participant; the result
    is exactly the serial one;
  * a plain managed scan (the access method's sequential or sample
    scan) beside a parallel one does not: the leader alone begins it, inside
    the parallel section, at its first fetch;
  * nor does a serial managed CustomScan beside a parallel one: the
    statement launches workers, the leader alone reads that table, and its
    scan opens at its first fetch or not at all; a staged
    row still keeps it serial. A SQL cursor returns the same count (1c2a),
    and a row-limited portal leaves its serial arm unopened until the run
    reaches that scan (1c8);
    in the fixture the serial arm adds no catalog load above planning and
    signs its data requests as the role core checked. A managed read in an
    init plan or a sub plan above the Gathers opens when the leader
    evaluates it. Separately, a volatile
    function prevents the fixture's statement from planning workers, and
    core rejects the INSERT in its non-volatile function;
  * a statement nested in another one's parallel section reads a managed
    table there when the leader runs it, with this transaction's changes and
    in staged mode too. A capture-bound table and a read in a worker are
    refused with 0A000;
  * appendrel members (a UNION ALL arm) are confined like every other managed
    relation: core's Parallel Append over partial SeqScans is never planned;
  * the parallel-aware scan admits with the role core checked — the leader
    opens its scan at executor start, inside ExecutorStart — so a definer
    view's owner's storage credentials are the only ones the origin sees;
  * CTAS and SELECT INTO from a parallel managed scan work: their statement
    snapshot predates the target's creation, so the workers' command id
    differs and the attach-ledger read must not refresh it there;
  * the ExecutorRun hook is installed in every database the library is
    preloaded into and must not throw where the extension is not installed:
    a parallel heap scan in such a database still runs;
  * a Gather rescanned as a nested loop's inner side restarts the pass for
    every outer row (the task counter resets), so the result is exact;
  * partial execution never runs in parallel: core forces a plan that was
    already executed or is asked to stop early (a cursor's FETCH, a portal
    resumed by Execute with a row limit) to run without parallelism, so a
    cursor and a portal suspended across many Execute messages are served by
    the leader's own scan — every row exactly once, no extra catalog load;
  * a serial managed portal, bound in one message and first executed in a
    later one, opens at that Execute and takes the planning's load-table
    answer there: one load, Bind's, and the table as Bind planned it.

Run with PG* and psql pointing to a disposable fork cluster.
"""
import json
import os
import re
import shlex
import socket
import struct
import subprocess
import sys
import time
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, sql  # noqa: E402
from scan_parallelism import MovableObjects, check_budget, check_leader_plan_survives_a_move  # noqa: E402

analyze = import_module("managed-analyze-check")

PARALLEL = ("SET max_parallel_workers_per_gather = 2; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; "
            "SET min_parallel_index_scan_size = 0; ")
SERIAL = "SET max_parallel_workers_per_gather = 0; "
# One aggregated column: the CustomScan is offered (projection narrows), and
# the aggregate forces a real scan instead of the managed COUNT shortcut.
SCAN = "SELECT count(*), sum(score), min(score), max(score) FROM events"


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


PUSHED = "SELECT count(*), sum(score) FROM events WHERE label = 'g1'"


PORTAL_PARALLEL_OPTIONS = ("-c max_parallel_workers_per_gather=2 -c parallel_setup_cost=0 "
                           "-c parallel_tuple_cost=0 -c min_parallel_table_scan_size=0")
PORTAL_SERIAL_OPTIONS = "-c max_parallel_workers_per_gather=0"


def suspended_portal_values(db, sql_text, rows_per_execute, max_executes,
                            options=PORTAL_PARALLEL_OPTIONS, before_first_execute=None,
                            after_execute=None, command_before_execute=None):
    """Run one SELECT of a single integer column through the extended protocol,
    suspended by Execute with a row limit (inside an explicit transaction, on
    a named portal), and return every value the server delivered, with how
    each Execute ended ("suspended", "complete", or "error:" and the
    SQLSTATE). `rows_per_execute` is one row limit for every Execute, or
    one per Execute. `options` are the connection's startup settings.
    `before_first_execute`, when given, runs between the message that binds
    the portal and the first Execute, where another engine's commit would
    fall.  `command_before_execute` is a command of the same transaction, sent
    there; it returns no rows.  `after_execute`, when given, runs after each Execute's round trip,
    with that Execute's index and how it ended."""

    def msg(t, body):
        return t + struct.pack("!I", len(body) + 4) + body

    def cstr(x):
        return x.encode() + b"\0"

    sock = socket.socket(socket.AF_UNIX)
    sock.settimeout(120)
    sock.connect(f"{os.environ['PGHOST']}/.s.PGSQL.{os.environ['PGPORT']}")
    payload = (cstr("user") + cstr(os.environ["PGUSER"]) + cstr("database") +
               cstr(db) + cstr("options") + cstr(options) + b"\0")
    sock.sendall(struct.pack("!II", 8 + len(payload), 196608) + payload)

    def read_exact(n):
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            assert chunk, "connection closed"
            buf += chunk
        return buf

    def drain():
        """Read one round trip up to ReadyForQuery; return the values delivered
        and whether the portal completed or was left suspended."""
        values, end = [], None
        while True:
            t = read_exact(1)
            body = read_exact(struct.unpack("!I", read_exact(4))[0] - 4)
            if t == b"Z":
                return values, end
            if t == b"D":
                ncols = struct.unpack("!h", body[:2])[0]
                assert ncols == 1, ncols
                (length,) = struct.unpack("!i", body[2:6])
                assert length > 0, "NULL value"
                values.append(int(body[6:6 + length]))
            elif t == b"C":
                end = "complete"
            elif t == b"s":
                end = "suspended"
            elif t == b"E":
                # The error's fields: a type byte, then a C string each; C is
                # the SQLSTATE (S is the severity).
                fields, at = {}, 0
                while at < len(body) and body[at:at + 1] != b"\0":
                    stop = body.index(b"\0", at + 1)
                    fields[body[at:at + 1]] = body[at + 1:stop].decode("utf-8", "replace")
                    at = stop + 1
                return values, "error:" + fields.get(b"C", "unknown")


    def require_phase(phase, expected=None):
        got, end = drain()
        if got or end != expected:
            sock.close()
            raise AssertionError((phase, end, expected))

    require_phase("startup")
    sock.sendall(msg(b"Q", cstr("BEGIN")))
    require_phase("BEGIN", "complete")
    sock.sendall(msg(b"P", cstr("") + cstr(sql_text) + struct.pack("!h", 0)) +
                 msg(b"B", cstr("p") + cstr("") + struct.pack("!h", 0) * 3) +
                 msg(b"S", b""))
    require_phase("Parse/Bind")
    if before_first_execute is not None:
        before_first_execute()
    if command_before_execute is not None:
        sock.sendall(msg(b"Q", cstr(command_before_execute)))
        require_phase("command", "complete")
    values, ends = [], []
    for _ in range(max_executes):
        limits = ([rows_per_execute] * max_executes if isinstance(rows_per_execute, int)
                  else list(rows_per_execute))
        sock.sendall(msg(b"E", cstr("p") + struct.pack("!I", limits[len(ends)])) + msg(b"S", b""))
        got, end = drain()
        values.extend(got)
        ends.append(end)
        if after_execute is not None:
            after_execute(len(ends) - 1, end)
        if end != "suspended":
            break                           # complete, or an error
    else:
        raise AssertionError("portal never completed")
    if not ends[-1].startswith("error:"):
        sock.sendall(msg(b"Q", cstr("COMMIT")))
        require_phase("COMMIT", "complete")
    sock.close()
    return values, ends



def check_cursor_identity(db, headers):
    """DECLARE checks permissions. The first FETCH chooses the mapping for that role."""
    login = import_module("scoped-read-check").login
    with login(db, os.environ["PGUSER"]) as run:
        run("BEGIN")
        run(SERIAL + "SET LOCAL lakehouse.stats_source = recorded; "
            "SET LOCAL lakehouse.reuse_scope = off; SET LOCAL lakehouse.range_cache_memory_kb = 0; "
            "SET LOCAL lakehouse.catalog_table_ttl_sec = 0")
        run("CREATE ROLE par_peer NOLOGIN")
        run("CREATE USER MAPPING FOR par_peer SERVER catalog OPTIONS "
            "(s3_access_key 'peer', s3_secret_key 'fixture-secret')")
        run("CREATE VIEW par_definer AS SELECT score FROM events")
        run("CREATE VIEW par_invoker WITH (security_invoker = true) AS SELECT score FROM events")
        run("GRANT USAGE ON SCHEMA public TO par_peer")
        run("GRANT SELECT ON events, par_definer, par_invoker TO par_peer")
        run("CREATE TABLE par_parent (score bigint, label text)")
        run("ALTER TABLE events INHERIT par_parent")
        run("CREATE VIEW par_parent_definer AS SELECT score FROM par_parent")
        run("GRANT SELECT ON par_parent, par_parent_definer TO par_peer")

        # The correlated LIMIT makes each FETCH read a separate pass.
        peer, owner = "SET LOCAL ROLE par_peer", "RESET ROLE"
        for relation, declared, first, key in (
                ("par_definer", peer, peer, "fixture"),
                ("events", peer, owner, "peer"),
                ("events", owner, peer, "fixture"),
                ("par_invoker", peer, owner, "peer"),
                ("par_parent", peer, owner, "peer"),
                ("par_parent", owner, peer, "fixture"),
                ("par_parent_definer", peer, peer, "fixture")):
            query = (f"SELECT k, score FROM (VALUES (1), (2)) v(k) CROSS JOIN LATERAL "
                     f"(SELECT score FROM {relation} WHERE score = v.k LIMIT 1) s")
            run(declared)
            before = len(headers)
            run("DECLARE c NO SCROLL CURSOR FOR " + query)
            assert len(headers) == before, "serial cursor opened before first demand"
            for k, role in enumerate((first, owner if first == peer else peer), 1):
                run(role)
                before = len(headers)
                assert run("FETCH 1 FROM c") == [f"{k}|{k}"]
                requests = headers[before:]
                data = [auth for method, path, auth in requests
                        if method == "GET" and path.partition("?")[0].endswith(".parquet")]
                assert data and all(auth and f"Credential={key}/" in auth for auth in data), (
                    relation, declared, role, k, "unexpected mapping for Parquet GET")
                assert sum(path.endswith("/tables/events") for _, path, _ in requests) == (k == 1)
            run("CLOSE c")

        # Compare the raw permission entries even when both resolve to
        # the current user. The table callback cannot distinguish the arms.
        run(owner)
        run("SELECT score FROM events UNION ALL SELECT score FROM par_parent_definer", "0A000")
        run("ROLLBACK")


def check_row_memory(db):
    """A scan keeps the values of one row, not of every row it has returned."""
    login = import_module("scoped-read-check").login
    # This one has published nothing: its rows come from the ledger.
    sql(db, f"""
        CREATE TABLE waiting (score bigint, label text) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('waiting', '{db}.events', 'catalog');
        INSERT INTO waiting SELECT g, 'waiting' FROM generate_series(1, 60000) g;
    """)
    used = "SELECT sum(total_bytes) FROM pg_backend_memory_contexts"
    with login(db, os.environ["PGUSER"]) as run:
        for table in ("events", "waiting"):
            run("BEGIN")
            run(SERIAL + f"DECLARE c CURSOR FOR SELECT label FROM {table}")
            run("MOVE 10 FROM c")
            before = int(run(used)[0])
            run("MOVE 50000 FROM c")
            grown = int(run(used)[0]) - before
            assert grown < 512 * 1024, (table, grown)
            assert len(run("FETCH 1 FROM c")) == 1, table
            run("COMMIT")
    sql(db, "DROP TABLE waiting")


def check_builder_released(db):
    """ANALYZE of a parent table reads every child in one memory context: what a
    child's reader needed is gone when the next step runs. One child has no
    remote table yet, so its scan never sets a builder up."""
    login = import_module("scoped-read-check").login
    sql(db, f"""
        CREATE FUNCTION left_over(bigint) RETURNS bigint LANGUAGE plpgsql IMMUTABLE AS $$
        BEGIN
            IF EXISTS (SELECT FROM pg_backend_memory_contexts WHERE name LIKE 'lakehouse row%') THEN
                RAISE EXCEPTION 'a row builder is left';
            END IF;
            RETURN $1;
        END $$;
        CREATE TABLE sampled (LIKE events) PARTITION BY RANGE (score);
        CREATE FOREIGN TABLE sampled_foreign PARTITION OF sampled FOR VALUES FROM (minvalue) TO (-1)
            SERVER catalog OPTIONS (table '{db}.events');
        CREATE TABLE sampled_unattached PARTITION OF sampled FOR VALUES FROM (-1) TO (0) USING lakehouse;
        ALTER TABLE sampled ATTACH PARTITION events DEFAULT;
        CREATE STATISTICS sampled_probe ON (left_over(score)) FROM sampled;
    """)
    with login(db, os.environ["PGUSER"]) as run:
        run("SET default_statistics_target = 1")
        run("ANALYZE sampled")
        assert run("SELECT count(*) FROM pg_stats_ext_exprs WHERE statistics_name = 'sampled_probe'") == ["1"]
    sql(db, "ALTER TABLE sampled DETACH PARTITION events; DROP TABLE sampled; DROP FUNCTION left_over")


def check_every_batch_judged(db):
    """A value too large for its column is an error in a later batch too: how a
    column is converted is chosen for each batch."""
    login = import_module("scoped-read-check").login
    sql(db, f"CREATE FOREIGN TABLE narrow (score smallint) SERVER catalog OPTIONS (table '{db}.events')")
    with login(db, os.environ["PGUSER"]) as run:
        run("BEGIN")
        run(SERIAL + "DECLARE c CURSOR FOR SELECT score FROM narrow")
        assert len(run("FETCH 10 FROM c")) == 10
        run("MOVE ALL FROM c", "22003")
        run("ROLLBACK")
    sql(db, "DROP FOREIGN TABLE narrow")


def check_cursor_overlay(db, calls, route, total):
    """A matched pair of updates changes neither COUNT nor SUM."""
    last = total - 1
    # The correlated LIMIT forces each FETCH to rescan the same managed
    # descriptor. Check the changed keys themselves, including both files.
    query = f"""
        SELECT k, s.* FROM (VALUES (1), (2)) v(k) CROSS JOIN LATERAL (
            SELECT count(*), sum(score),
                   array_agg(score ORDER BY score)
                       FILTER (WHERE score IN (-1, 0, 1, {last}, {total}))
            FROM events LIMIT v.k
        ) s"""
    login = import_module("scoped-read-check").login
    with login(db, os.environ["PGUSER"]) as run:
        run("BEGIN")
        # Zero workers would refuse helpers too. Price workers out instead.
        run("SET LOCAL parallel_setup_cost = 1e12; SET LOCAL lakehouse.scan_helpers = 2; "
            "SET LOCAL lakehouse.instance_cache = off; "
            "SET LOCAL lakehouse.stats_source = recorded; "
            "SET LOCAL lakehouse.reuse_scope = off; SET LOCAL lakehouse.range_cache_memory_kb = 0; "
            "SET LOCAL lakehouse.catalog_table_ttl_sec = 0")
        run("SAVEPOINT outer_write")
        run("UPDATE events SET score = -1 WHERE score = 0")
        run("SAVEPOINT inner_write")
        run(f"UPDATE events SET score = {total} WHERE score = {last}")
        for changed, keys, adjustment in (
                ("both", f"{{-1,1,{total}}}", 0),
                ("outer", f"{{-1,1,{last}}}", -1),
                ("none", f"{{0,1,{last}}}", 0)):
            plan = run("EXPLAIN (COSTS OFF) " + query)
            assert sum("LakehouseManagedScan" in line for line in plan) == 1, plan
            plan = "\n".join(run("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + query))
            if changed == "none":
                assert "Lakehouse Helpers Started: 2" in plan, plan
            else:
                assert "Lakehouse Helpers Started: 0" in plan, plan
                assert "Lakehouse Helpers Declined: uncommitted changes" in plan, plan
            before = len(calls)
            run("DECLARE c NO SCROLL CURSOR FOR " + query)
            assert len(calls) == before, "cursor opened before first demand"
            for k in (1, 2):
                before = len(calls)
                rows = run("FETCH 1 FROM c")
                expected = f"{k}|{total}|{total * last // 2 + adjustment}|{keys}"
                assert rows == [expected], (changed, k, rows, expected)
                requests = calls[before:]
                assert any(m == "GET" and p.endswith(".parquet") for m, p in requests), requests
                assert requests.count(("GET", route)) == (k == 1), requests
            assert not run("FETCH ALL FROM c")
            run("CLOSE c")
            if changed == "both":
                run("ROLLBACK TO inner_write")
            elif changed == "outer":
                run("ROLLBACK TO outer_write")
        run("ROLLBACK")


def wait_for(db, count_sql, timeout=30):
    """Wait until the query counts something."""
    deadline = time.monotonic() + timeout
    while sql(db, count_sql) == "0":
        assert time.monotonic() < deadline, count_sql
        time.sleep(0.05)


def exercise(db, directory):
    table_uuid = uuid4()
    location = f"s3://warehouse/{db}"
    files, rows_per_file = 6, 40000
    analyze.materialize(directory, location, table_uuid, files=files, rows_per_file=rows_per_file)
    total = files * rows_per_file
    per_label = total // 3
    objects = MovableObjects((f"/warehouse/{db}/{p.name}", p.read_bytes()) for p in directory.iterdir())
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    inline = json.dumps({"metadata-location": f"{location}/metadata.json",
                         "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    objects[route] = inline
    receipt = {"case": "managed-parallel-scan", "files": files, "rows": total}

    auth_headers = []
    with analyze.origins(objects, headers=auth_headers) as (endpoint, calls):
        def planning_loads(prefix, query, routes):
            """Catalog loads of planning alone: under the default `dynamic`
            source each managed table's statistics cost one (module 06d);
            under `recorded`, none. A statement that runs the plan its own
            planning made, in the same client message, takes those answers
            and loads nothing more (spec 23 §4, 2026-12-18); with the scope
            off planning shares nothing, and execution loads on top."""
            n = len(calls)
            sql(db, prefix + "EXPLAIN (COSTS OFF) " + query)
            return sum(1 for (m, p) in calls[n:] if m == "GET" and p in routes)

        analyze.attach(db, endpoint)
        sql(db, "ANALYZE events")
        serial = sql(db, SERIAL + SCAN)
        assert serial.split("|")[0] == str(total), serial
        serial_pushed = sql(db, SERIAL + PUSHED)
        assert serial_pushed.split("|")[0] == str(per_label), serial_pushed

        check_row_memory(db)
        check_every_batch_judged(db)
        check_builder_released(db)
        check_cursor_identity(db, auth_headers)
        receipt["cursor_checked_role_across_rescan"] = True
        check_cursor_overlay(db, calls, route, total)
        receipt["cursor_overlay_across_rescan_and_rollback"] = True

        if not check_budget(db, SCAN, serial):
            return

        # 1. Parallel plan, workers launched, exact result, one catalog load.
        plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) " + SCAN)
        assert "Gather" in plan and "LakehouseManagedScan" in plan, plan
        assert "Workers Planned" in plan, plan
        n_before = len(calls)
        actual = sql(db, PARALLEL + SCAN)
        assert actual == serial, (actual, serial)
        loads = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        planned = planning_loads(PARALLEL, SCAN, (route,))
        assert planned == 1, ("dynamic statistics read the managed table once per plan", planned)
        assert len(loads) == planned, ("the leader or the workers loaded the table again",
                                       planned, loads)
        analyzed = sql(db, PARALLEL + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + SCAN)
        launched = re.search(r"Workers Launched: (\d+)", analyzed)
        assert launched and int(launched.group(1)) >= 1, analyzed
        pushed = sql(db, PARALLEL + PUSHED)
        assert pushed == serial_pushed, (pushed, serial_pushed)
        receipt.update({"plan": [l.strip() for l in plan.splitlines()
                                 if "Gather" in l or "LakehouseManagedScan" in l],
                        "workers_launched": int(launched.group(1)),
                        "catalog_loads_in_parallel_statement": len(loads),
                        "result_matches_serial": actual == serial,
                        "pushed_result_matches_serial": pushed == serial_pushed})

        # The helper plan describes the original execution, regardless of
        # how many workers actually ran. A serial plan still needs all the
        # non-planner admission checks before it could start a helper.
        helper_on = "SET lakehouse.scan_helpers = 2; "
        verbose = "EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
        helper_field = "Lakehouse Helper Plan"
        assert helper_field not in sql(db, SERIAL + verbose + SCAN)
        assert helper_field not in sql(db, SERIAL + helper_on + "EXPLAIN (VERBOSE) " + SCAN)
        prepared = sql(db, SERIAL + helper_on + "SET plan_cache_mode = force_generic_plan; "
                       "PREPARE scan_plan AS " + SCAN + "; " +
                       verbose + "EXECUTE scan_plan; " + verbose + "EXECUTE scan_plan")
        assert prepared.count(helper_field + ": serial") == 2, prepared

        # 1e. #177's plan-time lakehouse.skip_file_head travels with the
        #     exported plan, both ways. On, the default (spec 23 §9), no
        #     process sends a HEAD for a data file. Off in the leader, a HEAD
        #     is sent for each file the scan opens; with the leader opted out
        #     of reading the workers alone read, so those HEADs are theirs,
        #     sent on the leader's setting. Either way the answer is the
        #     serial one.
        n0 = len(calls)
        assert sql(db, PARALLEL + SCAN) == serial
        assert [p for (m, p) in calls[n0:] if m == "HEAD" and ".parquet" in p] == []
        assert sql(db, SERIAL + SCAN) == serial
        heads_off = (PARALLEL + "SET lakehouse.skip_file_head = off; "
                     "SET parallel_leader_participation = off; ")
        assert sql(db, heads_off + SCAN) == serial
        n0 = len(calls)
        # The execution whose HEADs are counted is analyzed, so that same
        # execution shows workers ran: with the leader opted out, its scan
        # node runs only when none did, and then it would send them all.
        launched = sql(db, heads_off + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
                        + SCAN)
        heads = [p for (m, p) in calls[n0:] if m == "HEAD" and ".parquet" in p]
        assert len(heads) == files, ("one HEAD per data file, all from workers: the "
                                     "leader's setting travels with its exported plan", heads)
        assert "Workers Launched" in launched and "Workers Launched: 0" not in launched, launched
        receipt["skip_file_head_travels_with_plan_both_ways"] = True
        receipt["workers_head_each_file_when_the_leader_sets_it_off"] = len(heads)

        # 1b. Without leader participation the workers alone read every task;
        #     two managed scans of the same remote in one statement are two
        #     parallel CustomScans under one Gather.
        no_leader = PARALLEL + "SET parallel_leader_participation = off; "
        assert sql(db, no_leader + SCAN) == serial
        assert "Workers Launched" in sql(db, no_leader + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + SCAN)
        sql(db, f"""
            CREATE TABLE events2 (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('events2', '{db}.events', 'catalog');
        """)
        two_scans = ("SELECT count(*) FROM events a JOIN events2 b ON a.score = b.score")
        two_serial = sql(db, SERIAL + two_scans)
        assert two_serial == str(total), two_serial
        two_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) " + two_scans)
        assert two_plan.count("Parallel Custom Scan (LakehouseManagedScan)") == 2, two_plan
        assert sql(db, PARALLEL + two_scans) == two_serial
        receipt.update({"leader_opt_out_exact": True, "two_scans_in_one_statement": True})

        # 1c. A serial managed CustomScan beside a parallel one: the small
        #     managed table is the nested loop's inner side, a scan core plans
        #     outside the Gather.  Its statement still launches the workers
        #     for the events twin: the run hook asks for the small table's
        #     capture policy right before the run enters parallel mode, and
        #     the scan opens inside it, at its first fetch.  The leader alone
        #     reads the small table, the answer is the
        #     serial one, and the serial arm adds no catalog load beyond its
        #     planning count in this fixture (spec 23 §4).
        (directory / "small").mkdir()
        analyze.materialize(directory / "small", f"s3://warehouse/{db}small", uuid4(), 1, 300)
        for extra in (directory / "small").iterdir():
            objects[f"/warehouse/{db}small/{extra.name}"] = extra.read_bytes()
        objects[f"/v1/enrolled/namespaces/{db}/tables/eventssmall"] = json.dumps({
            "metadata-location": f"s3://warehouse/{db}small/metadata.json",
            "metadata": json.loads((directory / "small" / "metadata.json").read_bytes())}).encode()
        sql(db, f"""
            CREATE TABLE eventssmall (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('eventssmall', '{db}.eventssmall', 'catalog');
            ANALYZE eventssmall;
        """)
        nested = "SET enable_hashjoin = off; SET enable_mergejoin = off; "
        beside = "SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label"
        non_aware = nested + beside
        realistic = ("SET max_parallel_workers_per_gather = 2; SET parallel_tuple_cost = 0.001; "
                     "SET min_parallel_table_scan_size = 0; ")
        small_route = f"/v1/enrolled/namespaces/{db}/tables/eventssmall"

        def small_loads():
            return sum(1 for (m, p) in calls if m == "GET" and p == small_route)

        def assert_mixed_plan(plan):
            assert "Gather" in plan, plan
            assert any(re.search(r"Parallel Custom Scan \(LakehouseManagedScan\) on (?:public\.)?events\b", line)
                       for line in plan.splitlines()), plan
            assert any(re.search(r"(?<!Parallel )Custom Scan \(LakehouseManagedScan\) on (?:public\.)?eventssmall\b", line)
                       for line in plan.splitlines()), plan

        non_aware_serial = sql(db, SERIAL + non_aware)
        assert non_aware_serial == str(total * 100), non_aware_serial
        non_aware_plan = sql(db, realistic + non_aware.replace("SELECT count(*)", "EXPLAIN (COSTS OFF) SELECT count(*)"))
        assert_mixed_plan(non_aware_plan)
        #     A PLAIN managed scan beside the parallel one keeps the workers
        #     (spec 22 follow-up 9).  A full-width read of the small table is
        #     the access method's own Seq Scan, and the leader alone begins it.
        full_width = ("SELECT count(s.score + length(s.label)) FROM events a "
                      "JOIN eventssmall s ON a.label = s.label")
        #     As the inner side of a left join whose outer side is the Gather,
        #     it begins inside the parallel section and is scanned again for
        #     every outer row.
        rescanned = ("SELECT count(s.score + length(s.label)) FROM events a "
                     "LEFT JOIN eventssmall s ON a.label = s.label WHERE a.score % 8000 = 0")
        plain = r"(?<!Parallel )Seq Scan on eventssmall(?: s)? \(actual rows=[\d.]+ loops=(\d+)\)"
        for query, settings, loops in ((full_width, realistic + nested, 1),
                                       (rescanned, realistic + nested + "SET enable_material = off; ", total // 8000)):
            analyzed_plain = sql(db, settings + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + query)
            launched = re.search(r"Workers Launched: (\d+)", analyzed_plain)
            assert launched and int(launched.group(1)) >= 1, analyzed_plain
            seen = re.search(plain, analyzed_plain)
            # a worker that began the scan too would add its loops
            assert seen and int(seen.group(1)) == loops, (loops, analyzed_plain)
            assert sql(db, settings + query) == sql(db, SERIAL + nested + query), query
        receipt["plain_scan_beside_parallel_keeps_workers"] = True

        planned = planning_loads(realistic + nested, beside, (small_route,))
        before = small_loads()
        non_aware_analyzed = sql(db, realistic + nested + helper_on + verbose + beside)
        assert non_aware_analyzed.count(helper_field + ": parallel") == 2, non_aware_analyzed
        launched = re.search(r"Workers Launched: (\d+)", non_aware_analyzed)
        assert launched and int(launched.group(1)) >= 1, non_aware_analyzed
        assert small_loads() - before == planned, \
            ("the serial arm adds no catalog load above planning", small_loads() - before, planned)
        assert sql(db, realistic + non_aware) == non_aware_serial
        receipt["serial_custom_scan_beside_parallel"] = {
            "workers_launched": int(launched.group(1)), "extra_loads_for_the_serial_scan": 0}

        # 1c1. What keeps that statement out of parallel mode is unchanged: a
        #      row this transaction staged into either table, which the
        #      leader's scan serves.
        into_serial = "INSERT INTO eventssmall VALUES (987654321, 'g0'); "
        into_parallel = "INSERT INTO events VALUES (987654321, 'g0'); "
        #          the serial side: one more row of the inner for each of the
        #          80,000 'g0' rows of events; the parallel side: one more
        #          outer row, joined with the inner's 300 rows.
        for staged, extra in ((into_serial, 2 * 40000), (into_parallel, 300)):
            want = str(total * 100 + extra)
            for settings in (SERIAL, realistic):
                assert sql(db, settings + nested + "BEGIN; " + staged + beside + "; ROLLBACK;") == want, \
                    (staged, settings)
            staged_plan = sql(db, realistic + nested + helper_on + "BEGIN; " + staged +
                              verbose + beside + "; ROLLBACK;")
            assert staged_plan.count(helper_field + ": parallel") == 2, staged_plan
            assert_mixed_plan(staged_plan)
            assert "Workers Launched: 0" in staged_plan, (staged, staged_plan)

        # Re-enter the same generic plan while a staged row keeps the
        # outer execution local. The serial sibling must still see Gather's
        # original statement flag, even during the outer run hook.
        recursive = sql(db, realistic + nested + helper_on + f"""
            SET plan_cache_mode = force_generic_plan;
            BEGIN;
            CREATE FUNCTION explain_nested(reenter boolean) RETURNS text
            LANGUAGE plpgsql PARALLEL RESTRICTED AS $body$
            DECLARE
                line record;
                result text := '';
            BEGIN
                IF reenter THEN
                    FOR line IN EXECUTE '{verbose}EXECUTE mixed(false)' LOOP
                        result := result || chr(10) || line."QUERY PLAN";
                    END LOOP;
                END IF;
                RETURN result;
            END;
            $body$;
            PREPARE mixed(boolean) AS
                SELECT count(*), explain_nested($1)
                FROM events a JOIN eventssmall s ON a.label = s.label;
            {into_serial}
            {verbose}EXECUTE mixed(false);
            EXECUTE mixed(true);
            SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'mixed';
            ROLLBACK;
        """)
        assert recursive.endswith("3|0"), recursive
        assert recursive.count("Workers Planned: 2") == 2, recursive
        assert recursive.count("Workers Launched: 0") == 2, recursive
        assert recursive.count(helper_field + ": parallel") == 4, recursive
        receipt["nested_generic_plan_preserves_parallel_class"] = True

        # 1c2a. SQL DECLARE does not request a parallel plan. Check the cursor
        #      returns the same count, not when it opens the scan (see 1c8).
        cursor = sql(db, realistic + "BEGIN; DECLARE c NO SCROLL CURSOR FOR " + beside +
                     "; FETCH ALL FROM c; CLOSE c; COMMIT;")
        assert [l for l in cursor.splitlines() if l.strip().isdigit()] == [str(total * 100)], cursor

        # 1c2b. Compare the serial table's catalog GET count with the same
        #      LIMIT 0 query's planning baseline, with and without a Gather.
        limit0 = "SELECT * FROM (" + beside + ") q LIMIT 0"
        assert "Gather" in sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + limit0)
        for settings in (realistic, SERIAL):
            baseline = planning_loads(settings + nested, limit0, (small_route,))
            before = small_loads()
            sql(db, settings + nested + helper_on + limit0)
            assert small_loads() - before == baseline, \
                ("LIMIT 0 must not add a serial-table catalog load", settings, small_loads() - before, baseline)

        # 1c2b (no-movement control). Unlike LIMIT 0, EXPLAIN ANALYZE of
        #      CTAS WITH NO DATA passes count zero with NoMovementScanDirection.
        #      Disable reuse so an open cannot hide behind planning's load.
        #      The parallel-aware arm may still open at ExecutorStart.
        no_data_settings = realistic + nested + "SET lakehouse.reuse_scope = off; "
        no_data_query = "CREATE TEMP TABLE par_no_data AS " + beside + " WITH NO DATA"
        planned_no_data = planning_loads(no_data_settings, no_data_query, (small_route,))
        before = small_loads()
        no_data = sql(db, no_data_settings +
                      "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + no_data_query)
        assert_mixed_plan(no_data)
        assert small_loads() - before == planned_no_data, (
            "no-movement run must not open the serial arm", no_data)
        receipt["serial_custom_scan_beside_parallel"]["no_movement_does_not_open_serial_scan"] = True

        # 1c2c. This volatile function prevents a parallel plan. Separately,
        #      a STABLE SQL function may not INSERT regardless of whether its
        #      caller runs in parallel; this does not test the parallel guard.
        sql(db, """
            CREATE FUNCTION reads_only() RETURNS integer LANGUAGE sql VOLATILE AS $$ SELECT 987654321; $$;
            CREATE FUNCTION writes_anyway() RETURNS integer LANGUAGE sql STABLE PARALLEL SAFE AS $$
                INSERT INTO eventssmall VALUES (987654321, 'g0'); SELECT 987654321; $$;
        """)
        shaped = ("SELECT count(*) FROM (SELECT reads_only() AS k FROM events a "
                  "WHERE a.label = 'g0' AND a.score = 0) x JOIN eventssmall s ON s.score = x.k")
        volatile_plan = sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + shaped)
        assert "Gather" not in volatile_plan, volatile_plan
        # sql()'s error check expects a message that goes on past a colon.
        refused = subprocess.run(PSQL + ["-d", db], input=shaped.replace("reads_only()", "writes_anyway()"),
                                 capture_output=True, text=True, timeout=35, env=os.environ)
        assert refused.returncode and "ERROR:  0A000: INSERT is not allowed in a non-volatile function" \
            in refused.stderr, refused.stderr
        receipt["serial_custom_scan_beside_parallel"].update({
            "staged_row_into_either_table_keeps_statement_serial": True, "cursor_exact": True,
            "no_additional_catalog_load_for_serial_table": True,
            "volatile_function_makes_the_statement_serial": True})

        # 1c3. A serial scan opened during a parallel run admits with the role core checked,
        #      as the parallel-aware leader's does (3b): definer's-rights
        #      views of both tables, read by a role whose own storage key
        #      must never reach the origin.  The grantee may read the two
        #      columns the join uses, so its plan sizes both tables from
        #      their snapshots and takes the 1c shape: the big view's scan
        #      under the Gather, the small one's outside it.  The role each
        #      scan is checked as is still the views' owner.
        view_reader = "par_view_reader"
        sql(db, f"""
            CREATE ROLE {view_reader} NOLOGIN;
            GRANT USAGE ON SCHEMA public TO {view_reader};
            CREATE USER MAPPING FOR {view_reader} SERVER catalog OPTIONS
                (s3_access_key 'intruder', s3_secret_key 'intruder-secret');
            CREATE VIEW par_big_v AS SELECT score, label FROM events;
            CREATE VIEW par_small_v AS SELECT score, label FROM eventssmall;
            GRANT SELECT ON par_big_v, par_small_v TO {view_reader};
            GRANT SELECT (score, label) ON events, eventssmall TO {view_reader};
        """)
        try:
            via_views = ("SELECT count(*) FROM par_big_v a JOIN par_small_v s ON a.label = s.label")
            as_reader = realistic + nested + f"SET ROLE {view_reader}; "
            n_auth = len(auth_headers)
            viewed = sql(db, as_reader + via_views.replace(
                "SELECT count(*)", "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*)") + "; RESET ROLE;")
            launched = re.search(r"Workers Launched: (\d+)", viewed)
            assert launched and int(launched.group(1)) >= 1, viewed[-700:]
            assert "Parallel Custom Scan" in viewed and "Parallel" not in " ".join(
                l for l in viewed.splitlines() if "eventssmall" in l), viewed
            requests = auth_headers[n_auth:]
            creds = [auth for _, _, auth in requests if auth]
            signatures = [auth for auth in creds if auth.startswith("AWS4-HMAC-SHA256 ")]
            assert creds and all("intruder" not in auth for auth in creds), creds
            assert all("Credential=fixture/" in auth for auth in signatures), signatures[:2]
            # Only a data GET for the serial side proves what signed its read.
            # The origin records unsigned requests too; do not drop those here.
            small_data_auth = [auth for method, path, auth in requests
                               if method == "GET" and path.startswith(f"/warehouse/{db}small/")
                               and path.partition("?")[0].endswith(".parquet")]
            assert small_data_auth and all(
                auth and auth.startswith("AWS4-HMAC-SHA256 ") and "Credential=fixture/" in auth
                for auth in small_data_auth), "serial scan data GETs must be signed by the checked role"
            assert sql(db, as_reader + via_views + "; RESET ROLE;") == str(total * 100)
            receipt["serial_custom_scan_beside_parallel"]["admits_as_the_checked_role"] = True
        finally:
            sql(db, "DROP VIEW par_big_v; DROP VIEW par_small_v; "
                    f"DROP USER MAPPING FOR {view_reader} SERVER catalog; "
                    f"REVOKE SELECT (score, label) ON events, eventssmall FROM {view_reader}; "
                    f"REVOKE USAGE ON SCHEMA public FROM {view_reader}; DROP ROLE {view_reader}")

        # 1c4. A managed read in a plan under the managed node: the serial
        #      managed CustomScan's filter holds a SubPlan whose scan is the
        #      access method's own Seq Scan of the small table.  The leader
        #      evaluates the sub plan for every row, inside the parallel
        #      section, and the statement keeps its workers.  The walk that
        #      decides must look under a managed node: a row only the leader
        #      can see, in the table the sub plan reads, keeps the statement
        #      serial (below).
        under_node = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                      "WHERE s.label = 'g0' AND s.score = (SELECT max(s2.score) FROM eventssmall s2 "
                      "WHERE s2.label = s.label)")
        under_plan = sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + under_node)
        assert "Gather" in under_plan and "SubPlan" in under_plan \
            and "Seq Scan on eventssmall s2" in under_plan, under_plan
        want_under = sql(db, SERIAL + nested + under_node)
        under_analyzed = sql(db, realistic + nested +
                             "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + under_node)
        assert "Workers Launched: 0" not in under_analyzed, under_analyzed[-900:]
        assert sql(db, realistic + nested + under_node) == want_under
        #     The same with a managed CustomScan in the sub plan or in an init
        #     plan: these plans read one column of the small table, so a
        #     CustomScan narrows the plain scan away.  `either` has the shape
        #     of TPC-DS q10, two EXISTS joined by OR.
        with_init = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                     "WHERE s.label = 'g0' AND s.score = (SELECT max(score) FROM eventssmall)")
        with_sub = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                    "WHERE s.label = 'g0' "
                    "AND s.score = (SELECT max(s2.score) FROM eventssmall s2 WHERE s2.score < s.score)")
        either = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                  "WHERE s.label = 'g0' AND (EXISTS (SELECT 1 FROM eventssmall x WHERE x.score = s.score + 299) "
                  "OR EXISTS (SELECT 1 FROM eventssmall y WHERE y.score = s.score + 3))")
        for label, statement, plan_bit in (("initplan", with_init, "InitPlan"),
                                           ("subplan", with_sub, "SubPlan"), ("either", either, "SubPlan")):
            under_plan = sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + statement)
            assert "Gather" in under_plan and plan_bit in under_plan, (label, under_plan)
            scans = [l for l in under_plan.splitlines() if "eventssmall" in l]
            assert sum("Custom Scan (LakehouseManagedScan)" in l for l in scans) == 2 + (label == "either") \
                and not any("Parallel Custom Scan" in l for l in scans), (label, scans)
            want_under = sql(db, SERIAL + nested + statement)
            under_analyzed = sql(db, realistic + nested +
                                 "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + statement)
            assert "Workers Launched: 0" not in under_analyzed, (label, under_analyzed[-900:])
            assert sql(db, realistic + nested + statement) == want_under, label
        #     A sub plan and a plain scan are judged by their table, on every
        #     run: a row only the leader can see in it keeps that run serial.
        #     The table is one the rest of the plan does not read.
        sql(db, f"""
            CREATE TABLE aside (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('aside', '{db}.eventssmall', 'catalog');
        """)
        judged = {
            "subplan": "SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label WHERE s.label = 'g0' "
                       "AND s.score = (SELECT max(o.score) FROM aside o WHERE o.score <= s.score)",
            "plain": "SELECT count(o.score + length(o.label)) FROM events a JOIN aside o ON a.label = o.label",
            # the sub plan belongs to a plain scan of another managed table
            "under_plain": "SELECT count(s.score + length(s.label)) FROM events a JOIN eventssmall s ON a.label = s.label "
                           "WHERE s.score = (SELECT max(o.score) FROM aside o WHERE o.score <= s.score)",
        }
        for label, statement in judged.items():
            shape = sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + statement)
            assert "Gather" in shape and ("Seq Scan on aside" in shape) == (label == "plain"), (label, shape)
            assert ("Seq Scan on eventssmall" in shape) == (label == "under_plain"), (label, shape)
            analyze_judged = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE judged; "
            runs = sql(db, realistic + nested + f"SET plan_cache_mode = force_generic_plan; PREPARE judged AS {statement}; "
                       + analyze_judged + "BEGIN; INSERT INTO aside VALUES (0, 'g0'); " + analyze_judged
                       + "EXECUTE judged; ROLLBACK; " + analyze_judged, timeout=180)
            assert [int(n) > 0 for n in re.findall(r"Workers Launched: (\d+)", runs)] == [True, False, True], (label, runs)
            staged = "BEGIN; INSERT INTO aside VALUES (0, 'g0'); "
            assert sql(db, realistic + nested + staged + statement + "; ROLLBACK", timeout=180) == \
                sql(db, SERIAL + nested + staged + statement + "; ROLLBACK", timeout=180), label
        #     And a capture-bound table keeps the statement serial, so that it
        #     is read, or refused, as in a serial run: its binding is not
        #     active here (55000), and a parallel section would refuse it with
        #     0A000.  A count of it in staged mode is refused too, where the
        #     ledger alone would answer.
        sql(db, "SELECT lakehouse.require_managed_capture('aside')")
        for statement in judged.values():
            sql(db, SERIAL + nested + statement, error="55000")
            sql(db, realistic + nested + statement, error="55000")
        sql(db, "SET lakehouse.write_mode = 'staged'; SELECT count(*) FROM aside", error="0A000")
        receipt["serial_custom_scan_beside_parallel"]["sub_plans_and_plain_scans_judged_by_table"] = True

        # 1c5. A nested managed read inside a parallel section. First in a
        #      function labelled PARALLEL SAFE that the workers run too: a
        #      worker cannot begin a managed scan, so the statement fails with
        #      an error, and other sessions survive.
        sql(db, f"""
            CREATE EXTENSION IF NOT EXISTS plpgsql;
            CREATE TABLE heapbig AS SELECT score, label FROM events;
            ANALYZE heapbig;
            CREATE FUNCTION par_inner() RETURNS bigint LANGUAGE plpgsql STABLE PARALLEL SAFE
                SET max_parallel_workers_per_gather = 0 AS $$
                DECLARE n bigint; BEGIN SELECT max(score) INTO n FROM eventssmall; RETURN n; END $$;
            GRANT EXECUTE ON FUNCTION par_inner() TO public;
        """)
        #     max() reads the rows: the inner scan is the managed CustomScan,
        #     opened at its first demand, not the count shortcut.
        nested_read = "SELECT count(*) FROM heapbig h WHERE h.score = 0 AND par_inner() IS NOT NULL"
        nested_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) " + nested_read)
        #     The planner keeps the function's qual, which names no column, as
        #     a one-time filter on a Result node of the parallel part: the
        #     leader and every worker evaluate their own copy of it inside
        #     the parallel section.  The leader's read is served; a worker's is
        #     refused, and its error ends the statement.
        assert nested_plan.index("Gather") < nested_plan.index("One-Time Filter: (par_inner() IS NOT NULL)"), \
            nested_plan
        assert sql(db, SERIAL + nested_read) == sql(db, SERIAL + nested_read.replace(
            "AND par_inner() IS NOT NULL", "")), "outside a parallel section the function reads the table"
        inside = subprocess.run(PSQL + ["-d", db], input=PARALLEL + nested_read + "; SELECT 1;",
                                capture_output=True, text=True, timeout=60, env=os.environ)
        assert inside.returncode and "ERROR:  0A000: lakehouse: " in inside.stderr, inside.stderr[-600:]
        assert "a managed scan cannot run in a parallel worker without the leader's plan" in inside.stderr, \
            inside.stderr[-600:]
        assert "terminator" not in inside.stderr and "closed the connection" not in inside.stderr, \
            inside.stderr[-600:]
        assert sql(db, "SELECT 1") == "1", "the server came through it"
        assert sql(db, SERIAL + nested_read) == sql(db, SERIAL + nested_read.replace(
            "AND par_inner() IS NOT NULL", "")), "the nested read still works outside a parallel section"
        receipt["serial_custom_scan_beside_parallel"][
            "nested_read_in_a_worker_fails_with_an_error"] = True
        #     Then in functions the leader alone runs (PARALLEL RESTRICTED). A
        #     plain read is served there, also one with workers of its own, one
        #     in the nested statement's init plan, and a count. The statement
        #     keeps its workers with and without a managed init plan.
        sql(db, f"""
            CREATE TABLE guarded (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('guarded', '{db}.eventssmall', 'catalog');
        """)
        bodies = {
            "plain": "SELECT max(score) FROM {t}",
            "count": "SELECT count(*) FROM {t}",
            "joined": "SELECT count(*) + sum(s.score) FROM heapbig h JOIN {t} s ON h.score = s.score",
            "initplan": "SELECT count(*) + (SELECT max(score) FROM {t}) FROM heapbig h",
        }
        for name, body in bodies.items():
            for table in ("eventssmall", "guarded"):
                sql(db, f"CREATE FUNCTION leads_{name}_{table}() RETURNS numeric LANGUAGE plpgsql STABLE "
                        "PARALLEL RESTRICTED AS $$ DECLARE n numeric; BEGIN "
                        f"n := ({body.format(t=table)}); RETURN n; END $$")
        shapes = ("SELECT count(*), {f}() FROM heapbig h",
                  "SELECT count(*), (SELECT max(score) FROM eventssmall), {f}() FROM heapbig h",
                  "SELECT count(*), (SELECT max(score) + {f}() FROM eventssmall) FROM heapbig h")
        explain_run = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
        for name in bodies:
            for table in ("eventssmall", "guarded"):
                for shape in shapes:
                    statement = shape.format(f=f"leads_{name}_{table}")
                    assert "Workers Launched: 0" not in sql(db, PARALLEL + explain_run + statement), statement
                    assert sql(db, PARALLEL + statement) == sql(db, SERIAL + statement), statement
        #     So are this transaction's own changes and a staged table: the
        #     leader, which runs the function, has both.
        for change in ("INSERT INTO guarded VALUES (987654321, 'x'), (5, 'x')", "TRUNCATE guarded",
                       "ALTER TABLE guarded SET (write_mode = 'staged'); INSERT INTO guarded VALUES (5, 'x')"):
            for name in bodies:
                for shape in shapes:
                    statement = shape.format(f=f"leads_{name}_guarded")
                    changed = f"BEGIN; {change}; {statement}; ROLLBACK"
                    want = sql(db, SERIAL + changed)
                    assert want != sql(db, SERIAL + statement), (name, change)
                    assert sql(db, PARALLEL + changed) == want, (name, change, shape)
        #     A worker has neither, so it may not count such a table.
        sql(db, """
            CREATE FUNCTION counts_guarded() RETURNS bigint LANGUAGE plpgsql STABLE PARALLEL SAFE AS
                $$ BEGIN RETURN lakehouse.managed_count('guarded'::regclass); END $$""")
        counted = "SELECT count(*) FROM heapbig h WHERE h.score = 0 AND counts_guarded() IS NOT NULL"
        in_worker = subprocess.run(
            PSQL + ["-d", db], capture_output=True, text=True, timeout=60, env=os.environ,
            input=PARALLEL + "SET parallel_leader_participation = off; BEGIN; "
            f"ALTER TABLE guarded SET (write_mode = 'staged'); INSERT INTO guarded VALUES (5, 'x'); {counted}")
        assert in_worker.returncode and "a managed table cannot be counted in a parallel worker" \
            in in_worker.stderr, in_worker
        #     A table that requires managed capture is refused at every depth,
        #     by a statement planned before the outer one too: no answer is
        #     assumed for a policy nobody read.
        #     The policy is the current one, not that of the transaction's
        #     snapshot: another session sets it after that was taken.
        warm = "SET plan_cache_mode = force_generic_plan; "
        require = shlex.join(PSQL + ["-d", db, "-c", "SELECT lakehouse.require_managed_capture('guarded')"])
        late = subprocess.run(
            PSQL + ["-d", db], capture_output=True, text=True, timeout=60, env=os.environ,
            input="BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM heapbig;\n"
            f"\\! {require}\nSELECT 'policy set'; SELECT max(score) FROM guarded")
        assert "policy set" in late.stdout and late.returncode \
            and "ERROR:  55000: managed capture binding is inactive" in late.stderr, late
        for name in bodies:
            for shape in shapes:
                for settings in (PARALLEL, PARALLEL + warm):
                    sql(db, settings + shape.format(f=f"leads_{name}_guarded"), error="0A000")
        # A plan cached while the table was still unbound, run inside after it is bound.
        sql(db, f"""
            CREATE TABLE guarded2 (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('guarded2', '{db}.eventssmall', 'catalog');
            CREATE FUNCTION leads_cached() RETURNS numeric LANGUAGE plpgsql STABLE PARALLEL RESTRICTED AS
                $$ DECLARE n numeric; BEGIN n := (SELECT max(score) FROM guarded2); RETURN n; END $$;
        """)
        refused = subprocess.run(
            PSQL + ["-d", db], capture_output=True, text=True, timeout=60, env=os.environ,
            input=PARALLEL + warm + "SELECT leads_cached(); SELECT lakehouse.require_managed_capture('guarded2'); "
            "SELECT count(*), leads_cached() FROM heapbig h")
        assert refused.returncode and "ERROR:  0A000: lakehouse: a capture-bound managed table cannot be opened" \
            in refused.stderr, refused
        sql(db, "DROP FUNCTION par_inner(); DROP FUNCTION leads_cached(); DROP FUNCTION counts_guarded(); "
                + "".join(f"DROP FUNCTION leads_{n}_{t}(); " for n in bodies for t in ("eventssmall", "guarded"))
                + "DROP TABLE heapbig")
        receipt["serial_custom_scan_beside_parallel"]["nested_leader_reads"] = {
            "served": len(bodies) * 2 * len(shapes), "own_changes_served": 3 * len(bodies) * len(shapes),
            "capture_bound_refused": 2 * len(bodies) * len(shapes) + 1}

        # 1c6. A managed read that execution never evaluates: a SubPlan in a
        #      CASE branch that is not taken.  Opening it early would load a
        #      table the statement never reads, or fail on a table it never
        #      touches. The statement keeps its workers, and these
        #      non-parallel-aware scans open on demand. The unattached arm
        #      would fail on open.
        sql(db, """
            CREATE TABLE hollow (score bigint) USING lakehouse WITH (write_mode='cow');
            CREATE TABLE hollow2 (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            CREATE TABLE eventssmall2 (score bigint, label text) USING lakehouse WITH (write_mode='cow');
        """)
        # Give the attached arm its own identity and route. Reusing the
        # scanned events table could mask an unexpected open of this arm.
        untaken = directory / "untaken"
        untaken.mkdir()
        untaken_prefix = f"/warehouse/{db}untaken"
        untaken_location = f"s3://warehouse/{db}untaken"
        analyze.materialize(untaken, untaken_location, uuid4(), 1, 300)
        for extra in untaken.iterdir():
            objects[f"{untaken_prefix}/{extra.name}"] = extra.read_bytes()
        untaken_route = f"/v1/enrolled/namespaces/{db}/tables/eventssmall2"
        objects[untaken_route] = json.dumps({
            "metadata-location": f"{untaken_location}/metadata.json",
            "metadata": json.loads((untaken / "metadata.json").read_bytes()),
        }).encode()
        sql(db, f"SELECT lakehouse.attach_table('eventssmall2', '{db}.eventssmall2', 'catalog')")
        never = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                 "WHERE s.label = 'g0' AND (CASE WHEN s.score < 0 THEN "
                 "(SELECT max(h2.score) FROM hollow h2 WHERE h2.score < s.score) ELSE 0 END) = 0")
        never_plan = sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + never)
        assert "Gather" in never_plan and "SubPlan" in never_plan \
            and "LakehouseManagedScan" in never_plan, never_plan
        never_analyzed = sql(db, realistic + nested +
                             "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + never)
        assert "Workers Launched: 0" not in never_analyzed and "never executed" in never_analyzed, never_analyzed[-900:]
        assert sql(db, realistic + nested + never) == sql(db, SERIAL + nested + never)
        #      Then an attached one under recorded statistics, where planning
        #      loads no table: the never-evaluated scan issues no load of it.
        recorded_settings = ("SET lakehouse.stats_source = 'recorded'; "
                             "SET lakehouse.plan_rows_scale = 128; " + realistic + nested)
        never_attached = ("SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                          "WHERE s.label = 'g0' AND (CASE WHEN s.score < 0 THEN "
                          "(SELECT max(e2.score) FROM eventssmall2 e2 WHERE e2.score < s.score) "
                          "ELSE 0 END) = 0")
        att_plan = sql(db, recorded_settings + "EXPLAIN (COSTS OFF) " + never_attached)
        assert "Gather" in att_plan and "SubPlan" in att_plan, att_plan
        n_before = len(calls)
        att_analyzed = sql(db, recorded_settings +
                           "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + never_attached)
        assert "Workers Launched: 0" not in att_analyzed, att_analyzed[-900:]
        assert "never executed" in att_analyzed, att_analyzed[-900:]
        att_loads = [p for m, p in calls[n_before:] if m == "GET" and p in (route, untaken_route)]
        assert att_loads == [route], ("the never-evaluated arm must not load its table", att_loads)
        assert sql(db, recorded_settings + never_attached) == \
            sql(db, SERIAL + nested + never_attached)
        #      The same arms as init plans: the statement keeps its workers,
        #      and an arm nobody evaluates is still not opened.
        for arm, settings in (("hollow2", realistic + nested), ("eventssmall2", recorded_settings)):
            idle = ("SELECT CASE WHEN count(*) < 0 THEN (SELECT max(h.score) FROM "
                    f"{arm} h) END, count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                    "WHERE s.label = 'g0'")
            idle_plan = sql(db, settings + "EXPLAIN (COSTS OFF) " + idle)
            arm_scans = [l for l in idle_plan.splitlines() if arm in l]
            assert "Gather" in idle_plan and "InitPlan" in idle_plan and len(arm_scans) == 1 \
                and "Custom Scan (LakehouseManagedScan)" in arm_scans[0] \
                and "Parallel" not in arm_scans[0], idle_plan
            n_before = len(calls)
            idle_analyzed = sql(db, settings + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + idle)
            assert "Workers Launched: 0" not in idle_analyzed and "never executed" in idle_analyzed, \
                (arm, idle_analyzed[-900:])
            if arm == "eventssmall2":
                assert ("GET", untaken_route) not in calls[n_before:], "an idle init plan loaded its table"
        #      One whose value the parallel part uses is evaluated before the
        #      workers start, needed or not: core hands them the value.
        for arm, settings in (("hollow2", realistic), ("eventssmall2", recorded_settings)):
            forced = ("SELECT count(*) FROM events a WHERE a.label = 'g0' AND CASE WHEN a.score < 0 "
                      f"THEN a.score > (SELECT max(h.score) FROM {arm} h) ELSE true END")
            forced_plan = sql(db, settings + PARALLEL + "EXPLAIN (COSTS OFF) " + forced)
            assert "Gather" in forced_plan and "InitPlan" in forced_plan \
                and "Parallel Custom Scan (LakehouseManagedScan) on events" in forced_plan, forced_plan
            want_forced = sql(db, settings + SERIAL + forced)
            n_before = len(calls)
            if arm == "hollow2":
                sql(db, settings + PARALLEL + forced, error="0A000")
            else:
                assert sql(db, settings + PARALLEL + forced) == want_forced
                assert calls[n_before:].count(("GET", untaken_route)) == 1, calls[n_before:]
        #      What the init plan reads is judged as the main plan's reads are,
        #      on every run of a plan: rows only the leader can see keep the
        #      run serial, a sub plan of the init plan does not. A CTE is an
        #      init plan too, read by the leader above the Gathers.
        joined = "FROM events a JOIN eventssmall s ON a.label = s.label WHERE s.label = 'g0'"
        explain_run = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
        read = f"SELECT count(*), (SELECT max(h.score) FROM eventssmall2 h) {joined}"
        deeper = ("SELECT count(*), (SELECT max(h.score) FROM eventssmall2 h WHERE h.score >= "
                  f"(SELECT min(i.score) FROM eventssmall2 i WHERE i.score <= h.score)) {joined}")
        cte = (f"WITH c AS MATERIALIZED (SELECT score FROM eventssmall2) SELECT count(*), "
               f"(SELECT max(score) FROM c), (SELECT min(score) FROM c) {joined}")
        for name, statement in (("read", read), ("deeper", deeper), ("cte", cte)):
            seen = sql(db, recorded_settings + explain_run + statement)
            assert "Gather" in seen and "never executed" not in seen, (name, seen)
            assert "Workers Launched: 0" not in seen, (name, seen[-900:])
            assert sql(db, recorded_settings + statement) == sql(db, SERIAL + nested + statement), name
        again = sql(db, recorded_settings + "SET plan_cache_mode = force_generic_plan; "
                    f"PREPARE again AS {read}; {explain_run} EXECUTE again; BEGIN; "
                    f"INSERT INTO eventssmall2 VALUES (987654321, 'x'); {explain_run} EXECUTE again; "
                    f"EXECUTE again; ROLLBACK; {explain_run} EXECUTE again; EXECUTE again")
        runs = [int(n) > 0 for n in re.findall(r"Workers Launched: (\d+)", again)]
        assert runs == [True, False, True], again
        assert "|987654321\n" in again and not again.rstrip().endswith("|987654321"), again
        receipt["serial_custom_scan_beside_parallel"]["init_plan_reads_keep_workers"] = True
        #      The same holds for an init plan of the Gather itself, and a scan
        #      of the main plan that execution never reaches is not opened.
        top = "SELECT a.score FROM events a WHERE a.score = (SELECT max(h.score) FROM eventssmall2 h)"
        top_plan = sql(db, recorded_settings + "EXPLAIN (COSTS OFF) " + top)
        assert top_plan.startswith("Gather\n") and "InitPlan" in top_plan, top_plan
        assert "Workers Launched: 0" not in sql(db, recorded_settings + explain_run + top)
        top_staged = sql(db, recorded_settings + "BEGIN; INSERT INTO eventssmall2 VALUES (987654321, 'x'); "
                         + explain_run + top + "; ROLLBACK")
        assert "Workers Launched: 0" in top_staged, top_staged
        #      And for a sub plan of the Gather itself: a row only the leader
        #      can see in the table it reads keeps that run serial.
        own = ("SELECT a.score, (SELECT max(h.score) FROM eventssmall2 h WHERE h.score <= a.score) "
               "FROM events a WHERE a.score % 500 = 0 ORDER BY 1")
        own_plan = sql(db, recorded_settings + "EXPLAIN (COSTS OFF) " + own)
        assert own_plan.startswith("Gather") and re.search(r"^  SubPlan", own_plan, re.M), own_plan
        assert "Workers Launched: 0" not in sql(db, recorded_settings + explain_run + own)
        assert sql(db, recorded_settings + own) == sql(db, SERIAL + nested + own)
        own_staged = sql(db, recorded_settings + "BEGIN; INSERT INTO eventssmall2 VALUES (1, 'x'); "
                         + explain_run + own + "; ROLLBACK")
        assert "Workers Launched: 0" in own_staged, own_staged

        #      Core can place a managed read below a Gather, where a worker
        #      would begin it and be refused. For a parameterized Append it
        #      builds the plain scan of a managed member anew, parallel-safe.
        #      Such a statement runs without workers and answers: with the
        #      Append in the main plan, and in a hashed sub plan.
        sql(db, """
            CREATE TABLE hot_facts AS SELECT g::bigint AS score, g % 5000 AS k FROM generate_series(1, 100000) g;
            CREATE TABLE cold AS SELECT g::bigint AS score, 'g' || (g % 3) AS label FROM generate_series(300, 100000) g;
            CREATE TABLE tiny_heap WITH (parallel_workers = 0) AS SELECT g::bigint AS score FROM generate_series(1, 10) g;
            CREATE INDEX ON cold (score);
            CREATE VIEW hot_cold AS SELECT score, label FROM cold UNION ALL SELECT score, label FROM eventssmall;
            VACUUM ANALYZE hot_facts; VACUUM ANALYZE cold; ANALYZE tiny_heap;
        """)
        below_main = ("SELECT count(*), max(u.label) FROM hot_facts b JOIN hot_cold u "
                      "ON u.score BETWEEN b.score AND b.score + 1 WHERE b.k = 7")
        below_sub = ("SELECT count(*) FROM hot_facts b WHERE b.score NOT IN (SELECT u.score + length(u.label) "
                     "FROM tiny_heap h JOIN hot_cold u ON u.score BETWEEN h.score AND h.score + 1)")
        for name, statement in (("main", below_main), ("sub", below_sub)):
            lines = sql(db, realistic + nested + "SET parallel_setup_cost = 0; EXPLAIN (COSTS OFF) " + statement).splitlines()
            gather = next(i for i, line in enumerate(lines) if "Gather" in line)
            plain_at = next(i for i, line in enumerate(lines) if "Seq Scan on eventssmall" in line)
            indent = lambda line: len(line) - len(line.lstrip())
            assert plain_at > gather and all(indent(line) > indent(lines[gather]) for line in lines[gather + 1:plain_at + 1]) \
                and ("SubPlan" in "\n".join(lines[gather:plain_at])) == (name == "sub"), (name, lines)
            seen = sql(db, realistic + nested + "SET parallel_setup_cost = 0; " + explain_run + statement)
            assert "Workers Launched: 0" in seen, (name, seen)
            assert sql(db, realistic + nested + "SET parallel_setup_cost = 0; " + statement) == \
                sql(db, SERIAL + nested + statement), name
        sql(db, "DROP VIEW hot_cold; DROP TABLE hot_facts, cold, tiny_heap")
        receipt["serial_custom_scan_beside_parallel"]["managed_read_below_a_gather_runs_serial"] = True
        for arm in ("hollow2", "eventssmall2"):
            unread = (f"SELECT count(*) FROM events a JOIN eventssmall s ON a.label = s.label "
                      f"WHERE s.label = 'g0' UNION ALL SELECT h.score FROM {arm} h "
                      "WHERE current_setting('work_mem') = 'none'")
            n_before = len(calls)
            seen = sql(db, recorded_settings + explain_run + unread)
            assert "Workers Launched: 0" not in seen and "never executed" in seen \
                and "Custom Scan (LakehouseManagedScan) on " + arm in seen, (arm, seen)
            assert ("GET", untaken_route) not in calls[n_before:], (arm, "an unread arm loaded its table")
        #      A capture policy change takes ACCESS EXCLUSIVE. It waits for the
        #      statement while that has not yet evaluated the init plan. So
        #      does a switch to staged mode, whose ledger is empty here: the
        #      scan opens in the mode that the statement was planned in. The
        #      statement waits on an advisory lock meanwhile.
        held = ("SELECT count(*), (SELECT max(h.score) FROM eventssmall2 h) FROM events a "
                "JOIN eventssmall s ON a.label = s.label "
                "CROSS JOIN (SELECT pg_advisory_lock_shared(584)) z WHERE s.label = 'g0'")
        assert "Gather" in sql(db, realistic + nested + "EXPLAIN (COSTS OFF) " + held)
        for change in ("LOCK TABLE eventssmall2 IN ACCESS EXCLUSIVE MODE", "ALTER TABLE eventssmall2 SET (write_mode = 'staged')"):
            holder = subprocess.Popen(PSQL + ["-d", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True, env=os.environ)
            running = None
            try:
                holder.stdin.write("SELECT pg_advisory_lock(584);\n")
                holder.stdin.flush()
                wait_for(db, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 584 AND granted")
                running = subprocess.Popen(PSQL + ["-d", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                           stderr=subprocess.PIPE, text=True, env=os.environ)
                running.stdin.write(realistic + nested + held + ";\n")
                running.stdin.close()
                running.stdin = None
                wait_for(db, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 584 AND NOT granted")
                sql(db, f"SET lock_timeout = '300ms'; BEGIN; {change}; COMMIT", error="55P03")
            finally:
                holder.communicate("SELECT pg_advisory_unlock(584);\n", timeout=60)
                if running is not None:
                    out, err = running.communicate(timeout=60)
            assert running.returncode == 0 and out.strip().endswith("|299"), (change, out, err)
        #      A portal executed after its transaction changed an attachment
        #      reads the new one, with workers as without, where a serial scan
        #      reads the table: that scan opens inside the parallel section.
        #      (A parallel-aware scan opens when the portal is bound.)
        sql(db, f"""
            CREATE TABLE moved (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            CREATE TABLE late (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('moved', '{db}.eventssmall', 'catalog');
        """)
        launched_sql = "SELECT parallel_workers_launched FROM pg_stat_database WHERE datname = current_database()"
        biggest = int(sql(db, SERIAL + "SELECT max(score) FROM events"))
        # With core's setup cost only the large table is worth a Gather.
        mixed_options = ("-c max_parallel_workers_per_gather=2 -c parallel_tuple_cost=0.001 "
                         "-c min_parallel_table_scan_size=0")
        for table, target, want in (("moved", "events", biggest), ("late", "eventssmall", 299)):
            both = f"SELECT max(score) FROM events UNION ALL SELECT max(score) FROM {table}"
            shape = sql(db, realistic + "EXPLAIN (COSTS OFF) " + both)
            assert "Gather" in shape and f"  Custom Scan (LakehouseManagedScan) on {table}" in shape, shape
            before = sql(db, launched_sql)
            values, ends = suspended_portal_values(
                db, both, 0, 1, options=mixed_options, command_before_execute="DO $$ BEGIN PERFORM lakehouse.attach_table("
                f"'{table}', '{db}.{target}', 'catalog'); END $$")
            assert ends == ["complete"] and values == [biggest, want], (table, values, ends)
            wait_for(db, f"SELECT count(*) FROM ({launched_sql}) s(n) WHERE n > {before}")
        sql(db, "DROP TABLE moved; DROP TABLE late")
        receipt["serial_custom_scan_beside_parallel"]["attachment_changed_after_bind_is_read"] = True
        #      The workers of a parallel-aware scan sign with the credentials
        #      its open resolved, whatever the transaction attached since. In
        #      the portal's own scan that is the attachment at Bind. A STABLE
        #      function's scan opens later, under the portal's older snapshot:
        #      there it is the new one, for the workers too.
        sql(db, f"""
            CREATE SERVER second FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER second OPTIONS
                (s3_access_key 'second', s3_secret_key 'second-secret');
            CREATE FUNCTION stable_max() RETURNS SETOF bigint LANGUAGE plpgsql STABLE
                AS $$ BEGIN RETURN QUERY SELECT max(score) FROM events; END $$;
        """)
        reattach = ("DO $$ BEGIN PERFORM lakehouse.attach_table("
                    f"'events', '{db}.events', 'second'); END $$")
        detach = "DELETE FROM lakehouse.managed_tables WHERE relid = 'events'::regclass"
        for query, command, key in (("SELECT max(score) FROM events", reattach, "fixture"),
                                    ("SELECT max(score) FROM events", detach, "fixture"),
                                    ("SELECT * FROM stable_max()", reattach, "second")):
            for leader in ("on", "off"):
                before, n_auth = sql(db, launched_sql), len(auth_headers)
                values, ends = suspended_portal_values(
                    db, query, 0, 1, command_before_execute=command,
                    options=PORTAL_PARALLEL_OPTIONS + f" -c parallel_leader_participation={leader}")
                assert ends == ["complete"] and values == [biggest], (query, command, values, ends)
                keys = {re.search("Credential=([^/]*)/", auth or "Credential=none/").group(1)
                        for (method, path, auth) in auth_headers[n_auth:]
                        if method == "GET" and path.endswith(".parquet")}
                assert keys == {key}, (query, command, leader, keys)
                # A run without workers would prove nothing about them.
                wait_for(db, f"SELECT count(*) FROM ({launched_sql}) s(n) WHERE n > {before}")
                sql(db, f"SELECT lakehouse.attach_table('events', '{db}.events', 'catalog')")
        sql(db, "DROP FUNCTION stable_max(); DROP USER MAPPING FOR CURRENT_USER SERVER second; DROP SERVER second")
        receipt["serial_custom_scan_beside_parallel"]["workers_sign_as_the_open_scan"] = True
        # Control: a read that reaches the arm's table is visible on its route.
        n_before = len(calls)
        sql(db, recorded_settings + "SELECT max(score) FROM eventssmall2")
        assert ("GET", untaken_route) in calls[n_before:], "the control must load the arm's table"
        receipt["serial_custom_scan_beside_parallel"][
            "never_evaluated_managed_read_keeps_workers"] = True

        # 1c7. A row-limited portal over that plan executes locally, one
        #      Execute at a time. The unattached arm is never evaluated;
        #      check total cardinality and suspension/completion behavior.
        portal_options = (PORTAL_PARALLEL_OPTIONS + " -c lakehouse.scan_helpers=2" +
                          " -c enable_hashjoin=off -c enable_mergejoin=off")
        portal_rows = ("SELECT coalesce(a.score, 0) FROM events a JOIN eventssmall s "
                       "ON a.label = s.label WHERE s.label = 'g0' AND (CASE WHEN s.score < 0 THEN "
                       "(SELECT max(h2.score) FROM hollow h2 WHERE h2.score < s.score) ELSE 0 END) = 0 "
                       "LIMIT 1000")
        portal_settings = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; "
                           "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
                           "SET enable_hashjoin = off; SET enable_mergejoin = off; ")
        portal_plan = sql(db, portal_settings + "EXPLAIN (COSTS OFF) " + portal_rows)
        assert "Gather" in portal_plan and "SubPlan" in portal_plan, portal_plan
        portal_values, portal_ends = suspended_portal_values(
            db, portal_rows, 100, 20, options=portal_options)
        assert len(portal_values) == 1000, len(portal_values)
        assert portal_ends[-1] == "complete" and "suspended" in portal_ends, portal_ends[:3]
        receipt["serial_custom_scan_beside_parallel"][
            "row_limited_portal_over_never_evaluated_read"] = True

        # 1c8. When a row-limited portal opens its serial scan.  A run core
        #      executes locally leaves the serial arm unopened until demand.
        #      The plan holds a parallel part under a Limit and the serial
        #      managed CustomScan of eventssmall as the other arm. Check that
        #      shape in both plans. With recorded stats and reuse off a
        #      catalog GET marks the serial arm's open. Observe Bind as well
        #      as each Execute so a prior open cannot be hidden by resetting
        #      the counter.
        arm_options = (PORTAL_PARALLEL_OPTIONS + " -c min_parallel_index_scan_size=0 -c lakehouse.scan_helpers=2"
                       " -c lakehouse.stats_source=recorded -c lakehouse.reuse_scope=off")
        arm_settings = "SET lakehouse.stats_source = 'recorded'; SET lakehouse.reuse_scope = off; " + PARALLEL
        union_rows = ("(SELECT a.score FROM events a WHERE a.label = 'g0' LIMIT 5) "
                      "UNION ALL (SELECT s.score FROM eventssmall s)")
        union_plan = sql(db, arm_settings + "EXPLAIN (COSTS OFF) " + union_rows)
        assert "Limit" in union_plan, union_plan
        assert_mixed_plan(union_plan)

        def observe_serial_loads(query):
            before_bind = small_loads()
            loads_per_phase = []

            def record_loads():
                loads_per_phase.append(small_loads() - before_bind)

            values, ends = suspended_portal_values(
                db, query, (3, 0), 3, options=arm_options, before_first_execute=record_loads,
                after_execute=lambda _index, _end: record_loads())
            return values, ends, loads_per_phase

        arm_values, arm_ends, arm_loads = observe_serial_loads(union_rows)
        assert arm_ends == ["suspended", "complete"], arm_ends
        assert arm_loads == [0, 0, 1], ("only the resumed Execute opens the serial arm", arm_loads)
        assert [int(v) for v in sql(db, SERIAL + "SET lakehouse.stats_source = 'recorded'; "
                             + union_rows).split()] == arm_values
        #      If the resumed run fails before reaching the serial arm, that
        #      arm stays unopened: the fourth row of the Limit arm divides by zero.
        failing_rows = ("(SELECT a.score / (row_number() OVER () - 4) FROM events a "
                        "WHERE a.label = 'g0' LIMIT 4) UNION ALL (SELECT s.score FROM eventssmall s)")
        failing_plan = sql(db, arm_settings + "EXPLAIN (COSTS OFF) " + failing_rows)
        assert "Limit" in failing_plan, failing_plan
        assert_mixed_plan(failing_plan)
        sql(db, SERIAL + failing_rows, error="22012")
        fail_values, fail_ends, fail_loads = observe_serial_loads(failing_rows)
        assert fail_ends == ["suspended", "error:22012"], (fail_ends, failing_plan)
        assert len(fail_values) == 3 and fail_loads == [0, 0, 0], (
            "a resumed run that fails before reaching the serial arm leaves it unopened",
            fail_loads, failing_plan)
        receipt["serial_custom_scan_beside_parallel"][
            "row_limited_portal_opens_its_serial_scan_at_its_first_demand"] = True

        # 1c2. Small-dimension Parallel Hash unlock (Gap 1): with default
        #      min_parallel_table_scan_size (8MB = 1024 pages) and default
        #      parallel costs, eventssmall (3 pages) gets a 1-worker
        #      parallel-aware partial CustomScan with undivided total_cost so
        #      star joins against events (2400 pages) plan Gather above
        #      Parallel Hash Join + Partial HashAggregate, while standalone
        #      aggregates on small/medium-small tables stay serial.
        def plan_nodes(node):
            yield node
            for child in node.get("Plans", ()):
                yield from plan_nodes(child)

        small_route = f"/v1/enrolled/namespaces/{db}/tables/eventssmall"
        default_par = "SET max_parallel_workers_per_gather = 2; "
        star_q = ("SELECT s.label, count(*), sum(a.score) "
                  "FROM events a JOIN eventssmall s ON a.score = s.score "
                  "GROUP BY s.label ORDER BY s.label")
        star_serial = sql(db, SERIAL + star_q)
        star_plan_json = json.loads(sql(db, default_par + "EXPLAIN (FORMAT JSON) " + star_q))[0]["Plan"]
        gathers = [n for n in plan_nodes(star_plan_json) if n["Node Type"] in ("Gather", "Gather Merge")]
        assert len(gathers) == 1, ("expected Gather over managed star join", star_plan_json)
        under_gather = list(plan_nodes(gathers[0]))
        assert any(n["Node Type"] == "Hash Join" and n.get("Parallel Aware") for n in under_gather), (
            "expected Parallel Hash Join under Gather", star_plan_json)
        assert any(n["Node Type"] == "Custom Scan" and n.get("Relation Name") == "eventssmall"
                   and n.get("Parallel Aware") for n in under_gather), (
            "expected Parallel Custom Scan on small managed dimension", star_plan_json)
        assert any(n["Node Type"] == "Custom Scan" and n.get("Relation Name") == "events"
                   and n.get("Parallel Aware") for n in under_gather), (
            "expected Parallel Custom Scan on managed fact table", star_plan_json)
        n_before = len(calls)
        star_analyzed = sql(db, default_par + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + star_q)
        assert "Workers Launched" in star_analyzed and "Workers Launched: 0" not in star_analyzed, star_analyzed
        star_loads = [p for (m, p) in calls[n_before:] if m == "GET" and p in (route, small_route)]
        planned = planning_loads(default_par, star_q, (route, small_route))
        assert planned == 2, ("one statistics load per managed table per plan", planned)
        assert len(star_loads) == planned, (
            "the plan's loadTable of each managed table serves the Parallel Hash Join's leader",
            planned, star_loads)
        assert sql(db, default_par + star_q) == star_serial

        (directory / "med").mkdir()
        analyze.materialize(directory / "med", f"s3://warehouse/{db}med", uuid4(), 1, 30000)
        for extra in (directory / "med").iterdir():
            objects[f"/warehouse/{db}med/{extra.name}"] = extra.read_bytes()
        objects[f"/v1/enrolled/namespaces/{db}/tables/eventsmed"] = json.dumps({
            "metadata-location": f"s3://warehouse/{db}med/metadata.json",
            "metadata": json.loads((directory / "med" / "metadata.json").read_bytes())}).encode()
        sql(db, f"""
            CREATE TABLE eventsmed (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('eventsmed', '{db}.eventsmed', 'catalog');
            ANALYZE eventsmed;
        """)
        med_default_plan = sql(db, default_par + "EXPLAIN (COSTS OFF) SELECT count(*), sum(score) FROM eventsmed")
        assert "Gather" not in med_default_plan, ("standalone managed small-table agg must stay serial", med_default_plan)
        # With parallel_setup_cost = 150, dividing total_cost (540) by 1.7
        # would undercut serial (540/1.7 + 150 < 540); undivided keeps it serial.
        med_tuned_plan = sql(db, default_par + "SET parallel_setup_cost = 150; "
                             "EXPLAIN (COSTS OFF) SELECT count(*), sum(score) FROM eventsmed")
        assert "Gather" not in med_tuned_plan, ("undivided small partial cost keeps standalone serial", med_tuned_plan)
        sql(db, "DROP TABLE eventsmed")
        receipt.update({"small_dim_star_join_parallel": True, "small_standalone_stays_serial": True})
        # appendrel members: core's Parallel Append over partial SeqScans of
        # managed tables failed at executor start before this slice
        union_all = "SELECT count(*) FROM (SELECT score FROM events UNION ALL SELECT score FROM events2) u"
        assert sql(db, SERIAL + union_all) == str(2 * total)
        assert sql(db, PARALLEL + union_all) == str(2 * total)
        union_plan = sql(db, PARALLEL + union_all.replace("SELECT count(*) FROM", "EXPLAIN (COSTS OFF) SELECT count(*) FROM"))
        assert "Parallel Seq Scan" not in union_plan and "Parallel Append" not in union_plan, union_plan
        receipt.update({"union_all_members_confined": True})

        # 1d. Spec 23's statement scope composes: the leader opens its scan
        #     during ExecutorStart, inside the statement's scope, and every
        #     worker reads from the leader's plan opening per object. With
        #     the scope off each scan opens its own. `statement` is the
        #     default (spec 23 §9), so the first statements set nothing; the
        #     answer is the serial one either way.
        scope_join = "SELECT count(*) FROM events a JOIN events2 b ON a.score = b.score"
        assert sql(db, SERIAL + SCAN) == serial
        assert sql(db, SERIAL + scope_join) == str(total)
        assert sql(db, PARALLEL + SCAN) == serial
        n_before = len(calls)
        assert sql(db, PARALLEL + scope_join) == str(total)
        one_load = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        planned = planning_loads(PARALLEL, scope_join, (route,))
        assert len(one_load) == planned, ("two scans of one table take the plan's loadTable "
                                          "under the defaults", planned, one_load)
        # no table answers kept (spec 23 §4): the statement asks for itself, once
        scope_off = "SET lakehouse.reuse_scope = off; SET lakehouse.catalog_table_ttl_sec = 0; "
        n_before = len(calls)
        assert sql(db, PARALLEL + scope_off + scope_join) == str(total)
        loads = [p for (m, p) in calls[n_before:] if m == "GET" and p == route]
        planned = planning_loads(PARALLEL + scope_off, scope_join, (route,))
        assert len(loads) == planned + 1, ("one leader loadTable per table with the scope off",
                                           planned, loads)
        receipt["reuse_scope_composes_on_and_off"] = True

        # 2. Declined shapes stay serial under the same settings, and run.
        #    (Before this slice core's partial SeqScan was planned for them and
        #    failed at executor start: 0A000.)  A staged table gets workers.
        sql(db, f"""
            CREATE TABLE evst (score bigint, label text) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('evst', '{db}.evst', 'catalog');
            INSERT INTO evst VALUES (1, 'a'), (2, 'b'), (3, 'c');
        """)
        # A single backend owns these counters. Closing a partial base scan
        # flushes just its emitted rows even if profiling was switched off.
        counts = sql(db, SERIAL + """
            BEGIN;
            SET lakehouse.read_profile = on;
            DECLARE partial NO SCROLL CURSOR FOR SELECT 1 FROM events;
            FETCH 1 FROM partial;
            SELECT slot_rows FROM lakehouse.read_profile(true);
            SET lakehouse.read_profile = off;
            CLOSE partial;
            SELECT slot_rows, slot_fill_ns > 0 FROM lakehouse.read_profile(true);
            SELECT sum(score) FROM evst;
            SELECT slot_rows, slot_fill_ns FROM lakehouse.read_profile(true);
            INSERT INTO evst VALUES (4, 'own');
            SET lakehouse.read_profile = on;
            SELECT sum(score) FROM evst;
            SELECT slot_rows, slot_fill_ns > 0 FROM lakehouse.read_profile(true);
            SELECT slot_rows FROM lakehouse.read_profile(false);
            ROLLBACK;
        """).splitlines()
        assert counts == ["1", "0", "1|t", "6", "0|0", "10", "4|t", "0"], counts

        # A suspended scan must not inherit the intervening complete scan's
        # file opens. Committed staged rows have no published-file handle.
        since = sql(db, "SELECT clock_timestamp()")
        sql(db, SERIAL + """
            SET lakehouse.telemetry = on;
            BEGIN;
            DECLARE part CURSOR FOR SELECT score FROM events;
            FETCH 1 FROM part;
            SELECT sum(score) FROM events;
            CLOSE part;
            COMMIT;
            SELECT sum(score) FROM evst;
            SET lakehouse.telemetry = off;
            SELECT sum(score) FROM events;
        """)
        events = sql(db, f"""SELECT reader_event->'coverage' FROM lakehouse.query_stats
                             WHERE captured_at >= '{since}'::timestamptz""").splitlines()
        published = [json.loads(e)["managed_published"] for e in events]
        assert sorted((v["file_opens"], v["row_groups_examined"], v["row_groups_pruned"])
                      for v in published) == [(0, 0, 0), (1, 1, 0), (files, files, 0)], published
        assert all(v["source"] == "tableam_getnextslot" and v["scope"] == "backend_executor_calls"
                   and not v["parallel_workers_included"] for v in published)
        receipt["managed_published_cursor_isolation"] = True

        staged_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) SELECT count(*), sum(score) FROM evst")
        assert "Gather" in staged_plan, staged_plan
        assert sql(db, PARALLEL + "SELECT count(*), sum(score) FROM evst") == "3|6"
        ctid_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) SELECT count(*) FROM events WHERE ctid::text IS NOT NULL")
        assert "Gather" not in ctid_plan, ctid_plan
        assert sql(db, PARALLEL + "SELECT count(*) FROM events WHERE ctid::text IS NOT NULL") == str(total)
        receipt["declined_shapes_stay_serial"] = True

        # 3. Leader-only state keeps the statement out of parallel mode —
        #    for the plan that is a Parallel Hash Join over two twins (the
        #    shape where "workers idle, leader serial" returned 0 of 240000
        #    in 9 of 30 runs, and always with leader participation off), and
        #    for a single-scan aggregate.  The plan still holds its Gather;
        #    no worker is launched; the answer is the serial one.
        join2 = "SELECT count(*) FROM events a JOIN events2 b ON a.score = b.score"
        cases = {
            "staged row": ("INSERT INTO events VALUES (987654321, 'x'); ", total, total + 1),
            "tombstone": ("DELETE FROM events WHERE score = 0; ", total - 1, total - 1),
            "truncate intent": ("TRUNCATE events; ", 0, 0),
        }
        receipt["leader_only_state_serial"] = {}
        for name, (stmt, want_join, want_agg) in cases.items():
            for participation in ("on", "off"):
                pre = PARALLEL + (f"SET parallel_leader_participation = {participation}; ")
                got_join = sql(db, pre + "BEGIN; " + stmt + join2 + "; ROLLBACK;")
                assert got_join == str(want_join), (name, participation, got_join, want_join)
                got_agg = sql(db, pre + "BEGIN; " + stmt + SCAN + "; ROLLBACK;")
                assert got_agg.split("|")[0] == str(want_agg), (name, participation, got_agg)
                analyzed = sql(db, pre + "BEGIN; " + stmt + join2.replace(
                    "SELECT count(*)", "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*)") + "; ROLLBACK;")
                if name != "truncate intent":
                    assert "Parallel Hash Join" in analyzed, (name, analyzed)
                # (after TRUNCATE pg_class reports an empty table and the
                # planner may not bother with a parallel plan at all)
                assert "Gather" not in analyzed or "Workers Launched: 0" in analyzed, (name, participation, analyzed)
            receipt["leader_only_state_serial"][name] = want_join

        # 3b. The parallel-aware leader admits with the role core checked:
        #     its scan opens at executor start (inside ExecutorStart), which
        #     must still resolve the definer view owner's identity.  The
        #     grantee's own storage key must never reach the origin.
        sql(db, f"""
            CREATE ROLE par_reader NOLOGIN;
            GRANT USAGE ON SCHEMA public TO par_reader;
            CREATE USER MAPPING FOR par_reader SERVER catalog OPTIONS
                (s3_access_key 'intruder', s3_secret_key 'intruder-secret');
            CREATE VIEW par_v AS SELECT score, label FROM events;
            GRANT SELECT ON par_v TO par_reader;
        """)
        n_auth = len(auth_headers)
        via_view = sql(db, PARALLEL + "SET ROLE par_reader; " +
                       "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*), sum(score) FROM par_v; RESET ROLE;")
        assert "Workers Launched: 2" in via_view and "Parallel Custom Scan" in via_view, via_view[-600:]
        creds = [a for (_, _, a) in auth_headers[n_auth:] if a]
        signatures = [a for a in creds if a.startswith("AWS4-HMAC-SHA256")]
        assert creds and all("intruder" not in a for a in creds), creds
        assert signatures and all("Credential=fixture/" in a for a in signatures), signatures[:2]
        assert sql(db, PARALLEL + "SET ROLE par_reader; SELECT count(*) FROM par_v; RESET ROLE;") == str(total)
        sql(db, "DROP VIEW par_v; DROP USER MAPPING FOR par_reader SERVER catalog; "
                "REVOKE USAGE ON SCHEMA public FROM par_reader; REVOKE SELECT ON events FROM par_reader; DROP ROLE par_reader")
        receipt["leader_admits_as_checked_role"] = True

        # 3c. CTAS and SELECT INTO from a parallel managed scan: the plan is
        #     parallel (workers launched), the target's creation bumps the
        #     command id after the statement snapshot was taken, and the
        #     workers' attach-ledger read must leave the snapshot alone.
        ctas_plan = sql(db, PARALLEL + "EXPLAIN (COSTS OFF) SELECT label, count(*) n FROM events GROUP BY label")
        assert "Gather" in ctas_plan and "Parallel Custom Scan" in ctas_plan, ctas_plan
        assert sql(db, PARALLEL + "CREATE TABLE par_ctas AS SELECT label, count(*) n FROM events GROUP BY label; "
                                 "SELECT count(*), sum(n) FROM par_ctas;") == "3|" + str(total)
        assert sql(db, PARALLEL + "SELECT score INTO TEMP TABLE par_into FROM events WHERE label = 'g0'; "
                                 "SELECT count(*) FROM par_into; DROP TABLE par_into;") == str(per_label)
        sql(db, "DROP TABLE par_ctas")
        receipt["ctas_from_parallel_scan"] = True

        # 4. Rescan: the Gather is the inner side of a nested loop, restarted
        #    once per outer row.  A counter that did not reset would serve
        #    the first outer row's matches only (per_label instead of total).
        sql(db, "CREATE TABLE tiny AS SELECT unnest(ARRAY['g0', 'g1', 'g2']) k")
        # keep the 3-row table itself out of parallel mode, so the nested loop
        # probes with it and restarts the Gather over the lakehouse table
        sql(db, "ALTER TABLE tiny SET (parallel_workers = 0); ANALYZE tiny")
        join_sql = ("SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_material = off; "
                    "SELECT count(*) FROM tiny t JOIN events e ON e.label = t.k")
        join_serial = sql(db, SERIAL + join_sql)
        assert join_serial == str(total), join_serial
        join_plan = sql(db, PARALLEL + join_sql.replace("SELECT count(*)", "EXPLAIN (COSTS OFF) SELECT count(*)"))
        assert gather_is_inner(join_plan, "tiny", "events"), join_plan
        join_parallel = sql(db, PARALLEL + join_sql)
        assert join_parallel == join_serial, (join_parallel, join_serial)
        receipt["rescan_exact"] = join_parallel == join_serial

        # 4b. A condition on ctid is a filter of a plain scan, never a TID scan
        #     (managed_ctid.c): the leader begins the scan, here inside the
        #     parallel section, and the statement keeps its workers.
        sql(db, "CREATE TABLE tiny2 AS SELECT unnest(ARRAY['g0', 'g1', 'g2']) k; ANALYZE tiny2")
        tid_pre = "SET enable_hashjoin = off; SET enable_mergejoin = off; "
        tid_q = "SELECT count(*) FROM tiny2 t LEFT JOIN events e ON e.label = t.k AND e.ctid = '(6,1)'"
        tid_serial = sql(db, SERIAL + tid_pre + tid_q)
        assert tid_serial == "3", tid_serial
        tid_plan = sql(db, PARALLEL + tid_pre + tid_q.replace("SELECT count(*)", "EXPLAIN (COSTS OFF) SELECT count(*)"))
        assert "Tid" not in tid_plan and "Gather" in tid_plan, tid_plan
        tid_analyzed = sql(db, PARALLEL + tid_pre + tid_q.replace(
            "SELECT count(*)", "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*)"))
        assert "Workers Launched: 0" not in tid_analyzed, tid_analyzed
        assert sql(db, PARALLEL + tid_pre + tid_q) == tid_serial
        sql(db, "DROP TABLE tiny2")
        receipt["ctid_filter_beside_parallel_keeps_workers"] = True

        # 5. Partial execution stays out of parallel mode and stays exact:
        #    a cursor fetched in several rounds, and the same statement
        #    suspended by Execute with a row limit — once coarsely and once
        #    a few hundred rows at a time — deliver every row exactly once,
        #    with no catalog load beyond the leader's first.
        g0_scores = sorted(int(l) for l in
                           sql(db, SERIAL + "SELECT score FROM events WHERE label = 'g0'").splitlines())
        cursor_rows = sql(db, PARALLEL + "BEGIN; "
                          "DECLARE c NO SCROLL CURSOR FOR SELECT score FROM events WHERE label = 'g0'; "
                          "FETCH 100 FROM c; "
                          "FETCH ALL FROM c; "
                          "COMMIT;")
        seen = [int(l) for l in cursor_rows.splitlines() if l.strip().isdigit()]
        assert sorted(seen) == g0_scores, (len(seen), len(set(seen)), per_label)
        all_scores = list(range(total))
        loads_before = sum(1 for (m, p) in calls if m == "GET" and p == route)
        for per_execute in (100000, 700):
            values, ends = suspended_portal_values(db, "SELECT score FROM events", per_execute, 400)
            assert values == all_scores, (per_execute, len(values), len(set(values)))
            assert ends[-1] == "complete" and "suspended" in ends, ends[:3]
        extra_loads = sum(1 for (m, p) in calls if m == "GET" and p == route) - loads_before
        planned = planning_loads("", "SELECT score FROM events", (route,))
        assert extra_loads == 2 * planned, ("each suspended statement runs the plan its Bind "
                                            "made and takes its load", planned, extra_loads)
        receipt.update({"cursor_rows": len(seen), "suspended_portal_exact": True})

        # 5b. Spec 23 §6's validated reuse composes: with
        #     lakehouse.reuse_metadata = validate the leader's scan open reads
        #     each stored metadata object, asked about first (this origin
        #     ignores If-None-Match, so each probe is answered 206 and followed
        #     by the read behind If-Match), and no worker reads a metadata
        #     object. The store is a backend's own, so the serial statement
        #     that fills it and the parallel statement share one session:
        #     three whole fetches, then, with workers launched, the leader's
        #     two GETs per object and nothing more. The workers read data
        #     files from the leader's exported plan, and the answer is the
        #     serial one. The walk is the scan's, so it runs on recorded
        #     statistics: under `dynamic` the plan reads the same objects
        #     once more per pointer (module 06d's fixture rule).
        metadata = tuple(f"/{location.removeprefix('s3://')}/{name}"
                         for name in ("metadata.json", "snap.avro", "data.avro"))
        validate = ("SET lakehouse.stats_source = 'recorded'; "
                    "SET lakehouse.reuse_metadata = 'validate'; "
                    "SET lakehouse.metadata_validation_ttl_sec = 0; ")
        n0 = len(calls)
        analyzed_validate = sql(db, SERIAL + validate + SCAN + "; " + PARALLEL + validate +
                                "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + SCAN)
        assert analyzed_validate.startswith(serial + "\n"), analyzed_validate[:200]
        launched_validate = re.search(r"Workers Launched: (\d+)", analyzed_validate)
        assert launched_validate and int(launched_validate.group(1)) >= 1, analyzed_validate[-600:]
        walked = [p for (m, p) in calls[n0:] if m == "GET" and p in metadata]
        assert walked == list(metadata) + [p for p in metadata for _ in range(2)], \
            ("a worker read a metadata object, or the leader's walk is not one probe and one "
             "refetch per stored object", walked)
        assert sql(db, PARALLEL + validate + SCAN) == serial
        receipt["validated_reuse_composes"] = 2 * len(metadata)

        # 5c. A serial managed scan opens at its first fetch. A portal bound
        #     in one client message and first executed in a later one takes
        #     the planning cycle's load-table answer then (spec 23 §4): one
        #     load, Bind's, and the table as Bind planned it, though the
        #     catalog answered a commit in between. A build that discards a
        #     paused statement's untaken answers loads again at the first
        #     Execute and reads the committed table.
        later = directory / "later"
        later.mkdir()
        later_location = f"s3://warehouse/{db}-later"
        # a commit advances the snapshot id, as a real one does
        analyze.materialize(later, later_location, table_uuid, files=files + 1,
                            rows_per_file=rows_per_file, snapshot=analyze.HEAD + 1)
        objects.update({f"/warehouse/{db}-later/{p.name}": p.read_bytes() for p in later.iterdir()})
        committed = json.dumps({"metadata-location": f"{later_location}/metadata.json",
                                "metadata": json.loads((later / "metadata.json").read_bytes())}).encode()

        def commit():
            objects[route] = committed

        loads_before = sum(1 for (m, p) in calls if m == "GET" and p == route)
        try:
            # 700 rows an Execute: the committed table needs 401, so a build
            # that reads it completes here and fails the pins below by name
            values, ends = suspended_portal_values(db, "SELECT score FROM events", 700, 600,
                                                   options=PORTAL_SERIAL_OPTIONS,
                                                   before_first_execute=commit)
        finally:
            objects[route] = inline
        taken = sum(1 for (m, p) in calls if m == "GET" and p == route) - loads_before
        assert sorted(values) == all_scores, ("the table as Bind planned it", len(values), total)
        assert ends[-1] == "complete", ends[-3:]
        assert taken == 1, ("Bind plans the one load; the first Execute takes it", taken)
        assert sql(db, SERIAL + SCAN) == serial
        receipt["serial_portal_first_fetch"] = {"loads": taken, "rows": len(values)}

        # 5d. The same commit, landing between the leader's plan and the
        #     workers' opens, changes neither their rows nor their files.
        #     Recorded statistics leave the one catalog load to the scan.
        receipt["moved_mid_statement"] = check_leader_plan_survives_a_move(
            db, objects, calls, route, committed, old=f"/warehouse/{db}", new=f"/warehouse/{db}-later",
            rows=(total, total + rows_per_file), catalog_gets=["/v1/config?warehouse=smoke", route],
            scopes=("", "SET lakehouse.reuse_scope = off; "))

        sql(db, "DROP TABLE evst; DROP TABLE tiny; DROP TABLE events2; DROP TABLE eventssmall")
    # 6. The ExecutorRun hook runs for every parallel statement of every
    #    database the library is preloaded into.  In a database WITHOUT the
    #    extension a parallel heap scan must still run (the hook's first
    #    version threw "access method \"lakehouse\" does not exist" on every
    #    parallel table scan there).
    assert "lakehouse" in sql("postgres", "SHOW shared_preload_libraries").lower(), "fixture needs the library preloaded"
    noext = f"par_noext_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {noext} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        assert sql(noext, "SELECT count(*) FROM pg_extension WHERE extname = 'lakehouse'") == "0"
        sql(noext, "CREATE TABLE t AS SELECT generate_series(1, 300000) AS id; ANALYZE t")
        ext_plan = sql(noext, "EXPLAIN (COSTS OFF) SELECT count(*) FROM t")
        assert "Gather" in ext_plan and "Parallel Seq Scan" in ext_plan, ext_plan
        assert sql(noext, "SELECT count(*) FROM t; SELECT id FROM t WHERE id = 7;") == "300000\n7"
        receipt["parallel_heap_scan_without_extension"] = True
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {noext} WITH (FORCE)")
    print(json.dumps(receipt))


if __name__ == "__main__":
    db = f"par_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
