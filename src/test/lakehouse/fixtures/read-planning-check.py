#!/usr/bin/env python3
"""Shared read planning (read_planning.h): both faces, one model.

A foreign table and a managed table over the SAME Iceberg snapshot
(240,000 rows in six files) must be sized and priced identically, because
both go through the one template (`lakehouse_read_size`) and the one cost
function (`lakehouse_read_cost`).  Pinned here on each face:

  * the snapshot's rows size the read, as any user who may read the table
    (not only a superuser), and its cost is 10 * pages + 10 * rows *
    cpu_operator_cost with pages = rows / 100 (30,000.00 here);
  * lakehouse.plan_rows_scale scales the rows (and the pages with them);
  * lakehouse.plan_rows_max declines a snapshot ABOVE it, and only above it;
  * the template declines a relation planned as another user (a view's
    owner would read with other credentials); a bare count(*) is declined
    by each face's own test (the next bullet) and its answer elided: that
    plan sends no load-table request, where a plain read's plan sends one
    for its statistics;
  * a count is declined by each face's own test, and the two are not nested;
    the template declines none.  The count path serves the bare aggregate,
    keyed on the FROM clause (#438): the foreign face declines it, a count
    through a pulled-up view or subquery included, in dynamic statistics and
    in metadata mode (fdw-dynamic-stats-check.py pins that), and sizes every
    other count, which runs a scan (#440): count(*) with a FILTER, with
    OFFSET, inside an expression, under DISTINCT or under GROUP BY ().  The
    managed face keys on the range table: it declines those shapes too, and
    sizes a count through a subquery, an ordinary scan there;
  * an empty snapshot still costs one page;
  * a partial read divides rows and run cost by the parallel divisor,
    workers + (1 - 0.3 * workers) with the leader participating (2.4 for the
    two workers a host with four or more CPUs plans).  CI exports
    LAKEHOUSE_TEST_VCPUS and must plan exactly the workers that count
    allows; elsewhere a host that plans no worker skips this pin and says so;
  * the managed face also declines TABLESAMPLE (the sample scales core's
    estimate, not the snapshot's) and an inheritance parent.  Core leaves an
    appendrel parent's pages at zero, so it is not counted twice in
    total_table_pages, which prices every index scan of the query; a parent
    sized from the snapshot would move another table's index scan cost;
  * an appendrel member's plain read is priced by the model as well: each
    arm of a full-width UNION ALL is a plain Seq Scan through the access
    method (nothing narrows it into a CustomScan), and costs what the model
    says for the member's own estimate (core's default: a member is not a
    base relation, so the template does not size it from its snapshot);
  * the operator's metadata mode (lakehouse.plan_rows_mode = 'metadata')
    is a superuser's: a login the administrator gave the setting to cannot
    set it itself and keeps core's default where a superuser gets the
    provider's count; and a bound attachment is sized from nowhere in either
    mode, with no request.

Run with PG*, PSQL pointing to a disposable fork cluster with the library
preloaded.
"""
import json
import os
import re
import subprocess
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, sql  # noqa: E402

analyze = import_module("managed-analyze-check")

FILES, ROWS_PER_FILE = 6, 40000
ROWS = FILES * ROWS_PER_FILE
SERIAL = "SET max_parallel_workers_per_gather = 0; "
PARALLEL = ("SET max_parallel_workers_per_gather = 2; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; ")
FACES = {"foreign": "fevents", "managed": "events"}


def model(rows, pages):
    """lakehouse_read_cost at the default cpu_operator_cost, as EXPLAIN rounds it."""
    return round(10.0 * pages + 10.0 * rows * 0.0025, 2)


def scan(db, query, relation, prefix=SERIAL, workers=None):
    """The plan node that reads `relation`: (node type, rows, total cost, parallel).
    With `workers` (a list), the Gather's planned workers are appended to it."""
    plan = json.loads(sql(db, prefix + "EXPLAIN (FORMAT JSON) " + query))[0]["Plan"]
    stack = [plan]
    while stack:
        node = stack.pop()
        if workers is not None and "Workers Planned" in node:
            workers.append(node["Workers Planned"])
        if node.get("Relation Name") == relation:
            return (node["Node Type"], node["Plan Rows"], node["Total Cost"],
                    node.get("Parallel Aware", False))
        stack.extend(node.get("Plans", []))
    raise AssertionError(f"no scan of {relation} in {json.dumps(plan)}")


def expected_workers():
    """Workers CI's host must plan: the leader and one reserved CPU come off
    the CPU count, under lakehouse.scan_parallelism's default 4 participants
    and this fixture's max_parallel_workers_per_gather = 2."""
    vcpus = os.environ.get("LAKEHOUSE_TEST_VCPUS")
    return None if not vcpus else max(0, min(min(int(vcpus) - 1, 4) - 1, 2))


def publish(objects, db, name, directory, files, rows_per_file):
    """Serve one snapshot as the table `name`; return its Iceberg table uuid."""
    location = f"s3://warehouse/{db}{name}"
    table_uuid = uuid4()
    directory.mkdir()
    analyze.materialize(directory, location, table_uuid, files=files, rows_per_file=rows_per_file)
    for item in directory.iterdir():
        objects[f"/warehouse/{db}{name}/{item.name}"] = item.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    return table_uuid


def plan_rows(text):
    rows = re.findall(r"rows=(\d+)", text)
    assert rows, text
    return [int(r) for r in rows]


def as_role(db, role, statement, error=None):
    """`sql`, in a session that logs in as `role` (a local trust connection):
    the session's user, which SET ROLE does not make of a superuser."""
    result = subprocess.run(PSQL + ["-w", "-d", db, "-U", role], input=statement,
                            capture_output=True, text=True, timeout=35,
                            env=dict(os.environ, PGAPPNAME="read_planning_check", PGCONNECT_TIMEOUT="5"))
    if error:
        assert result.returncode and f"ERROR:  {error}:" in result.stderr, result.stderr
        return None
    assert not result.returncode, result.stderr
    return result.stdout.strip()


def walk(node):
    yield node
    for child in node.get("Plans", []):
        yield from walk(child)


def exercise(db, directory):
    objects = {"/v1/config?warehouse=smoke":
               b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    table_uuid = publish(objects, db, "", directory / "events", FILES, ROWS_PER_FILE)
    objects[f"/v1/enrolled/namespaces/{db}/tables/events"] = \
        objects.pop(f"/v1/enrolled/namespaces/{db}/tables/")
    publish(objects, db, "empty", directory / "empty", 1, 0)
    receipt = {"case": "read-planning", "rows": ROWS}
    reader, owner, login = f"{db}_reader", f"{db}_owner", f"{db}_login"
    bound = f"{db}_bound"

    with analyze.origins(objects) as (endpoint, calls):
        analyze.attach(db, endpoint)
        sql(db, f"""
            CREATE FOREIGN TABLE fevents (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
            CREATE TABLE empty (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('empty', '{db}.empty', 'catalog');
            CREATE FOREIGN TABLE fempty (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.empty');
        """)
        try:
            sql(db, f"""
                CREATE ROLE {reader}; CREATE ROLE {owner};
                GRANT SELECT ON events, fevents TO {reader}, {owner};
                CREATE USER MAPPING FOR {reader} SERVER catalog OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE USER MAPPING FOR {owner} SERVER catalog OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE VIEW vevents AS SELECT score FROM events;
                CREATE VIEW vfevents AS SELECT score FROM fevents;
                ALTER VIEW vevents OWNER TO {owner};
                ALTER VIEW vfevents OWNER TO {owner};
            """)
            for face, table in FACES.items():
                exercise_face(db, face, table, reader, receipt, calls)
            exercise_managed(db, receipt)
            exercise_metadata(db, endpoint, calls, table_uuid, login, bound, receipt)
        finally:
            sql(db, f"""
                DROP VIEW IF EXISTS vevents; DROP VIEW IF EXISTS vfevents;
                DROP USER MAPPING IF EXISTS FOR {reader} SERVER catalog;
                DROP USER MAPPING IF EXISTS FOR {owner} SERVER catalog;
                REVOKE ALL ON events, fevents FROM {reader}, {owner};
                DROP ROLE IF EXISTS {reader}; DROP ROLE IF EXISTS {owner};
            """)
    print(json.dumps(receipt))


def planning_loads(db, calls, query):
    """Load-table requests for the events table made by planning `query`."""
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    before = len(calls)
    sql(db, SERIAL + "EXPLAIN (COSTS OFF) " + query)
    return sum(1 for (method, path) in calls[before:] if method == "GET" and path == route)


def exercise_face(db, face, table, reader, receipt, calls):
    query = f"SELECT score FROM {table}"

    # The snapshot sizes the read, priced by the model.
    node, rows, total, _ = scan(db, query, table)
    assert (rows, total) == (ROWS, model(ROWS, ROWS // 100)), (face, node, rows, total)
    receipt[f"{face}_serial"] = [node, rows, total]

    # Any user who may read the table gets the snapshot's size.
    _, rows, total, _ = scan(db, query, table, f"SET ROLE {reader}; " + SERIAL)
    assert (rows, total) == (ROWS, model(ROWS, ROWS // 100)), (face, "as a reader", rows, total)

    # The scale multiplies the rows, and the pages follow them.
    _, rows, total, _ = scan(db, query, table,
                             SERIAL + "SET lakehouse.plan_rows_scale = 0.5; ")
    assert (rows, total) == (ROWS // 2, model(ROWS // 2, ROWS // 200)), (face, "scale", rows, total)

    # The cap declines only a snapshot above it.
    _, rows, _, _ = scan(db, query, table, SERIAL + f"SET lakehouse.plan_rows_max = {ROWS}; ")
    assert rows == ROWS, (face, "at the cap", rows)
    _, rows, _, _ = scan(db, query, table, SERIAL + f"SET lakehouse.plan_rows_max = {ROWS - 1}; ")
    assert rows != ROWS, (face, "above the cap", rows)
    receipt[f"{face}_above_cap_rows"] = rows

    # Planned as the view's owner, not the current user: declined.
    view = "vevents" if face == "managed" else "vfevents"
    _, rows, _, _ = scan(db, f"SELECT score FROM {view}", table)
    assert rows != ROWS, (face, "another user's view", rows)
    receipt[f"{face}_owner_view_rows"] = rows

    # A bare count(*) is not sized: its answer is elided, so its plan sends
    # no load-table request, where a plain read's plan sends one.
    loads = (planning_loads(db, calls, query),
             planning_loads(db, calls, f"SELECT count(*) FROM {table}"))
    assert loads == (1, 0), (face, "planning loads: plain read, count(*)", loads)
    receipt[f"{face}_planning_loads_read_count"] = list(loads)

    # Which counts are not sized is each face's own rule, and the two rules
    # are not nested; the template declines no count of its own.  The count
    # path serves the bare aggregate, keyed on the FROM clause (#438): on
    # the foreign face a count through a pulled-up subquery is declined, and
    # every other count, which runs a scan, is sized (#440).  The managed
    # face keys on the range table: a count through a subquery is an
    # ordinary scan and is sized, and the wrapped counts keep the shape's
    # decline.  Sized: the snapshot's rows on the scan, from one load-table
    # request to plan.  Declined: no such request, and either no scan is
    # planned (the count path answers it) or the scan carries another
    # estimate.
    def how_sized(query):
        try:
            rows = scan(db, query, table)[1]
        except AssertionError:
            rows = None
        loads = planning_loads(db, calls, query)
        if rows == ROWS and loads == 1:
            return "sized"
        if loads == 0 and rows != ROWS:
            return "declined"
        return rows, loads

    counts = ("SELECT count(*) + 1 FROM {t}",
              "SELECT coalesce(count(*), 0) FROM {t}",
              "SELECT count(*)::text FROM {t}",
              "SELECT count(*) FILTER (WHERE score > 0) FROM {t}",
              "SELECT count(*) + 1 FROM {t} OFFSET 0",
              "SELECT DISTINCT count(*) FROM {t}",
              "SELECT count(*) FROM {t} GROUP BY ()",
              "SELECT count(*) FROM (SELECT * FROM {t}) s")
    states = [how_sized(shape.format(t=table)) for shape in counts]
    wrapped = len(counts) - 1
    want = ["declined"] * wrapped + ["sized"] if face == "managed" else ["sized"] * wrapped + ["declined"]
    assert states == want, (face, "counts: sized from the snapshot or declined", states)
    receipt[f"{face}_counts_sized"] = [state == "sized" for state in states]

    # An empty snapshot still costs one page.
    empty = "empty" if face == "managed" else "fempty"
    _, rows, total, _ = scan(db, f"SELECT score FROM {empty}", empty)
    assert total == model(rows, 1), (face, "empty", rows, total)
    receipt[f"{face}_empty"] = [rows, total]

    # A partial read: rows and run cost divided by the parallel divisor.
    planned = []
    node, rows, total, parallel = scan(db, query, table, PARALLEL, planned)
    expected = expected_workers()
    if expected is not None:
        assert planned == ([expected] if expected else []), (face, "workers", planned, expected)
    if not planned:
        assert not parallel, (face, "a partial read without a Gather", node)
        print(f"{face}: the server plans no worker here; the partial pin needs one",
              file=sys.stderr, flush=True)
        receipt[f"{face}_partial"] = "skipped: no worker"
        return
    workers = planned[0]
    divisor = workers + max(0.0, 1.0 - 0.3 * workers)
    assert parallel, (face, "no partial read", node)
    assert (rows, total) == (round(ROWS / divisor), round(model(ROWS, ROWS // 100) / divisor, 2)), \
        (face, "partial", workers, node, rows, total)
    receipt[f"{face}_partial"] = [node, workers, rows, total]


def exercise_managed(db, receipt):
    # TABLESAMPLE keeps core's estimate: the sample scales that, not the snapshot.
    _, rows, _, _ = scan(db, "SELECT score FROM events TABLESAMPLE SYSTEM (50)", "events")
    assert rows != ROWS // 2, ("managed TABLESAMPLE sized from the snapshot", rows)
    receipt["managed_tablesample_rows"] = rows

    # An appendrel member's plain read is priced by the model too: each arm
    # of a full-width UNION ALL is a plain Seq Scan through the access method
    # (nothing narrows it into a CustomScan).  A member is not a base
    # relation, so the template leaves it at core's default estimate (1000
    # rows on the access method's one page); priced by the model that is
    # 10 * 1 + 10 * 1000 * 0.0025 = 35.00, where core's own terms would give
    # 1 * 1 + 1000 * 0.01 = 11.00.
    plan = json.loads(sql(db, SERIAL + "EXPLAIN (FORMAT JSON) "
                         "SELECT * FROM events UNION ALL SELECT * FROM empty"))[0]["Plan"]
    arms = sorted((n["Relation Name"], n["Plan Rows"], n["Total Cost"])
                  for n in walk(plan) if n.get("Node Type") == "Seq Scan")
    assert arms == [("empty", 1000, 35.0), ("events", 1000, 35.0)], arms
    receipt["managed_appendrel_member_costs"] = arms

    # An inheritance parent is never sized from the snapshot, so declining all
    # snapshot sizing (plan_rows_max = 1, below every snapshot here) leaves the
    # index scan of h unchanged.  The same setting does move it with ONLY,
    # where the table is a plain base relation sized from the snapshot: the
    # measurement sees sizing.
    sql(db, """
        CREATE TABLE h AS
            SELECT (g::bigint * 7919) % 300000 AS id, g AS v FROM generate_series(1, 300000) g;
        CREATE INDEX ON h (id);
        ANALYZE h;
        CREATE TABLE kid () INHERITS (events) USING heap;
    """)
    pinned = ("SET enable_seqscan = off; SET enable_bitmapscan = off; "
              "SET enable_hashjoin = off; SET enable_mergejoin = off; "
              "SET effective_cache_size = '20MB'; " + SERIAL)
    declined = pinned + "SET lakehouse.plan_rows_max = 1; "

    def index_scan(relation, prefix):
        node, _, total, _ = scan(db, "SELECT h.v, e.score FROM h, " + relation +
                                 " e WHERE h.id < 20000 AND e.score = 1", "h", prefix)
        assert node == "Index Scan", (relation, node)
        return total

    only = (index_scan("ONLY events", pinned), index_scan("ONLY events", declined))
    assert only[0] != only[1], ("snapshot sizing does not reach total_table_pages", only)
    parent = (index_scan("events", pinned), index_scan("events", declined))
    assert parent[0] == parent[1], ("an inheritance parent was sized from the snapshot", parent)
    receipt["managed_inh_index_scan_cost"] = {"only": list(only), "parent": list(parent)}
    sql(db, "DROP TABLE kid; DROP TABLE h")


def exercise_metadata(db, endpoint, calls, table_uuid, login, bound, receipt):
    """The operator's metadata mode sizes a foreign table from the provider.
    A plan prints its rows only with its costs on."""
    query = "SELECT score FROM fevents"
    mode = "SET lakehouse.stats_source = 'recorded'; SET lakehouse.plan_rows_mode = 'metadata'; "

    # A superuser's plan takes the provider's count in metadata mode.
    assert plan_rows(sql(db, mode + "EXPLAIN " + query)) == [ROWS]

    # The gate is the session's user.  A login the administrator gave both
    # settings to has them, cannot change the mode itself, and is left at
    # core's default: the same settings give a superuser the provider's count.
    sql(db, f"""
        CREATE ROLE {login} LOGIN;
        GRANT SELECT ON fevents TO {login};
        CREATE USER MAPPING FOR {login} SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        ALTER ROLE {login} SET lakehouse.stats_source = 'recorded';
        ALTER ROLE {login} SET lakehouse.plan_rows_mode = 'metadata';
    """)
    try:
        shown = as_role(db, login, "SHOW lakehouse.stats_source; SHOW lakehouse.plan_rows_mode; ")
        assert shown.split() == ["recorded", "metadata"], shown
        as_role(db, login, "SET lakehouse.plan_rows_mode = 'default'; ", error="42501")
        before = len(calls)
        gate = plan_rows(as_role(db, login, "EXPLAIN " + query))
        assert gate == [1000], gate
        assert len(calls) == before, ("the login's plan contacted the origin", calls[before:])
        receipt["metadata_mode_gate_rows"] = {"superuser": ROWS, "login": gate[0]}
    finally:
        # DROP ROLE drops the login's per-role settings with it.
        sql(db, f"""
            DROP USER MAPPING IF EXISTS FOR {login} SERVER catalog;
            REVOKE ALL ON fevents FROM {login};
            DROP ROLE {login};
        """)

    # A bound attachment (a server carrying expected_table_uuid) is sized from
    # nowhere, in either mode: planning never contacts the origin of such an
    # attachment, and neither estimate answers for it.  That is also why
    # "metadata mode only when dynamic statistics are off" has no plan of its
    # own to show: under dynamic statistics the dynamic sizer declines only a
    # count the count path serves, or, with the template's two, a bound or
    # scoped attachment and a user without privileges on the table; the
    # row source itself fails on an inventory the reader cannot admit.  The
    # last three leave the metadata estimate no answer either (the estimate
    # is a scan session, and its gate is the superuser, who holds every
    # privilege); the metadata sizer declines the first as well.
    sql(db, f"""
        CREATE SERVER {bound} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
             expected_table_uuid '{table_uuid}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER {bound} OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE fevents_bound (score bigint, label text) SERVER {bound}
            OPTIONS (table '{db}.events');
    """)
    try:
        bound_query = "SELECT score FROM fevents_bound"
        for label, prefix in (("recorded+metadata", mode),
                              ("recorded", "SET lakehouse.stats_source = 'recorded'; "),
                              ("dynamic+metadata", "SET lakehouse.plan_rows_mode = 'metadata'; "),
                              ("dynamic", "")):
            before = len(calls)
            sized = plan_rows(sql(db, prefix + "EXPLAIN " + bound_query))
            assert sized == [1000] and len(calls) == before, \
                ("a bound attachment was sized, or its plan contacted the origin",
                 label, sized, calls[before:])
        receipt["bound_attachment_rows_and_requests"] = 0
    finally:
        sql(db, f"""
            DROP FOREIGN TABLE IF EXISTS fevents_bound;
            DROP USER MAPPING IF EXISTS FOR CURRENT_USER SERVER {bound};
            DROP SERVER {bound};
        """)


if __name__ == "__main__":
    db = f"rp_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
