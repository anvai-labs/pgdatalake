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
    owner would read with other credentials) and a bare count(*), whose
    answer the face elides: that plan sends no load-table request, where a
    plain read's plan sends one for its statistics;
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
    sized from the snapshot would move another table's index scan cost.

Run with PG*, PSQL pointing to a disposable fork cluster with the library
preloaded.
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
    location = f"s3://warehouse/{db}{name}"
    directory.mkdir()
    analyze.materialize(directory, location, uuid4(), files=files, rows_per_file=rows_per_file)
    for item in directory.iterdir():
        objects[f"/warehouse/{db}{name}/{item.name}"] = item.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()


def exercise(db, directory):
    objects = {"/v1/config?warehouse=smoke":
               b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    publish(objects, db, "", directory / "events", FILES, ROWS_PER_FILE)
    objects[f"/v1/enrolled/namespaces/{db}/tables/events"] = \
        objects.pop(f"/v1/enrolled/namespaces/{db}/tables/")
    publish(objects, db, "empty", directory / "empty", 1, 0)
    receipt = {"case": "read-planning", "rows": ROWS}
    reader, owner = f"{db}_reader", f"{db}_owner"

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


if __name__ == "__main__":
    db = f"rp_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
