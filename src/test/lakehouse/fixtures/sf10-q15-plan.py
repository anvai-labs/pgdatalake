"""Measure one pinned SF10 q15 plan and verify the rows from that execution."""

import argparse
import csv
import json
import os
import sys
from contextlib import closing
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from time import monotonic
from uuid import uuid4

import psycopg2
from psycopg2 import sql

runtime = import_module("ranked-managed-runtime")
ranked = runtime.ranked
scale = runtime.scale
sys.path.insert(0, str(ranked.root / "scripts/perf"))
from pinned_receipt import result_digest

TABLES = ("catalog_sales", "date_dim", "item", "store_sales", "web_sales")
PLAN_KEYS = (
    "Node Type",
    "Strategy",
    "Partial Mode",
    "Join Type",
    "Parent Relationship",
    "Subplan Name",
    "CTE Name",
    "Relation Name",
    "Alias",
    "Custom Plan Provider",
    "Parallel Aware",
    "Workers Planned",
    "Workers Launched",
    "Plan Rows",
    "Actual Rows",
    "Actual Loops",
    "Workers",
    "Temp Read Blocks",
    "Temp Written Blocks",
)


def compact(node):
    result = {key: node[key] for key in PLAN_KEYS if key in node}
    if "Plans" in node:
        result["Plans"] = [compact(child) for child in node["Plans"]]
    return result


def measure(
    args,
    cur,
    admin,
    role,
    statement,
    requests,
    roots,
    expected,
    *,
    tables=TABLES,
    schema=None,
    workers=2,
):
    face = args.face
    settings = {
        "lakehouse.stats_source": "dynamic",
        "lakehouse.read_window_growth": "budgeted",
        "enable_nestloop": "off" if args.disable_nestloop else "on",
        "lakehouse.telemetry": "on",
        "lakehouse.telemetry_storage_attempts": "on",
        "lakehouse.rowgroup_pruning": "on",
        "work_mem": "4MB",
        "max_parallel_workers_per_gather": str(workers),
        "jit": "off",
        "statement_timeout": f"{args.timeout}s",
        "temp_file_limit": f"{args.temp_gib}GB",
    }
    for name, value in settings.items():
        cur.execute(sql.SQL("SET {} TO {}").format(sql.SQL(name), sql.Literal(value)))
    cur.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))
    schema = schema or ("public" if face == "managed" else "source")
    cur.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
    cur.execute(
        "SELECT name,current_setting(name) FROM pg_settings WHERE name=ANY(%s)",
        (list(settings),),
    )
    actual_settings = dict(cur.fetchall())
    assert actual_settings["enable_nestloop"] == settings["enable_nestloop"]
    options = "VERBOSE, SETTINGS, FORMAT JSON"
    cur.execute(f"EXPLAIN ({options}) " + statement)
    plain = cur.fetchone()[0][0]["Plan"]
    capture = "CREATE TEMP TABLE measured_q15 USING heap AS " + statement
    cur.execute(f"EXPLAIN ({options}) " + capture)
    wrapped = cur.fetchone()[0][0]["Plan"]
    assert compact(plain) == compact(wrapped) and ranked.latency.plan_shape(
        plain
    ) == ranked.latency.plan_shape(wrapped), "result capture changed the SELECT plan"
    expected_scans = (
        {"Foreign Scan"} if face != "managed" else {"Seq Scan", "Custom Scan"}
    )
    scans = [n for n in ranked.nodes(plain) if n.get("Relation Name") in tables]
    assert {n["Relation Name"] for n in scans} == set(tables)
    assert all(
        n["Node Type"] in expected_scans and n["Schema"] == schema for n in scans
    )
    admin.execute("SELECT clock_timestamp()")
    (since,) = admin.fetchone()
    requests.clear()
    start = monotonic()
    try:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, {options}) " + capture)
    except (
        psycopg2.errors.QueryCanceled,
        psycopg2.errors.ConfigurationLimitExceeded,
    ) as exc:
        elapsed = monotonic() - start
        observed = tuple(requests)
        return {
            "status": "incomplete",
            "sqlstate": exc.pgcode,
            "elapsed_s": elapsed,
            "settings": actual_settings,
            "estimated_plan": compact(plain),
            "observed_io": runtime.request_scope(observed, roots)
            if observed
            else {"statement": scale.io_totals([]), "tables": {}},
        }
    elapsed = monotonic() - start
    plan = cur.fetchone()[0][0]
    assert ranked.latency.plan_shape(plan["Plan"]) == ranked.latency.plan_shape(plain)
    io = runtime.request_scope(tuple(requests), roots)
    admin.execute(
        "SELECT reader_event FROM lakehouse.query_stats WHERE userid=%s::regrole AND captured_at >= %s",
        (role, since),
    )
    events = [
        {
            key: event[key]
            for key in ("v", "shape", "origin", "coverage", "storage")
            if key in event
        }
        for (event,) in admin.fetchall()
        if event is not None
    ]
    assert set(io["tables"]) == set(tables)
    cur.execute("SELECT * FROM pg_temp.measured_q15")
    count, digest = result_digest(cur.fetchall())
    if expected is not None:
        assert (count, digest) == expected
    for node in ranked.nodes(plan["Plan"]):
        if "Lakehouse endpoint" in node:
            node["Lakehouse endpoint"] = "<fixture catalog>"
    return {
        "status": "captured" if expected is None else "matched",
        "rows": count,
        "sha256": digest,
        "reader_events": events,
        "type_oids": [c.type_code for c in cur.description],
        "settings": actual_settings,
        "elapsed_s": elapsed,
        "execution_ms": plan["Execution Time"],
        "planning_ms": plan["Planning Time"],
        "observed_io": io,
        "explain": plan,
    }


def run(args):
    face = args.face
    namespace = scale.SOURCES["sf10"]
    census = json.loads(
        (ranked.archive / "managed-projection-screen-sf10.json").read_text()
    )
    statement = (ranked.suite / "queries99/query15.sql").read_text()
    query_hash = sha256(statement.encode()).hexdigest()
    assert query_hash == census["queries"]["15"]["sql_sha256"]
    with (ranked.archive.parent / "sf10-gap/cohorts.csv").open() as stream:
        (row,) = (r for r in csv.DictReader(stream) if r["q"] == "15")
    assert row["pg_status"] == row["duck_status"] == "ok"
    expected = int(row["pg_rows"]), row["pg_digest"]
    assert expected == (int(row["duck_rows"]), row["duck_digest"])
    bindings = {n: runtime.metadata(namespace, n, {}) for n in TABLES}
    pins = {
        name: {"uuid": md["table-uuid"], "pin": str(pin)}
        for name, (_, md, pin, _, _) in bindings.items()
    }
    for name, pair in pins.items():
        assert all(census["pins"][name][k] == v for k, v in pair.items())
    roots = {
        n: "/" + md["location"].removeprefix("s3://").rstrip("/") + "/"
        for n, (_, md, _, _, _) in bindings.items()
    }
    db = "sf10_plan_" + uuid4().hex[:12]
    role = db + "_reader"
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    with (
        runtime.fixture_db(db, role, args.module_sha256) as (admin, server),
        scale.fdw.observe_object_store(tcp_nodelay=True) as (port, requests),
    ):
        storage = f"http://127.0.0.1:{port}"
        if face == "managed":
            enrolled, _ = ranked.prepare(admin, namespace, role, catalog, storage)
            for name, pair in pins.items():
                assert all(enrolled[name][k] == v for k, v in pair.items())
        else:
            admin.execute("CREATE EXTENSION lakehouse; CREATE SCHEMA source")
            if face == "catalog-fdw":
                # Same warehouse-resolution path as the historical suite, with
                # the fixture role and explicit snapshot selector on every table.
                admin.execute(
                    sql.SQL(
                        "CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw "
                        "OPTIONS (endpoint {}, warehouse 'smoke', s3_endpoint {})"
                    ).format(sql.Literal(catalog), sql.Literal(storage))
                )
                fixture = import_module("fdw-dynamic-stats-check")
                admin.execute(
                    sql.SQL(
                        "CREATE USER MAPPING FOR {} SERVER lake OPTIONS "
                        "(s3_access_key {}, s3_secret_key {})"
                    ).format(
                        sql.Identifier(role),
                        sql.Literal(fixture.S3_AK),
                        sql.Literal(fixture.S3_SK),
                    )
                )
                admin.execute(f"GRANT USAGE ON FOREIGN SERVER lake TO {role}")
                for name, (_, _, pin, _, fields) in bindings.items():
                    admin.execute(
                        sql.SQL(
                            "CREATE FOREIGN TABLE source.{} ({}) SERVER lake "
                            "OPTIONS (table {}, snapshot_id {})"
                        ).format(
                            sql.Identifier(name),
                            runtime.descriptor(fields),
                            sql.Literal(f"{namespace}.{name}"),
                            sql.Literal(str(pin)),
                        )
                    )
            else:
                for name, entry in bindings.items():
                    runtime.foreign(
                        admin, role, namespace, name, entry, storage, catalog
                    )
            admin.execute(f"GRANT USAGE ON SCHEMA source TO {role}")
            admin.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA source TO {role}")
        with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
            conn.autocommit = True
            result = measure(
                args, cur, admin, role, statement, requests, roots, expected
            )
    return {
        "scale": "sf10",
        "query": "q15",
        "face": face,
        "pins": pins,
        "sql_sha256": query_hash,
        "module_sha256": server["module_sha256"],
        "version": server["version"],
        **result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--face", required=True, choices=("fdw", "catalog-fdw", "managed")
    )
    parser.add_argument("--module-sha256", required=True)
    parser.add_argument(
        "--disable-nestloop", action="store_true", help="diagnostic planner control"
    )
    parser.add_argument("--timeout", type=int, choices=(300, 600), default=600)
    parser.add_argument("--temp-gib", type=int, default=16, choices=range(1, 33))
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    args.output.write_text(json.dumps(run(args), indent=2) + "\n")
