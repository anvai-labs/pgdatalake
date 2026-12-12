"""Compare original q31 on the same pinned v2 fact table with both readers."""

import argparse
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
from uuid import uuid4

from psycopg2 import connect, sql

runtime = import_module("ranked-managed-runtime")
ranked = runtime.ranked
scale = runtime.scale
FACT = "store_sales"


def enroll(cur, role, namespace, fact, catalog, storage):
    prefix, md, pin, _, fields = fact
    route = f"{namespace}.{FACT}"
    cur.execute(
        sql.SQL(
            "CREATE EXTENSION lakehouse; CREATE SCHEMA source; CREATE SCHEMA mixed;"
            "GRANT USAGE ON SCHEMA source, mixed, lakehouse TO {};"
            "CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
            "(endpoint {}, warehouse 'smoke', s3_endpoint {});"
            "CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;"
            "CREATE USER MAPPING FOR {} SERVER reader OPTIONS "
            "(purpose 'read', token 'fixture', s3_access_key 'lakehouse-test', "
            "s3_secret_key 'lakehouse-test-password');"
            "CREATE TABLE mixed.store_sales ({}) USING lakehouse WITH (write_mode='staged');"
            "GRANT SELECT ON mixed.store_sales TO {};"
        ).format(
            sql.Identifier(role), sql.Literal(catalog), sql.Literal(storage),
            sql.Identifier(role), runtime.descriptor(fields), sql.Identifier(role),
        )
    )
    runtime.foreign(cur, role, namespace, FACT, fact, storage, catalog)
    cur.execute(sql.SQL("GRANT SELECT ON source.store_sales TO {}").format(sql.Identifier(role)))
    binding = str(uuid4())
    cur.execute("SELECT lakehouse.attach_table('mixed.store_sales', %s, 'enrolled')", (route,))
    cur.execute(
        "SELECT lakehouse.enroll_managed_capture_with_anchor("
        "'mixed.store_sales', %s, 'enrolled', %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            route, str(uuid4()), binding, str(uuid4()), md["table-uuid"],
            md["location"], md["current-schema-id"], md["default-spec-id"], pin,
        ),
    )
    cur.execute(
        "SELECT lakehouse.grant_managed_read(%s,%s,umid,%s) "
        "FROM pg_user_mappings WHERE srvname='reader' AND usename=%s",
        (binding, role, prefix, role),
    )


def execute(db, role, statement, requests, roots, width=None):
    with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("SELECT count(*) FROM lakehouse.query_stats")
        (before,) = cur.fetchone()
        cur.execute("SET statement_timeout='900s'")
        cur.execute("SET lakehouse.stats_source=recorded")
        cur.execute("SET lakehouse.read_window_growth=budgeted")
        cur.execute("SET search_path TO mixed, source" if width is not None else "SET search_path TO source")
        scale.configure_reader(cur, role, "managed_on")
        requests.clear()
        if width is None:
            cur.execute(statement)
        else:
            # Save the exact output of the explained execution and avoid a
            # second remote scan solely to read its results.
            cur.execute(
                "EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON, TIMING OFF) "
                "CREATE TEMP TABLE q31_result USING heap AS " + statement
            )
            (explain,) = cur.fetchone()[0]
            cur.execute("SELECT * FROM pg_temp.q31_result")
        rows = cur.fetchall()
        types = [column.type_code for column in cur.description]
        io = runtime.request_scope(requests, roots)
        cur.execute("RESET ROLE")
        cur.execute("SELECT count(*) FROM lakehouse.query_stats")
        assert cur.fetchone()[0] == before + 1
        cur.execute(
            "SELECT reader_event, userid=%s::regrole::oid "
            "FROM lakehouse.query_stats ORDER BY captured_at DESC LIMIT 1",
            (role,),
        )
        event, correct_role = cur.fetchone()
        meter = event["storage"]["scoped_s3"]
        assert correct_role and meter["intervals_complete"] and not meter["parallel_workers_included"]
        assert meter["attempts"] == len(requests)
        ops = meter["operations"]
        assert ops["whole_get"]["http_2xx"] + ops["range_get"]["http_2xx"] == io["statement"]["gets"]
        assert ops["head"]["http_2xx"] == io["statement"]["heads"]
        io["telemetry"] = {"coverage": event["coverage"], "attempts": meter["attempts"]}
        if width is not None:
            scans = list(scale.scan_node(explain["Plan"], FACT))
            assert len(scans) == 6
            for node in scans:
                assert node["Custom Plan Provider"] == "LakehouseManagedScan", node
                assert node["Actual Loops"] == 1, node
                assert node["Lakehouse Cut Projection Candidate Columns"] == 4, node
                assert node["Lakehouse Cut Projected Columns Applied"] == width, node
                assert not node["Lakehouse Cut Pruning Applied"], node
            io["explain"] = explain
        return rows, types, io


def qualify(args):
    frozen = json.loads((ranked.archive / f"managed-projection-screen-{args.scale}.json").read_text())
    expected = frozen["pins"][FACT]
    namespace = scale.SOURCES[args.scale]
    db = "q31_" + uuid4().hex[:12]
    role = db + "_read"
    fact = runtime.metadata(namespace, FACT, {FACT: int(expected["pin"])})
    _, md, pin, snapshot, fields = fact
    assert md["format-version"] == 2 and md["table-uuid"] == expected["uuid"]
    assert snapshot["schema-id"] == md["current-schema-id"] and len(md["schemas"]) == 1
    assert len(fields) == 23 and int(snapshot["summary"]["total-delete-files"]) == 0
    path = ranked.suite / "queries99/query31.sql"
    statement = path.read_text()
    digest = sha256(statement.encode()).hexdigest()
    assert digest == frozen["queries"]["31"]["sql_sha256"]

    with ExitStack() as stack:
        port, requests = stack.enter_context(scale.fdw.observe_object_store(tcp_nodelay=True))
        storage = f"http://127.0.0.1:{port}"
        catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
        roots = {FACT: "/" + md["location"].removeprefix("s3://").rstrip("/") + "/"}
        cur, server = stack.enter_context(runtime.fixture_db(db, role, args.after_sha256))
        with ranked.latency.at_port(args.before_port), runtime.fixture_db(db, role, args.before_sha256) as (
            old_cur, old_server,
        ):
            assert old_server["cluster"] != server["cluster"]
            assert old_server["module_sha256"] != server["module_sha256"]
            enroll(old_cur, role, namespace, fact, catalog, storage)
            before, before_types, full = execute(db, role, statement, requests, roots, width=0)
        enroll(cur, role, namespace, fact, catalog, storage)
        after, after_types, narrow = execute(db, role, statement, requests, roots, width=4)
        reference, reference_types, fdw = execute(db, role, statement, requests, roots)
        assert before == after == reference and len(after) == 1
        assert before_types == after_types == reference_types == [1700, 20, 20] * 6
        assert not any(value is None for value in after[0])
        assert narrow["telemetry"]["coverage"] == full["telemetry"]["coverage"]
        assert narrow["statement"]["response_bytes"] < full["statement"]["response_bytes"]

    return {
        "scale": args.scale,
        "query": "q31",
        "query_sha256": digest,
        "fixture_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
        "pin": str(pin),
        "table_uuid": md["table-uuid"],
        "managed_execution": "EXPLAIN ANALYZE CREATE TEMP TABLE USING heap AS q31",
        "statement_timeout_seconds": 900,
        "server": server,
        "previous_server": old_server,
        "types": after_types,
        "values": [[str(value) for value in row] for row in after],
        "full_width": full,
        "projected": narrow,
        "fdw_reference": fdw,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--before-port", type=int, required=True)
    parser.add_argument("--before-sha256", required=True)
    parser.add_argument("--after-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    args.output.write_text(json.dumps(qualify(args), indent=2) + "\n")
