"""Measure managed v2 projection on each ranked query that plans a candidate.

Every table stays a foreign table, as in the historical sweep. Only the
relations with a projection candidate are also enrolled as managed v2 cuts,
using two preloaded fork clusters. Set PGPORT to the refined cluster.
"""

import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import time
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from psycopg2 import Error as Psycopg2Error
from psycopg2 import connect, errors, sql

runtime = import_module("ranked-managed-runtime")
ranked = runtime.ranked
scale = runtime.scale
CAP_SECONDS = 900
BUILDS = ("strict", "refined")


def layout(cur, role, namespace, facts, relations, storage, catalog):
    cur.execute(sql.SQL(
        "CREATE EXTENSION lakehouse; CREATE SCHEMA source; CREATE SCHEMA mixed;"
        "GRANT USAGE ON SCHEMA source, mixed, lakehouse TO {};"
        "CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
        "(endpoint {}, warehouse 'smoke', s3_endpoint {});"
        "CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;"
        "CREATE USER MAPPING FOR {} SERVER reader OPTIONS (purpose 'read', token 'fixture', "
        "s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');"
    ).format(sql.Identifier(role), sql.Literal(catalog), sql.Literal(storage), sql.Identifier(role)))
    for name, fact in facts.items():
        runtime.foreign(cur, role, namespace, name, fact, storage, catalog)
    cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA source TO {}").format(sql.Identifier(role)))
    for name in relations:
        prefix, md, pin, _, fields = facts[name]
        route = f"{namespace}.{name}"
        binding = str(uuid4())
        cur.execute(sql.SQL(
            "CREATE TABLE mixed.{} ({}) USING lakehouse WITH (write_mode='staged')"
        ).format(sql.Identifier(name), runtime.descriptor(fields)))
        cur.execute(sql.SQL("GRANT SELECT ON mixed.{} TO {}").format(
            sql.Identifier(name), sql.Identifier(role)))
        cur.execute("SELECT lakehouse.attach_table(%s::regclass, %s, 'enrolled')",
                    (f"mixed.{name}", route))
        cur.execute(
            "SELECT lakehouse.enroll_managed_capture_with_anchor("
            "%s::regclass, %s, 'enrolled', %s, %s, %s, %s, %s, %s, %s, %s)",
            (f"mixed.{name}", route, str(uuid4()), binding, str(uuid4()), md["table-uuid"],
             md["location"], md["current-schema-id"], md["default-spec-id"], pin))
        cur.execute(
            "SELECT lakehouse.grant_managed_read(%s, %s::regrole, umid, %s) "
            "FROM pg_user_mappings WHERE srvname='reader' AND usename=%s",
            (binding, role, prefix, role))
        assert cur.rowcount == 1


@contextmanager
def enrolled(db, role, port, module_sha, namespace, facts, relations, storage, catalog):
    with ranked.latency.at_port(port), runtime.fixture_db(db, role, module_sha) as (cur, server):
        layout(cur, role, namespace, facts, relations, storage, catalog)
        yield server


def scan_summary(plan):
    scans = []
    for node in ranked.nodes(plan["Plan"]):
        managed = node.get("Custom Plan Provider") == "LakehouseManagedScan"
        if managed or node.get("Node Type") == "Foreign Scan":
            scans.append({
                "relation": node.get("Relation Name"),
                "kind": "managed" if managed else "fdw",
                "candidate": node.get("Lakehouse Cut Projection Candidate Columns"),
                "applied": node.get("Lakehouse Cut Projected Columns Applied"),
                "loops": node.get("Actual Loops"),
                "rows": node.get("Actual Rows"),
                "tasks": node.get("Lakehouse Scan Tasks"),
            })
    return scans


def measured(cur, role, requests, roots, before):
    """Reconcile one statement's objects with the executor's own meter."""
    io = runtime.request_scope(requests, roots)
    cur.execute("RESET ROLE")
    cur.execute("SELECT count(*) FROM lakehouse.query_stats")
    assert cur.fetchone()[0] == before + 1
    cur.execute("SELECT reader_event, userid=%s::regrole::oid "
                "FROM lakehouse.query_stats ORDER BY captured_at DESC LIMIT 1", (role,))
    event, correct_role = cur.fetchone()
    meter = event["storage"]["scoped_s3"]
    assert correct_role and meter["intervals_complete"] and not meter["parallel_workers_included"]
    assert meter["attempts"] == len(requests)
    operations = meter["operations"]
    assert (operations["whole_get"]["http_2xx"] + operations["range_get"]["http_2xx"]
            == io["statement"]["gets"])
    assert operations["head"]["http_2xx"] == io["statement"]["heads"]
    assert io["statement"]["response_bytes"] == sum(
        table["all"]["response_bytes"] for table in io["tables"].values())
    return io, event


def failure(exc, phase, requests):
    return {
        "status": "timeout" if isinstance(exc, errors.QueryCanceled) else "error",
        "phase": phase,
        "sqlstate": exc.pgcode,
        "message": (exc.diag.message_primary or str(exc))[:200],
        "observed_requests": len(requests),
    }


def run_arm(db, role, arm, statement, requests, roots):
    """Measure the original SELECT and its EXPLAIN ANALYZE independently."""
    explained = "EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON, TIMING OFF) "
    with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("SELECT count(*) FROM lakehouse.query_stats")
        (before,) = cur.fetchone()
        cur.execute("SET statement_timeout=%s", (f"{CAP_SECONDS}s",))
        cur.execute("SET lakehouse.stats_source=recorded")
        cur.execute("SET lakehouse.read_window_growth=budgeted")
        cur.execute("SET search_path TO " + ("source" if arm == "fdw" else "mixed, source"))
        scale.configure_reader(cur, role, "managed_on")
        requests.clear()
        started = time.perf_counter()
        # A CTAS wrapper rejects duplicate labels and can change the plan.
        try:
            cur.execute(statement)
            rows = cur.fetchall()
        except Psycopg2Error as exc:
            return None, None, failure(exc, "select", requests), None
        elapsed_ms = round((time.perf_counter() - started) * 1000)
        types = [column.type_code for column in cur.description]
        io, event = measured(cur, role, requests, roots, before)
        result = {
            "select_status": "ok",
            "result_sha256": ranked.scale_hash([types, canonical(rows)]),
            "rows": len(rows),
            "type_oids": types,
            "elapsed_ms": elapsed_ms,
            "statement": io["statement"],
            "tables": {name: {"all": table["all"], "request_sha256": table["request_sha256"]}
                       for name, table in io["tables"].items()},
            "coverage": event["coverage"],
        }
        requests.clear()
        try:
            cur.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))
            cur.execute(explained + statement)
            (plan,) = cur.fetchone()[0]
        except Psycopg2Error as exc:
            result.update(failure(exc, "explain_analyze", requests))
            return rows, types, result, None
        second, _ = measured(cur, role, requests, roots, before + 1)
        result.update({
            "status": "ok",
            "executor_ms": plan["Execution Time"],
            "scans": scan_summary(plan),
            "plan_sha256": ranked.scale_hash(plan),
            "plan_run": second["statement"],
        })
        return rows, types, result, plan


def plan_shape(db, role, statement, layout):
    """Plan without executing. An FDW-only rewrite can vanish for a managed cut."""
    with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("SET statement_timeout=%s", (f"{CAP_SECONDS}s",))
        cur.execute("SET lakehouse.stats_source=recorded")
        cur.execute("SET lakehouse.read_window_growth=budgeted")
        cur.execute("SET search_path TO " + ("mixed, source" if layout == "managed" else "source"))
        scale.configure_reader(cur, role, "managed_on")
        cur.execute("EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) " + statement)
        (plan,) = cur.fetchone()[0]
    nodes = list(ranked.nodes(plan["Plan"]))
    return {
        "subplans": sorted(node["Subplan Name"] for node in nodes if "Subplan Name" in node),
        "shape_sha256": ranked.scale_hash(ranked.latency.plan_shape(plan["Plan"])),
        "scans": [[node.get("Relation Name"), node["Node Type"],
                   node.get("Lakehouse Cut Projection Candidate Columns")]
                  for node in nodes if node.get("Relation Name")],
    }


def compare_query(db, role, statement, relations, strict_port, refined_port, requests, roots):
    """Keep each arm's evidence even when the comparison cannot qualify."""
    targets = {"strict": (strict_port, "managed"), "refined": (refined_port, "managed"),
               "fdw": (refined_port, "fdw")}
    parity, arms, plans = {}, {}, {}
    for build, (port, layout_name) in targets.items():
        requests.clear()
        with ranked.latency.at_port(port):
            try:
                parity[build] = plan_shape(db, role, statement, layout_name)
            except Psycopg2Error as exc:
                arms[build] = failure(exc, "planning", requests)

    if arms:
        for build in targets:
            arms.setdefault(build, {"status": "skipped", "phase": "planning"})
    elif (parity["fdw"]["subplans"] != parity["refined"]["subplans"]
          or parity["strict"] != parity["refined"]):
        arms = {build: {"status": "plan_diverged"} for build in targets}
    else:
        for build, (port, layout_name) in targets.items():
            with ranked.latency.at_port(port):
                _, _, arms[build], plan = run_arm(db, role, layout_name, statement, requests, roots)
            if plan is not None:
                plans[build] = plan

    # An analyzed plan can time out even when every SELECT finished.
    digests = [a["result_sha256"] for a in arms.values() if "result_sha256" in a]
    agree = len(set(digests)) == 1 if len(digests) == len(targets) else None
    qualified = False
    if agree and len(plans) == len(targets):
        shapes = [ranked.latency.plan_shape(plans[build]["Plan"]) for build in BUILDS]
        candidates = [{s["relation"] for s in arms[build]["scans"]
                       if s["kind"] == "managed" and s["candidate"] and s["loops"]} for build in BUILDS]
        qualified = shapes[0] == shapes[1] and candidates[0] == candidates[1] == set(relations)
    return {
        "qualified": qualified,
        "rows": arms["fdw"]["rows"] if agree else None,
        "type_oids": arms["fdw"]["type_oids"] if agree else None,
        "results_agree": agree,
        "plan_parity": parity,
        "arms": arms,
    }, plans


def canonical(rows):
    """Sort typed rows so a plan may return them in another order."""
    return sorted(json.dumps(row, default=str) for row in rows)


def selected(screen):
    chosen = {}
    for q, entry in screen["queries"].items():
        relations = sorted({scan["relation"] for scan in entry.get("scans", [])
                            if scan["candidate_columns"] is not None})
        if relations:
            chosen[int(q)] = relations
    # Historical latency rank starts at the slowest completion. Run unranked queries last.
    return dict(sorted(chosen.items(), key=lambda item: (
        screen["queries"][str(item[0])].get("seconds_rank") or 10_000, item[0])))


def qualify(args):
    refined_port = int(os.environ["PGPORT"])
    assert args.strict_port != refined_port and args.strict_sha256 != args.refined_sha256
    screen = json.loads((ranked.archive / f"managed-projection-screen-{args.scale}.json").read_text())
    namespace = scale.SOURCES[args.scale]
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    facts = {name: runtime.metadata(namespace, name, {name: int(pin["pin"])})
             for name, pin in screen["pins"].items()}
    for name, pin in screen["pins"].items():
        _, md, _, snapshot, _ = facts[name]
        assert md["table-uuid"] == pin["uuid"] and md["format-version"] == 2, name
        assert snapshot["schema-id"] == md["current-schema-id"], name
    roots = {name: "/" + fact[1]["location"].removeprefix("s3://").rstrip("/") + "/"
             for name, fact in facts.items()}
    queries = selected(screen)
    if args.queries:
        wanted = {int(q) for q in args.queries.split(",")}
        assert wanted <= set(queries), (wanted - set(queries))
        queries = {q: relations for q, relations in queries.items() if q in wanted}
    assert queries, "empty cohort"
    servers, results, plans = {}, {}, {}
    for q, relations in queries.items():
        entry = screen["queries"][str(q)]
        source = (ranked.suite / f"queries99/query{q}.sql").read_text()
        assert sha256(source.encode()).hexdigest() == entry["sql_sha256"]
        statement = source.strip().rstrip(";")
        db = f"coh_{q}_{uuid4().hex[:10]}"
        role = db + "_r"
        with scale.fdw.observe_object_store(tcp_nodelay=True) as (port, requests):
            storage = f"http://127.0.0.1:{port}"
            inputs = (namespace, facts, relations, storage, catalog)
            with enrolled(db, role, args.strict_port, args.strict_sha256, *inputs) as strict, \
                    enrolled(db, role, refined_port, args.refined_sha256, *inputs) as refined:
                assert strict["cluster"] != refined["cluster"]
                for build, identity in zip(BUILDS, (strict, refined)):
                    if build in servers:
                        assert servers[build] == identity
                    servers[build] = identity
                comparison, observed = compare_query(db, role, statement, relations, args.strict_port,
                                                     refined_port, requests, roots)
        plans.update({f"{q}.{build}": plan for build, plan in observed.items()})
        results[q] = {
            **comparison,
            "sql_sha256": entry["sql_sha256"],
            "relations": relations,
            "historical_ranks": {key: entry.get(key) for key in
                                 ("seconds_rank", "requests_rank", "object_bytes_rank")},
        }
        print(json.dumps({"query": q, "qualified": comparison["qualified"],
                          "results_agree": comparison["results_agree"],
                          **{build: arm["status"] for build, arm in comparison["arms"].items()}}), flush=True)
    return {
        "scale": args.scale,
        "cohort": "ds3-auto",
        "layout": "foreign tables for every relation; managed v2 cuts for candidate relations",
        "statement_timeout_seconds": CAP_SECONDS,
        "read_window_growth": "budgeted",
        "fixture_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
        "server": servers["refined"],
        "strict_server": servers["strict"],
        "pins": {name: {"uuid": fact[1]["table-uuid"], "pin": str(fact[2])}
                 for name, fact in facts.items()},
        "queries": results,
    }, plans


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--strict-port", type=int, required=True)
    parser.add_argument("--strict-sha256", required=True)
    parser.add_argument("--refined-sha256", required=True)
    parser.add_argument("--queries", help="optional comma-separated subset for a smoke run")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    receipt, plans = qualify(args)
    with ZipFile(args.output.with_suffix(".plans.zip"), "w", ZIP_DEFLATED) as archive:
        for name, plan in plans.items():
            archive.writestr(f"query{name}.json", json.dumps(plan) + "\n")
    args.output.write_text(json.dumps(receipt, indent=2) + "\n")
