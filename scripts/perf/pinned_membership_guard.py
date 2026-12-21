"""Paired stock FDW q99 timings against the five Iceberg pins qualified in #482.

Point LH_CATALOG, LH_S3 (HTTP), LH_S3_ACCESS_KEY and LH_S3_SECRET_KEY at the
test rig. Run each scale serially with the matching stock PG19 installation.
"""
import argparse
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from time import monotonic
from urllib.parse import urlsplit

import psycopg2
from psycopg2 import sql

from pinned_receipt import result_digest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
rig = import_module("ranked-managed-runtime")
admission = import_module("fdw-file-open-admission-check")
REFERENCE = ROOT / "specs/lakehouse/modules/fixtures/pinned-q99-membership.json"


def queries(original, empty):
    # Both consumers and the final aggregate stay in their original positions.
    start = original.index("(select ws1.")
    end = original.index("\n select ", start)
    predicate = " AND ws_warehouse_sk = 1" if empty else ""
    body = ("(SELECT ws_order_number FROM web_sales WHERE ws_order_number IS NOT NULL"
            + predicate + " GROUP BY ws_order_number HAVING count(DISTINCT ws_warehouse_sk) > 1)\n")
    grouped = original[:start] + body + original[end:]
    before, order = grouped.rsplit("\norder by", 1)
    return {"grouped": grouped, "guard": before + "\nAND EXISTS (SELECT 1 FROM ws_wh)\norder by" + order}


def plan_evidence(cur, statement):
    cur.execute("EXPLAIN (ANALYZE, BUFFERS ON, TIMING OFF, FORMAT JSON) " + statement)
    root = cur.fetchone()[0][0]["Plan"]
    nodes = list(rig.ranked.nodes(root))
    return {"foreign_scans": [dict(alias=n["Alias"], loops=n["Actual Loops"], rows_per_loop=n["Actual Rows"])
                              for n in nodes if n["Node Type"] == "Foreign Scan"],
            "joins": [dict(node=n["Node Type"], kind=n["Join Type"], loops=n["Actual Loops"],
                          rows_per_loop=n["Actual Rows"]) for n in nodes if "Join Type" in n],
            "temp_blocks_read": root["Temp Read Blocks"], "temp_blocks_written": root["Temp Written Blocks"],
            "one_time_filters": [n["One-Time Filter"] for n in nodes if "One-Time Filter" in n],
            "producer_rows": [n["Actual Rows"] for n in nodes if n.get("Subplan Name") == "CTE ws_wh"]}


def collect(cur, requests, statements, expected, types, empty):
    samples = []
    timed_out = set()
    for index, arm in enumerate(("grouped", "guard", "grouped", "guard", "guard", "grouped",
                                 "guard", "grouped", "grouped", "guard")):
        if arm in timed_out:
            continue
        mark = len(requests)
        start = monotonic()
        try:
            cur.execute(statements[arm])
            rows = cur.fetchall()
        except psycopg2.errors.QueryCanceled as exc:
            if exc.diag.message_primary != "canceling statement due to statement timeout":
                raise
            samples.append(dict(arm=arm, warmup=index < 2, status="timeout", sqlstate=exc.pgcode,
                                wall_s=round(monotonic() - start, 6)))
            timed_out.add(arm)
            continue
        elapsed = monotonic() - start
        assert result_digest(rows) == expected and [c.type_code for c in cur.description] == types
        observed = requests[mark:]
        rig.scale.capture(observed)
        assert all(not urlsplit(r[2]).query for r in observed), "unexpected object listing or query"
        samples.append(dict(arm=arm, warmup=index < 2, status="matched", wall_s=round(elapsed, 6),
                            **rig.scale.io_totals(observed)))
    plans = {arm: plan_evidence(cur, query) for arm, query in statements.items() if arm not in timed_out}
    assert all(len(p["producer_rows"]) == 1 and (p["producer_rows"][0] == 0) == empty for p in plans.values())
    if "guard" in plans:
        assert plans["guard"]["one_time_filters"]
        if empty:
            assert all(s["loops"] == 0 for s in plans["guard"]["foreign_scans"] if s["alias"] != "web_sales")
    assert "grouped" in plans
    return dict(expected_rows=expected[0], expected_digest=expected[1], expected_type_oids=types,
                samples=samples, plans=plans)


def run(bindir, scale):
    reference = json.loads(REFERENCE.read_text())
    pins = reference["scales"][scale]["pins"]
    original = (ROOT / reference["query"]).read_text().strip()
    assert sha256(original.encode()).hexdigest() == reference["sql_sha256"]
    module = bindir.parent / "lib/postgresql/anvai_lake_fdw.so"
    namespace = rig.scale.SOURCES[scale]
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog")
    assert urlsplit(os.getenv("LH_S3", "http://127.0.0.1:9000")).scheme == "http"
    with ExitStack() as stack:
        psql = stack.enter_context(admission.cluster(bindir, module.resolve(strict=True), 4))
        psql("CREATE EXTENSION lakehouse")
        port, requests = stack.enter_context(rig.scale.fdw.observe_object_store(tcp_nodelay=True))
        conn = stack.enter_context(closing(psycopg2.connect(host=psql("SHOW unix_socket_directories"),
                                                           port=5432, dbname="postgres", user="postgres")))
        conn.autocommit = True
        cur = stack.enter_context(conn.cursor())
        cur.execute(sql.SQL("CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
                            "(endpoint {}, warehouse 'smoke', s3_endpoint {})").format(
            sql.Literal(catalog), sql.Literal(f"http://127.0.0.1:{port}")))
        cur.execute(sql.SQL("CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS "
                            "(s3_access_key {}, s3_secret_key {})").format(
            sql.Literal(os.environ["LH_S3_ACCESS_KEY"]), sql.Literal(os.environ["LH_S3_SECRET_KEY"])))
        uuids = {}
        for table, pin in pins.items():
            _, metadata, _, snapshot, fields = rig.metadata(namespace, table, {table: int(pin)})
            assert snapshot["schema-id"] == metadata["current-schema-id"]
            uuids[table] = metadata["table-uuid"]
            cur.execute(sql.SQL("CREATE FOREIGN TABLE {} ({}) SERVER lake OPTIONS (table {}, snapshot_id {})").format(
                sql.Identifier(table), rig.descriptor(fields), sql.Literal(f"{namespace}.{table}"), sql.Literal(pin)))
        cur.execute("""SET default_transaction_read_only=on; SET statement_timeout='120s';
                       SET lakehouse.stats_source=dynamic; SET lakehouse.grouped_membership=off;
                       SET lakehouse.skip_file_head=on; SET lakehouse.cross_execution_cache='256MB';
                       SET lakehouse.instance_cache=off; SET max_parallel_workers_per_gather=0;
                       SET jit=off; SET work_mem='4MB'""")
        cur.execute("SHOW server_version")
        receipt = dict(scale=scale, postgres=cur.fetchone()[0], module_sha256=sha256(module.read_bytes()).hexdigest(),
                       query_sha256=reference["sql_sha256"], pins=pins, table_uuids=uuids, cases={})
        ref = reference["scales"][scale]["result"]
        for empty in (False, True):
            statements = queries(original, empty)
            expected = result_digest([(0, None, None)]) if empty else (ref["rows"], ref["digest"])
            receipt["cases"]["empty_control" if empty else "q99"] = collect(
                cur, requests, statements, expected, ref["type_oids"], empty)
        return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--scale", choices=rig.scale.SOURCES, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires Python assertions")
    args.output.write_text(json.dumps(run(args.bindir.resolve(), args.scale), indent=2) + "\n")
