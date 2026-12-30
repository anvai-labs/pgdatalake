"""Paired stock FDW q99 timings against the five Iceberg pins qualified in #482.

Point LH_CATALOG, LH_S3 (HTTP), LH_S3_ACCESS_KEY and LH_S3_SECRET_KEY at the
test rig. Run each scale serially with the matching stock PG19 installation.
"""
import argparse
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from time import monotonic
from urllib.parse import parse_qs, urlsplit

import psycopg2
from psycopg2 import sql

from pinned_receipt import result_digest, set_range_cache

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


def failure(exc):
    timeout = isinstance(exc, psycopg2.errors.QueryCanceled) and (
        exc.diag.message_primary == "canceling statement due to statement timeout")
    return dict(status="timeout" if timeout else "error", sqlstate=exc.pgcode)


def response_coverage(observed):
    """Keep every response category, including retries, without recording addresses or keys."""
    counts, sizes = Counter(), Counter()
    for _, method, path, _, status, signed, size in observed:
        url = urlsplit(path)
        obj = "/" in url.path.strip("/")
        if method == "GET" and not obj:
            parameters = parse_qs(url.query, keep_blank_values=True)
            listing = {"list-type", "prefix", "delimiter", "encoding-type", "marker",
                       "max-keys", "continuation-token", "start-after", "fetch-owner"}
            operation = "LIST" if parameters.keys() <= listing else "other GET"
        elif obj and not url.query:
            operation = method
        else:
            operation = "other " + method
        category = operation, status, signed
        counts[category] += 1
        sizes[category] += size
    return [dict(operation=op, http_status=status, signed=signed, count=counts[op, status, signed],
                 response_bytes=sizes[op, status, signed]) for op, status, signed in sorted(counts)]


def collect(cur, requests, statements, expected, types, empty):
    samples, plans, retired = [], {}, set()
    # Warm each arm, then three timed pairs, alternating which arm runs first.
    for index, arm in enumerate(("grouped", "guard", "grouped", "guard",
                                 "guard", "grouped", "grouped", "guard")):
        if arm in retired:
            continue
        mark = len(requests)
        start = monotonic()
        sample = dict(arm=arm, warmup=index < 2)
        samples.append(sample)
        try:
            cur.execute(statements[arm])
            rows = cur.fetchall()
        except psycopg2.Error as exc:
            sample.update(failure(exc), wall_s=round(monotonic() - start, 6),
                          responses_before_error=response_coverage(requests[mark:]))
            retired.add(arm)
            continue
        sample["wall_s"] = round(monotonic() - start, 6)
        observed = requests[mark:]
        actual = result_digest(rows)
        actual_types = [c.type_code for c in cur.description]
        if actual != expected or actual_types != types:
            sample.update(status="result_mismatch", actual_rows=actual[0],
                          actual_digest=actual[1], actual_type_oids=actual_types)
        else:
            sample["status"] = "matched"
        coverage = response_coverage(observed)
        if coverage and all(r["operation"] in ("GET", "HEAD") and r["http_status"] in (200, 206)
                            and r["signed"] for r in coverage):
            sample.update(lists=0, **rig.scale.io_totals(observed))
        else:
            sample.update(io_status="incomplete", observed_responses=coverage)
        if sample["status"] != "matched" or "io_status" in sample:
            retired.add(arm)

    estimates = {}
    for arm, statement in statements.items():
        try:
            if arm in retired:
                cur.execute("EXPLAIN (FORMAT JSON) " + statement)
                nodes = rig.ranked.nodes(cur.fetchone()[0][0]["Plan"])
                estimates[arm] = [dict(node=n["Node Type"], kind=n["Join Type"],
                                       estimated_rows=n["Plan Rows"]) for n in nodes if "Join Type" in n]
                continue
            plan = plan_evidence(cur, statement)
            plans[arm] = plan
            producer = plan["producer_rows"]
            valid = len(producer) == 1 and (producer[0] == 0) == empty
            if arm == "guard":
                valid = valid and bool(plan["one_time_filters"])
                if empty:
                    outer = [s for s in plan["foreign_scans"] if s["alias"] != "web_sales"]
                    valid = valid and bool(outer) and all(s["loops"] == 0 for s in outer)
            plan["status"] = "matched" if valid else "unexpected_plan"
        except psycopg2.Error as exc:
            if arm in retired:
                estimates[arm] = failure(exc)
            else:
                plans[arm] = failure(exc)
    return dict(expected_rows=expected[0], expected_digest=expected[1], expected_type_oids=types,
                samples=samples, plans=plans, estimates_for_retired_arms=estimates)


def run(bindir, scale, output=None, fixture_images=None):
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
        set_range_cache(cur, 256 * 1024)
        cur.execute("""SET default_transaction_read_only=on; SET statement_timeout='120s';
                       SET lakehouse.stats_source=dynamic; SET lakehouse.grouped_membership=off;
                       SET lakehouse.skip_file_head=on;
                       SET lakehouse.instance_cache=off; SET max_parallel_workers_per_gather=0;
                       SET jit=off; SET work_mem='4MB'""")
        cur.execute("SHOW server_version")
        receipt = dict(scale=scale, postgres=cur.fetchone()[0], module_sha256=sha256(module.read_bytes()).hexdigest(),
                       query_sha256=reference["sql_sha256"], pins=pins, table_uuids=uuids, cases={})
        if fixture_images is not None:
            receipt["fixture_images"] = {name: fixture_images[name] for name in ("catalog_image", "storage_image")}
        ref = reference["scales"][scale]["result"]
        for empty in (False, True):
            statements = queries(original, empty)
            expected = result_digest([(0, None, None)]) if empty else (ref["rows"], ref["digest"])
            receipt["cases"]["empty_control" if empty else "q99"] = collect(
                cur, requests, statements, expected, ref["type_oids"], empty)
            if output is not None:
                temporary = output.with_suffix(".tmp")
                temporary.write_text(json.dumps(receipt, indent=2) + "\n")
                temporary.replace(output)
        return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--scale", choices=rig.scale.SOURCES, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fixture-images", type=Path,
                        help="operator-verified JSON with catalog_image and storage_image digests")
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires Python assertions")
    images = json.loads(args.fixture_images.read_text()) if args.fixture_images else None
    result = run(args.bindir.resolve(), args.scale, args.output, images)
    for case in result["cases"].values():
        if (any(s["status"] != "matched" or "io_status" in s for s in case["samples"])
                or any(p["status"] != "matched" for p in case["plans"].values())):
            raise SystemExit("Incomplete qualification; inspect the saved receipt")
