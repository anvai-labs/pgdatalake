"""Measure certified v3 cut pruning on disposable copies of pinned catalog_sales rows.

Requires the fork fixture cluster and the Trino/Lakekeeper/signed S3 smoke rig.
Run directly with --output PATH. The source tables are read only. Input snapshot
IDs, generated table identity, raw timings and audited I/O travel in the receipt.
Pass --source-pin to replay the original input while that snapshot is retained.
"""
import argparse
from collections import Counter
from contextlib import ExitStack, closing
from hashlib import file_digest, sha256
from importlib import import_module
from itertools import permutations
import json
import os
from pathlib import Path
from statistics import median
import subprocess
from time import perf_counter_ns
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import psycopg2

from publication_fixture import sql

fdw = import_module("fdw-count-check")
reader = import_module("embedded-reader-fdw-check")
scoped = import_module("scoped-read-check")
SOURCES = {"sf1": "tpcds_sf1", "sf10": "tpcds"}
PROJECTION = ("coalesce(cs_sold_date_sk / 91, CAST(-1 AS bigint)) AS grp, "
              "cs_item_sk AS item, cs_quantity AS qty")
COLUMNS = "grp bigint, item bigint, qty bigint"
ARMS = ("managed_off", "managed_on", "fdw_on")


def trino(statement):
    return subprocess.check_output(fdw.trino_command(statement), text=True, timeout=900).strip()


def grouped(table, predicate):
    return (f"SELECT grp, item % 17 AS item_band, count(*), count(qty), sum(qty) FROM {table} "
            f"WHERE {predicate} GROUP BY grp, item % 17 ORDER BY grp, item_band NULLS LAST")


def reference(table, predicate):
    # TSV writes SQL NULL as the literal NULL. Every other cell is an exact integer.
    return [tuple(None if x == "NULL" else int(x) for x in line.split("\t"))
            for line in trino(grouped(table, predicate)).splitlines()]


def capture(requests):
    assert requests and all(r[1] in ("GET", "HEAD") and r[4] in (200, 206) and r[5]
                            for r in requests), "missing, unsigned, or failed object operation"
    objects = {unquote(urlsplit(r[2]).path) for r in requests if r[1] == "GET"}
    files = {path for path in objects if path.endswith(".parquet")}
    return files, {"methods": dict(Counter(r[1] for r in requests)),
                   "bytes": sum(r[6] for r in requests), "parquet_files": len(files)}


def scan_node(node, relation):
    if node.get("Relation Name") == relation:
        yield node
    for child in node.get("Plans", []):
        yield from scan_node(child, relation)


def sample(db, role, arm, predicate, expected, requests, expected_files, admin, explain=False):
    relation = "published" if arm == "fdw_on" else "managed"
    statement = grouped(relation, predicate)
    admin.execute("SELECT count(*) FROM lakehouse.query_stats")
    before, = admin.fetchone()
    with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("SET max_parallel_workers_per_gather=0")
        cur.execute("SET jit=off")
        cur.execute("SET lakehouse.telemetry=on")
        cur.execute("SET lakehouse.telemetry_storage_attempts=on")
        cur.execute("SET lakehouse.rowgroup_pruning=" + ("off" if arm == "managed_off" else "on"))
        cur.execute("SET ROLE " + role)
        requests.clear()
        if explain:
            cur.execute("EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, FORMAT JSON) " + statement)
            node, = scan_node(cur.fetchone()[0][0]["Plan"], relation)
            plan = {k: v for k, v in node.items() if k in ("Node Type", "Custom Plan Provider", "Filter")
                    or k.startswith(("Lakehouse ", "Iceberg "))}
            if arm == "managed_on":
                assert node["Lakehouse Cut Pruning Applied"] and "Filter" in node, node
            return plan
        start = perf_counter_ns()
        cur.execute(statement)
        rows = cur.fetchall()
        elapsed_ms = (perf_counter_ns() - start) / 1e6
    assert rows == expected, (arm, predicate, "result differs from pinned source")
    files, io = capture(requests)
    assert files == expected_files, (arm, predicate, len(files), len(expected_files))

    admin.execute("SELECT count(*) FROM lakehouse.query_stats")
    assert admin.fetchone()[0] == before + 1, "expected one telemetry event per measured statement"
    admin.execute("SELECT total_ms, reader_event, userid = %s::regrole::oid FROM lakehouse.query_stats "
                  "ORDER BY captured_at DESC LIMIT 1", (role,))
    server_ms, event, effective_reader = admin.fetchone()
    assert effective_reader and event["coverage"]["parallel_plan"] is False, "unexpected telemetry scope"
    storage = event["storage"]["scoped_s3"]
    ops = storage["operations"]
    assert storage["scope"] == "backend_executor_intervals" and storage["intervals_complete"]
    assert not storage["parallel_workers_included"] and storage["attempts"] == len(requests)
    assert ops["whole_get"]["http_2xx"] + ops["range_get"]["http_2xx"] == io["methods"].get("GET", 0)
    assert ops["head"]["http_2xx"] == io["methods"].get("HEAD", 0)
    assert not any(ops["list"].values()) and not any(ops["other"].values())
    coverage = event["coverage"]
    assert coverage["fdw_scans"] == int(arm == "fdw_on")
    # Row-group coverage is instrumented for FDW scans only.
    groups = ({"row_groups_examined": coverage["row_groups_examined"],
               "row_groups_pruned": coverage["row_groups_pruned"]} if arm == "fdw_on" else {})
    return {**io, **groups, "client_ms": round(elapsed_ms, 3), "server_ms": server_ms,
            "executor_active_ms": event["executor"]["active_ns"] / 1e6,
            "storage_attempts": storage["attempts"], "whole_gets": ops["whole_get"]["http_2xx"],
            "range_gets": ops["range_get"]["http_2xx"]}


def qualify(scale, rounds, source_pin):
    namespace = SOURCES[scale]
    source = scoped.catalog_identity(namespace, "catalog_sales")[2]["metadata"]
    if source_pin is None:
        source_pin = source["current-snapshot-id"]
    snap = next((s for s in source["snapshots"] if s["snapshot-id"] == source_pin), None)
    if snap is None:
        raise ValueError(f"{namespace}.catalog_sales does not retain snapshot {source_pin}")
    source_rows = int(snap["summary"]["total-records"])
    src = f"iceberg.{namespace}.catalog_sales FOR VERSION AS OF {source_pin}"
    db = "cut_scale_" + uuid4().hex[:16]
    role = db + "_reader"
    table = f"iceberg.{db}.events"
    with ExitStack() as stack:
        sql("postgres", "CREATE ROLE " + role)
        stack.callback(sql, "postgres", "DROP ROLE " + role)
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(sql, "postgres", "DROP DATABASE " + db)
        trino("CREATE SCHEMA iceberg." + db)
        stack.callback(trino, "DROP SCHEMA iceberg." + db)
        trino(f"CREATE TABLE {table} ({COLUMNS}) WITH "
              "(format='PARQUET', format_version=3, partitioning=ARRAY['grp'])")
        stack.callback(trino, "DROP TABLE " + table)
        trino(f"INSERT INTO {table} SELECT {PROJECTION} FROM {src}")
        prefix, _, enrollment = scoped.catalog_identity(db)
        md = enrollment["metadata"]
        pin = md["current-snapshot-id"]
        pinned = f"{table} FOR VERSION AS OF {pin}"
        n, low, high = map(int, trino(f"SELECT count(*), min(grp) FILTER (WHERE grp>=0), max(grp) FROM {pinned}").split())
        assert n == source_rows and low < high and md["format-version"] == 3
        middle = (low + high) // 2
        catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
        port, requests = stack.enter_context(fdw.observe_object_store(tcp_nodelay=True))
        storage = f"http://127.0.0.1:{port}"
        sql(db, f"""CREATE EXTENSION lakehouse;
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{catalog}', catalog_prefix '{prefix}', warehouse 'smoke', s3_endpoint '{storage}',
                s3_region 'us-east-1', storage_root '{md["location"]}', expected_table_uuid '{md["table-uuid"]}');
            CREATE USER MAPPING FOR {role} SERVER enrolled OPTIONS
                (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
            CREATE FOREIGN TABLE published({COLUMNS}) SERVER enrolled OPTIONS (table '{db}.events', snapshot_id '{pin}');
            GRANT SELECT ON published TO {role}; GRANT USAGE ON FOREIGN SERVER enrolled TO {role};""")
        binding = {"catalog_endpoint": catalog, "catalog_prefix": prefix, "object_endpoint": storage,
                   "storage_root": md["location"], "table_uuid": md["table-uuid"]}
        reader.enroll_managed_reader(db, role, binding, COLUMNS, md["current-schema-id"], md["default-spec-id"], pin)
        admin_conn = stack.enter_context(closing(psycopg2.connect(dbname=db)))
        admin_conn.autocommit = True
        admin = stack.enter_context(admin_conn.cursor())

        # Derive exact coverage from pinned Trino rows and their physical file paths.
        layout = {}
        for line in trino(f'SELECT DISTINCT grp, "$path" FROM {pinned}').splitlines():
            group, path = line.split("\t")
            layout.setdefault(int(group), set()).add("/" + path.removeprefix("s3://"))
        all_files = set.union(*layout.values())
        admin.execute("""SELECT name, setting FROM pg_settings WHERE name IN (
            'lakehouse.cache_enabled', 'lakehouse.reuse_metadata', 'lakehouse.reuse_max_bytes',
            'lakehouse.read_window_growth',
            'lakehouse.file_open_concurrency', 'lakehouse.file_open_server_limit',
            'lakehouse.read_coalescing', 'lakehouse.skip_file_head',
            'lakehouse.transport_pool') ORDER BY name""")
        policy = dict(admin.fetchall())
        module = Path(subprocess.check_output(["pg_config", "--pkglibdir"], text=True).strip()) / "lakehouse.so"
        with module.open("rb") as binary:
            module_sha = file_digest(binary, "sha256").hexdigest()
        receipt = {"scale": scale, "rounds": rounds, "proxy_tcp_nodelay": True,
                   "effective_scan_settings": {"max_parallel_workers_per_gather": 0, "jit": "off",
                                               "telemetry": "on", "telemetry_storage_attempts": "on"},
                   "script_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
                   "local_client_install_module_sha256": module_sha, "reader_settings": policy,
                   "v3_schema_id": md["current-schema-id"], "v3_spec_id": md["default-spec-id"],
                   "source": f"{namespace}.catalog_sales", "source_uuid": source["table-uuid"],
                   "source_pin": str(source_pin), "v3_uuid": md["table-uuid"], "v3_pin": str(pin),
                   "source_rows": n, "v3_files": len(all_files), "identity_values": len(layout),
                   "postgres": sql(db, "SHOW server_version"),
                   "extension": sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'"),
                   "trino": trino("SELECT version()"), "shapes": {}}
        for name, lo, hi in (("one_band", middle, middle), ("five_bands", middle-2, middle+2),
                             ("all_bands", min(layout), max(layout))):
            predicate = f"grp = {lo}" if lo == hi else f"grp BETWEEN {lo} AND {hi}"
            expected = reference(f"(SELECT {PROJECTION} FROM {src}) AS projected", predicate)
            assert expected == reference(pinned, predicate)
            selected = set.union(*(files for key, files in layout.items() if lo <= key <= hi))
            if name == "all_bands":
                assert selected == all_files and sum(row[2] for row in expected) == n
            else:
                assert 0 < len(selected) < len(all_files)
            info = {"predicate": predicate, "selected_rows": sum(row[2] for row in expected),
                    "result_groups": len(expected), "selected_files": len(selected),
                    "result_sha256": sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest(),
                    "plans": {}, "samples": []}
            receipt["shapes"][name] = info
            for arm in ARMS:
                info["plans"][arm] = sample(db, role, arm, predicate, expected, requests,
                                             all_files if arm == "managed_off" else selected, admin, explain=True)
            for i, order in enumerate(permutations(ARMS)):
                if i >= rounds:
                    break
                for arm in order:
                    run = sample(db, role, arm, predicate, expected, requests,
                                 all_files if arm == "managed_off" else selected, admin)
                    info["samples"].append({"round": i + 1, "arm": arm, **run})
                print(f"{scale} {name} completed round {i + 1}", flush=True)
            info["medians"] = {arm: {key: median(s[key] for s in info["samples"] if s["arm"] == arm)
                                      for key in ("client_ms", "server_ms", "storage_attempts", "bytes", "parquet_files")}
                               for arm in ARMS}
        return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=SOURCES, required=True)
    parser.add_argument("--source-pin", type=int, help="use this retained catalog_sales snapshot (default: current)")
    parser.add_argument("--rounds", type=int, choices=range(1, 7), default=6)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = qualify(args.scale, args.rounds, args.source_pin)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
