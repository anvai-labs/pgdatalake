#!/usr/bin/env python3
"""Replay budgeted and ordinary windows on a signed pinned projection."""

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
from time import monotonic
from urllib.parse import parse_qs, quote, urlsplit

import boto3
from botocore.config import Config
import psycopg2
from psycopg2 import sql

from pinned_receipt import result_digest
from signed_scan_fixture import (
    ROOT,
    RecordedOrigins,
    admission,
    catalog,
    col_type,
    options,
    set_guc,
    wire,
)

READ_OPERATIONS = ("range_get", "whole_get", "head", "list")


class ScanOrigins(RecordedOrigins):
    """Track API operations and ranges independently of logical counters."""

    def __init__(self, client, catalog_url):
        super().__init__(client, catalog_url)
        self.calls = Counter()
        self.outcomes = Counter()
        self.body_bytes = Counter()
        self.max_parquet_range_bytes = 0
        self.whole_parquet_gets = 0

    def object(self, method, path, headers):
        route = urlsplit(path)
        parquet = route.path.endswith(".parquet")
        if method == "GET" and (
            "/" not in route.path.strip("/") or "list-type" in parse_qs(route.query)
        ):
            operation = "list"
        elif method == "GET":
            operation = "range_get" if headers.get("Range") else "whole_get"
        else:
            operation = method.lower()
        whole_parquet = parquet and operation == "whole_get"
        with self.counts_lock:
            self.calls[operation] += 1
            self.whole_parquet_gets += whole_parquet
        if whole_parquet:
            # Fail the experiment before fetching a complete Parquet object.
            status, response_headers, body = 403, [], b""
        else:
            status, response_headers, body = super().object(method, path, headers)
        with self.counts_lock:
            self.outcomes[str(status)] += 1
            self.body_bytes[operation] += len(body)
            if parquet and operation == "range_get":
                self.max_parquet_range_bytes = max(self.max_parquet_range_bytes, len(body))
        return status, response_headers, body

    def reset(self):
        self.calls.clear()
        self.outcomes.clear()
        self.body_bytes.clear()
        self.catalog_attempts = 0
        self.max_parquet_range_bytes = 0
        self.whole_parquet_gets = 0


def setup_table(cur, args, origins, catalog_url, object_url, evidence):
    prefix = catalog(
        args.catalog_url, "/v1/config?warehouse=" + quote(args.warehouse, safe="")
    )["defaults"]["prefix"]
    ns = quote(args.namespace, safe="")
    doc = catalog(
        args.catalog_url,
        f'/v1/{quote(prefix, safe="")}/namespaces/{ns}/tables/store_sales',
    )
    meta = doc["metadata"]
    pin = evidence["pin"]
    snap = next(
        s for s in meta["snapshots"] if str(s["snapshot-id"]) == str(pin["snapshot_id"])
    )
    schema = next(s for s in meta["schemas"] if s["schema-id"] == snap["schema-id"])
    assert meta["table-uuid"] == pin["uuid"]
    assert int(snap["summary"]["total-data-files"]) == pin["file_count"]
    assert int(snap["summary"]["total-records"]) == pin["physical_rows"]
    assert set(map(tuple, evidence["fields"])) <= {
        (f["name"], f["id"], f["type"]) for f in schema["fields"]
    }
    location = urlsplit(meta["location"])
    origins.roots.append("/" + location.netloc + location.path.rstrip("/") + "/")
    cfg = dict(
        endpoint=catalog_url,
        s3_endpoint=object_url,
        warehouse=args.warehouse,
        expected_table_uuid=pin["uuid"],
        storage_root=meta["location"],
        catalog_prefix=prefix,
        s3_region=args.region,
    )
    cur.execute(
        sql.SQL(
            "CREATE SERVER sales FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS ({})"
        ).format(options(cfg))
    )
    cur.execute(
        """CREATE USER MAPPING FOR CURRENT_USER SERVER sales
                   OPTIONS (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret')"""
    )
    types = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(f["name"]), sql.SQL(col_type(f["type"])))
        for f in schema["fields"]
    )
    cur.execute(
        sql.SQL(
            "CREATE FOREIGN TABLE bench.store_sales ({}) SERVER sales OPTIONS ({})"
        ).format(
            types,
            options(
                dict(
                    table=f"{args.namespace}.store_sales",
                    snapshot_id=pin["snapshot_id"],
                )
            ),
        )
    )


def measure(cur, origins, mode, statement):
    set_guc(cur, "lakehouse.read_window_growth", mode)
    cur.execute("SELECT lakehouse.origin_stats_reset()")
    origins.reset()
    start = monotonic()
    cur.execute(statement)
    rows = cur.fetchall()
    elapsed = monotonic() - start
    origin = wire(cur)
    cur.execute("""SELECT reader_event FROM lakehouse.query_stats
                   WHERE reader_event IS NOT NULL ORDER BY captured_at DESC LIMIT 1""")
    scans = cur.fetchone()[0]["scans"]
    assert len(scans) == 1 and scans[0]["policy"]["read_window"] == mode
    assert all(
        status in ("200", "206") for status in origins.outcomes
    ), origins.outcomes
    assert not origins.calls["list"] and not origins.whole_parquet_gets
    attempts = {operation: origins.calls[operation] for operation in READ_OPERATIONS}
    print(mode, f"{elapsed:.3f}s", attempts, flush=True)
    return dict(
        mode=mode,
        seconds=elapsed,
        typed_digest=result_digest(rows)[1],
        row_count=len(rows),
        api_attempts=attempts,
        api_outcomes=dict(origins.outcomes),
        whole_parquet_gets=origins.whole_parquet_gets,
        catalog_attempts=origins.catalog_attempts,
        logical_origin=origin,
        body_bytes=sum(origins.body_bytes.values()),
        max_parquet_range_bytes=origins.max_parquet_range_bytes,
        scan=scans[0],
    )


def verify_results(result, evidence):
    field_count = len(evidence["fields"])
    for observations in (result["first"], result["complete"]):
        a, b = observations
        assert a["typed_digest"] == b["typed_digest"]
        assert a["scan"]["groups"] == b["scan"]["groups"]
        assert all(r["scan"]["projected_fields"] == field_count for r in observations)
    a, b = result["first"]
    assert a["row_count"] == b["row_count"] == 1
    assert a["api_attempts"] == b["api_attempts"] and a["body_bytes"] == b["body_bytes"]
    expected = {(r["typed_digest"], r["row_count"]) for r in evidence["complete"]}
    assert len(expected) == 1, "archived complete projections disagree"
    for observation in result["complete"]:
        assert (observation["typed_digest"], observation["row_count"]) in expected, (
            "complete projection differs from the pinned receipt"
        )
        assert observation["scan"]["files"]["opened"] == evidence["pin"]["file_count"]


def run(args, origins, evidence):
    module = next(args.pg_prefix.glob("lib/**/postgresql/lakehouse.so"))
    cols = [column for column, _, _ in evidence["fields"]]
    projections = ", ".join(cols)
    aggregates = ", ".join(f"count({c}), sum({c})" for c in cols)
    complete = f"SELECT {aggregates} FROM bench.store_sales"
    first = f"SELECT {projections} FROM bench.store_sales LIMIT 1"
    result = dict(
        scale=args.scale,
        pin=evidence["pin"],
        fields=evidence["fields"],
        module_sha256=hashlib.sha256(module.read_bytes()).hexdigest(),
        scope=dict(
            cache="off",
            file_open_width=1,
            parallel_workers=0,
            coverage="complete projection, no row-group filter",
        ),
        complete_sql=complete,
        first_sql=first,
        first=[],
        complete=[],
    )
    with admission.cluster(args.pg_prefix / "bin", module, 4) as pg, admission.recorder(
        origins.catalog, record_all_methods=True
    ) as catalog_url, admission.recorder(
        origins.object, record_all_methods=True
    ) as object_url, closing(
        psycopg2.connect(
            host=pg("SHOW unix_socket_directories"),
            port=5432,
            dbname="postgres",
            user="postgres",
        )
    ) as db, db.cursor() as cur:
        db.autocommit = True
        cur.execute("""CREATE EXTENSION lakehouse; CREATE SCHEMA bench;
          SET lakehouse.telemetry=on; SET lakehouse.telemetry_plan_rows=on;
          SET jit=off; SET max_parallel_workers_per_gather=0;
          SET lakehouse.cache_enabled=off; SET lakehouse.read_coalescing=off;
          SET lakehouse.parquet_range_gap_bytes=0;
          SET lakehouse.parquet_whole_group_threshold_bps=10000;
          SET lakehouse.file_open_concurrency=1; SET lakehouse.join_key_pruning=off;
          SET lakehouse.parallel_small_ranges=off; SET statement_timeout='480s'""")
        setup_table(cur, args, origins, catalog_url, object_url, evidence)
        for mode in ("auto", "budgeted"):
            result["first"].append(measure(cur, origins, mode, first))
        for mode in ("auto", "budgeted"):
            result["complete"].append(measure(cur, origins, mode, complete))
        verify_results(result, evidence)
    return result


def main():
    if not __debug__:
        raise RuntimeError("receipt validation requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scale", choices=("sf1", "sf10"))
    parser.add_argument("--catalog-url", required=True)
    parser.add_argument("--object-endpoint", required=True)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--mapping-dsn", required=True)
    parser.add_argument("--mapping-server", required=True)
    parser.add_argument("--pg-prefix", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.catalog_url = args.catalog_url.rstrip("/")
    args.pg_prefix = args.pg_prefix.resolve()
    with closing(
        psycopg2.connect(
            args.mapping_dsn, options="-c default_transaction_read_only=on"
        )
    ) as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT o.option_name,o.option_value FROM pg_user_mappings m,
          LATERAL pg_options_to_table(m.umoptions) o WHERE m.srvname=%s
          AND m.usename=current_user AND o.option_name IN ('s3_access_key','s3_secret_key')""",
            (args.mapping_server,),
        )
        mapping = dict(cur.fetchall())
    client = boto3.client(
        "s3",
        endpoint_url=args.object_endpoint,
        region_name=args.region,
        aws_access_key_id=mapping["s3_access_key"],
        aws_secret_access_key=mapping["s3_secret_key"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"total_max_attempts": 1},
            connect_timeout=5,
            read_timeout=15,
        ),
    )
    path = (
        ROOT
        / "specs/lakehouse/modules/fixtures/tpcds-join-cardinality/budgeted-window-qualification.json"
    )
    evidence = json.loads(path.read_text())["signed_scans"][args.scale]
    result = run(args, ScanOrigins(client, args.catalog_url), evidence)
    args.out.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
