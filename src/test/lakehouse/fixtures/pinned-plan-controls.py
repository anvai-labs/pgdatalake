"""Diagnose managed join projection and scoped planning statistics on pinned SF fixtures."""

import argparse
import csv
import json
import os
import re
from collections import defaultdict
from contextlib import ExitStack, closing
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

from psycopg2 import connect, sql

q15 = import_module("sf10-q15-plan")
runtime = q15.runtime
ranked = q15.ranked
scale = q15.scale
FACTS = {"store_sales": "ss", "catalog_sales": "cs"}
SCANS = {15: q15.TABLES, 35: ("catalog_sales", "date_dim", "item")}


def capture(
    db,
    admin,
    role,
    requests,
    roots,
    statement,
    expected,
    tables,
    face,
    schema,
    workers,
    *,
    pruning="on",
):
    args = SimpleNamespace(face=face, disable_nestloop=False, timeout=300, temp_gib=16)
    with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        receipt = q15.measure(
            args,
            cur,
            admin,
            role,
            statement,
            requests,
            roots,
            expected,
            tables=tables,
            schema=schema,
            workers=workers,
            pruning=pruning,
        )
    receipt["sql_sha256"] = sha256(statement.encode()).hexdigest()
    return receipt


def managed(db, admin, role, requests, roots, *, pruning_control=False):
    # Each signed remainder has one bucket. NULL maps to the zero bucket.
    admin.execute("CREATE TABLE buckets (bucket bigint PRIMARY KEY)")
    admin.execute("INSERT INTO buckets SELECT generate_series(-15,15)")
    admin.execute("ANALYZE buckets")
    admin.execute(sql.SQL("GRANT SELECT ON buckets TO {}").format(sql.Identifier(role)))
    results = {}
    for table, prefix in FACTS.items():
        base = f"SELECT count(*),sum({prefix}_item_sk),sum({prefix}_quantity) AS qty FROM {table}"
        joined = (
            base + f" JOIN public.buckets ON bucket=coalesce({prefix}_item_sk % 16, 0)"
        )
        reference = capture(
            db, admin, role, requests, roots, base, None, (table,), "fdw", "source", 0
        )
        assert reference["status"] == "captured"
        expected = (reference["rows"], reference["sha256"])
        results[table] = {"reference": reference}
        arms = (
            (("default", joined, None), ("off", joined, "off"))
            if pruning_control
            else (("single", base, "on"), ("join", joined, "on"))
        )
        for name, statement, pruning in arms:
            r = capture(
                db,
                admin,
                role,
                requests,
                roots,
                statement,
                expected,
                (table,),
                "managed",
                "public",
                0,
                pruning=pruning,
            )
            assert r["status"] == "matched" and r["type_oids"] == reference["type_oids"]
            nodes = list(ranked.nodes(r["explain"]["Plan"]))
            (fact,) = [n for n in nodes if n.get("Relation Name") == table]
            assert fact["Actual Loops"] == 1 and fact["Actual Rows"] > 0
            if pruning_control:
                assert fact["Alias"] == table and fact["Schema"] == "public"
                assert fact["Node Type"] == (
                    "Custom Scan" if name == "default" else "Seq Scan"
                )
                assert r["settings"]["lakehouse.rowgroup_pruning"] == (
                    "on" if name == "default" else "off"
                )
                assert r["pruning_source"] == (
                    "default" if name == "default" else "session"
                )
            if name in {"single", "default"}:
                assert fact["Lakehouse Cut Projection Candidate Columns"] == 2
                assert fact["Lakehouse Cut Projected Columns Applied"] == 2
            assert any(n.get("Join Type") == "Inner" for n in nodes) == (
                name != "single"
            )
            (event,) = r["reader_events"]
            coverage = event["coverage"]["managed_published"]
            assert (
                coverage["row_groups_examined"] > 0
                and coverage["row_groups_pruned"] == 0
            )
            assert (
                event["storage"]["scoped_s3"]["attempts"]
                == r["observed_io"]["statement"]["gets"]
                + r["observed_io"]["statement"]["heads"]
            )
            results[table][name] = r
        two = [
            results[table][k]["reader_events"][0]["coverage"]["managed_published"]
            for k, _, _ in arms
        ]
        if pruning_control:
            assert (
                results[table]["default"]["sql_sha256"]
                == results[table]["off"]["sql_sha256"]
            )
        for key in ("file_opens", "row_groups_examined"):
            assert two[0][key] == two[1][key]
        # Both managed aggregates have now matched this FDW result.
        reference["status"] = "matched"
    return results


def attach_stats_control(admin, owner, role, namespace, bindings):
    admin.execute(
        sql.SQL("CREATE SCHEMA sampled AUTHORIZATION {}").format(sql.Identifier(owner))
    )
    admin.execute(
        sql.SQL("GRANT USAGE ON SCHEMA sampled TO {}").format(sql.Identifier(role))
    )
    for name, (_, _, pin, _, fields) in bindings.items():
        server = sql.Identifier("source_" + name)
        admin.execute(
            sql.SQL("GRANT USAGE ON FOREIGN SERVER {} TO {}").format(
                server, sql.Identifier(owner)
            )
        )
        # Both mappings use the disposable fixture credential and the same UUID-scoped server.
        admin.execute(
            sql.SQL(
                "CREATE USER MAPPING FOR {} SERVER {} OPTIONS "
                "(s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password')"
            ).format(sql.Identifier(owner), server)
        )
        admin.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(owner)))
        admin.execute(
            sql.SQL(
                "CREATE FOREIGN TABLE sampled.{} ({}) SERVER {} OPTIONS (table {}, snapshot_id {})"
            ).format(
                sql.Identifier(name),
                runtime.descriptor(fields),
                server,
                sql.Literal(f"{namespace}.{name}"),
                sql.Literal(str(pin)),
            )
        )
        admin.execute("RESET ROLE")
    admin.execute(
        sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA sampled TO {}").format(
            sql.Identifier(role)
        )
    )


def parquet_ranges(requests, roots):
    """Count repeated Parquet byte offsets across the entire statement, per object."""
    files = defaultdict(lambda: defaultdict(list))
    one_byte = defaultdict(int)
    for _, method, url, byte_range, status, signed, size in requests:
        path = runtime.origin_path(url)
        if method != "GET" or not path.endswith(".parquet"):
            continue
        (table,) = [name for name, root in roots.items() if path.startswith(root)]
        assert signed and size > 0
        if status == 206:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
            assert match, byte_range
            start = int(match[1])
            assert not match[2] or start + size - 1 <= int(match[2])
        else:
            assert status == 200
            start = 0
        files[table][path].append((start, start + size))
        one_byte[table] += size == 1
    totals = {}
    for table, objects in files.items():
        delivered = unique = 0
        for intervals in objects.values():
            end = 0
            for start, stop in sorted(intervals):
                delivered += stop - start
                unique += max(0, stop - max(end, start))
                end = max(end, stop)
        totals[table] = {
            "objects": len(objects),
            "delivered_bytes": delivered,
            "unique_bytes": unique,
            "repeated_bytes": delivered - unique,
            "one_byte_gets": one_byte[table],
        }
    return totals


def statistics(
    db, admin, owner, role, requests, roots, census, pairs, *, worker_control=False
):
    admin.execute("SET lakehouse.analyze_budget_mb=64")
    admin.execute("SET statement_timeout='300s'")
    admin.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(owner)))
    maintenance = {}
    for table in q15.TABLES:
        requests.clear()
        start = monotonic()
        admin.execute(sql.SQL("ANALYZE sampled.{}").format(sql.Identifier(table)))
        elapsed = monotonic() - start
        maintenance[table] = {
            "elapsed_s": elapsed,
            "io": runtime.request_scope(tuple(requests), roots),
        }
        assert set(maintenance[table]["io"]["tables"]) == {table}
    admin.execute("RESET ROLE")
    admin.execute(
        "SELECT n.nspname,c.relname,c.reltuples,c.relpages FROM pg_class c "
        "JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('source','sampled') "
        "AND c.relkind='f' ORDER BY 1,2"
    )
    inventory = admin.fetchall()
    assert len(inventory) == 2 * len(q15.TABLES)
    assert all(
        rows > 0 if schema == "sampled" else rows < 0
        for schema, _, rows, _ in inventory
    )
    admin.execute(
        "SELECT n.nspname,c.relname,count(s.staattnum) FROM pg_class c "
        "JOIN pg_namespace n ON n.oid=c.relnamespace LEFT JOIN pg_statistic s ON "
        "s.starelid=c.oid AND NOT s.stainherit WHERE n.nspname IN ('source','sampled') "
        "AND c.relkind='f' GROUP BY 1,2 ORDER BY 1,2"
    )
    column_counts = admin.fetchall()
    assert len(column_counts) == len(inventory)
    assert all(
        count > 0 if schema == "sampled" else count == 0
        for schema, _, count in column_counts
    )
    results = {}
    with (ranked.archive.parent / "sf10-gap/cohorts.csv").open() as src:
        oracle = {int(row["q"]): row for row in csv.DictReader(src)}
    for q in (15,) if worker_control else SCANS:
        tables = SCANS[q]
        statement = (ranked.suite / f"queries99/query{q}.sql").read_text()
        assert (
            sha256(statement.encode()).hexdigest()
            == census["queries"][str(q)]["sql_sha256"]
        )
        row = oracle[q]
        expected = int(row["pg_rows"]), row["pg_digest"]
        assert row["pg_status"] == row["duck_status"] == "ok" and expected == (
            int(row["duck_rows"]),
            row["duck_digest"],
        )
        runs = []
        for i in range(pairs):
            if worker_control:
                arms = [("sampled", (i + offset) % 3) for offset in range(3)]
            else:
                arms = [("source", 2), ("sampled", 2)]
                if i % 2:
                    arms.reverse()
            for schema, workers in arms:
                r = capture(
                    db,
                    admin,
                    role,
                    requests,
                    roots,
                    statement,
                    expected,
                    tables,
                    "fdw",
                    schema,
                    workers,
                )
                if worker_control:
                    r["parquet_ranges"] = parquet_ranges(tuple(requests), roots)
                    for table, metrics in r["parquet_ranges"].items():
                        assert (
                            metrics["delivered_bytes"]
                            == r["observed_io"]["tables"][table]["parquet"][
                                "response_bytes"
                            ]
                        )
                runs.append({"schema": schema, **r})
            if any(r["status"] != "matched" for r in runs):
                break
        assert (
            len({tuple(r["type_oids"]) for r in runs if r["status"] == "matched"}) <= 1
        )
        results[str(q)] = runs
    return {
        "maintenance": maintenance,
        "analyze_budget_mib": 64,
        "local_statistics": inventory,
        "columns_with_stats": column_counts,
        "runs": results,
    }


def run(args):
    namespace = scale.SOURCES[args.scale]
    census = json.loads(
        (ranked.archive / f"managed-projection-screen-{args.scale}.json").read_text()
    )
    projection = args.experiment in {"projection", "pruning-default"}
    tables = FACTS if projection else q15.TABLES
    data = {n: runtime.metadata(namespace, n, {}) for n in tables}
    pins = {
        n: {"uuid": md["table-uuid"], "pin": str(pin)}
        for n, (_, md, pin, _, _) in data.items()
    }
    for n, pin in pins.items():
        assert all(census["pins"][n][k] == v for k, v in pin.items())
    roots = {
        n: "/" + md["location"].removeprefix("s3://").rstrip("/") + "/"
        for n, (_, md, _, _, _) in data.items()
    }
    db = "plan_control_" + uuid4().hex[:12]
    role, owner = db + "_reader", db + "_maintenance"
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    with ExitStack() as stack:
        if not projection:
            scale.sql("postgres", "CREATE ROLE " + owner)
            stack.callback(scale.sql, "postgres", "DROP ROLE " + owner)
        admin, server = stack.enter_context(
            runtime.fixture_db(db, role, args.module_sha256)
        )
        port, requests = stack.enter_context(
            scale.fdw.observe_object_store(tcp_nodelay=True)
        )
        storage = f"http://127.0.0.1:{port}"
        if projection:
            enrolled, _ = ranked.prepare(admin, namespace, role, catalog, storage)
            for n, pin in pins.items():
                assert all(enrolled[n][k] == v for k, v in pin.items())
        else:
            admin.execute("CREATE EXTENSION lakehouse")
        admin.execute("CREATE SCHEMA source")
        for n, b in data.items():
            runtime.foreign(admin, role, namespace, n, b, storage, catalog)
        admin.execute(
            sql.SQL("GRANT USAGE ON SCHEMA source TO {}").format(sql.Identifier(role))
        )
        admin.execute(
            sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA source TO {}").format(
                sql.Identifier(role)
            )
        )
        if projection:
            results = managed(
                db,
                admin,
                role,
                requests,
                roots,
                pruning_control=args.experiment == "pruning-default",
            )
        else:
            attach_stats_control(admin, owner, role, namespace, data)
            results = statistics(
                db,
                admin,
                owner,
                role,
                requests,
                roots,
                census,
                args.pairs,
                worker_control=args.experiment == "workers",
            )
    return {
        "experiment": args.experiment,
        "scale": args.scale,
        "pins": pins,
        "version": server["version"],
        "module_sha256": server["module_sha256"],
        "results": results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--experiment",
        choices=("statistics", "projection", "pruning-default", "workers"),
        required=True,
    )
    parser.add_argument("--scale", choices=("sf1", "sf10"), required=True)
    parser.add_argument("--pairs", type=int, choices=(1, 2, 3), default=3)
    parser.add_argument("--module-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or (
        args.experiment in {"statistics", "workers"} and args.scale != "sf10"
    ):
        parser.error(
            "assertions required; ranked statistics receipts use the SF10 oracle"
        )
    args.output.write_text(json.dumps(run(args), indent=2) + "\n")
