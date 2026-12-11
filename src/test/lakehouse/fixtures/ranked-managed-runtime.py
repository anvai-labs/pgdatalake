"""Run original ranked q9 with only reason on a managed v3 cut."""

import argparse
from collections import defaultdict
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from psycopg2 import connect, sql

ranked = import_module("ranked-managed-projection")
scale = ranked.scale
TABLES = ("reason", "store_sales")
CANDIDATE = "reason"


def metadata(namespace, table, pins):
    prefix, _, load = scale.scoped.catalog_identity(namespace, table)
    md = load["metadata"]
    pin = pins.get(table, md["current-snapshot-id"])
    (snapshot,) = [s for s in md["snapshots"] if s["snapshot-id"] == pin]
    (schema,) = [s for s in md["schemas"] if s["schema-id"] == md["current-schema-id"]]
    return prefix, md, pin, snapshot, schema["fields"]


def descriptor(fields, *, trino=False):
    return sql.SQL(", ").join(
        sql.SQL("{} {}").format(
            sql.Identifier(field["name"]),
            sql.SQL("varchar") if trino and field["type"] == "string" else ranked.sql_type(field["type"]),
        )
        for field in fields
    )


def foreign(cur, role, namespace, name, binding, storage, catalog):
    prefix, md, pin, _, fields = binding
    server = sql.Identifier("source_" + name)
    cur.execute(
        sql.SQL(
            "CREATE SERVER {} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
            "(endpoint {}, catalog_prefix {}, warehouse 'smoke', s3_endpoint {}, "
            "s3_region 'us-east-1', storage_root {}, expected_table_uuid {})"
        ).format(
            server,
            sql.Literal(catalog),
            sql.Literal(prefix),
            sql.Literal(storage),
            sql.Literal(md["location"]),
            sql.Literal(md["table-uuid"]),
        )
    )
    cur.execute(
        sql.SQL(
            "CREATE USER MAPPING FOR {} SERVER {} OPTIONS "
            "(s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password')"
        ).format(sql.Identifier(role), server)
    )
    cur.execute(
        sql.SQL("CREATE FOREIGN TABLE source.{} ({}) SERVER {} OPTIONS (table {}, snapshot_id {})").format(
            sql.Identifier(name),
            descriptor(fields),
            server,
            sql.Literal(f"{namespace}.{name}"),
            sql.Literal(str(pin)),
        )
    )
    cur.execute(sql.SQL("GRANT USAGE ON FOREIGN SERVER {} TO {}").format(server, sql.Identifier(role)))


def origin_path(url):
    return unquote(urlsplit(url).path)


def request_scope(requests, roots):
    scale.capture(requests)
    by_table = defaultdict(list)
    for request in requests:
        path = origin_path(request[2])
        (owner,) = [name for name, root in roots.items() if path.startswith(root)]
        by_table[owner].append(request)
    return {
        "statement": scale.io_totals(requests),
        "tables": {
            name: {
                "all": scale.io_totals(parts),
                "parquet": scale.io_totals([r for r in parts if origin_path(r[2]).endswith(".parquet")]),
                "request_sha256": ranked.scale_hash(
                    sorted((r[1], origin_path(r[2]), r[3] or "", r[4], r[6]) for r in parts)
                ),
            }
            for name, parts in sorted(by_table.items())
        },
    }


def run(db, role, statement, requests, roots, mixed=False, explain=False):
    with closing(connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        cur.execute("SELECT count(*) FROM lakehouse.query_stats")
        (before,) = cur.fetchone()
        cur.execute("SET statement_timeout='180s'")
        cur.execute("SET lakehouse.stats_source=recorded")
        cur.execute("SET lakehouse.read_window_growth=budgeted")
        cur.execute("SET search_path TO mixed, source" if mixed else "SET search_path TO source")
        scale.configure_reader(cur, role, "managed_on")
        requests.clear()
        cur.execute(("EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON, TIMING OFF) " if explain else "") + statement)
        rows = cur.fetchall()
        types = [column.type_code for column in cur.description]
        io = request_scope(requests, roots)
        if not explain:
            cur.execute("RESET ROLE")
            cur.execute("SELECT count(*) FROM lakehouse.query_stats")
            assert cur.fetchone()[0] == before + 1
            cur.execute(
                "SELECT reader_event, userid=%s::regrole::oid FROM lakehouse.query_stats ORDER BY captured_at DESC LIMIT 1",
                (role,),
            )
            event, correct_role = cur.fetchone()
            storage = event["storage"]["scoped_s3"]
            assert (
                correct_role and storage["intervals_complete"] and not storage["parallel_workers_included"]
            )
            assert storage["attempts"] == len(requests)
            ops = storage["operations"]
            assert ops["whole_get"]["http_2xx"] + ops["range_get"]["http_2xx"] == io["statement"]["gets"]
            assert ops["head"]["http_2xx"] == io["statement"]["heads"]
            io["telemetry"] = {"coverage": event["coverage"], "attempts": storage["attempts"]}
        return rows, types, io


@contextmanager
def fixture_db(db, role, module_sha):
    with ExitStack() as stack:
        scale.sql("postgres", "CREATE ROLE " + role)
        stack.callback(scale.sql, "postgres", "DROP ROLE " + role)
        scale.sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(scale.sql, "postgres", "DROP DATABASE " + db)
        admin = stack.enter_context(closing(connect(dbname=db)))
        admin.autocommit = True
        cur = stack.enter_context(admin.cursor())
        server = ranked.latency.server_identity(cur, module_sha, {})
        yield cur, server


def attach(cur, db, role, namespace, bindings, binding, columns, md, pin, storage, catalog):
    cur.execute(
        f"CREATE EXTENSION lakehouse; CREATE SCHEMA source; CREATE SCHEMA mixed; "
        f"GRANT USAGE ON SCHEMA source, mixed TO {role};"
    )
    for name, source_binding in bindings.items():
        foreign(cur, role, namespace, name, source_binding, storage, catalog)
    cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA source TO {role}")
    scale.reader.enroll_managed_reader(
        db, role, binding, columns, md["current-schema-id"], md["default-spec-id"], pin
    )
    cur.execute(f"ALTER TABLE managed SET SCHEMA mixed; ALTER TABLE mixed.managed RENAME TO {CANDIDATE}")


def qualify(scale_name, pins, module_sha, before_port, before_sha):
    namespace = scale.SOURCES[scale_name]
    bindings = {table: metadata(namespace, table, pins) for table in TABLES}
    assert all(entry[1]["format-version"] == 2 for entry in bindings.values())
    _, _, candidate_pin, _, fields = bindings[CANDIDATE]
    assert all(field["type"] in {"boolean", "int", "long", "string"} for field in fields)
    source = f"iceberg.{namespace}.{CANDIDATE} FOR VERSION AS OF {candidate_pin}"
    statement = (ranked.suite / "queries99/query9.sql").read_text()
    db = "ranked_runtime_" + uuid4().hex[:12]
    role = db + "_reader"
    table = f"iceberg.{db}.events"
    with ExitStack() as stack:
        cur, server = stack.enter_context(fixture_db(db, role, module_sha))
        columns = descriptor(fields).as_string(cur)
        scale.trino("CREATE SCHEMA iceberg." + db)
        stack.callback(scale.trino, "DROP SCHEMA iceberg." + db)
        trino_columns = descriptor(fields, trino=True).as_string(cur)
        scale.trino(f"CREATE TABLE {table} ({trino_columns}) WITH (format='PARQUET', format_version=3)")
        stack.callback(scale.trino, "DROP TABLE " + table)
        scale.trino(f"INSERT INTO {table} SELECT * FROM {source}")
        prefix, md, pin, snapshot, copy_fields = metadata(db, "events", {})
        assert md["format-version"] == 3
        assert descriptor(copy_fields).as_string(cur) == columns
        assert int(snapshot["summary"].get("total-delete-files", 0)) == 0
        copy = f"{table} FOR VERSION AS OF {pin}"
        for a, b in ((source, copy), (copy, source)):
            assert (
                scale.trino(f"SELECT count(*) FROM (SELECT * FROM {a} EXCEPT ALL SELECT * FROM {b})") == "0"
            )
        port, requests = stack.enter_context(scale.fdw.observe_object_store(tcp_nodelay=True))
        storage = f"http://127.0.0.1:{port}"
        catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
        binding = {
            "catalog_endpoint": catalog,
            "catalog_prefix": prefix,
            "object_endpoint": storage,
            "storage_root": md["location"],
            "table_uuid": md["table-uuid"],
        }
        attach(cur, db, role, namespace, bindings, binding, columns, md, pin, storage, catalog)
        roots = {
            name: "/" + m["location"].removeprefix("s3://").rstrip("/") + "/"
            for name, (_, m, _, _, _) in bindings.items()
        }
        roots["managed_copy"] = "/" + md["location"].removeprefix("s3://").rstrip("/") + "/"
        expected, expected_types, reference = run(db, role, statement, requests, roots)
        actual, types, mixed = run(db, role, statement, requests, roots, mixed=True)
        assert actual and actual == expected and types == expected_types
        # Use the same v3 copy and signed endpoint on both server installations.
        with ranked.latency.at_port(before_port), fixture_db(db, role, before_sha) as (old_cur, old_server):
            assert old_server["cluster"] != server["cluster"] and before_sha != module_sha
            attach(old_cur, db, role, namespace, bindings, binding, columns, md, pin, storage, catalog)
            old_cur.execute("SET search_path TO mixed,source")
            scale.configure_reader(old_cur, role, "managed_on")
            requests.clear()
            old_cur.execute("EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) " + statement)
            (prior_node,) = scale.scan_node(old_cur.fetchone()[0][0]["Plan"], CANDIDATE)
            assert not requests and prior_node["Custom Plan Provider"] == "LakehouseManagedScan"
            assert "Lakehouse Cut Projection Candidate Columns" not in prior_node
            old_rows, old_types, old = run(db, role, statement, requests, roots, mixed=True)
            assert old_rows == actual and old_types == types
        assert old["tables"]["store_sales"] == mixed["tables"]["store_sales"]
        explanation, _, explain_io = run(db, role, statement, requests, roots, mixed=True, explain=True)
        (explain,) = explanation[0][0]
        (node,) = scale.scan_node(explain["Plan"], CANDIDATE)
        assert node["Node Type"] == "Custom Scan" and node["Actual Loops"] >= 1, node
        assert (
            node["Lakehouse Cut Projection Candidate Columns"]
            == node["Lakehouse Cut Projected Columns Applied"]
            == 1
        ), node
        for io in (mixed, explain_io):
            assert set(io["tables"]) == set(TABLES) - {CANDIDATE} | {"managed_copy"}
        assert set(reference["tables"]) == set(TABLES)
        return {
            "scale": scale_name,
            "query": "q9",
            "query_sha256": sha256(statement.encode()).hexdigest(),
            "fixture_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
            "server": server,
            "previous_server": old_server,
            "previous_managed": old,
            "previous_planned_reason": prior_node,
            "source": {
                name: {"schema": namespace, "uuid": m["table-uuid"], "pin": str(p)}
                for name, (_, m, p, _, _) in bindings.items()
            },
            "copy": {
                "source_relation": CANDIDATE,
                "uuid": md["table-uuid"],
                "pin": str(pin),
                "columns": len(fields),
                "rows": int(snapshot["summary"]["total-records"]),
                "full_copy_matches": True,
            },
            "result": {
                "rows": len(actual),
                "type_oids": types,
                "values": [[str(v) if v is not None else None for v in row] for row in actual],
                "sha256": sha256(json.dumps(actual, default=str).encode()).hexdigest(),
            },
            "reference": reference,
            "mixed": mixed,
            "mixed_explain_io": explain_io,
            "mixed_explain": explain,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument(
        "--pins", type=json.loads, default={}, help="optional retained source snapshot IDs by table"
    )
    parser.add_argument("--module-sha256", required=True)
    parser.add_argument("--before-port", required=True, type=int)
    parser.add_argument("--before-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    args.output.write_text(
        json.dumps(
            qualify(args.scale, args.pins, args.module_sha256, args.before_port, args.before_sha256),
            indent=2,
        )
        + "\n"
    )
