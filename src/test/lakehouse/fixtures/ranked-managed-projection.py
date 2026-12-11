"""EXPLAIN original ranked SQL against separately enrolled, catalog-pinned managed relations."""

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
import csv
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import re
from urllib.error import HTTPError
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from psycopg2 import connect, errors, sql

latency = import_module("managed-projection-latency")
scale = latency.scale
root = Path(__file__).resolve().parents[4]
suite = root / "scripts/perf/tpcds"
archive = root / "specs/lakehouse/modules/fixtures/tpcds-hotspots"


def nodes(node):
    yield node
    for child in node.get("Plans", []):
        yield from nodes(child)


def ranked_queries():
    with (archive / "sweeps.csv").open() as source:
        cohort = [row for row in csv.DictReader(source) if row["cohort"] == "ds3-auto"]
    ranks = ("seconds_rank", "requests_rank", "object_bytes_rank")
    selected = {}
    for row in cohort:
        values = {k: int(row[k]) if row[k] else None for k in ranks}
        if row["status"] != "ok" or any(v and v <= 20 for v in values.values()):
            selected[int(row["q"])] = {**values, "historical_status": row["status"]}
    assert len(cohort) == 103 and sum(r["status"] == "ok" for r in cohort) == 98
    with ZipFile(archive / "explain-and-runtime.zip") as z:
        verified = defaultdict(set)
        for member in z.namelist():
            if member.endswith("attempts.jsonl"):
                for line in z.read(member).splitlines():
                    attempt = json.loads(line)
                    if attempt.get("sql_sha256"):
                        verified[attempt["q"]].add(attempt["sql_sha256"])
        for q, entry in selected.items():
            statement = (suite / f"queries99/query{q}.sql").read_bytes()
            digest = sha256(statement).hexdigest()
            assert digest in verified[q], (q, "source differs from the archived replay")
            plan = json.loads(z.read(f"plans/query{q}.json"))["on"]["Plan"]
            entry["sql_sha256"] = digest
            entry["archived_fdw_scans"] = [
                [n.get("Relation Name"), n.get("Alias")]
                for n in nodes(plan)
                if n["Node Type"] == "Foreign Scan"
            ]
    return selected


def sql_type(ice_type):
    primitive = {"long": "bigint", "int": "integer", "string": "text", "date": "date"}
    if ice_type in primitive:
        return sql.SQL(primitive[ice_type])
    if re.fullmatch(r"decimal\(\d+,\s*\d+\)", ice_type):
        return sql.SQL(ice_type)
    raise ValueError(f"unqualified fixture type {ice_type}")


def prepare(cur, ns, role, catalog, storage):
    cur.execute("CREATE EXTENSION lakehouse")
    cur.execute(
        sql.SQL(
            "CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
            "(endpoint {}, warehouse 'smoke', s3_endpoint {})"
        ).format(sql.Literal(catalog), sql.Literal(storage))
    )
    cur.execute("CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials")
    cur.execute(
        sql.SQL(
            "CREATE USER MAPPING FOR {} SERVER reader OPTIONS (purpose 'read', token 'fixture', "
            "s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password')"
        ).format(sql.Identifier(role))
    )
    tables = {}
    # The legacy foreign-table DDL omits inventory and ship_mode.
    names = set(re.findall(r"CREATE FOREIGN TABLE (\w+) \(", (suite / "ddl.sql").read_text())) | {
        "inventory",
        "ship_mode",
    }
    assert len(names) == 24
    missing = []
    for name in sorted(names):
        try:
            prefix, _, load = scale.scoped.catalog_identity(ns, name)
        except HTTPError as exc:
            if exc.code != 404:
                raise
            missing.append(name)
            continue
        md = load["metadata"]
        (schema,) = [s for s in md["schemas"] if s["schema-id"] == md["current-schema-id"]]
        fields = schema["fields"]
        columns = sql.SQL(", ").join(
            sql.SQL("{} {}").format(sql.Identifier(f["name"]), sql_type(f["type"])) for f in fields
        )
        cur.execute(
            sql.SQL("CREATE TABLE {} ({}) USING lakehouse WITH (write_mode='staged')").format(
                sql.Identifier(name), columns
            )
        )
        binding = str(uuid4())
        cur.execute("SELECT lakehouse.attach_table(%s::regclass, %s, 'enrolled')", (name, f"{ns}.{name}"))
        cur.execute(
            "SELECT lakehouse.enroll_managed_capture_with_anchor(%s::regclass,%s,'enrolled', "
            "%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                name,
                f"{ns}.{name}",
                str(uuid4()),
                binding,
                str(uuid4()),
                md["table-uuid"],
                md["location"],
                schema["schema-id"],
                md["default-spec-id"],
                md["current-snapshot-id"],
            ),
        )
        cur.execute(
            "SELECT lakehouse.grant_managed_read(%s, %s::regrole, umid, %s) FROM pg_user_mappings "
            "WHERE srvname='reader' AND usename=%s",
            (binding, role, prefix, role),
        )
        assert cur.rowcount == 1
        tables[name] = {
            "uuid": md["table-uuid"],
            "pin": str(md["current-snapshot-id"]),
            "version": md["format-version"],
            "schema_id": schema["schema-id"],
            "spec_id": md["default-spec-id"],
            "columns": len(fields),
            "type_counts": dict(sorted(Counter(f["type"] for f in fields).items())),
        }
    assert len(tables) + len(missing) == 24
    cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA public TO {}").format(sql.Identifier(role)))
    cur.execute(sql.SQL("GRANT USAGE ON SCHEMA lakehouse TO {}").format(sql.Identifier(role)))
    return tables, missing


def census(scale_name, module_sha):
    queries = ranked_queries()
    db = "plan_screen_" + uuid4().hex[:12]
    role = db + "_reader"
    plans = {}
    calls = []

    def refuse(method, path, headers):
        calls.append(method)
        return 503, {}, b""

    with ExitStack() as stack:
        scale.sql("postgres", "CREATE ROLE " + role)
        stack.callback(scale.sql, "postgres", "DROP ROLE " + role)
        scale.sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(scale.sql, "postgres", "DROP DATABASE " + db)
        # Catalog discovery above the adapter uses the real fixture catalog. Monitor
        # both configured adapter endpoints during planning and fail on any call.
        recorder = scale.scoped.recorder
        catalog = stack.enter_context(recorder(refuse, record_all_methods=True))
        storage = stack.enter_context(recorder(refuse, record_all_methods=True))
        conn = stack.enter_context(closing(connect(dbname=db)))
        conn.autocommit = True
        cur = stack.enter_context(conn.cursor())
        tables, missing = prepare(cur, scale.SOURCES[scale_name], role, catalog, storage)
        cur.execute(
            "SELECT name,setting FROM pg_settings WHERE name IN ('lakehouse.stats_source','lakehouse.rowgroup_pruning','work_mem')"
        )
        policy = dict(cur.fetchall())
        assert (
            policy["lakehouse.stats_source"] == "recorded" and policy["lakehouse.rowgroup_pruning"] == "on"
        )
        server = latency.server_identity(cur, module_sha, policy)
        scale.configure_reader(cur, role, "managed_on")
        cur.execute(
            "SELECT current_user,current_setting('lakehouse.stats_source'),current_setting('lakehouse.rowgroup_pruning'),current_setting('jit'),current_setting('max_parallel_workers_per_gather')"
        )
        assert cur.fetchone() == (role, "recorded", "on", "off", "0")
        cur.execute("SET statement_timeout='60s'")
        calls.clear()
        for q, entry in queries.items():
            statement = (suite / f"queries99/query{q}.sql").read_text()
            try:
                cur.execute("EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) " + statement)
            except errors.UndefinedTable as exc:
                absent = [name for name in missing if f'"{name}"' in exc.diag.message_primary]
                if not absent:
                    raise
                entry["missing_relation"] = absent[0]
                continue
            plan = cur.fetchone()[0][0]["Plan"]
            plans[q] = plan
            scans = []
            for n in nodes(plan):
                name = n.get("Relation Name")
                if name not in tables:
                    continue
                count = n.get("Lakehouse Cut Projection Candidate Columns")
                scans.append(
                    {
                        "relation": name,
                        "alias": n["Alias"],
                        "type": n["Node Type"],
                        "provider": n.get("Custom Plan Provider"),
                        "candidate_columns": count,
                        "predicate": n.get("Lakehouse Cut Pruning Candidate"),
                    }
                )
                if count is not None:
                    assert (
                        n["Custom Plan Provider"] == "LakehouseManagedScan"
                        and n["Lakehouse Cut Pruning Candidate"]
                    )
                    assert n["Node Type"] == "Custom Scan" and 0 < count <= tables[name]["columns"]
            entry["scans"] = scans
            entry["plan_sha256"] = scale_hash(plan)
            assert not calls, (q, "plain EXPLAIN contacted a configured origin")
    assert not calls
    return {
        "scale": scale_name,
        "cohort": "ds3-auto",
        "fixture_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
        "server": server,
        "settings": policy | {"jit": "off", "max_parallel_workers_per_gather": "0"},
        "origin_calls_during_explain": len(calls),
        "pins": tables,
        "catalog_tables_missing": missing,
        "queries": queries,
    }, plans


def scale_hash(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--module-sha256", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires assertions")
    receipt, plans = census(args.scale, args.module_sha256)
    with ZipFile(args.output.with_suffix(".plans.zip"), "w", ZIP_DEFLATED) as output:
        for q, plan in plans.items():
            output.writestr(f"query{q}.json", json.dumps(plan, indent=2) + "\n")
    args.output.write_text(json.dumps(receipt, indent=2) + "\n")
