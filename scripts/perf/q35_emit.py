"""Generate a fresh private database name or explicitly emit four new SF10 layouts.

The default only prints a fresh name. See q35_layouts.md for the private
database, source attestation, disk and operator prerequisites.
"""
import argparse
import hashlib
import json
import re
import time
import uuid
from contextlib import closing
from pathlib import Path

import q35_layouts as q

GROUP = 262_144
SEGMENT = 16_384
SERVICE = ("endpoint", "warehouse", "s3_endpoint")
POLICY = {"write_mode": "staged", "auto_publish": "off", "target_file_size": "4GB",
          "parquet_row_group_rows": str(GROUP), "parquet_row_group_size": "128MB",
          "parquet_compression": "zstd"}


def schedule(arm):
    step = GROUP * {"many": 1, "few": 8}[arm]
    for start in range(0, q.ROWS, step):
        yield start, min(start + step, q.ROWS)


def segments(start, stop):
    return [(low, min(low + SEGMENT, stop)) for low in range(start, stop, SEGMENT)]


def new_database():
    return "b6_" + uuid.uuid4().hex


def check_database(expected, actual):
    q.require(expected == actual and re.fullmatch("b6_[0-9a-f]{32}", actual)
              and uuid.UUID(hex=actual[3:]).version == 4, "requires a private b6 database")


def reference():
    path = q.HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf10.json"
    return json.loads(path.read_text())["oracle"]


def verify_destination(options, source):
    q.require(options == {k: source["server"][k] for k in SERVICE},
              "destination must be the same unbound service")


def require_writer_grants(cur):
    # Check the effective role before any DDL. In particular, an inventory
    # failure after publish would leave committed data without its receipt.
    for signature in ("data_files(regclass,bigint)", "publish_staged(regclass)",
                      "create_remote(regclass)", "attach_table(regclass,text,text)"):
        cur.execute("SELECT has_function_privilege(to_regprocedure(%s), 'EXECUTE')",
                    ("lakehouse." + signature,))
        q.require(cur.fetchone()[0] is True, f"requires EXECUTE on lakehouse.{signature}")
    # Invoker rights cover the attachment upserts and the staged commit.
    # PostgreSQL tests any one right in a comma-separated list, so check
    # each required right separately.
    for table in ("managed_tables", "managed_table_attachments", "lakehouse_delta_segments"):
        for right in ("SELECT", "INSERT", "UPDATE"):
            cur.execute("SELECT has_table_privilege(to_regclass(%s), %s)", ("lakehouse." + table, right))
            q.require(cur.fetchone()[0] is True, f"requires {right} on lakehouse.{table}")


def preflight(cur, database, oracle_path):
    cur.execute("SELECT current_database(), inet_server_addr() IS NULL, "
                "has_schema_privilege('lakehouse', 'USAGE'), "
                "has_database_privilege(current_database(), 'CREATE')")
    actual, local, usage, create = cur.fetchone()
    check_database(database, actual)
    q.require(local and usage and create, "requires a local private writer with schema access")
    require_writer_grants(cur)
    oracle, _ = q.pinned.load_oracle(oracle_path, ("query35",), q.HERE / "tpcds/queries99")
    ref = reference()
    q.require(oracle["queries"] == ref["queries"], "SF10 query oracle changed")
    for table, expected in ref["tables"].items():
        actual = oracle["tables"][table]
        q.require(all(actual[k] == expected[k] for k in ("snapshot_id", "table"))
                  and actual["server"]["expected_table_uuid"] == expected["server"]["expected_table_uuid"],
                  "SF10 reference table or pin changed")
    source = oracle["tables"]["catalog_sales"]
    q.pinned.preflight(cur, "q35_sf10", oracle["tables"], 1800)
    q.sales_columns(cur, "q35_sf10.catalog_sales", q.WIDE)
    cur.execute("""SELECT option_name, option_value FROM pg_foreign_server s
                   JOIN pg_foreign_data_wrapper w ON w.oid=s.srvfdw
                   CROSS JOIN LATERAL pg_options_to_table(s.srvoptions)
                   WHERE s.srvname='rig_server' AND has_server_privilege(s.oid, 'USAGE')
                     AND w.fdwhandler='lakehouse.lakehouse_fdw_handler()'::regprocedure
                     AND EXISTS (SELECT 1 FROM pg_user_mappings m
                                 WHERE m.srvid=s.oid AND m.usename=current_user)""")
    verify_destination(dict(cur.fetchall()), source)
    return source["snapshot_id"]


def create_target(cur, schema, name):
    # All SQL identifiers are generated or drawn from the shipped fixed DDL.
    check_database(schema, schema)
    q.require(name in q.NAMES, "unknown layout")
    cols = q.WIDE if name.startswith("wide") else q.NARROW
    ddl = ", ".join(f"{col} {q.TYPES[col]}" for col in cols)
    options = ", ".join(f"{k}='{v}'" for k, v in POLICY.items())
    target = f"{schema}.{name}"
    cur.execute(f"CREATE TABLE {target} ({ddl}) USING lakehouse WITH ({options})")
    cur.execute("SELECT lakehouse.attach_table(%s::regclass, %s, 'rig_server')", (target, target))
    # create_remote returns 'exists' on a catalog conflict. Never append in this case.
    cur.execute("SELECT lakehouse.create_remote(%s::regclass) <> 'exists'", (target,))
    q.require(cur.fetchone() == (True,), "failed to create fresh remote table")
    return ", ".join(cols)


def new_file(before, after, count):
    added = after.keys() - before.keys()
    q.require(len(added) == 1 and before.items() <= after.items(), "expected exactly one added file")
    name, = added
    q.require(after[name][0] == count and after[name][1] > 0, "unexpected file geometry")
    return name


def emit_marker(conn, cur, target, cols, start, stop, previous):
    # One committed INSERT per ledger member. The explicit publisher is
    # invoked exactly once per desired file, using at most 128 members.
    pieces = segments(start, stop)
    schema = target.split(".")[0]
    began = time.perf_counter()
    for low, high in pieces:
        cur.execute(f"INSERT INTO {target} ({cols}) SELECT {cols} FROM {schema}.input_rows "
                    "WHERE rn > %s AND rn <= %s ORDER BY rn", (low, high))
        q.require(cur.rowcount == high - low, "staged row count mismatch")
        conn.commit()
    staged = time.perf_counter()
    cur.execute("SELECT lakehouse.publish_staged(%s::regclass)", (target,))
    q.require(cur.fetchone()[0] == len(pieces), "unexpected publication count")
    returned = time.perf_counter()
    conn.commit()
    committed = time.perf_counter()
    cur.execute("SELECT * FROM lakehouse.data_files(%s::regclass)", (target,))
    rows = cur.fetchall()
    q.require(len({row[0] for row in rows}) == 1, "inventory changed snapshots")
    files = {hashlib.sha256(path.rsplit("/", 1)[-1].encode()).hexdigest(): (n, size)
             for _, path, n, size in rows}
    q.require(len(files) == len(rows), "duplicate file basename")
    digest = new_file(previous, files, stop - start)
    return files, {"target": target, "first_row": start + 1, "last_row": stop, "members": len(pieces),
                   "name_sha256": digest, "bytes": files[digest][1], "snapshot": rows[0][0],
                   "stage_s": staged - began, "publish_s": returned - staged,
                   "local_commit_s": committed - returned}


def emit(conn, args, record):
    schema = args.create
    with conn.cursor() as cur:
        cur.execute("SET search_path TO pg_catalog, pg_temp")
        cur.execute("SET statement_timeout='30min'")
        cur.execute("SET max_parallel_workers_per_gather=0")
        pin = preflight(cur, schema, args.oracle)
        record("source", snapshot=pin, policy=POLICY)
        cur.execute("SET LOCAL search_path TO pg_catalog, pg_temp")
        cur.execute(f"CREATE SCHEMA {schema}")
        # Materialize the bound input once. Every arm reads the exact same row ordinals.
        cur.execute(f"CREATE UNLOGGED TABLE {schema}.input_rows AS SELECT row_number() OVER () AS rn, "
                    f"{', '.join(q.WIDE)} FROM q35_sf10.catalog_sales")
        q.require(cur.rowcount == q.ROWS, "SF10 source row count differs")
        cur.execute(f"CREATE UNIQUE INDEX ON {schema}.input_rows (rn)")
        cur.execute(f"ANALYZE {schema}.input_rows")
        conn.commit()
        columns = {}
        for name in q.NAMES:
            record("creating", target=f"{schema}.{name}")
            columns[name] = create_target(cur, schema, name)
            conn.commit()
        for name in q.NAMES:
            files = {}
            for start, stop in schedule(name.split("_")[1]):
                files, summary = emit_marker(conn, cur, f"{schema}.{name}", columns[name], start, stop, files)
                record("published", **summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", metavar="PRIVATE_DB")
    parser.add_argument("--oracle", type=Path)
    parser.add_argument("--receipt", type=Path)
    args = parser.parse_args()
    if not any((args.create, args.oracle, args.receipt)):
        print(new_database())
        return 0
    if not all((args.create, args.oracle, args.receipt)):
        parser.error("creating layouts requires --create PRIVATE_DB --oracle PATH --receipt NEW_FILE")
    check_database(args.create, args.create)
    import psycopg2

    with args.receipt.open("x") as log:
        def record(event, **fields):
            print(json.dumps({"utc": q.utc(), "event": event, **fields}), file=log, flush=True)

        record("requested", database=args.create)
        try:
            with closing(psycopg2.connect(dbname=args.create, connect_timeout=5)) as conn:
                emit(conn, args, record)
        except Exception as error:  # noqa: BLE001 - never serialize connection or storage diagnostics
            record("stopped", kind=type(error).__name__, sqlstate=getattr(error, "pgcode", None))
            return 1
        record("complete")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
