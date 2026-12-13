"""Exercise both Q35 widths on the loopback smoke stack. No SF10 timing."""
import importlib
import os
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import psycopg2

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "scripts/perf"))
writer = importlib.import_module("q35_emit")
layout = importlib.import_module("q35_layouts")
fixture = importlib.import_module("writer-emission-check")


def writer_grants():
    """Each missing grant must stop the run before loading its input."""
    db = writer.new_database()
    admin = os.getenv("PGDATABASE", "postgres")
    fixture.sql(admin, f"CREATE DATABASE {db}")
    functions = ("data_files(regclass,bigint)", "publish_staged(regclass)",
                 "create_remote(regclass)", "attach_table(regclass,text,text)")
    tables = ("managed_tables", "managed_table_attachments", "lakehouse_delta_segments")
    created = False
    try:
        fixture.sql(admin, f"CREATE ROLE {db} NOLOGIN")
        created = True
        with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
            cur.execute("CREATE EXTENSION lakehouse")
            cur.execute(f"GRANT CREATE ON DATABASE {db} TO {db}")
            cur.execute(f"GRANT USAGE ON SCHEMA lakehouse TO {db}")
            grants = [("EXECUTE", "FUNCTION", name) for name in functions]
            grants += [(right, "TABLE", name) for name in tables for right in ("SELECT", "INSERT", "UPDATE")]
            for right, kind, name in grants:
                cur.execute(f"REVOKE {right} ON {kind} lakehouse.{name} FROM PUBLIC")
                cur.execute(f"GRANT {right} ON {kind} lakehouse.{name} TO {db}")
            for right, kind, name in grants:
                cur.execute(f"REVOKE {right} ON {kind} lakehouse.{name} FROM {db}")
                cur.execute(f"SET LOCAL ROLE {db}")
                with patch.object(layout.pinned, "load_oracle", side_effect=AssertionError("passed preflight")):
                    try:
                        writer.preflight(cur, db, None)
                    except ValueError as exc:
                        assert name in str(exc) and right in str(exc), exc
                    else:
                        raise AssertionError(name)
                cur.execute("RESET ROLE")
                cur.execute(f"GRANT {right} ON {kind} lakehouse.{name} TO {db}")
            # A local-only server requires no external configuration for attachment or staging.
            cur.execute("CREATE SERVER rig_server FOREIGN DATA WRAPPER lakehouse_fdw "
                        "OPTIONS (endpoint 'http://127.0.0.1:1', warehouse 'scratch')")
            cur.execute(f"GRANT USAGE ON FOREIGN SERVER rig_server TO {db}")
            cur.execute(f"CREATE USER MAPPING FOR {db} SERVER rig_server")
            cur.execute(f"SET ROLE {db}")
            writer.require_writer_grants(cur)
            cur.execute(f"CREATE SCHEMA {db}")
            cur.execute(f"CREATE TABLE {db}.stage (id bigint) USING lakehouse "
                        "WITH (write_mode='staged', auto_publish=false)")
            cur.execute(f"SELECT lakehouse.attach_table('{db}.stage', '{db}.stage', 'rig_server')")
            cur.execute(f"INSERT INTO {db}.stage VALUES (10)")
            conn.commit()
            cur.execute(f"SELECT count(*) FROM lakehouse.lakehouse_delta_segments "
                        f"WHERE relid='{db}.stage'::regclass")
            assert cur.fetchone() == (1,)
    finally:
        fixture.sql(admin, f"DROP DATABASE {db}")
        if created:
            fixture.sql(admin, f"DROP ROLE {db}")


def exercise(db, schema, created):
    with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
        cur.execute("SET search_path TO pg_catalog, pg_temp")
        cur.execute(f"CREATE SCHEMA {schema}")
        cols = ", ".join("g::bigint AS " + col for col in layout.WIDE)
        cur.execute(f"CREATE UNLOGGED TABLE {schema}.input_rows AS SELECT g AS rn,{cols} "
                    f"FROM generate_series(1,{layout.ROWS}) g")
        conn.commit()
        for name in layout.NAMES:
            target = f"{schema}.{name}"
            cols = writer.create_target(cur, schema, name)
            created.append(name)
            layout.sales_columns(cur, target, layout.WIDE if name.startswith("wide") else layout.NARROW)
            conn.commit()
            files = {}
            for start, stop in writer.schedule(name.split("_")[1]):
                files, _ = writer.emit_marker(conn, cur, target, cols, start, stop, files)
            expected = 5 if name.endswith("_many") else 1
            assert len(files) == expected
            cur.execute(f"SELECT count(*),sum(cs_item_sk) FROM {target}")
            assert cur.fetchone() == (layout.ROWS, layout.ROWS * (layout.ROWS + 1) // 2)
            print(name, len(files), sum(n for n, _ in files.values()), flush=True)


def main():
    if not __debug__:
        raise RuntimeError("the layout fixture requires Python assertions")
    writer_grants()
    schema = writer.new_database()
    with fixture.scratch() as (db, _):
        fixture.restore_layout(db)
        fixture.sql(db, "ALTER SERVER fixture RENAME TO rig_server")
        ns = fixture.catalog("GET", "config?warehouse=smoke")["defaults"]["prefix"] + "/namespaces"
        fixture.catalog("POST", ns, {"namespace": [schema], "properties": {}})
        created = []
        try:
            with patch.object(layout, "ROWS", 515), patch.object(writer, "GROUP", 128), \
                 patch.object(writer, "SEGMENT", 32), patch.dict(writer.POLICY, parquet_row_group_rows="128"):
                exercise(db, schema, created)
        finally:
            for name in created:
                fixture.catalog("DELETE", f"{ns}/{schema}/tables/{name}?purge=true")
            fixture.catalog("DELETE", ns + "/" + schema)


if __name__ == "__main__":
    main()
