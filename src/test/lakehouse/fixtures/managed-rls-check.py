"""Fork-only controlled RLS reads. Own the postmaster, socket and origin."""

from contextlib import contextmanager
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch
import time


@contextmanager
def cluster():
    # No inherited service, host, credentials or connection options.
    for name in list(os.environ):
        if name.startswith("PG") or name == "PSQL":
            del os.environ[name]
    with TemporaryDirectory(prefix="rls-") as directory:
        root = Path(directory)
        data = root / "data"
        os.environ.update(PGHOST=directory, PGPORT="52594", PGUSER="postgres",
                          PGDATABASE="postgres", PGPASSFILE=os.devnull)
        subprocess.run(["initdb", "-D", data, "-A", "trust", "-U", "postgres",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"""
listen_addresses = ''
port = 52594
unix_socket_directories = '{directory}'
shared_preload_libraries = 'lakehouse'
lakehouse.publisher_enabled = off
include = 'gate.conf'
""")
        gate = data / "gate.conf"
        gate.touch()
        ctl = ["pg_ctl", "-D", data, "-w"]
        subprocess.run([*ctl, "-l", root / "server.log", "start"], check=True)
        try:
            def reload_gate(run, value):
                gate.write_text(f"lakehouse.managed_rls = {value}\n")
                subprocess.run([*ctl, "reload"], check=True)
                for _ in range(100):
                    if run("SHOW lakehouse.managed_rls") == [value]:
                        return
                    time.sleep(.05)
                raise AssertionError("setting reload timed out")
            yield reload_gate
        finally:
            subprocess.run([*ctl, "-m", "fast", "stop"], check=True)


def current_cut(run):
    return json.loads(run("SELECT lakehouse.managed_read_cut_evidence()")[0])


def check_plan(run, statement, table, visible, hidden, policy, phase, *, count=False, cut=None):
    """Check a second execution against the result and cut of the ordinary read."""
    data = run("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) " + statement)
    root = json.loads("\n".join(data))[0]["Plan"]
    scan = root
    if count:
        assert root["Node Type"] == "Aggregate" and root["Strategy"] == "Plain"
        assert root["Partial Mode"] == "Simple" and root["Actual Loops"] == root["Actual Rows"] == 1
        scan, = root["Plans"]
    assert not scan.get("Plans") and not scan["Parallel Aware"]
    assert scan["Actual Loops"] == 1 and scan["Actual Rows"] == visible
    if policy is None:
        assert scan["Node Type"] == "Result" and visible == 0
        assert scan["One-Time Filter"] == "false"
    else:
        assert scan["Node Type"] == "Seq Scan" and scan["Relation Name"] == table
        assert scan["Filter"] == f"(id = {policy})"
        assert scan["Rows Removed by Filter"] == hidden
    if cut is not None:
        assert current_cut(run) == cut
    print(json.dumps({"case": "protected-plan", "phase": phase, "table": table,
                      "root": root["Node Type"], "scan": scan["Node Type"],
                      "filter": scan.get("Filter", scan.get("One-Time Filter")),
                      "visible": visible, "removed": scan.get("Rows Removed by Filter"),
                      "cut": cut}), flush=True)


def check():
    if not __debug__:
        raise RuntimeError("the protected fixture requires Python assertions")
    with cluster() as reload_gate:
        fixture = import_module("managed-projection-check")
        sql = fixture.sql
        with fixture.enrolled() as (db, role, run, calls):
            sql(db, f"""
                CREATE TABLE reference_rows(id bigint, pad integer, extra bigint);
                INSERT INTO reference_rows VALUES (1,7,11), (1,NULL,12), (2,-2,13);
                GRANT SELECT ON reference_rows TO {role};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
            """)
            for table in ("managed", "reference_rows"):
                sql(db, f"""
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table} FOR SELECT USING (id=1);
                """)
            query = "SELECT extra FROM managed"
            run("SET plan_cache_mode = force_generic_plan")
            run("PREPARE payload AS " + query)

            def refused(statement="EXECUTE payload"):
                calls.clear()
                run(statement, "0A000")
                assert not any(path.endswith(".parquet") for _, path in calls), calls

            def compare(expected, phase, policy, total):
                assert sorted(run("SELECT extra FROM reference_rows")) == expected
                assert sorted(run("EXECUTE payload")) == expected
                cut = current_cut(run) if policy is not None else None
                assert run("SELECT count(*) FROM managed") == [str(len(expected))]
                if cut is not None:
                    assert current_cut(run) == cut
                assert run("SELECT count(*) FROM reference_rows") == [str(len(expected))]
                args = ("managed", len(expected), total - len(expected), policy, phase)
                check_plan(run, "EXECUTE payload", *args, cut=cut)
                check_plan(run, "SELECT count(*) FROM managed", *args, count=True, cut=cut)

            assert run("SHOW lakehouse.managed_rls") == ["off"]
            refused()
            sql(db, "ALTER TABLE managed SET (managed_rls='maybe')", error="22023")
            sql(db, "ALTER TABLE managed SET (managed_rls=on)")
            refused()
            reload_gate(run, "on")
            refused()  # FORCE still absent
            for table in ("managed", "reference_rows"):
                sql(db, f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
            sql(db, "ALTER TABLE managed SET (managed_rls=off)")
            refused()
            sql(db, "ALTER TABLE managed RESET (managed_rls)")
            refused()
            sql(db, "ALTER TABLE managed SET (managed_rls=on)")
            compare(["11", "12"], "published", 1, 3)
            assert run("SELECT extra FROM managed WHERE pad IS NULL") == ["12"]
            assert run("SELECT id, count(*) FROM reference_rows GROUP BY id") == ["1|2"]
            refused("SELECT id, count(*) FROM managed GROUP BY id")
            refused("SELECT lakehouse.managed_count_cut('managed'::regclass)")
            # Exercise the same cached plan with duplicates in the local overlay.
            for table in ("managed", "reference_rows"):
                sql(db, f"INSERT INTO {table} VALUES (1, 2, 11), (2, NULL, 14)")
            compare(["11", "11", "12"], "mixed", 1, 5)
            # Reuse one prepared statement between two independent invokers.
            other = role + "_other"
            sql(db, f"""
                CREATE ROLE {other};
                GRANT SELECT ON managed, reference_rows TO {other};
                GRANT USAGE ON SCHEMA lakehouse TO {other};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {other};
            """)
            binding = sql(db, "SELECT binding_id FROM lakehouse.managed_capture_bindings")
            import_module("managed-cut-sql-check").install_reader_grant(
                db, binding, other, "enrolled", server="reader")
            for table in ("managed", "reference_rows"):
                sql(db, f"""
                    ALTER POLICY visible ON {table} TO {role};
                    CREATE POLICY alternate ON {table} FOR SELECT TO {other} USING (id=2);
                """)
            run(f"SET ROLE {other}")
            compare(["13", "14"], "role-switch", 2, 5)
            run(f"SET ROLE {role}")
            compare(["11", "11", "12"], "role-return", 1, 5)
            run("RESET ROLE")
            refused()  # a role exempt from row security is outside the contract
            run(f"SET ROLE {role}")
            refused("SELECT a.extra FROM managed a JOIN managed b USING (id)")
            sql(db, "REVOKE SELECT ON managed FROM " + role)
            run("EXECUTE payload", "42501")
            sql(db, "GRANT SELECT ON managed TO " + role)
            for table in ("managed", "reference_rows"):
                sql(db, f"ALTER POLICY visible ON {table} USING (id=2)")
            compare(["13", "14"], "policy-change", 2, 5)
            reload_gate(run, "off")
            refused()
            reload_gate(run, "on")
            compare(["13", "14"], "reload", 2, 5)
            for table in ("managed", "reference_rows"):
                sql(db, f"DROP POLICY visible ON {table}")
            compare([], "default-deny", None, 5)
        # All data is staged over an empty published snapshot.
        with (patch.object(fixture, "ID", (*fixture.ID[:3], [])),
              patch.object(fixture, "PAD", (*fixture.PAD[:3], [])),
              patch.object(fixture, "EXTRA", (*fixture.EXTRA[:3], [])),
              fixture.enrolled() as (db, role, run, calls)):
            sql(db, f"""
                CREATE TABLE reference_rows(id bigint, pad integer, extra bigint);
                GRANT SELECT ON reference_rows TO {role};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
                ALTER TABLE managed SET (managed_rls=on);
            """)
            for table in ("managed", "reference_rows"):
                sql(db, f"""
                    INSERT INTO {table} VALUES (1, NULL, 21), (2, 2, 22);
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table} FOR SELECT USING (id=2);
                """)
            assert run("SELECT extra FROM reference_rows") == ["22"]
            assert run("SELECT count(*) FROM reference_rows") == ["1"]
            assert run("SELECT extra FROM managed") == ["22"]
            cut = current_cut(run)
            assert run("SELECT count(*) FROM managed") == ["1"]
            assert current_cut(run) == cut
            check_plan(run, "SELECT extra FROM managed", "managed", 1, 1, 2, "staged", cut=cut)
            check_plan(run, "SELECT count(*) FROM managed", "managed", 1, 1, 2, "staged", count=True, cut=cut)

    print("capture-bound RLS: controls, policy changes and heap parity passed")


if __name__ == "__main__":
    check()
