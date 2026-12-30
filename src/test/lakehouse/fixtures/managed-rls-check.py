"""Fork-only controlled RLS reads. Own the postmaster, socket and origin."""

from contextlib import contextmanager
from importlib import import_module
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch
import time


@contextmanager
def cluster(*, scope=None):
    with controlled_cluster(scope=scope) as (reload_gate, _, _):
        yield reload_gate


@contextmanager
def controlled_cluster(*, scope=None):
    # No inherited service, host, credentials or connection options.
    for name in list(os.environ):
        if name.startswith("PG") or name == "PSQL":
            del os.environ[name]
    with TemporaryDirectory(prefix="rls-") as directory:
        root = Path(directory)
        data = root / "data"
        os.environ.update(PGHOST=directory, PGPORT="52594", PGUSER="postgres",
                          PGDATABASE="postgres", PGPASSFILE=str(root / "no-password-file"))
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
        (data / "gate.conf").touch()
        backup = root / "backup"

        def ctl(*args):
            command = ["pg_ctl", "-D", data, "-w", *args]
            if scope is not None and args[-1] == "start":
                with scope.run(command) as process:
                    if process.wait() != 0:
                        raise RuntimeError("scoped startup failed")
            else:
                subprocess.run(command, check=True)

        def reload_gate(run, value, *, hints="off"):
            (data / "gate.conf").write_text(
                f"lakehouse.managed_rls = {value}\n"
                f"lakehouse.managed_rls_read_hints = {hints}\n")
            ctl("reload")
            for _ in range(100):
                if (run("SHOW lakehouse.managed_rls") == [value] and
                        run("SHOW lakehouse.managed_rls_read_hints") == [hints]):
                    return
                time.sleep(.05)
            raise AssertionError("setting reload timed out")

        def save():
            subprocess.run(["pg_basebackup", "-D", backup, "-X", "stream",
                            "--checkpoint=fast"], check=True)
            subprocess.run(["pg_verifybackup", backup], check=True)

        def restart(*, restore=False, crash=False):
            nonlocal data
            ctl("-m", "immediate" if crash else "fast", "stop")
            if crash:
                control = subprocess.check_output(["pg_controldata", data], text=True,
                                                  env=dict(os.environ, LC_ALL="C"))
                assert any(line.startswith("Database cluster state:") and
                           line.split(":", 1)[1].strip() == "in production"
                           for line in control.splitlines()), "expected an unclean shutdown"
            if restore:
                data = backup
                # The saved policy may now be stale. Close admission before startup.
                (data / "gate.conf").write_text("lakehouse.managed_rls = off\n")
            ctl("-l", root / "server.log", "start")

        ctl("-l", root / "server.log", "start")
        try:
            if scope is not None:
                pid = (data / "postmaster.pid").read_text().splitlines()[0]
                assert pid in (scope.dir / "cgroup.procs").read_text().split()
            yield reload_gate, save, restart
        finally:
            ctl("-m", "fast", "stop")


def current_cut(run):
    evidence, = run("SELECT lakehouse.managed_read_cut_evidence()")
    assert evidence, "missing managed cut evidence"
    return json.loads(evidence)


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


def check_loss(fixture, objects, calls, login, db, role):
    """Reconstruct the published file from the synthetic source, never the overlay."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    key, = (path for path in objects if path.endswith(".parquet"))
    expected = hashlib.sha256(objects[key]).digest()
    del objects[key]
    for query in ("extra", "count(*)"):
        with login(db, role) as reader:
            assert reader("SHOW lakehouse.managed_rls") == ["on"]
            assert sorted(reader("SELECT extra FROM reference_rows")) == ["13", "15"]
            calls.clear()
            reader(f"SELECT {query} FROM managed", "LD001")
            assert any(path == key for _, path in calls)

    # Replay only the independent source rows with the original field IDs.
    fields, arrays = [], []
    for index, (name, _, arrow, values) in enumerate((fixture.ID, fixture.PAD, fixture.EXTRA), 1):
        fields.append(pa.field(name, arrow, metadata={"PARQUET:field_id": str(index)}))
        arrays.append(pa.array(values, type=arrow))
    source = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    output = pa.BufferOutputStream()
    pq.write_table(source, output, store_schema=False)
    payload = output.getvalue().to_pybytes()

    def restore(candidate):
        if hashlib.sha256(candidate).digest() != expected:
            raise ValueError("rebuild digest mismatch")
        assert key not in objects
        objects[key] = candidate

    for damaged in (payload[:-1], bytes([payload[0] ^ 1]) + payload[1:]):
        try:
            restore(damaged)
        except ValueError:
            assert key not in objects
        else:
            raise AssertionError("accepted an invalid rebuild")
    restore(payload)
    print(json.dumps({"case": "protected-object-loss", "projection": "LD001",
                      "count": "LD001", "digest_matched": True}), flush=True)


def check_catalog_loss(catalog, calls, login, db, role):
    """Lose only the table entry, keeping the original object tree intact."""
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    trusted = catalog.pop(route)
    assert json.loads(trusted) == {"metadata-location": f"s3://warehouse/{db}/metadata/metadata.json"}
    for state in ("0A000", "42501"):
        if state == "42501":
            catalog[route] = json.dumps({
                "metadata-location": f"s3://warehouse/{db}-other/metadata/metadata.json"
            }).encode()
        for query in ("extra", "count(*)"):
            with login(db, role) as reader:
                assert reader("SHOW lakehouse.managed_rls") == ["on"]
                assert reader("SELECT lakehouse.managed_read_cut_evidence() IS NULL") == ["t"]
                assert sorted(reader("SELECT extra FROM reference_rows")) == ["13", "15"]
                calls.clear()
                reader(f"SELECT {query} FROM managed", state)
                assert calls == [("GET", route)], calls
                assert reader("SELECT lakehouse.managed_read_cut_evidence() IS NULL") == ["t"]
    catalog[route] = trusted


def check_recovery():
    """Keep the object origin alive while replacing the disposable postmaster."""
    if not __debug__:
        raise RuntimeError("the recovery fixture requires Python assertions")
    with controlled_cluster() as (reload_gate, save, restart):
        fixture = import_module("managed-projection-check")
        login = import_module("scoped-read-check").login
        responses = []
        objects = {}
        catalog = {}
        with fixture.enrolled_database(responses=responses, object_store=objects,
                                       catalog=catalog) as (db, role, calls):
            sql = fixture.sql
            sql(db, f"""
                ALTER ROLE {role} LOGIN;
                CREATE TABLE reference_rows(id bigint, pad integer, extra bigint);
                INSERT INTO reference_rows VALUES (1,7,11), (1,NULL,12), (2,-2,13);
                GRANT SELECT ON reference_rows TO {role};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
                ALTER TABLE managed SET (managed_rls=on);
            """)
            for table in ("managed", "reference_rows"):
                sql(db, f"""
                    INSERT INTO {table} VALUES (1,NULL,14), (2,NULL,15);
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table} FOR SELECT USING (id=1);
                """)

            def apply_current_policy():
                sql(db, """
                    BEGIN;
                    ALTER POLICY visible ON managed USING (id=2);
                    ALTER POLICY visible ON reference_rows USING (id=2);
                    COMMIT;
                """)

            def observe(query, expected, phase):
                # The backend remembers its last installed cut. Start each
                # statement in a fresh backend so it cannot inherit evidence.
                with login(db, role) as reader:
                    assert reader("SHOW lakehouse.managed_rls") == ["on"]
                    assert reader("SELECT lakehouse.managed_read_cut_evidence() IS NULL") == ["t"]
                    calls.clear()
                    responses.clear()
                    assert sorted(reader(f"SELECT {query} FROM managed")) == expected
                    cut = current_cut(reader)
                    assert cut["pin"] == fixture.analyze.HEAD and len(cut["overlay"]) == 1
                    parquet = sum(n for _, path, n in responses if path.endswith(".parquet"))
                    assert parquet > 0 and len(calls) == len(responses)
                    if phase == "catalog-restored":
                        assert calls[:2] == [
                            ("GET", f"/v1/enrolled/namespaces/{db}/tables/events"),
                            ("GET", f"/warehouse/{db}/metadata/metadata.json"),
                        ]
                    print(json.dumps({"case": "protected-object-reads", "phase": phase,
                                      "query": query, "requests": len(calls),
                                      "parquet_bytes": parquet, "cut": cut,
                                      "response_bytes": sum(n for _, _, n in responses)}), flush=True)
                    return cut

            def compare(run, rows, phase):
                assert sorted(run("SELECT extra FROM reference_rows")) == rows
                count = [str(len(rows))]
                assert run("SELECT count(*) FROM reference_rows") == count
                cut = observe("extra", rows, phase)
                assert observe("count(*)", count, phase) == cut
                return cut

            with login(db, role) as run:
                reload_gate(run, "on")
                original = compare(run, ["11", "12", "14"], "before")
            save()
            apply_current_policy()
            # Force WAL recovery before the clean restart. A committed
            # policy change must survive, an in-flight staged write must not.
            with login(db, "postgres") as writer:
                writer("BEGIN")
                for table in ("reference_rows", "managed"):
                    writer(f"INSERT INTO {table} VALUES (2,NULL,99)")
                assert writer("SELECT extra FROM reference_rows WHERE extra=99") == ["99"]
                restart(crash=True)
            with login(db, role) as run:
                assert compare(run, ["13", "15"], "crash") == original
            restart()
            with login(db, role) as run:
                assert compare(run, ["13", "15"], "restart") == original
            restart(restore=True)
            with login(db, role) as run:
                assert run("SHOW lakehouse.managed_rls") == ["off"]
                # Verify that this really is the earlier backup.
                assert sorted(run("SELECT extra FROM reference_rows")) == ["11", "12", "14"]
                calls.clear()
                run("SELECT extra FROM managed", "0A000")
                run("SELECT count(*) FROM managed", "0A000")
                assert not any(path.endswith(".parquet") for _, path in calls)
                apply_current_policy()
                assert sorted(run("SELECT extra FROM reference_rows")) == ["13", "15"]
                reload_gate(run, "on")
                assert compare(run, ["13", "15"], "reconciled") == original
                check_loss(fixture, objects, calls, login, db, role)
                assert compare(run, ["13", "15"], "rebuilt") == original
                check_catalog_loss(catalog, calls, login, db, role)
                assert compare(run, ["13", "15"], "catalog-restored") == original
                print(json.dumps({"case": "protected-catalog-loss", "missing": "0A000",
                                  "wrong_root": "42501", "restored": 2, "cut": original}), flush=True)
                reload_gate(run, "off")
                run("SELECT extra FROM managed", "0A000")
            print(json.dumps({"case": "protected-recovery", "before": 3,
                              "crash": 2, "restart": 2, "restore_closed": True,
                              "reconciled": 2, "rebuilt": 2,
                              "cut": original}), flush=True)


if __name__ == "__main__":
    check()
    check_recovery()
