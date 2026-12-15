"""Exercise scan capture and pre-commit isolation on a loopback Iceberg table."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from embedded_reader_fixture import VECTOR_PATH, materialize
from validation_origin import revocable_origins

admission = import_module("fdw-file-open-admission-check")


def check_controls(sql, scan, counts):
    # Every sql() gets a fresh connection. Exercise SET LOCAL and RESET on
    # one connection, then test how a new login inherits each default.
    show = "SHOW lakehouse.scan_stats_sample_rate; SHOW lakehouse.telemetry;"
    check = counts + ", (SELECT count(*) FROM lakehouse.query_stats);"
    off = "SET lakehouse.scan_stats_sample_rate=0; SET lakehouse.telemetry=off;"
    params = "lakehouse.scan_stats_sample_rate, lakehouse.telemetry"
    assert sql("SELECT name,context FROM pg_settings WHERE name IN "
               "('lakehouse.scan_stats_sample_rate','lakehouse.telemetry') ORDER BY name") == (
                   "lakehouse.scan_stats_sample_rate|superuser\nlakehouse.telemetry|superuser")
    assert sql(show) == "0\noff"
    assert sql(scan, user="observer") == "92"
    assert sql(check) == "0|0|0"
    on = "SET lakehouse.scan_stats_sample_rate=1; SET lakehouse.telemetry=on;"
    sql("SET lakehouse.telemetry=on", user="observer", error="42501")
    sql(f"GRANT SET ON PARAMETER {params} TO observer")
    try:
        session = (on + "BEGIN;" + off.replace("SET ", "SET LOCAL ") + show + scan + "COMMIT;" + show +
                   off + scan + "RESET lakehouse.scan_stats_sample_rate; RESET lakehouse.telemetry;" + show)
        assert sql(session, user="observer").splitlines() == ["0", "off", "92", "1", "on", "92", "0", "off"]
    finally:
        sql(f"REVOKE SET ON PARAMETER {params} FROM observer")
    sql(off, user="observer", error="42501")
    assert sql(check) == "0|0|0"

    for scope in ("ALTER ROLE observer IN DATABASE postgres", "ALTER DATABASE postgres", "ALTER SYSTEM"):
        reload = scope == "ALTER SYSTEM"

        def change(reset):
            for name, value in [("lakehouse.scan_stats_sample_rate", "1"), ("lakehouse.telemetry", "on")]:
                sql(f"{scope} RESET {name}" if reset else f"{scope} SET {name} = {value}")
            if reload:
                assert sql("SELECT pg_reload_conf()") == "t"
                deadline = monotonic() + 5
                while sql(show, user="observer") != ("0\noff" if reset else "1\non"):
                    if monotonic() >= deadline:
                        raise AssertionError("capture policy reload timed out")
                    sleep(0.05)

        try:
            change(False)
            assert sql(show, user="observer") == "1\non"
            assert sql(check) == "0|0|0"
        finally:
            change(True)
        assert sql(show, user="observer") == "0\noff"
    print("default-off, delegation, transaction, session, role, database and reload passed")

    # The remaining checks explicitly opt in on fresh connections.
    sql("ALTER DATABASE postgres SET lakehouse.scan_stats_sample_rate=1; "
        "ALTER DATABASE postgres SET lakehouse.telemetry=on;")
    # Query and scan capture are independent. A transaction that turns off
    # both collectors at commit must drop its buffered observations too.
    assert sql("BEGIN;" + scan + off + "COMMIT;") == "92"
    assert sql(check) == "0|0|0"
    assert sql("SET lakehouse.scan_stats_sample_rate=0;" + scan) == "92"
    assert sql(check) == "0|0|1"

    assert sql("BEGIN READ ONLY;" + scan + "COMMIT;", no_warnings=True) == "92"
    assert sql(check) == "0|0|1"

    # DDL on any destination must not force a reader to wait for lock_timeout.
    with ThreadPoolExecutor(max_workers=1) as pool:
        holder = pool.submit(sql, "BEGIN; LOCK TABLE lakehouse.query_stats, lakehouse.table_stats, "
                             "lakehouse.column_stats IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(4); COMMIT;",
                             app="stats_ddl")
        active = ("SELECT count(*) FROM pg_stat_activity WHERE application_name='stats_ddl' "
                  "AND wait_event='PgSleep'")
        deadline = monotonic() + 5
        while sql(active) != "1":
            if holder.done() or monotonic() >= deadline:
                raise AssertionError("DDL lock fixture did not start")
            sleep(0.02)
        assert sql("SET lock_timeout='250ms';" + scan, no_warnings=True) == "92"
        assert sql(active) == "1"
        holder.result()
    assert sql(check) == "0|0|1"

    sql("""
        CREATE FUNCTION cancel_event() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE SQLSTATE '57014' USING MESSAGE = 'event cancellation';
        END $$;
        CREATE TRIGGER cancel_event BEFORE INSERT ON lakehouse.query_stats
            FOR EACH STATEMENT EXECUTE FUNCTION cancel_event();
    """)
    sql(scan, error="57014")
    sql("DROP TRIGGER cancel_event ON lakehouse.query_stats; DROP FUNCTION cancel_event()")
    assert sql(check) == "0|0|1"
    print("read-only, concurrent DDL and query cancellation passed")


def check(sql, endpoint, vector):
    extra = "".join(f", {field['name']} bigint" for field in vector['schema'][2:])
    sql(f"""
        CREATE EXTENSION lakehouse {"VERSION '1.23'" if extra else ""};
        CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
            endpoint '{endpoint}', catalog_prefix 'site', warehouse 'smoke', s3_endpoint '{endpoint}',
            s3_region 'us-east-1', storage_root '{admission.root}',
            expected_table_uuid '{vector["table"]["table_uuid"]}');
        CREATE USER MAPPING FOR PUBLIC SERVER enrolled OPTIONS
            (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE events(customer_key text, score bigint{extra}) SERVER enrolled
            OPTIONS (table 'ns.events', snapshot_id '{vector["table"]["snapshot_id"]}');
        CREATE ROLE observer LOGIN;
        GRANT SELECT ON events TO observer;
        GRANT USAGE ON FOREIGN SERVER enrolled TO observer;
        GRANT USAGE ON SCHEMA lakehouse TO observer;
        ALTER ROLE observer SET max_parallel_workers_per_gather=0;
    """)
    setup = "SET lakehouse.telemetry=off; SET max_parallel_workers_per_gather=0; "
    scan = "SELECT sum(score) FROM events;"
    counts = ("SELECT (SELECT count(*) FROM lakehouse.table_stats),"
              "(SELECT count(*) FROM lakehouse.column_stats)")
    if extra:
        setup += "SET lakehouse.scan_stats_sample_rate=1; "
        # Only 1.23 supports table-only samples. Upgrading before commit
        # must discard a pending table-only batch.
        table_count = "SELECT count(*) FROM lakehouse.table_stats;"
        assert sql(setup + scan + table_count).splitlines() == ["92", "1"]
        assert sql(setup + "BEGIN;" + scan + "ALTER EXTENSION lakehouse UPDATE; COMMIT;" +
                   counts).splitlines() == ["92", "1|0"]
        sql("TRUNCATE lakehouse.table_stats")
        # A 167-field set would exceed capacity on the sixth scan. Keep five
        # complete sets (835 fields), then start fresh in the same session.
        result = sql(setup + "BEGIN; " + scan * 6 + "COMMIT; " + counts + ";" + scan + counts)
        assert result.splitlines() == ["92"] * 6 + ["5|835", "92", "6|1002"], result
        print("scan statistics capacity and reset passed")
        return
    check_controls(sql, scan, counts)
    assert sql("SHOW lakehouse.scan_stats_sample_rate") == "1"
    sql("SET lakehouse.scan_stats_sample_rate = -1", error="22023")
    sql("SET lakehouse.scan_stats_sample_rate = 1.1", error="22023")
    sql("SET lakehouse.scan_stats_sample_rate = 0", user="observer", error="42501")
    assert sql(setup + "SET lakehouse.scan_stats_sample_rate=0; " + scan) == "92"
    assert sql(setup + "BEGIN READ ONLY; " + scan + "COMMIT;") == "92"
    assert sql(setup + "BEGIN; " + scan + "ROLLBACK;") == "92"
    assert sql(setup + "BEGIN; " + scan + "SET LOCAL lakehouse.scan_stats_sample_rate=0; COMMIT;") == "92"
    assert sql(counts) == "0|0"
    parallel = (setup + "SET max_parallel_workers_per_gather=2; SET min_parallel_table_scan_size=0; "
                "SET parallel_setup_cost=0; SET parallel_tuple_cost=0; SET lakehouse.stats_source=recorded; ")
    for suffix in ("", " LIMIT 0"):
        plan = sql(parallel + "EXPLAIN (ANALYZE, COSTS OFF) SELECT sum(score) FROM events" + suffix)
        assert "Parallel Foreign Scan" in plan, plan
        assert sql(counts) == "0|0"
    assert sql(scan, user="observer") == "92"
    assert sql(counts) == "1|2"
    assert sql("SELECT field_name, field_id FROM lakehouse.column_stats ORDER BY field_id") == (
        "score|7\ncustomer_key|11")
    assert sql("SELECT row_count, has_deletes, ns_table FROM lakehouse.table_stats") == "8|t|ns.events"
    assert sql(setup + "BEGIN; " + scan * 3 + "COMMIT;").splitlines() == ["92"] * 3
    assert sql(counts) == "4|8"
    assert sql("SELECT count(*) FROM lakehouse.column_stats c WHERE NOT EXISTS "
               "(SELECT FROM lakehouse.table_stats t WHERE t.captured_at=c.captured_at "
               "AND t.snapshot_id=c.snapshot_id AND t.relid=c.relid)") == "0"
    # The second destination fails after the first succeeded. Roll back only
    # the statistics, restore the session, and start a clean subsequent batch.
    sql("CREATE TABLE committed(i int); ALTER TABLE lakehouse.column_stats "
        "ADD CONSTRAINT reject_batch CHECK (false) NOT VALID;")
    assert sql(setup + "BEGIN; INSERT INTO committed VALUES (1);" + scan +
               "COMMIT; SELECT current_user, count(*) FROM committed;"
               "ALTER TABLE lakehouse.column_stats DROP CONSTRAINT reject_batch;" +
               scan).splitlines() == ["92", "postgres|1", "92"]
    assert sql(counts) == "5|10"
    # Replace the destination after capture. Do not follow the new name.
    assert sql(setup + "BEGIN; " + scan + """
        ALTER TABLE lakehouse.column_stats RENAME TO saved;
        CREATE TABLE lakehouse.column_stats (LIKE lakehouse.saved);
        COMMIT;
        SELECT count(*) FROM lakehouse.column_stats;
        DROP TABLE lakehouse.column_stats;
        ALTER TABLE lakehouse.saved RENAME TO column_stats;
    """).splitlines() == ["92", "0"]
    assert sql(counts) == "5|10"
    # Cancellation during a flush must reach the application.
    sql("""
        CREATE FUNCTION cancel_stats() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE SQLSTATE '57014' USING MESSAGE = 'fixture cancellation';
        END $$;
        CREATE TRIGGER cancel_stats BEFORE INSERT ON lakehouse.column_stats
            FOR EACH STATEMENT EXECUTE FUNCTION cancel_stats();
    """)
    sql(setup + "BEGIN; INSERT INTO committed VALUES (2); " + scan + "COMMIT;", error="57014")
    sql("DROP TRIGGER cancel_stats ON lakehouse.column_stats; DROP FUNCTION cancel_stats()")
    assert sql("SELECT count(*) FROM committed") == "1"
    assert sql(counts) == "5|10"
    # Retention is independent of capture, capped per destination and age restricted.
    prune = (Path(__file__).resolve().parents[4] / "scripts/perf/prune_scan_stats.sql").read_text()
    for table in ("table_stats", "column_stats"):
        sql(f"UPDATE lakehouse.{table} SET captured_at=now()-interval '3 days' "
            f"WHERE ctid IN (SELECT ctid FROM lakehouse.{table} LIMIT 2)")
    sql("\\set keep_days 0\n\\set batch_rows 10\n" + prune, error="expected keep_days")
    assert sql(counts) == "5|10"
    for expected in ("4|9", "3|8", "3|8"):
        sql("\\set keep_days 2\n\\set batch_rows 1\n" + prune)
        assert sql(counts) == expected
    assert sql(setup + "BEGIN; SAVEPOINT s; " + scan + "ROLLBACK TO s; COMMIT;") == "92"
    assert sql(counts) == "4|10"
    # A missing field destination on current installations must not turn
    # the whole transaction into a legacy table-only capture.
    result = sql(setup + "BEGIN; SAVEPOINT s; ALTER TABLE lakehouse.column_stats "
                 "RENAME TO hidden; " + scan + "ROLLBACK TO s; " + scan + "COMMIT;" + counts)
    assert result.splitlines() == ["92", "92", "5|12"], result
    # Missing file metrics can yield zero even for nonempty columns.
    assert sql(setup + "SELECT count(DISTINCT score) FROM events;") == "4"
    assert sql("SELECT DISTINCT value_count_upper,metrics_covered,datatype_class,tier "
               "FROM lakehouse.column_stats WHERE field_name='score'") == "0|f|metrics-incomplete|T4"
    print("scan statistics policy, batching, rollback, cancellation and retention passed")


def main():
    if not __debug__:
        raise RuntimeError("this check requires assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    args = parser.parse_args()
    vector = json.loads(VECTOR_PATH.read_text())
    vector["data_files"][0]["physical_fields"][1]["name"] = "score"
    run(args, vector)
    extra = [dict(id=30+i, name=f"metric_{i}") for i in range(165)]
    vector["schema"].extend(field | dict(type="long", required=False) for field in extra)
    for file in vector["data_files"]:
        file["physical_fields"].extend(extra)
        for row in file["rows"]:
            row.extend(range(len(extra)))
    run(args, vector)


def run(args, vector):
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        pointer = materialize(vector, directory, admission.root)
        objects = {f"/warehouse/ns/events/{path.relative_to(directory)}": path.read_bytes()
                   for path in directory.rglob("*") if path.is_file()}
        objects[admission.catalog_route] = json.dumps({
            "metadata-location": f"{admission.root}/{pointer.relative_to(directory)}"
        }).encode()
        with revocable_origins(objects) as (endpoint, _, _), admission.cluster(
                args.bindir, args.module, 4) as sql:
            check(sql, endpoint, vector)


if __name__ == "__main__":
    main()
