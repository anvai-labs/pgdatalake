"""Exercise the read-only package on a disposable stock PostgreSQL 19 cluster."""

import argparse
from contextlib import contextmanager
import hashlib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess
import time
from threading import Event, Thread
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen
import uuid

# COUNT, the cuts and a scan's captured pin are this fixture's subject, and
# its ledgers are the scan's: by default a plan reads the snapshot's manifest
# metrics (module 06d) and would add requests of its own, so every statement
# here runs on the recorded source — except the mixed-format check, which
# sets both sources itself.
from publication_fixture import sql_recorded as sql


def trino_command(statement, *options):
    return ["docker", "exec", os.getenv("TRINO_CONTAINER", "pgdatalake-trino-1"),
           "trino", "--output-format", "TSV", *options, "--execute", statement]


def trino(statement):
    return subprocess.check_output(trino_command(statement), text=True, timeout=90).strip()


def check_view_mappings(db):
    # The role DDL is transactional and db is unique per fixture run.
    owner, reader = f"{db}_owner", f"{db}_reader"
    actual = sql(db, f"""
        BEGIN;
        CREATE ROLE {owner};
        CREATE ROLE {reader};
        GRANT USAGE ON FOREIGN SERVER lake TO {owner}, {reader};
        GRANT SELECT ON new_rows TO {owner}, {reader};
        CREATE USER MAPPING FOR {owner} SERVER lake OPTIONS
          (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        CREATE VIEW owner_rows AS SELECT id FROM new_rows;
        ALTER VIEW owner_rows OWNER TO {owner};
        CREATE VIEW invoker_rows WITH (security_invoker=true) AS SELECT id FROM new_rows;
        ALTER VIEW invoker_rows OWNER TO {owner};
        GRANT SELECT ON owner_rows, invoker_rows TO {reader};
        SET LOCAL ROLE {reader};
        SET LOCAL plan_cache_mode = force_generic_plan;
        PREPARE from_owner AS SELECT array_agg(id ORDER BY id) FROM owner_rows;
        PREPARE from_invoker AS SELECT array_agg(id ORDER BY id) FROM invoker_rows;
        EXECUTE from_owner;
        SELECT count(*) FROM owner_rows;
        DO $check$ BEGIN
            EXECUTE 'EXECUTE from_invoker';
            RAISE EXCEPTION 'invoker read without its mapping';
        EXCEPTION WHEN undefined_object THEN NULL; END $check$;
        RESET ROLE;
        CREATE USER MAPPING FOR {reader} SERVER lake OPTIONS
          (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        SET LOCAL ROLE {reader};
        EXECUTE from_invoker;
        SELECT count(*) FROM invoker_rows;
        RESET ROLE;
        DROP USER MAPPING FOR {owner} SERVER lake;
        SET LOCAL ROLE {reader};
        DO $check$ BEGIN
            EXECUTE 'EXECUTE from_owner';
            RAISE EXCEPTION 'owner view retained a dropped mapping';
        EXCEPTION WHEN undefined_object THEN NULL; END $check$;
        EXECUTE from_invoker;
        ROLLBACK;
    """)
    assert actual.splitlines() == ["{10,20,30}", "3", "{10,20,30}", "3", "{10,20,30}"], actual


def check_scan_abort_cleanup(db):
    # Both failures occur after a row has reached SQL projection. Continue
    # through a savepoint in the same session so backend exit cannot hide
    # leaked foreign scan handles.
    result = subprocess.run(
        ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db],
        input=r"""
            SET client_min_messages = debug1;
            CREATE FUNCTION cancel_read(bigint) RETURNS bigint AS $body$
            BEGIN
                PERFORM pg_cancel_backend(pg_backend_pid());
                PERFORM pg_sleep(1);
                RETURN $1;
            END
            $body$ LANGUAGE plpgsql VOLATILE;
            BEGIN;
            SAVEPOINT before_read;
            \set ON_ERROR_STOP off
            SELECT 1 / (id - id) FROM old_rows;
            \echo :SQLSTATE
            \set ON_ERROR_STOP on
            ROLLBACK TO before_read;
            SELECT array_agg(id ORDER BY id) FROM old_rows;
            \set ON_ERROR_STOP off
            SELECT cancel_read(id) FROM old_rows;
            \echo :SQLSTATE
            \set ON_ERROR_STOP on
            ROLLBACK TO before_read;
            SELECT array_agg(id ORDER BY id) FROM old_rows;
            COMMIT;
        """,
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    rows = result.stdout.splitlines()
    assert rows == ["22012", "{10,20,20,30}", "57014", "{10,20,20,30}"], result
    cleanup = "released FDW scan session and row reader during context reset"
    assert result.stderr.count(cleanup) == 2, result.stderr
    print("FDW SQL error and cancellation released both handles before same-session retry",
          flush=True)


def check_scan_measurement_settings(db):
    # SET alone accepts placeholders for extension settings. Load the
    # library and inspect the settings that PostgreSQL registered.
    registered = sql(db, """
        DO $$ BEGIN PERFORM lakehouse.version(); END $$;
        SELECT name FROM pg_settings
        WHERE name IN ('lakehouse.cache_enabled', 'lakehouse.rowgroup_pruning')
        ORDER BY name;
    """).splitlines()
    counters = {}
    for mode in ("off", "on"):
        plan = json.loads(sql(db, f"""
            SET lakehouse.cache_enabled = {mode};
            EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) SELECT id FROM old_rows;
        """))[0]["Plan"]
        assert plan["Actual Rows"] == 4, plan
        assert plan["Iceberg cache counters scope"] == (
            "backend-wide block-cache deltas since scan begin. Intervals may overlap."
        ), plan
        counters[mode] = [plan["Iceberg cache " + field]
                          for field in ("hits", "misses", "fetched bytes")]
    assert registered == ["lakehouse.cache_enabled", "lakehouse.rowgroup_pruning"], (registered, counters)
    assert counters["off"] == [0, 0, 0], counters
    assert counters["on"][1] > 0 and counters["on"][2] > 0, counters
    print(f"Plain-scan block cache counters {counters}", flush=True)


def check_aggregate_projection(db, pin):
    sql(db, f"""
        CREATE FOREIGN TABLE wide_rows (id bigint, seq integer) SERVER lake
          OPTIONS (table '{db}.events', snapshot_id '{pin}');
    """)
    query = "SELECT sum(id) FROM wide_rows WHERE id >= 20"
    plan = json.loads(sql(db, f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {query}"))[0]["Plan"]
    scan = plan["Plans"][0]
    assert scan["Node Type"] == "Foreign Scan" and scan["Actual Rows"] == 3, scan
    assert json.loads(scan["Lakehouse Projection"].rsplit(" (", 1)[0]) == ["id"], scan
    rows = sql(db, f"""
        {query};
        SELECT sum(id) FROM wide_rows WHERE seq IN (2, 4);
        SELECT to_jsonb(w) FROM wide_rows w WHERE id = 10;
    """).splitlines()
    assert rows[:2] == ["70", "50"] and json.loads(rows[2]) == {"id": 10, "seq": 1}, rows
    print(f"Aggregate projection at {pin}: only id; local qual and whole-row controls passed", flush=True)


def scoped_transport_sql(db, pin, port, table, remote_table="events"):
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
    prefix, _, enrolled = import_module("scoped-read-check").catalog_identity(db, remote_table)
    metadata = enrolled["metadata"]
    return f"""
        CREATE SERVER transport_scoped FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{catalog}', warehouse 'smoke', catalog_prefix '{prefix}',
             s3_endpoint 'http://127.0.0.1:{port}', s3_region 'us-east-1',
             expected_table_uuid '{metadata["table-uuid"]}', storage_root '{metadata["location"]}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER transport_scoped OPTIONS
            (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        CREATE FOREIGN TABLE {table} (id bigint) SERVER transport_scoped
            OPTIONS (table '{db}.{remote_table}', snapshot_id '{pin}');
    """


@contextmanager
def observe_object_store(*, tcp_nodelay=False):
    requests = []
    s3 = urlsplit(os.getenv("LH_S3", "http://127.0.0.1:9000"))

    class ObjectStore(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        # Timed loopback runs write headers and body separately. Avoid a
        # delayed-ACK wait on small responses on the client-facing socket.
        disable_nagle_algorithm = tcp_nodelay

        def do_GET(self):
            self.relay()

        def do_HEAD(self):
            self.relay()

        def relay(self):
            conn = HTTPConnection(s3.netloc, timeout=5)
            try:
                conn.request(self.command, self.path, headers=dict(self.headers))
                response = conn.getresponse()
                body = response.read()
                requests.append((self.client_address, self.command, self.path,
                                 self.headers.get("Range"), response.status,
                                 self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 "),
                                 len(body)))
                self.send_response(response.status)
                for name, value in response.getheaders():
                    name_lower = name.lower()
                    if name_lower in ("connection", "transfer-encoding"):
                        continue
                    if name_lower != "content-length" or self.command == "HEAD":
                        self.send_header(name, value)
                if self.command == "GET":
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if self.command == "GET":
                    self.wfile.write(body)
            finally:
                conn.close()

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), ObjectStore) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, requests
        finally:
            server.shutdown()
            thread.join()


def check_empty_filtered_batch(db, pin):
    # Both equalities are in the file's bounds, but no row matches both.
    empty = "id = 10::bigint AND seq = 4::int"
    winners = "id = 20::bigint AND seq >= 2::int AND seq <= 3::int"
    with observe_object_store() as (port, _):
        setup = scoped_transport_sql(db, pin, port, "scoped_wide_rows")
        setup += "ALTER FOREIGN TABLE scoped_wide_rows ADD COLUMN seq integer;"
        for table, enrollment in (("wide_rows", ""), ("scoped_wide_rows", setup)):
            for mode, removed in (("off", 4), ("on", 0)):
                output = sql(db, f"""
                    BEGIN;
                    {enrollment}
                    SET LOCAL max_parallel_workers_per_gather = 0;
                    SET LOCAL lakehouse.rowgroup_pruning = {mode};
                    EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
                        SELECT id, seq FROM {table} WHERE {empty};
                    SELECT (SELECT count(*) FROM {table} WHERE {empty}),
                           count(*), jsonb_agg(jsonb_build_array(id, seq) ORDER BY seq)
                    FROM {table} WHERE {winners};
                    ROLLBACK;
                """)
                plan, results = output.rsplit("\n", 1)
                scan = json.loads(plan)[0]["Plan"]
                assert scan["Node Type"] == "Foreign Scan" and scan["Actual Rows"] == 0, scan
                assert scan["Iceberg scan tasks"] == 1, scan
                assert scan["Iceberg rows (parquet metadata)"] == 4, scan
                assert "Filter" in scan and scan.get("Rows Removed by Filter", 0) == removed, scan
                empty_count, winner_count, rows = results.split("|")
                assert (empty_count, winner_count, json.loads(rows)) == (
                    "0", "2", [[20, 2], [20, 3]]
                ), (table, mode, results)
    print(f"Empty filtered batch at {pin}: scoped and unscoped FDW rows and counts agree",
          flush=True)


def check_read_transport_pool(db, pin):
    with observe_object_store() as (port, requests):
        result = sql(db, f"""
            DO $$ BEGIN PERFORM lakehouse.version(); END $$;
            SELECT setting FROM pg_settings WHERE name = 'lakehouse.transport_pool';
            BEGIN;
            {scoped_transport_sql(db, pin, port, 'transport_rows')}
            SET LOCAL lakehouse.cache_enabled = off;
            SELECT array_agg(id ORDER BY id) FROM transport_rows;
            SET LOCAL lakehouse.transport_pool = on;
            SELECT array_agg(id ORDER BY id) FROM transport_rows;
            ROLLBACK;
        """)
    assert result.splitlines() == ["off", "{10,20,20,30}", "{10,20,20,30}"], result
    midpoint = len(requests) // 2
    off, on = requests[:midpoint], requests[midpoint:]
    assert off and [entry[1:] for entry in off] == [entry[1:] for entry in on], requests
    connections = [len({entry[0] for entry in arm}) for arm in (off, on)]
    assert connections[0] > connections[1], (connections, requests)
    print(json.dumps({"case": "s3-read-transport-pool", "pin": str(pin),
                      "connections_off_on": connections, "requests_per_arm": len(off),
                      "bytes_per_arm": sum(entry[-1] for entry in off),
                      "rows": [10, 20, 20, 30]}), flush=True)


def checked_parquet_ranges(requests):
    coverage = {}
    count = 0
    byte_count = 0
    whole = []
    for _, method, path, byte_range, status, signed, length in requests:
        assert signed, (method, path, status)
        if method != "GET" or not path.partition("?")[0].endswith(".parquet"):
            continue
        if byte_range is None:
            assert status == 200, (status, path)
            whole.append((path, length))
            continue
        assert status == 206 and byte_range.startswith("bytes="), (status, byte_range)
        lo, hi = map(int, byte_range.removeprefix("bytes=").split("-"))
        assert length == hi - lo + 1, (byte_range, length)
        coverage.setdefault(path, []).append((lo, hi + 1))
        count += 1
        byte_count += length

    for path, intervals in coverage.items():
        union = []
        for lo, hi in sorted(intervals):
            if union and lo <= union[-1][1]:
                union[-1] = (union[-1][0], max(hi, union[-1][1]))
            else:
                union.append((lo, hi))
        coverage[path] = union
    return coverage, count, byte_count, sorted(whole)


def check_read_profile(db):
    # Run on both the stock package and the fork. Each pair is boot, override.
    settings = {
        "read_window_growth": ("budgeted", "off"),
        "decode_batch_rows": ("1024", "8192"),
        "read_coalescing": ("on", "off"),
        "parallel_small_ranges": ("off", "on"),
        "range_prefetch_concurrency": ("4", "16"),
        "parquet_range_gap_bytes": ("16384", "0"),
        "parquet_whole_group_threshold_bps": ("10000", "0"),
    }
    show = [f"SHOW lakehouse.{name}" for name in settings]
    boot, override = zip(*settings.values())
    statements = ["DO $$ BEGIN PERFORM lakehouse.version(); END $$", *show, "BEGIN"]
    statements.extend(f"SET LOCAL lakehouse.{name} = '{value}'" for name, (_, value) in settings.items())
    statements.extend([*show, "ROLLBACK", *show])
    statements.extend(f"SET lakehouse.{name} = '{value}'" for name, (_, value) in settings.items())
    statements.extend(show)
    statements.extend(f"RESET lakehouse.{name}" for name in settings)
    statements.extend(show)
    actual = sql(db, ";\n".join(statements) + ";").splitlines()
    assert actual == [*boot, *override, *boot, *override, *boot], actual


def check_window_growth_setting(db):
    setting = "lakehouse.read_window_growth"
    gap = "lakehouse.parquet_range_gap_bytes"
    aliases = {"bulk": ["bulk"], "on": ["1", "T", "tr", "tru", "true", "y", "ye", "yes"],
               "off": ["0", "f", "fa", "fal", "fals", "false", "n", "no", "of"]}
    statements = ["DO $$ BEGIN PERFORM lakehouse.version(); END $$",
                  f"SHOW {setting}", "SHOW lakehouse.read_coalescing", f"SHOW {gap}", "BEGIN",
                  "SET LOCAL lakehouse.read_coalescing = off", "SHOW lakehouse.read_coalescing",
                  f"SET LOCAL {gap} = 0", f"SHOW {gap}",
                  f"SET LOCAL {setting} = auto", f"SHOW {setting}"]
    expected = ["budgeted", "on", "16384", "off", "0", "auto"]
    for canonical, values in aliases.items():
        for value in values:
            statements.extend([f"SET LOCAL {setting} = '{value}'", f"SHOW {setting}"])
            expected.append(canonical)
    statements.extend([f"SET LOCAL {setting} = auto", "ROLLBACK", f"SHOW {setting}",
                       "SHOW lakehouse.read_coalescing", f"SHOW {gap}",
                       f"""DO $$ BEGIN
                           PERFORM set_config('{setting}', 'o', true);
                           RAISE EXCEPTION 'ambiguous read-window setting accepted';
                       EXCEPTION WHEN invalid_parameter_value THEN NULL; END $$"""])
    actual = sql(db, ";\n".join(statements) + ";").splitlines()
    assert actual == expected + ["budgeted", "on", "16384"], actual


def check_pruning_results(db):
    table = f"iceberg.{db}.temporal_bounds"
    # Pin both input types so Trino and PostgreSQL use the same VALUES coercion.
    values = """(1, DATE '1969-12-31', TIMESTAMP '1969-12-31 12:00:00',
                 CAST('0.1' AS REAL), CAST('0.1' AS DOUBLE PRECISION)),
                (2, DATE '1999-06-22', TIMESTAMP '1999-06-22 00:00:00',
                 CAST('NaN' AS REAL), CAST('NaN' AS DOUBLE PRECISION)),
                (3, DATE '1999-06-22', TIMESTAMP '1999-06-22 12:00:00',
                 CAST('0.1' AS REAL), CAST('0.1' AS DOUBLE PRECISION)),
                (4, NULL, NULL, NULL, NULL),
                (5, DATE '1999-06-22', TIMESTAMP '1999-06-22 23:59:59.600001', NULL, NULL)"""
    trino(f"CREATE TABLE {table} (id integer, d date, ts timestamp(6), "
          "score real, wide double) WITH (format='PARQUET')")
    try:
        trino(f"INSERT INTO {table} VALUES {values}")
        _, _, enrolled = import_module("scoped-read-check").catalog_identity(db, "temporal_bounds")
        pin = enrolled["metadata"]["current-snapshot-id"]
        predicates = (
            "2 < id",
            "score = 0.1::real",
            "score > 100::real",
            "100::real < score",
            "wide = 0.1::double precision",
            "wide > 100::double precision",
            "100::double precision < wide",
            "d BETWEEN DATE '1999-06-22' - INTERVAL '30 days' AND DATE '1999-06-22' + INTERVAL '30 days'",
            "TIMESTAMP '1999-06-22 00:00:00.000001' > d",
            "d = DATE '1999-06-22'",
            "d = TIMESTAMPTZ '1999-06-22 07:00:00+00'",
            "DATE '1999-06-22' <= ts",
            "ts = TIMESTAMPTZ '1999-06-22 07:00:00+00'",
            "ts > TIMESTAMP '1999-06-22 00:00:00.000001'",
            "ts = TIMESTAMP '1999-06-22 12:00:00'",
            "TIMESTAMP '1999-06-22 23:59:59.600001' = ts",
            "TIMESTAMP '1999-06-22 12:00:00' >= ts",
            "d < 'infinity'::date",
            "ts < 'infinity'::timestamp",
            "ts < TIMESTAMP '294276-12-31'",
        )
        def compare_ids(predicate, foreign, native):
            return (f"SELECT ARRAY(SELECT id FROM {foreign} WHERE {predicate} ORDER BY id) = "
                    f"ARRAY(SELECT id FROM {native} WHERE {predicate} ORDER BY id)")

        checks = [compare_ids(p, "ice_dates", "native_dates") for p in predicates]
        rounded = "ts = TIMESTAMP '1999-06-23 00:00:00'"
        checks.append(compare_ids(rounded, "ice_rounded", "native_rounded"))
        exact_float_ids = (
            ("score = 0.1::real", "1,3"),
            ("score > 100::real", "2"),
            ("100::real < score", "2"),
            ("wide = 0.1::double precision", "1,3"),
            ("wide > 100::double precision", "2"),
            ("100::double precision < wide", "2"),
        )
        for predicate, ids in exact_float_ids:
            checks.append(f"SELECT ARRAY(SELECT id FROM ice_dates WHERE {predicate} ORDER BY id) = ARRAY[{ids}]")
        result = sql(db, f"""
            SET timezone = 'America/Los_Angeles';
            SET lakehouse.rowgroup_pruning = on;
            CREATE FOREIGN TABLE ice_dates (id integer, d date, ts timestamp, score real, wide double precision) SERVER lake
                OPTIONS (table '{db}.temporal_bounds', snapshot_id '{pin}');
            CREATE FOREIGN TABLE ice_rounded (id integer, ts timestamp(0)) SERVER lake
                OPTIONS (table '{db}.temporal_bounds', snapshot_id '{pin}');
            CREATE TEMP TABLE native_dates (id integer, d date, ts timestamp, score real, wide double precision);
            INSERT INTO native_dates VALUES {values};
            CREATE TEMP VIEW native_rounded AS SELECT id, ts::timestamp(0) AS ts FROM native_dates;
            {" UNION ALL ".join(checks)};
            SET lakehouse.rowgroup_pruning = off;
            {" UNION ALL ".join(checks)};
        """)
        observed = result.splitlines()
        assert len(observed) == 2 * len(checks), (pin, observed)
        for mode, start in (("on", 0), ("off", len(checks))):
            arm = observed[start:start + len(checks)]
            labels = (*predicates, rounded, *(predicate for predicate, _ in exact_float_ids))
            assert arm == ["t"] * len(checks), (pin, mode, list(zip(labels, arm)))
    finally:
        trino(f"DROP TABLE {table}")


def check_demand_window(db):
    # Fix page row counts so both packages exercise a continued body read.
    table = f"iceberg.{db}.window_input"
    insert = (f"INSERT INTO {table} SELECT x, lower(to_hex(sha256(to_utf8(CAST(x AS varchar))))) "
              "FROM UNNEST(sequence(1, 4096)) t(x)")
    trino(f"CREATE TABLE {table} (id bigint, payload varchar) WITH (format='PARQUET')")
    try:
        command = trino_command(insert, "--session", "iceberg.parquet_writer_batch_size=1024",
                               "--session", "iceberg.parquet_writer_page_value_count=1024")
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, timeout=90)
        _, _, enrolled = import_module("scoped-read-check").catalog_identity(db, "window_input")
        pin = enrolled["metadata"]["current-snapshot-id"]
        payloads = "".join(hashlib.sha256(str(i).encode()).hexdigest() for i in range(1, 4097))
        expected = hashlib.md5(payloads.encode()).hexdigest()
        with observe_object_store() as (port, requests):
            setup = scoped_transport_sql(db, pin, port, "window_rows", "window_input")
            def run(mode, query):
                offset = len(requests)
                result = sql(db, f"""
                    BEGIN;
                    {setup}
                    ALTER FOREIGN TABLE window_rows ADD COLUMN payload text;
                    SET LOCAL lakehouse.read_window_growth = {mode};
                    SET LOCAL lakehouse.cache_enabled = off;
                    SET LOCAL lakehouse.read_coalescing = off;
                    SET LOCAL lakehouse.parquet_range_gap_bytes = 0;
                    SET LOCAL lakehouse.parquet_whole_group_threshold_bps = 10000;
                    {query};
                    ROLLBACK;
                """)
                return result, checked_parquet_ranges(requests[offset:])

            offset = len(requests)
            plan, _ = run("auto", "EXPLAIN (FORMAT JSON) SELECT id, payload FROM window_rows")
            assert json.loads(plan)[0]["Plan"]["Node Type"] == "Foreign Scan" and len(requests) == offset
            arms = []
            first_batches = {}
            for mode in ("off", "on", "auto"):
                result, empty = run(mode, "SELECT id, payload FROM window_rows LIMIT 0")
                assert result == "" and empty == ({}, 0, 0, []), (mode, result, empty)
                result, first = run(mode, "SELECT id, payload FROM window_rows LIMIT 1")
                row_id, payload = result.split("|")
                assert 1 <= int(row_id) <= 4096 and payload == hashlib.sha256(row_id.encode()).hexdigest()
                assert first[1] > 0 and not first[3], (mode, first)
                first_batches[mode] = first
                result, full = run(mode, "SELECT count(*), md5(string_agg(payload, '' ORDER BY id)) FROM window_rows")
                assert result == f"4096|{expected}", result
                arms.append(full)
        (before, off, off_bytes, whole_off), (after, on, on_bytes, whole_on), automatic = arms
        auto_coverage, auto, auto_bytes, whole_auto = automatic
        assert before == after == auto_coverage and not (whole_off or whole_on or whole_auto), arms
        assert on_bytes <= off_bytes and auto_bytes <= off_bytes, arms
        assert first_batches["auto"] == first_batches["off"], first_batches
        assert 0 < auto < off, arms
        assert 0 < on < off, (on, off)
        print(json.dumps({"case": "projected-window", "pin": str(pin), "rows": 4096,
                          "md5": expected, "range_gets_off_on": [off, on],
                          "parquet_bytes_off_on": [off_bytes, on_bytes],
                          "range_gets_auto": auto, "parquet_bytes_auto": auto_bytes,
                          "limit_one_parquet_bytes": {mode: first[2] for mode, first in first_batches.items()}}),
              flush=True)
    finally:
        trino(f"DROP TABLE {table}")


def check_coalesced_range_parity(db, pin, expected, *, limits=False):
    table = "coalescing_rows"
    full = f"SELECT jsonb_agg(jsonb_build_array(id, seq) ORDER BY seq) FROM {table}"
    queries = {"full": (full, expected)}
    if limits:
        queries.update({
            "limit0": (f"SELECT id, seq FROM {table} LIMIT 0", ""),
            "limit1": (f"SELECT id, seq FROM {table} LIMIT 1", "10|1"),
            "predicate": (full + " WHERE seq >= 2", expected[1:]),
        })

    with observe_object_store() as (port, requests):
        setup = scoped_transport_sql(db, pin, port, table)
        for cache in ("off", "on"):
            for name, (query, result) in queries.items():
                stats = []
                for gate in ("off", "on"):
                    start = len(requests)
                    output = sql(db, f"""
                        DO $$ BEGIN PERFORM lakehouse.version(); END $$;
                        BEGIN;
                        {setup}
                        ALTER FOREIGN TABLE {table} ADD COLUMN seq integer;
                        SET LOCAL lakehouse.transport_pool = off;
                        SET LOCAL lakehouse.cache_enabled = {cache};
                        SET LOCAL lakehouse.read_coalescing = {gate};
                        SET LOCAL lakehouse.parquet_range_gap_bytes = 0;
                        SET LOCAL lakehouse.parquet_whole_group_threshold_bps = 10000;
                        {query};
                        ROLLBACK;
                    """)
                    actual = json.loads(output) if isinstance(result, list) else output
                    assert actual == result, (name, cache, gate, actual, result)
                    stats.append(checked_parquet_ranges(requests[start:]))
                (off_coverage, off_gets, off_bytes, off_whole), (on_coverage, on_gets, on_bytes, on_whole) = stats
                assert on_coverage == off_coverage and on_bytes == off_bytes, (name, cache, stats)
                # The child pin additionally opens its position-delete Parquet object as a whole GET.
                assert off_whole == on_whole and len(off_whole) == (0 if limits else 1), (name, cache, stats)
                if name == "limit0":
                    assert off_gets == on_gets == 0, stats
                elif name == "full":
                    assert 0 < on_gets < off_gets, stats
                else:
                    assert on_gets <= off_gets, (name, cache, stats)
                print(json.dumps({"case": "coalescing-pinned-parity", "pin": str(pin), "query": name,
                                  "cache": cache, "off_gets": off_gets, "on_gets": on_gets,
                                  "range_bytes": on_bytes, "whole_parquet_gets": len(on_whole),
                                  "result": result}), flush=True)

def check_inflight_object_cancel(db, pin, method, scoped_pool=None, *,
                                 column_body=False, count_data_path=None, interrupt="cancel",
                                 coalesced=False):
    entered, release, expired = Event(), Event(), Event()
    requests, stalled = [], []
    parquet_data_ends = {}
    mode = scoped_pool or "off"
    table = "old_rows" if scoped_pool is None else "cancel_rows"
    case = "count-open" if count_data_path else "column-body" if column_body else "task-open"
    query = f"SELECT count(*) FROM {table}" if count_data_path else (
        f"SELECT array_agg(id ORDER BY id) FROM {table}"
    )
    expected = "3" if count_data_path else "{10,20,20,30}"
    if coalesced:
        case = "coalesced-body"
        query = (f"SELECT array_agg(id ORDER BY id)::text || ':' || "
                 f"array_agg(seq ORDER BY seq)::text FROM {table}")
        expected = "{10,20,20,30}:{1,2,3,4}"
    fatal_state = {"terminate": "57P01", "transaction-timeout": "25P04"}.get(interrupt)
    timeout_sql = {
        "statement-timeout": "SET LOCAL statement_timeout = '2s';",
        "transaction-timeout": "SET LOCAL transaction_timeout = '2s';",
    }.get(interrupt, "")
    s3 = urlsplit(os.getenv("LH_S3", "http://127.0.0.1:9000"))

    class ObjectStore(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0" if scoped_pool is None else "HTTP/1.1"

        def do_GET(self):
            self.relay()

        def do_HEAD(self):
            self.relay()

        def relay(self):
            conn = HTTPConnection(s3.netloc, timeout=5)
            try:
                conn.request(self.command, self.path, headers=dict(self.headers))
                upstream = conn.getresponse()
                body = upstream.read()
                path = self.path.split("?", 1)[0]
                is_parquet = path.endswith(".parquet")
                data_range = False
                # Identify column reads from the actual Parquet metadata boundary.
                if column_body and is_parquet and upstream.status == 206:
                    span, size_text = upstream.getheader("Content-Range").split()[1].split("/")
                    end, size = int(span.split("-")[1]), int(size_text)
                    data_range = end < parquet_data_ends.get(path, 0)
                    if end + 1 == size and len(body) >= 8 and body.endswith(b"PAR1"):
                        parquet_data_ends[path] = size - 8 - int.from_bytes(body[-8:-4], "little")
                hold = (not entered.is_set() and self.command == method
                        and is_parquet and (not column_body or data_range)
                        and (count_data_path is None or path == count_data_path)
                        and upstream.status == (200 if method == "HEAD" else 206))
                request = (self.client_address, self.command, self.path, self.headers.get("Range"),
                           self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 "))
                requests.append(request)

                def hold_reply():
                    stalled.append(request)
                    entered.set()
                    if not release.wait(5):
                        expired.set()
                if hold and method == "HEAD":
                    hold_reply()
                self.send_response(upstream.status)
                for name, value in upstream.getheaders():
                    if name.lower() in ("connection", "transfer-encoding"):
                        continue
                    if name.lower() != "content-length" or self.command == "HEAD":
                        self.send_header(name, value)
                if self.command == "GET":
                    self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if hold and method == "GET":
                    hold_reply()
                if self.command == "GET":
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                conn.close()

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), ObjectStore) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            app = f"cancel_{db[-16:]}_{interrupt}_{method.lower()}_{scoped_pool or 'unscoped'}"
            if scoped_pool is None:
                setup = f"ALTER SERVER lake OPTIONS (SET s3_endpoint 'http://127.0.0.1:{server.server_port}');"
            else:
                setup = scoped_transport_sql(db, pin, server.server_port, table)
            if coalesced:
                setup += (f"ALTER FOREIGN TABLE {table} ADD COLUMN seq integer;"
                          "SET LOCAL lakehouse.read_coalescing = on;")
            if count_data_path:
                explain = sql(db, f"BEGIN; {setup} EXPLAIN (FORMAT JSON) {query}; ROLLBACK;")
                assert '"Lakehouse count": "resolved on demand"' in explain, explain
            with subprocess.Popen(
                ["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-d", db],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env=os.environ | {"PGAPPNAME": app},
            ) as psql:
                try:
                    psql.stdin.write(rf"""
                        SET client_min_messages = debug1;
                        DO $$ BEGIN PERFORM lakehouse.version(); END $$;
                        BEGIN;
                        {setup}
                        SET LOCAL lakehouse.transport_pool = {mode};
                        SET LOCAL lakehouse.cache_enabled = off;
                        -- a file open sends the HEAD this drill holds (spec 23 §5's default sends none)
                        SET LOCAL lakehouse.skip_file_head = off;
                        SHOW lakehouse.transport_pool;
                        SELECT pg_backend_pid();
                        SAVEPOINT before_read;
                        {timeout_sql}
                        \set ON_ERROR_STOP off
                        {query};
                        \echo :SQLSTATE
                        \set ON_ERROR_STOP on
                        ROLLBACK TO before_read;
                        SELECT pg_backend_pid();
                        {query};
                        ROLLBACK;
                    """)
                    psql.stdin.close()
                    psql.stdin = None
                    assert entered.wait(10), f"no stalled Parquet {method} request"
                    pid = int(sql(db, f"SELECT pid FROM pg_stat_activity WHERE application_name = '{app}'"))
                    start = time.monotonic()
                    if interrupt in ("cancel", "terminate"):
                        signal = "pg_cancel_backend" if interrupt == "cancel" else "pg_terminate_backend"
                        assert sql(db, f"SELECT {signal}({pid})") == "t"
                    stdout, stderr = psql.communicate(timeout=12)
                    elapsed_ms = (time.monotonic() - start) * 1000
                    assert not expired.is_set(), (
                        f"{interrupt} waited for held {method} after {elapsed_ms:.1f} ms"
                    )
                    assert len(stalled) == 1, stalled
                    cleanup_count = stderr.count("during context reset")
                    held = stalled[0]
                    held_index = requests.index(held)
                    assert held[4], held
                    if mode == "on":
                        assert any(r[0] == held[0] for r in requests[:held_index]), requests
                    retry = [r for r in requests[held_index + 1:] if r[1:4] == held[1:4]]
                    if fatal_state:
                        assert psql.returncode != 0 and f"FATAL:  {fatal_state}:" in stderr, stderr
                        assert not requests[held_index + 1:], requests
                        retry_result = None
                    else:
                        assert psql.returncode == 0, stderr
                        assert stdout.splitlines() == [mode, str(pid), "57014", str(pid), expected], stdout
                        if not count_data_path:
                            assert cleanup_count == 1, stderr
                        if column_body:
                            assert "released FDW scan session and row reader during context reset" in stderr, stderr
                        assert retry and retry[0][0] != held[0] and retry[0][4], requests
                        retry_result = (
                            {"id": [10, 20, 20, 30], "seq": [1, 2, 3, 4]} if coalesced
                            else 3 if count_data_path else [10, 20, 20, 30]
                        )
                finally:
                    release.set()
                    if psql.poll() is None:
                        psql.kill()
        finally:
            server.shutdown()
            thread.join()
    print(json.dumps({"case": "inflight-object-cancel", "method": method, "pin": str(pin),
                      "phase": case, "range": held[3], "interrupt": interrupt,
                      "scope": "unscoped" if scoped_pool is None else "scoped", "pool": mode,
                      "fresh_retry_socket": bool(retry), "context_reset_count": cleanup_count,
                      "elapsed_ms": round(elapsed_ms, 1), "stalled_requests": len(stalled),
                      "sqlstate": fatal_state or "57014", "retry_result": retry_result}), flush=True)
    return held[3]


@contextmanager
def advance_ref_after_load(db, name, append):
    loads = []

    class Catalog(BaseHTTPRequestHandler):
        def do_GET(self):
            with urlopen("http://localhost:8181" + self.path, timeout=5) as upstream:
                body = upstream.read()
                content_type = upstream.headers["Content-Type"]
            if self.path.split("?", 1)[0].endswith(f"/namespaces/{db}/tables/{name}"):
                loads.append(json.loads(body)["metadata"].get("current-snapshot-id"))
                if len(loads) == 1:
                    # Complete a real commit after saving the load response.
                    # The first query can see only the saved response.
                    trino(append)
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Catalog) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/catalog", loads
        finally:
            server.shutdown()
            thread.join()


def check_ref_advance_during_fallback(db, table, history, child):
    with advance_ref_after_load(db, "events", f"INSERT INTO {table} VALUES (40,5)") as (endpoint, loads):
        result = sql(db, f"""
            BEGIN;
            ALTER SERVER lake OPTIONS (SET endpoint '{endpoint}');
            SELECT count(*) FROM live_rows;
            ROLLBACK;
        """)
    latest = int(trino(history))
    assert latest != child
    assert (result, loads) == ("3", [child]), (result, loads)
    assert sql(db, "SELECT array_agg(id ORDER BY id) FROM live_rows") == "{10,20,30,40}"
    print(f"head {child} → {latest} during LOAD; one LOAD and COUNT {result}", flush=True)



def plan_scan(plan):
    """The foreign scan node of a plan that may now be a Gather over a
    parallel foreign scan (spec 22 follow-up Slice 2: workers import the
    leader's plan); the serial plan is the plain scan itself."""
    if plan["Node Type"] == "Gather":
        assert plan["Parallel Aware"] is False and plan["Plans"][0]["Parallel Aware"], plan
        return plan["Plans"][0]
    return plan

def check_unsupported_row_format(db):
    relation = f"iceberg.{db}.orc_input"
    trino(f"CREATE TABLE {relation} WITH (format='ORC', format_version=2) AS SELECT BIGINT '7' AS id")
    try:
        assert trino(f"SELECT id FROM {relation}") == "7"
        sql(db, f"CREATE FOREIGN TABLE orc_input (id bigint) SERVER lake OPTIONS (table '{db}.orc_input')")
        for query in ("SELECT id FROM orc_input", "SELECT count(*) FROM orc_input"):
            sql(db, query, error="0A000")
        sql(db, "DROP FOREIGN TABLE orc_input")
    finally:
        trino(f"DROP TABLE {relation}")


def check_mixed_format_pruning(db):
    # Old and new Parquet files share a partition. Only their field metrics
    # can rule out the int file after promotion to long.
    name = "mixed_promotion"
    table = f"iceberg.{db}.{name}"
    key = 9007199254740993
    trino(f"CREATE TABLE {table} WITH (format='PARQUET', format_version=2, partitioning=ARRAY['p']) "
          "AS SELECT INTEGER '-7' AS id, INTEGER '1' AS p")
    try:
        inventory = f'iceberg.{db}."{name}$files"'
        old_parquet = set(trino(f"SELECT file_path FROM {inventory}").splitlines())
        trino(f"ALTER TABLE {table} ALTER COLUMN id SET DATA TYPE bigint")
        trino(f"INSERT INTO {table} VALUES ({key - 1}, 1), ({key}, 1), ({key}, 1), (NULL, 1)")
        # Avro row data is unsupported. An identity partition can exclude it
        # even for writers that omit per-column metrics on Avro data files.
        trino(f"ALTER TABLE {table} SET PROPERTIES format = 'AVRO'")
        trino(f"INSERT INTO {table} VALUES (-8, 0)")
        _, _, enrolled = import_module("scoped-read-check").catalog_identity(db, name)
        pin = enrolled["metadata"]["current-snapshot-id"]
        files = trino(f"SELECT file_format, file_path FROM {inventory}").splitlines()
        paths = {}
        for row in files:
            fmt, path = row.split("\t")
            uri = urlsplit(path)
            paths["/" + uri.netloc + unquote(uri.path)] = "old Parquet" if path in old_parquet else fmt.upper()
        assert set(paths.values()) == {"old Parquet", "PARQUET", "AVRO"}, files
        expected = [str(key), str(key)]
        where = f"WHERE p = 1 AND id > {key - 1}"
        assert trino(f"SELECT id FROM {table} FOR VERSION AS OF {pin} {where}").splitlines() == expected
        sql(db, f"CREATE FOREIGN TABLE {name} (id bigint, p integer) SERVER lake "
                f"OPTIONS (table '{db}.{name}', snapshot_id '{pin}')")
        modes = (("recorded", "default"), ("dynamic", "default"),
                 ("recorded", "metadata"), ("dynamic", "metadata"))
        evidence = {}
        for source, rows_mode in modes:
            evidence[source, rows_mode] = check_mixed_format_mode(
                db, name, paths, where, expected, source, rows_mode)
        # Both optional providers request the same unfiltered inventory. Turning
        # both on must not pay for a second failed estimate at this pin.
        assert len({rows for rows, _ in evidence.values()}) == 1, evidence
        assert evidence["dynamic", "metadata"] == evidence["dynamic", "default"], evidence
        sql(db, f"DROP FOREIGN TABLE {name}")
        print(json.dumps({"case": "mixed-format-promoted-bounds", "pin": str(pin),
                          "rows": expected, "pruned_data_file_requests": 0,
                          "estimates": [{"stats_source": source, "plan_rows_mode": mode,
                                         "plan_rows": rows, "planning_object_gets": len(gets)}
                                        for (source, mode), (rows, gets) in evidence.items()]}), flush=True)
    finally:
        trino(f"DROP TABLE {table}")


def check_mixed_format_mode(db, name, paths, where, expected, source, rows_mode):
    query = f"SELECT id FROM {name} {where}"
    module = "lakehouse" if os.environ.get("COUNT_FORK_SMOKE") == "1" else "anvai_lake_fdw"
    with observe_object_store() as (port, requests):
        # LOAD installs both planner hooks before the first statement referencing
        # the table, including on stock PG where the library is not preloaded.
        setup = (f"LOAD '{module}'; BEGIN; "
                 f"ALTER SERVER lake OPTIONS (SET s3_endpoint 'http://127.0.0.1:{port}'); "
                 f"SET LOCAL lakehouse.stats_source = '{source}'; "
                 f"SET LOCAL lakehouse.plan_rows_mode = '{rows_mode}'; "
                 "SET LOCAL max_parallel_workers_per_gather = 0; SET LOCAL lakehouse.cache_enabled = off;")
        explain = sql(db, f"{setup} EXPLAIN (FORMAT JSON) {query}; ROLLBACK;")
        estimate = json.loads(explain)[0]["Plan"]["Plan Rows"]
        assert all(unquote(urlsplit(entry[2]).path) not in paths for entry in requests), requests
        planned_gets = sorted(urlsplit(path).path for _, method, path, *_ in requests if method == "GET")
        if (source, rows_mode) == ("recorded", "default"):
            assert not requests, requests
        else:
            assert any(path.endswith(".avro") for path in planned_gets), planned_gets
        requests.clear()
        assert sql(db, f"{setup} {query}; ROLLBACK;").splitlines() == expected
        plan = json.loads(sql(db, f"{setup} EXPLAIN (ANALYZE, FORMAT JSON) {query}; ROLLBACK;"))[0]["Plan"]
        examined = plan["Iceberg files examined"]
        pruned = plan["Iceberg files pruned"]
        assert examined == len(paths) and pruned >= sum(role != "PARQUET" for role in paths.values()), plan
        assert plan["Actual Rows"] == len(expected) and plan["Iceberg scan tasks"] == examined - pruned, plan
        data_requests = [entry for entry in requests if unquote(urlsplit(entry[2]).path) in paths]
        assert {paths[unquote(urlsplit(entry[2]).path)] for entry in data_requests} == {"PARQUET"}, requests
        assert any(method == "GET" and 200 <= status < 300 and size > 0
                   for _, method, _, _, status, _, size in data_requests), data_requests
        # Partition zero needs only Avro. The wider predicate admits
        # both formats, so LIMIT must fail before it can return a Parquet row.
        requests.clear()
        for control in (f"SELECT count(*) FROM {name}", f"SELECT id FROM {name} WHERE p = 0",
                        f"SELECT id FROM {name} WHERE id >= -8 LIMIT 1"):
            sql(db, f"{setup} {control};", error="0A000")
        assert all(unquote(urlsplit(entry[2]).path) not in paths for entry in requests), requests
    return estimate, planned_gets


def check_serial_ref_movement(db, name, foreign_name, before, append, expected):
    query = f"SELECT id FROM {foreign_name}"
    with advance_ref_after_load(db, name, append) as (endpoint, loads):
        setup = f"""
            BEGIN;
            ALTER SERVER lake OPTIONS (SET endpoint '{endpoint}');
            SET LOCAL max_parallel_workers_per_gather = 2;
            SET LOCAL min_parallel_table_scan_size = 0;
            SET LOCAL parallel_setup_cost = 0;
            SET LOCAL parallel_tuple_cost = 0;
            SET LOCAL parallel_leader_participation = off;
        """
        plan = json.loads(sql(db, setup + f"EXPLAIN (FORMAT JSON) {query}; ROLLBACK;"))[0]["Plan"]
        assert loads == [], loads
        rows = sorted(int(row) for row in sql(db, setup + query + "; ROLLBACK;").splitlines())
        assert rows == expected and loads == [before], (name, before, loads, rows, expected)
        # The plan may be parallel (fork build, spec 22 follow-up Slice 2):
        # workers import the leader's exported plan and never ask the catalog,
        # so the leader's captured pin is what every process reads.  The stock
        # package keeps the serial Foreign Scan.
        scan = plan
        if plan["Node Type"] == "Gather":
            scan = plan["Plans"][0]
            assert scan["Parallel Aware"], plan
        assert scan["Node Type"] == "Foreign Scan", scan
    relation = f"iceberg.{db}.{name}"
    latest = int(trino(f'SELECT snapshot_id FROM iceberg.{db}."{name}$history" '
                       "ORDER BY made_current_at DESC LIMIT 1"))
    assert latest != before
    current = sorted(int(row) for row in trino(f"SELECT id FROM {relation}").splitlines())
    assert current == sorted(expected + [60, 60, 61]), current
    print(json.dumps({"case": "serial-ref-movement", "table": name,
                      "leader_pin": None if before is None else str(before),
                      "published_pin": str(latest), "catalog_loads": len(loads),
                      "rows": rows, "current_rows": current}), flush=True)


def check_first_snapshot(db):
    # Trino CREATE TABLE may create an empty snapshot. Create through the
    # catalog so this control has no snapshot until the first append.
    endpoint = "http://localhost:8181/catalog/v1"
    with urlopen(endpoint + "/config?warehouse=smoke", timeout=5) as response:
        config = json.load(response)
    prefix = (config.get("defaults", {}) | config.get("overrides", {})).get("prefix", "")
    name = "before_first_snapshot"
    request = Request(f'{endpoint}/{prefix + "/" if prefix else ""}namespaces/{db}/tables',
                      data=json.dumps({"name": name, "schema": {"type": "struct", "schema-id": 0,
                                      "fields": [{"id": 1, "name": "id", "type": "long",
                                                  "required": False}]},
                                       "properties": {"format-version": "2"}}).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=5) as response:
        metadata = json.load(response)["metadata"]
    relation = f"iceberg.{db}.{name}"
    try:
        assert metadata.get("current-snapshot-id") is None and not metadata.get("snapshots"), metadata
        sql(db, f"CREATE FOREIGN TABLE {name} (id bigint) SERVER lake OPTIONS (table '{db}.{name}')")
        check_serial_ref_movement(db, name, name, None,
                                  f"INSERT INTO {relation} VALUES (60),(60),(61)", [])
    finally:
        trino(f"DROP TABLE {relation}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, help="write evidence from this successful run")
    output = parser.parse_args().receipt
    if not __debug__:
        raise RuntimeError("the smoke requires Python assertions")
    if output is not None and output.exists():
        raise FileExistsError(output)
    started = time.monotonic()
    db = "stock_" + uuid.uuid4().hex
    restored = db + "_restore"
    table = f"iceberg.{db}.events"
    server_version = int(sql("postgres", "SHOW server_version_num"))
    fork = os.environ.get("COUNT_FORK_SMOKE") == "1"
    assert server_version // 10000 in ((20,) if fork else (17, 18, 19))
    # the receipt names the PostgreSQL 19 profile alone
    assert output is None or server_version // 10000 >= 19, "--receipt is not for PostgreSQL 17 or 18"
    sql("postgres", f"CREATE DATABASE {db}")
    try:
        sql(db, "CREATE EXTENSION lakehouse")
        check_read_profile(db)
        check_window_growth_setting(db)
        extension_version = sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'")
        assert extension_version == ("0.12" if fork else "0.1-fdw")
        if not fork:
            assert sql(db, "SELECT count(*) FROM pg_am WHERE amname='lakehouse'") == "0"
            assert sql(db, "SELECT to_regclass('lakehouse.lakehouse_delta_segments') IS NULL") == "t"
        sql("postgres", f"CREATE DATABASE {restored}")
        trino(f"CREATE SCHEMA iceberg.{db}")
        try:
            trino(f"CREATE TABLE {table} (id bigint, seq integer) WITH (format_version=2)")
            trino(f"INSERT INTO {table} VALUES (10,1),(20,2),(20,3),(30,4)")
            history = f'SELECT snapshot_id FROM iceberg.{db}."events$history" ORDER BY made_current_at DESC LIMIT 1'
            parent = int(trino(history))
            sql(db, f"""
                CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                  (endpoint 'http://localhost:8181/catalog', warehouse 'smoke', s3_endpoint 'http://localhost:9000');
                CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
                  (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                CREATE FOREIGN TABLE old_rows(id bigint) SERVER lake OPTIONS
                  (table '{db}.events', snapshot_id '{parent}');
                CREATE FOREIGN TABLE live_rows(id bigint) SERVER lake OPTIONS (table '{db}.events');
            """)
            check_unsupported_row_format(db)
            check_mixed_format_pruning(db)
            check_scan_measurement_settings(db)
            check_aggregate_projection(db, parent)
            check_empty_filtered_batch(db, parent)
            check_pruning_results(db)
            check_read_transport_pool(db, parent)
            check_demand_window(db)
            check_coalesced_range_parity(db, parent, [[10, 1], [20, 2], [20, 3], [30, 4]], limits=True)
            check_scan_abort_cleanup(db)
            for method in ("HEAD", "GET"):
                for scoped_pool in (None, "off", "on"):
                    check_inflight_object_cancel(db, parent, method, scoped_pool)
            single = check_inflight_object_cancel(db, parent, "GET", "on", column_body=True)
            merged = check_inflight_object_cancel(db, parent, "GET", "on", column_body=True,
                                                    coalesced=True)
            first_start, first_end = single.removeprefix("bytes=").split("-")
            merged_start, merged_end = merged.removeprefix("bytes=").split("-")
            assert first_start == merged_start and int(merged_end) > int(first_end), (single, merged)
            for interrupt in ("statement-timeout", "terminate", "transaction-timeout"):
                check_inflight_object_cancel(db, parent, "HEAD", "on", interrupt=interrupt)
            # Keep the PG session and generic plan alive across a real external commit.
            # Another engine's commit is seen at once only with no table
            # answers kept (spec 23 §4); within lakehouse.table_max_age it is not.
            delete = shlex.join(trino_command(f"DELETE FROM {table} WHERE seq=3"))
            reads = sql(db, rf"""
                SET lakehouse.table_max_age = 0;
                SET plan_cache_mode = force_generic_plan;
                PREPARE live AS SELECT array_agg(id ORDER BY id) FROM live_rows;
                PREPARE live_count AS SELECT count(*) FROM live_rows;
                EXECUTE live;
                EXECUTE live_count;
                \! {delete}
                EXECUTE live;
                EXECUTE live_count;
            """)
            print("same-backend ref advance:", reads.splitlines(), flush=True)
            assert reads.splitlines() == ["{10,20,20,30}", "4", "{10,20,30}", "3"], reads
            child = int(trino(history))
            assert child != parent
            check_coalesced_range_parity(db, child, [[10, 1], [20, 2], [30, 4]])
            assert int(trino(f'SELECT count(*) FROM iceberg.{db}."events$files" WHERE content=1')) > 0
            data_paths = trino(f'SELECT file_path FROM iceberg.{db}."events$files" WHERE content=0').splitlines()
            assert len(data_paths) == 1, data_paths
            data_file = urlsplit(data_paths[0])
            assert data_file.scheme == "s3" and data_file.path.endswith(".parquet"), data_file
            check_inflight_object_cancel(db, child, "HEAD", "on",
                                         count_data_path=f"/{data_file.netloc}{data_file.path}")
            sql(db, f"""
                CREATE FOREIGN TABLE new_rows(id bigint) SERVER lake OPTIONS
                  (table '{db}.events', snapshot_id '{child}');
            """)
            if not fork:
                plan = json.loads(sql(db, """
                    SET min_parallel_table_scan_size = 0;
                    SET parallel_setup_cost = 0;
                    SET parallel_tuple_cost = 0;
                    EXPLAIN (FORMAT JSON) SELECT id FROM live_rows
                """))
                assert plan_scan(plan[0]["Plan"])["Node Type"] == "Foreign Scan", plan
            dump = subprocess.check_output(["pg_dump", "--schema-only", db], text=True)
            sql(restored, dump)
            snapshots = []
            for name, pin, expected in (("old_rows", parent, [10, 20, 20, 30]),
                                        ("new_rows", child, [10, 20, 30])):
                reference = trino(f"SELECT id FROM {table} FOR VERSION AS OF {pin} ORDER BY id")
                assert [int(row) for row in reference.splitlines()] == expected
                for database in (db, restored):
                    actual = sql(database, f"SELECT id FROM {name} ORDER BY id")
                    assert actual == reference, (database, pin, actual, reference)
                snapshots.append({"snapshot_id": str(pin), "rows": [int(r) for r in actual.splitlines()]})
                print(f"snapshot={pin} rows={expected} stock/restore/Trino=equal", flush=True)
            for ft, want in [("old_rows", "4"), ("new_rows", "3")]:
                plan = json.loads(sql(db, f"EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) SELECT count(*) FROM {ft}"))[0]["Plan"]
                print("setrefs", ft, plan.get("Node Type"), plan.get("Output"), plan.get("Lakehouse count"), flush=True)
                rows = sql(db, f"SET plan_cache_mode=force_generic_plan; PREPARE n AS SELECT count(*) FROM {ft}; EXECUTE n; EXECUTE n; SELECT count(id) FROM {ft}")
                print("setrefs result", ft, rows.splitlines(), flush=True)
                assert plan["Node Type"] == "Foreign Scan", plan
                mode = plan["Lakehouse count"]
                if ft == "old_rows":
                    assert mode.startswith("computed at execution from manifest "), mode
                else:
                    assert mode == "counted visible rows at the selected snapshot", mode
                assert rows.splitlines() == [want, want, want]
            check_view_mappings(db)
            ordinary_plan = json.loads(sql(db, """
                BEGIN;
                DROP USER MAPPING FOR CURRENT_USER SERVER lake;
                EXPLAIN (VERBOSE, FORMAT JSON) SELECT id FROM old_rows;
                ROLLBACK;
            """))[0]["Plan"]
            assert ordinary_plan["Node Type"] == "Foreign Scan", ordinary_plan
            actual = sql(db, """
                BEGIN;
                DROP USER MAPPING FOR CURRENT_USER SERVER lake;
                EXPLAIN (VERBOSE, FORMAT JSON) SELECT count(*) FROM old_rows;
                SELECT count(*) FROM old_rows LIMIT 0;
                ROLLBACK;
            """)
            plan = json.loads(actual)[0]["Plan"]
            assert plan["Node Type"] == "Foreign Scan", plan
            assert plan["Lakehouse count"] == "resolved on demand", plan
            print("Ordinary EXPLAIN, COUNT EXPLAIN and COUNT LIMIT 0 succeeded with no mapping",
                  flush=True)
            for statement in ("INSERT INTO new_rows VALUES (42)", "UPDATE new_rows SET id=42",
                              "DELETE FROM new_rows"):
                sql(db, statement, error="0A000")
            check_ref_advance_during_fallback(db, table, history, child)
            if fork:
                counts = sql(db, f"""
                    SELECT array_agg(id ORDER BY id) FROM live_rows FOR VERSION AS OF {child};
                    SELECT count(*) FROM live_rows FOR VERSION AS OF {child};
                    SELECT count(*) FROM live_rows;
                """)
                assert counts.splitlines() == ["{10,20,30}", "3", "4"], counts
                print(f"native historical pin {child} retained COUNT 3 with latest COUNT 4", flush=True)
                check_first_snapshot(db)
                latest = int(trino(history))
                check_serial_ref_movement(db, "events", "live_rows", latest,
                                          f"INSERT INTO {table} VALUES (60,6),(60,7),(61,8)",
                                          [10, 20, 30, 40])
        finally:
            trino(f"DROP TABLE IF EXISTS {table}")
            trino(f"DROP SCHEMA iceberg.{db}")
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {restored}")
        sql("postgres", f"DROP DATABASE {db}")

    if output is not None:
        # Hash the module from the fixture server's installation. Run in a clean
        # checkout and disposable prefix; this is a smoke receipt, not provenance.
        libdir = sql("postgres", "SELECT setting FROM pg_config WHERE name='PKGLIBDIR'")
        module = Path(libdir) / "anvai_lake_fdw.so"
        with module.open("rb") as artifact:
            digest = hashlib.file_digest(artifact, "sha256").hexdigest()
        core_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True,
                                           cwd=Path(__file__).resolve().parent).strip()
        receipt = {
            "contract_major": 1, "contract_minor": 0,
            "profile": "stock-pg19-lakekeeper-seaweedfs-trino-v2",
            "core_sha": core_sha, "module_sha256": digest,
            "platform": f"{platform.system().lower()}-{platform.machine()}",
            "server_version_num": server_version, "extension_version": extension_version,
            "passed": ["published_serial_scan", "snapshot_id_option", "v2_position_delete",
                       "prepared_ref_refresh", "schema_restore", "foreign_dml_rejected",
                       "view_mapping_roles"],
            "parent": snapshots[0], "child": snapshots[1],
        }
        example_path = (Path(__file__).resolve().parents[4]
                        / "specs/lakehouse/modules/fixtures/stock-reader-v1.json")
        example = json.loads(example_path.read_text())["receipt"]
        for key in ("contract_major", "profile", "extension_version"):
            assert receipt[key] == example[key], key
        assert set(example) <= receipt.keys()
        assert set(example["passed"]) <= set(receipt["passed"])
        for pin in ("parent", "child"):
            assert receipt[pin]["rows"] == example[pin]["rows"]
        with output.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(receipt, indent=2) + "\n")
    print(f"Stock smoke completed in {time.monotonic() - started:.2f}s", flush=True)


if __name__ == "__main__":
    main()
