"""Check shared file-open admission for foreign scans and managed Iceberg cuts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Condition, Event
from time import monotonic, sleep
from uuid import uuid4

from embedded_reader_fixture import VECTOR_PATH, materialize

recorder = import_module("scoped-read-check").recorder
root = "s3://warehouse/ns/events"
catalog_route = "/v1/site/namespaces/ns/tables/events"
# the stock install script, run by hand in a schema of its own (without its
# psql guard, which stops a script run outside CREATE EXTENSION)
fdw_sql = "".join(line for line in (Path(__file__).resolve().parents[3]
                                    / "backend/access/lakehouse/stock/lakehouse--0.1-fdw.sql")
                  .read_text().splitlines(keepends=True) if not line.startswith("\\echo "))


@contextmanager
def cluster(bindir, module, limit, *, memory_budget=False, autovacuum=True):
    with TemporaryDirectory() as tmp:
        data = Path(tmp) / "data"
        subprocess.run([bindir / "initdb", "-D", data, "-A", "trust", "-U", "postgres", "--no-locale", "-E", "UTF8"],
                       check=True, stdout=subprocess.DEVNULL)
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"\nport=5432\nlisten_addresses=''\nunix_socket_directories='{tmp}'\n"
                         f"shared_preload_libraries='{module}'\nlakehouse.file_open_server_limit={limit}\n"
                         # The drill holds the HEAD a file open sends; the
                         # manifest-length open, on by default (spec 23 §5),
                         # would send none.
                         "lakehouse.skip_file_head=off\n")
            if module.name == "lakehouse.so":
                config.write("lakehouse.publisher_enabled=off\n")
            if memory_budget:
                config.write("lakehouse.memory_budget=on\nlakehouse.memory_total_kb='64MB'\n"
                             "lakehouse.instance_cache_dirs='none'\n")
            if not autovacuum:
                config.write("autovacuum=off\n")
        ctl = [bindir / "pg_ctl", "-D", data, "-w"]
        subprocess.run(ctl + ["-l", Path(tmp) / "pg.log", "start"], check=True, stdout=subprocess.DEVNULL)
        try:
            def sql(statement, *, app="monitor", user="postgres", error=None, no_warnings=False, messages=None):
                env = os.environ | dict(PGHOST=tmp, PGPORT="5432", PGDATABASE="postgres",
                                        PGUSER=user, PGAPPNAME=app, PGOPTIONS="")
                result = subprocess.run([bindir / "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                                         "-v", "VERBOSITY=verbose"], input=statement, env=env,
                                        capture_output=True, text=True, timeout=25)
                if messages is not None:
                    messages.extend(result.stderr.splitlines())
                if error:
                    assert result.returncode and error in result.stderr, result
                elif result.returncode or (no_warnings and "WARNING:" in result.stderr):
                    raise RuntimeError(result.stderr)
                return result.stdout.strip()
            yield sql
        finally:
            subprocess.run(ctl + ["-m", "fast", "stop"], check=True, stdout=subprocess.DEVNULL)


def wait_for_backend(sql, app):
    until = monotonic() + 10
    while monotonic() < until:
        pid = sql(f"SELECT pid FROM pg_stat_activity WHERE application_name='{app}' "
                  "AND wait_event_type='Extension' AND wait_event='LakehouseFileOpen'")
        if pid:
            return int(pid)
        sleep(0.02)
    raise AssertionError(f"{app} did not wait for file admission")


# Only the fork and stock 19 include the cache diagnostic implementation.
# Bind its C entry point privately in each test session on those builds.
WORK = "SELECT pg_temp.reader_memory()->'parquet_metadata';"


def check_validation_age(sql, catalog, objects, data_paths, pin, expected, diagnostic):
    # The enrolled server uses a scoped grant. Only the separate, static
    # attachment qualifies for retained Parquet ranges in this fixture.
    conditional = []
    requests = []
    failure_status = None
    target = "/warehouse/ns/events/data/part-0.parquet"
    replacement = target.replace("part-0", "part-1")
    old, new = '"123456789abcdef0123456789abcdef0"', '"223456789abcdef0123456789abcdef0"'
    replace_on_probe = replaced = False
    refused = []

    def static_catalog(method, path, headers):
        if method == "GET" and path.split("?")[0] == "/v1/config":
            return 200, [("Content-Length", "2")], b"{}"
        if path == "/v1/namespaces/ns/tables/events":
            return catalog(method, catalog_route, headers)
        return 404, [], b""

    def static_objects(method, path, headers):
        nonlocal replaced
        request = (path, method, headers.get("Range", ""), headers.get("If-Match", ""))
        requests.append(request)
        changed = replaced and path == target
        if changed and headers.get("If-Match", new) != new:
            refused.append(request)
            return 412, [("Content-Length", "0")], b""
        status, response, body = objects(method, replacement if changed else path, headers)
        if status in (200, 206):
            tag = new if changed else old
            response = [(key, tag if key == "ETag" else value) for key, value in response]
            if failure_status and path == target:
                if restored.exists():
                    if method == "GET" and status == 206:
                        reacquired.append(headers["Range"])
                elif refused or (target in conditional if demand else headers.get("Range") == "bytes=0-0"):
                    if failure_status == 206:
                        # Return the real first byte. Change only one piece
                        # of evidence about the object that supplied it.
                        fields = dict(response)
                        if phase == "changed-etag":
                            fields["ETag"] = new
                        elif phase == "missing-etag":
                            del fields["ETag"]
                        elif phase == "changed-size":
                            size = int(fields["Content-Range"].split("/")[1])
                            fields["Content-Range"] = f"bytes 0-0/{size + 1}"
                        refused.append(request)
                        return status, list(fields.items()), body
                    refused.append(request)
                    return failure_status, [("Content-Length", "0")], b""
            if method == "GET" and path in data_paths and headers.get("If-Match") == tag:
                if headers.get("Range") == "bytes=0-0" and status == 206 and len(body) == 1:
                    conditional.append(path)
                    if replace_on_probe and path == target:
                        replaced = True
        return status, response, body

    with recorder(static_catalog) as endpoint, recorder(static_objects) as storage, TemporaryDirectory() as tmp:
        sql(f"""
            CREATE SERVER age_source FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{storage}');
            CREATE USER MAPPING FOR batch SERVER age_source OPTIONS
                (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
            GRANT USAGE ON FOREIGN SERVER age_source TO batch;
            CREATE FOREIGN TABLE age_events(score bigint, customer_key text, disjoint_key bigint)
                SERVER age_source OPTIONS (table 'ns.events', snapshot_id '{pin}');
            ALTER FOREIGN TABLE age_events OWNER TO batch;
        """)
        query = "SELECT json_agg(score ORDER BY score) FROM age_events;"
        turn = f"SET ROLE batch; {query} RESET ROLE; SHOW lakehouse.validation_age_stats; "
        lines = sql("SET max_parallel_workers_per_gather=0; SET lakehouse.instance_cache=off; "
                    "SET lakehouse.skip_file_head=on; SET lakehouse.range_cache_memory_kb=256000; "
                    "SET lakehouse.file_open_concurrency=1; SET lakehouse.stats_source=dynamic; "
                    "SET lakehouse.validation_age_shadow=on; " + turn * 3 +
                    "SET lakehouse.validation_age_shadow=on; SHOW lakehouse.validation_age_stats; "
                    "SET lakehouse.validation_age_shadow=off; SHOW lakehouse.validation_age_stats;").splitlines()
        assert len(lines) == 8 and all(json.loads(row) == expected for row in lines[:6:2]), lines
        cold, first, repeat, reset, disabled = map(json.loads, lines[1:6:2] + lines[-2:])
        assert cold["probes"] == 0 and first["probes"] == len(data_paths), (cold, first)
        assert first["hits_300s"] == first["hits_600s"] == 0, first
        assert repeat["hits_configured"] == repeat["hits_300s"] == repeat["hits_600s"] == first["probes"], repeat
        assert repeat["probes"] == 2 * first["probes"] == len(conditional), (repeat, conditional)
        assert set(conditional) == data_paths and repeat["failures"] == 0, repeat
        assert reset == cold and disabled == {}, (reset, disabled)

        # Compare the same two scans in fresh backends on every package.
        def observe(profile, mode="off"):
            requests.clear()
            conditional.clear()
            output = sql(f"""
                {diagnostic}
                SET max_parallel_workers_per_gather=0;
                SET lakehouse.instance_cache=off;
                SET lakehouse.skip_file_head=on;
                SET lakehouse.range_cache_memory_kb=256000;
                SET lakehouse.file_open_concurrency=1;
                SET lakehouse.stats_source=dynamic;
                SET lakehouse.read_profile={profile};
                SET lakehouse.parquet_metadata_cache={mode};
                SET ROLE batch;
                EXPLAIN (COSTS OFF) {query}
                {query}
                {query}
                RESET ROLE;
                {WORK if diagnostic else ""}
            """).splitlines()
            if diagnostic:
                work = json.loads(output.pop())
                n = 2 * len(data_paths) if profile == "on" else 0
                hits = len(data_paths) if mode in ("footer", "full") else 0
                assert work["opens"] == n and work["hits"] == hits, work
                assert work["parses"] == work["parsed"] == n - hits, work
                if mode != "off":
                    assert work["matches"] == work["admissions"] == len(data_paths), work
            assert list(map(json.loads, output[-2:])) == [expected] * 2, output
            assert len(conditional) == len(data_paths) and set(conditional) == data_paths, conditional
            return output, sorted(requests)

        assert sql("SHOW lakehouse.parquet_metadata_cache") == "off"
        sql("SET lakehouse.parquet_metadata_cache=footer", user="batch", error="42501")
        control = observe("off")
        for mode in ("off", "shadow", "footer", "full"):
            assert observe("on", mode) == control, mode

        setup = """
            SET lakehouse.parquet_metadata_cache=full;
            SET lakehouse.skip_file_head=on;
            SET lakehouse.range_cache_memory_kb=256000;
            SET lakehouse.file_open_concurrency=1;
            SET lakehouse.stats_source=dynamic;
            SET max_parallel_workers_per_gather=0;
        """
        strict = setup + """
            SET lakehouse.instance_cache=off;
            SET lakehouse.parquet_validation_ttl_sec=0;
        """
        # Admit a warm footer, then replace part-0 before its first score
        # read. The open must fail even though the new object has the same
        # length. A subsequent statement must see the replacement.
        replace_on_probe = True
        for mode in ("off", "shadow", "footer", "full"):
            replaced = False
            refused.clear()
            requests.clear()
            messages = []
            output = sql(strict + f"""
                {diagnostic}
                SET lakehouse.parquet_metadata_cache={mode};
                SET lakehouse.read_profile=on;
                SET ROLE batch;
                SELECT sum(disjoint_key) FROM age_events;
                \\set ON_ERROR_STOP off
                {query}
                \\echo :SQLSTATE
                \\set ON_ERROR_STOP on
                RESET ROLE;
                {WORK if diagnostic else ""}
                SET ROLE batch;
                {query}
                RESET ROLE;
                {WORK if diagnostic else ""}
            """, messages=messages).splitlines()
            reads = [req[1:] for req in requests if req[0] == target]
            assert output[:2] == [str(1000 * len(expected)), "22000"], (mode, reads, output, messages)
            assert len(refused) == 1, reads
            method, span, tag = refused[0][1:]
            assert method == "GET" and span.startswith("bytes=") and span != "bytes=0-0" and tag == old, reads
            assert ("GET", span, new) in reads, reads
            if diagnostic:
                before, after = json.loads(output.pop(2)), json.loads(output.pop())
                assert (before["hits"] > 0) == (mode in ("footer", "full")), before
                assert after["parsed"] > before["parsed"], (before, after)
            assert json.loads(output[2]) == [101 if n == 100 else n for n in expected], output
        replace_on_probe = replaced = False

        # A shared storage principal never grants a SQL column. Keep all
        # checks in the same backend through a prepared statement and DDL.
        statements = f"""
            {diagnostic}
            SET lakehouse.read_profile=on;
            SET ROLE batch;
            SELECT json_agg(score ORDER BY score) FROM age_events;
            RESET ROLE;
            SET ROLE limited;
            PREPARE allowed AS SELECT json_agg(score ORDER BY score) FROM age_events;
            EXECUTE allowed;
            DO $$ BEGIN
                PERFORM score FROM age_events WHERE disjoint_key < 0;
                RAISE EXCEPTION 'unauthorized predicate succeeded';
            EXCEPTION WHEN insufficient_privilege THEN NULL; END $$;
            RESET ROLE;
            REVOKE SELECT(score) ON age_events FROM limited;
            SET ROLE limited;
            DO $$ BEGIN
                EXECUTE 'EXECUTE allowed';
                RAISE EXCEPTION 'revoked projection succeeded';
            EXCEPTION WHEN insufficient_privilege THEN NULL; END $$;
            RESET ROLE;
            GRANT SELECT(score) ON age_events TO limited;
            SET ROLE limited;
            EXECUTE allowed;
            RESET ROLE;
            {WORK if diagnostic else ""}
            ALTER USER MAPPING FOR limited SERVER age_source OPTIONS (SET s3_secret_key 'rotated-fixture');
            SET ROLE limited;
            EXECUTE allowed;
            RESET ROLE;
            {WORK if diagnostic else ""}
        """
        sql("""
            CREATE ROLE limited;
            CREATE USER MAPPING FOR limited SERVER age_source OPTIONS
                (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
            GRANT USAGE ON FOREIGN SERVER age_source TO limited;
            GRANT SELECT(score) ON age_events TO limited;
        """)
        for instance in ("off", "on"):
            output = sql(setup + f"SET lakehouse.instance_cache={instance};" + statements).splitlines()
            if diagnostic:
                before = json.loads(output.pop(3))
                after = json.loads(output.pop())
                assert before["hits"] >= len(data_paths), before
                assert before["hits"] == after["hits"], (before, after)
                assert after["parsed"] - before["parsed"] == len(data_paths), (before, after)
            assert list(map(json.loads, output)) == [expected] * 4, output
            sql("ALTER USER MAPPING FOR limited SERVER age_source OPTIONS (SET s3_secret_key 'fixture-secret')")
        # Fail at the mandatory probe or on the next demand after a
        # successful probe. Restore only when psql opens the result file
        # after the error, so a retry cannot masquerade as recovery.
        failures = (("changed-etag", 206, "58030"), ("missing-etag", 206, "58030"), ("changed-size", 206, "58030"),
                    ("probe", 403, "58030"), ("probe", 404, "LD001"), ("probe", 412, "58030"),
                    ("demand", 403, "22000"), ("demand", 404, "LD001"))
        for phase, failure_status, state in failures:
            demand = phase == "demand"
            warm = "SELECT sum(disjoint_key) FROM age_events;" if demand else query
            for mode in ("off", "shadow", "footer", "full"):
                restored = Path(tmp) / f"{phase}-{failure_status}-{mode}"
                refused.clear()
                conditional.clear()
                reacquired = []
                messages = []
                output = sql(strict + f"""
                    {diagnostic}
                    SET lakehouse.parquet_metadata_cache={mode};
                    SET lakehouse.read_profile=on;
                    SET ROLE batch;
                    {warm}
                    \\set ON_ERROR_STOP off
                    {query}
                    \\echo :SQLSTATE
                    \\set ON_ERROR_STOP on
                    RESET ROLE;
                    {WORK if diagnostic else ""}
                    SET ROLE batch;
                    \\o '{restored}'
                    {query}
                """, messages=messages).splitlines()
                if diagnostic:
                    work = json.loads(output.pop())
                assert len(output) == 2 and output[1] == state, (phase, mode, failure_status, output, messages)
                assert json.loads(restored.read_text()) == expected, output
                if demand:
                    assert output[0] == str(1000 * len(expected)), output
                    assert len(refused) == 1, refused
                    path, method, span, tag = refused[0]
                    assert (path, method, tag) == (target, "GET", old), refused
                    assert span.startswith("bytes=") and span != "bytes=0-0" and span in reacquired, reacquired
                    if diagnostic:
                        # Count every warm open through the failed demand,
                        # so another file's hit cannot hide a cold footer.
                        opened = work["opens"] - len(data_paths)
                        assert opened > 0, work
                        assert work["hits"] == (opened if mode in ("footer", "full") else 0), work
                        assert work["matches"] == (opened if mode != "off" else 0), work
                else:
                    assert json.loads(output[0]) == expected, output
                    assert refused == [(target, "GET", "bytes=0-0", old)], (phase, mode, failure_status, refused)
                    assert any(span != "bytes=0-0" for span in reacquired), (phase, mode, failure_status, reacquired)


# What a foreign scan's EXPLAIN ANALYZE prints from the executor's own state,
# and where the telemetry record of the same run holds it.
RECORDED = {
    "Iceberg file open requested width": ("file_open", "requested"),
    "Iceberg file open peak grant": ("file_open", "peak_grant"),
    "Iceberg file open waits": ("file_open", "waits"),
    "Iceberg file open waves": ("file_open_queue", "waves"),
    "Iceberg file open peak wave size": ("file_open_queue", "peak_wave_files"),
    "Iceberg footer lookahead started": ("file_open_queue", "lookahead_started"),
    "Iceberg footer lookahead reused": ("file_open_queue", "lookahead_reused"),
    "Iceberg footer lookahead deferred": ("file_open_queue", "lookahead_deferred"),
    "Iceberg footer lookahead discarded": ("file_open_queue", "lookahead_discarded"),
    "Iceberg footer lookahead buffered": ("file_open_queue", "lookahead_buffered"),
}


def assert_recorded(sql, plan):
    """One telemetry event holds exactly the counts this EXPLAIN printed."""
    events = sql("SELECT reader_event->'scans' FROM lakehouse.query_stats "
                 "ORDER BY captured_at DESC LIMIT 20").splitlines()
    printed = {where: plan[line] for line, where in RECORDED.items()}
    records = [{where: scans[0][where[0]][where[1]] for where in RECORDED.values()}
               for scans in map(json.loads, events) if len(scans) == 1]
    assert printed in records, (printed, records)


def check(args, directory):
    vector = json.loads(VECTOR_PATH.read_text())
    managed = args.module.name == "lakehouse.so"
    # The managed enrollment qualifies exactly one schema. Give the older
    # file its current field names, keeping its distinct physical column order.
    vector["data_files"][0]["physical_fields"][1]["name"] = "score"
    template = vector["data_files"][-1]
    for index in range(12):
        vector["data_files"].append(template | {"id": f"part-{index}.parquet", "rows": [[100 + index, "keep"]]})
    # A disjoint key forces the bound to exclude every physical probe group.
    vector["schema"].append(dict(id=13, name="disjoint_key", type="long", required=False))
    for file in vector["data_files"]:
        file["physical_fields"] = [*file["physical_fields"], dict(id=13, name="disjoint_key")]
        file["rows"] = [[*row, 1000] for row in file["rows"]]
        endpoint_value = [dict(key=13, value=(1000).to_bytes(8, "little", signed=True))]
        file["bounds"] = dict(lower_bounds=endpoint_value, upper_bounds=endpoint_value)
    data_paths = {f"/warehouse/ns/events/data/{file['id']}" for file in vector["data_files"]}
    expected = [10, 12, 20, 20, 30, *range(100, 112), None]
    pointer = materialize(vector, directory, root)
    assert (directory / "data/part-0.parquet").stat().st_size == (directory / "data/part-1.parquet").stat().st_size
    metadata = json.loads(pointer.read_text())
    # The table never had another schema. As in Iceberg, its first is number 0:
    # a later number alone would say that older schemas were removed, and then
    # a read by name rules out no file (module 06r, column identity).
    metadata["schemas"] = [s | {"schema-id": 0} for s in metadata["schemas"]
                           if s["schema-id"] == metadata["current-schema-id"]]
    metadata["current-schema-id"] = 0
    for snapshot in metadata["snapshots"]:
        snapshot["schema-id"] = 0
    pointer.write_text(json.dumps(metadata))
    entered = Condition()
    probe_overlap = Event()
    probing_heads = 0
    head_overlap = Event()
    held_heads = 0
    release = Event()
    release.set()

    def catalog(method, path, headers):
        if method != "GET" or path != catalog_route:
            return 404, [], b""
        body = json.dumps({"metadata-location": f"{root}/{pointer.relative_to(directory)}"}).encode()
        return 200, [("Content-Length", str(len(body)))], body

    def objects(method, path, headers):
        nonlocal held_heads, probing_heads
        if probe_overlap.is_set() and method == "HEAD" and "/part-" in path:
            with entered:
                probing_heads += 1
                if probing_heads == 2:
                    head_overlap.set()
            if not head_overlap.wait(4):
                return 503, [], b""
        if not headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 Credential=fixture-key/"):
            return 403, [], b""
        if path in data_paths and method == "HEAD" and not release.is_set():
            with entered:
                held_heads += 1
                entered.notify_all()
            if not release.wait(20):
                return 503, [], b""
        file = directory / path.removeprefix("/warehouse/ns/events/")
        if not file.is_file():
            return 404, [], b""
        body = file.read_bytes()
        status = 200
        response = [("ETag", '"fixture"'), ("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")]
        if "Range" in headers:
            first, last = map(int, headers["Range"].removeprefix("bytes=").split("-"))
            last = min(last, len(body) - 1)
            response.append(("Content-Range", f"bytes {first}-{last}/{len(body)}"))
            body, status = body[first:last + 1], 206
        return status, response + [("Content-Length", str(len(body)))], body

    limit = args.server_limit
    with (recorder(catalog) as endpoint, recorder(objects) as storage,
          cluster(args.bindir, args.module, limit) as sql):
        sql("CREATE EXTENSION lakehouse" if managed else
            "CREATE SCHEMA lakehouse;\n" + fdw_sql.replace("MODULE_PATHNAME", str(args.module)))
        sql(f"""
            CREATE ROLE batch LOGIN;
            ALTER ROLE batch SET lakehouse.file_open_concurrency=32;
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', catalog_prefix 'site', warehouse 'smoke', s3_endpoint '{storage}',
                s3_region 'us-east-1', storage_root '{root}', expected_table_uuid '{vector["table"]["table_uuid"]}');
            CREATE USER MAPPING FOR batch SERVER enrolled OPTIONS
                (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE events(score bigint, customer_key text, disjoint_key bigint) SERVER enrolled
                OPTIONS (table 'ns.events', snapshot_id '{vector["table"]["snapshot_id"]}');
            ALTER FOREIGN TABLE events OWNER TO batch;
            GRANT USAGE ON FOREIGN SERVER enrolled TO batch;
            GRANT USAGE ON SCHEMA lakehouse TO batch;
        """)
        diagnostic = ""
        if int(sql("SHOW server_version_num")) >= 190000:
            diagnostic = f"""CREATE FUNCTION pg_temp.reader_memory() RETURNS jsonb
                AS '{args.module}', 'pg_lakehouse_cache_memory_stats' LANGUAGE C;"""
        # A consumed speculative footer may have a HEAD-derived length.
        # Only the manifest-length path qualifies, at either width.
        for width in (1, 2):
            observed = sql(f"""
                {diagnostic}
                SET max_parallel_workers_per_gather=0;
                SET lakehouse.parquet_metadata_cache=full;
                SET lakehouse.read_profile=on;
                SET lakehouse.skip_file_head=off;
                SET lakehouse.file_open_concurrency={width};
                SET ROLE batch;
                SELECT json_agg(score ORDER BY score) FROM events;
                RESET ROLE;
                {WORK if diagnostic else ""}
            """).splitlines()
            if diagnostic:
                work = json.loads(observed.pop())
                assert work["opens"] == work["admissions"] == 0, work
            assert list(map(json.loads, observed)) == [expected], observed
        check_validation_age(sql, catalog, objects, data_paths, vector["table"]["snapshot_id"], expected, diagnostic)
        age_setting = "SELECT setting FROM pg_settings WHERE name='lakehouse.metadata_validation_ttl_sec';"
        assert sql(age_setting + "SET lakehouse.metadata_validation_ttl_sec='10min';" + age_setting +
                   "BEGIN; SET LOCAL lakehouse.metadata_validation_ttl_sec=0;" + age_setting +
                   "COMMIT;" + age_setting + "RESET lakehouse.metadata_validation_ttl_sec;" + age_setting,
                   user="batch").splitlines() == ["300","600","0","600","300"]
        assert sql("SHOW lakehouse.validation_age_shadow") == "off"
        assert sql("SHOW lakehouse.validation_age_stats") == "{}"
        sql("SET lakehouse.validation_age_shadow=on", user="batch", error="42501")
        study = json.loads(sql("SET lakehouse.validation_age_shadow=on; SHOW lakehouse.validation_age_stats"))
        assert study["version"] == 1 and all(n == 0 for k, n in study.items() if k != "version")
        sql("SET lakehouse.file_open_server_limit=128", user="batch", error="55P02")
        assert sql("SHOW lakehouse.file_open_concurrency; BEGIN; SET LOCAL lakehouse.file_open_concurrency=1;"
                   "SHOW lakehouse.file_open_concurrency; COMMIT; SHOW lakehouse.file_open_concurrency;",
                   user="batch").splitlines() == ["32", "1", "32"]
        if managed:
            assert sql("SHOW lakehouse.telemetry") == "off"
            sql("ALTER DATABASE postgres SET lakehouse.telemetry = on")
            pin = vector["table"]["snapshot_id"]
            binding = uuid4()
            sql(f"""
                CREATE SERVER cut_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                    endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{storage}');
                CREATE TABLE cut_events(score bigint, customer_key text, disjoint_key bigint) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.attach_table('cut_events', 'ns.events', 'cut_catalog');
                SELECT lakehouse.enroll_managed_capture_with_anchor('cut_events', 'ns.events', 'cut_catalog',
                    '{uuid4()}', '{binding}', '{uuid4()}', '{vector["table"]["table_uuid"]}', '{root}',
                    {metadata["current-schema-id"]}, 0, {pin});
                GRANT SELECT, INSERT ON cut_events TO batch;
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO batch;
                CREATE SERVER cut_reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;
                CREATE USER MAPPING FOR batch SERVER cut_reader OPTIONS
                    (purpose 'read', token 'fixture', s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
                SELECT lakehouse.grant_managed_read('{binding}', 'batch', umid, 'site')
                    FROM pg_user_mappings WHERE srvname='cut_reader' AND usename='batch';
            """)
            # A committed local append is visible through the cut only. Its key
            # duplicates a published row so a lost or repeated overlay changes the bag.
            sql("INSERT INTO cut_events VALUES (20, 'keep')", user="batch")
            managed_rows = [10, 12, 20, 20, 20, 30, *range(100, 112), None]
            probe_overlap.set()
            try:
                rows, evidence = sql("SELECT json_agg(score ORDER BY score) FROM cut_events;"
                                     "SELECT lakehouse.managed_read_cut_evidence()", user="batch").splitlines()
            finally:
                probe_overlap.clear()
            cut = json.loads(evidence)
            assert json.loads(rows) == managed_rows and cut["pin"] == int(pin) and len(cut["overlay"]) == 1, (rows, cut)
            assert head_overlap.is_set(), "managed data files opened serially"
            event = json.loads(sql("""
                SELECT reader_event FROM lakehouse.query_stats
                WHERE (reader_event #>> '{coverage,managed_relations}')::integer > 0
                  AND executor_active_ms > 0 AND origin_gets > 0
                  AND row_groups_examined IS NULL
                ORDER BY captured_at DESC LIMIT 1
            """))
            assert event["coverage"]["fdw_scans"] == 0, event
            assert [scan["face"] for scan in event["scans"]] == ["managed"], event
            # Its files opened together: the record holds the queue and the grant.
            queue, grant = event["scans"][0]["file_open_queue"], event["scans"][0]["file_open"]
            assert queue["waves"] > 0 and queue["peak_wave_files"] > 1, event
            assert grant["requested"] == 32 and grant["peak_grant"] >= queue["peak_wave_files"], event
            # A cut plans its read under the settings at its open, and its record
            # names those: the setting changes between the plan, or the cursor's
            # DECLARE, and the first fetch.
            by_key = "SELECT score FROM cut_events WHERE score = 12"
            for late in (f"SET plan_cache_mode = force_generic_plan; PREPARE by_key AS {by_key}; "
                         "EXPLAIN (COSTS OFF) EXECUTE by_key; SET lakehouse.rowgroup_pruning = off; EXECUTE by_key;",
                         f"BEGIN; DECLARE by_key CURSOR FOR {by_key}; SET LOCAL lakehouse.rowgroup_pruning = off; "
                         "FETCH ALL FROM by_key; CLOSE by_key; COMMIT;"):
                shown = sql("SET lakehouse.rowgroup_pruning = on; SET ROLE batch; " + late)
                assert shown.splitlines()[-1] == "12", shown
                record = json.loads(sql("SELECT reader_event FROM lakehouse.query_stats "
                                        "ORDER BY captured_at DESC LIMIT 1"))["scans"]
                assert [scan["face"] for scan in record] == ["managed"], record
                assert record[0]["policy"]["rowgroup_pruning"] is False, (late, record)
            # Exercise the same relational rule through a managed cut with
            # both published duplicates and a transaction-visible overlay.
            membership = ("SELECT a.score FROM cut_events a WHERE (SELECT count(*) "
                          "FROM cut_events b WHERE a.score=b.score) > 0 ORDER BY 1")
            for gate in ("off", "on"):
                prefix = f"SET lakehouse.agg_pullup={gate}; SET ROLE batch; "
                assert list(map(int, sql(prefix + membership).splitlines())) == [
                    n for n in managed_rows if n is not None]
                plan = json.loads(sql(prefix + "EXPLAIN (FORMAT JSON) " + membership))
                assert ('"Parent Relationship": "SubPlan"' in json.dumps(plan)) == (gate == "off")

            # Query capture is admin-controlled, independent of both planning
            # and query correctness. Suspended portals each own their sample.
            count_events = "SELECT count(*) FROM lakehouse.query_stats"
            probe = "SELECT score FROM events LIMIT 1"
            before = int(sql(count_events))
            assert sql("SHOW lakehouse.telemetry") == "on"
            sql("SET lakehouse.telemetry=off", user="batch", error="42501")
            value = sql("SET lakehouse.telemetry=off; SET ROLE batch; " + probe)
            assert int(sql(count_events)) == before
            assert sql("SET lakehouse.telemetry=on; SET ROLE batch; " + probe) == value
            assert int(sql(count_events)) == before + 1
            sql("BEGIN; SET LOCAL ROLE batch; DECLARE a CURSOR FOR " + probe +
                "; DECLARE b CURSOR FOR " + probe + "; FETCH a; " + probe +
                "; FETCH b; CLOSE b; CLOSE a; COMMIT")
            assert int(sql(count_events)) == before + 4
            latest = json.loads(sql("SELECT reader_event FROM lakehouse.query_stats "
                                    "ORDER BY captured_at DESC LIMIT 1"))
            scan = latest["scans"][0]
            assert scan["rescan_calls"] == 0 and scan["estimated_rows_per_scan"] >= 0
            assert scan["file_open_queue"]["lookahead_started"] >= 0
            assert latest["shape"]["subplans"] == latest["shape"]["semi_joins"] == 0
            assert "plan_rows" not in latest
            sql("SET lakehouse.telemetry_plan_rows=on", user="batch", error="42501")
            measured = ("SELECT p.score FROM events p JOIN events b ON p.score=b.score "
                        "WHERE b.customer_key='keep'")
            sql("SET lakehouse.telemetry_plan_rows=on; "
                "SET enable_nestloop=off; SET enable_mergejoin=off; SET ROLE batch; " + measured)
            latest = json.loads(sql("SELECT reader_event FROM lakehouse.query_stats "
                                    "ORDER BY captured_at DESC LIMIT 1"))
            assert not latest["plan_rows_truncated"]
            scans = {node["node"]: node for node in latest["plan_rows"] if node["kind"] == "foreign_scan"}
            assert len(scans) == 2 and all(scan["actual_loops"] == 1 for scan in scans.values())
            assert sorted(scan["actual_rows"] for scan in scans.values()) == [17, 18]
            assert all(scan["estimated_rows_per_scan"] ==
                       scans[scan["node"]]["estimated_rows_per_loop"] for scan in latest["scans"])
            joins = [node for node in latest["plan_rows"] if node["kind"] == "hash_join"]
            assert len(joins) == 1 and joins[0]["actual_loops"] == 1 and joins[0]["actual_rows"] == 18
            assert joins[0]["join_type"] == "inner"
            build = next(node for node in latest["plan_rows"] if node["kind"] == "hash_build")
            assert joins[0]["inner_node"] == build["node"]
            assert {joins[0]["outer_node"], build["outer_node"]} == set(scans)
            repeated = ("SELECT p.score, (SELECT b.customer_key FROM events b "
                        "WHERE b.score=p.score LIMIT 1) FROM events p ORDER BY p.score")
            capture = "SET lakehouse.telemetry_plan_rows=on; "
            sql(capture + "SET ROLE batch; " + repeated)
            latest = json.loads(sql("SELECT reader_event FROM lakehouse.query_stats "
                                    "ORDER BY captured_at DESC LIMIT 1"))
            assert sorted(node["actual_loops"] for node in latest["plan_rows"]
                          if node["kind"] == "foreign_scan") == [1, 18]
            # One overflowed planner estimate must preserve both records at COMMIT.
            before = int(sql(count_events))
            sql("BEGIN; " + capture + "SET LOCAL jit=off; SET LOCAL ROLE batch; " + probe +
                "; SET LOCAL cpu_operator_cost='1e308'; " + probe + "; COMMIT")
            assert int(sql(count_events)) == before + 2
            latest = json.loads(sql("SELECT reader_event FROM lakehouse.query_stats "
                                    "ORDER BY captured_at DESC LIMIT 1"))
            scan = next(node for node in latest["plan_rows"] if node["kind"] == "foreign_scan")
            assert scan["estimated_total_cost"] is None and scan["actual_rows"] == 1, scan
            before = int(sql(count_events))
            sql(capture + "SET lakehouse.telemetry=off; SET ROLE batch; " + probe)
            assert int(sql(count_events)) == before
            direct = ("SELECT a.score FROM events a WHERE "
                      "(SELECT count(*) FROM events b WHERE b.score=a.score)>0 LIMIT 1")
            sql("REVOKE USAGE ON SCHEMA lakehouse FROM batch")
            before = int(sql(count_events))
            plan = json.loads(sql("SET lakehouse.agg_pullup=on; SET ROLE batch; "
                                  "EXPLAIN (FORMAT JSON) " + direct))
            assert '"Parent Relationship": "SubPlan"' not in json.dumps(plan)
            sql(direct, user="batch")
            assert int(sql(count_events)) == before + 1
            for proc in ("pg_catalog.count()", "pg_catalog.int84gt(bigint,integer)"):
                # The connection aborts this transaction on the expected error.
                sql("BEGIN; SET plan_cache_mode=force_generic_plan; SET lakehouse.agg_pullup=on; "
                    "SET ROLE batch; PREPARE probe AS " + direct + "; EXECUTE probe; RESET ROLE; "
                    "REVOKE EXECUTE ON FUNCTION " + proc + " FROM PUBLIC; SET ROLE batch; "
                    "EXECUTE probe", error="42501")
            sql("GRANT USAGE ON SCHEMA lakehouse TO batch")
            # Relabeling a domain to its base type can hide input constraints.
            sql("CREATE DOMAIN score_domain AS bigint CHECK (VALUE >= 0); "
                "CREATE FOREIGN TABLE domain_events(score score_domain, customer_key text) "
                f"SERVER enrolled OPTIONS (table 'ns.events', snapshot_id '{pin}'); "
                "ALTER FOREIGN TABLE domain_events OWNER TO batch")
            domain_count = direct.replace("FROM events b", "FROM domain_events b")
            domain_plan = sql("SET lakehouse.agg_pullup=on; SET ROLE batch; "
                              "EXPLAIN (FORMAT JSON) " + domain_count)
            assert '"Parent Relationship": "SubPlan"' in domain_plan
            # A rejected telemetry insert must leave the user's commit intact.
            sql("ALTER TABLE lakehouse.query_stats ADD CONSTRAINT reject_observation CHECK (false) NOT VALID")
            sql("CREATE TABLE commit_receipt(id int); BEGIN; INSERT INTO commit_receipt VALUES (1); "
                "SET LOCAL ROLE batch; " + probe + "; COMMIT")
            assert sql("SELECT id FROM commit_receipt") == "1"
            sql("ALTER TABLE lakehouse.query_stats DROP CONSTRAINT reject_observation")
        result_query = "SELECT json_agg(score ORDER BY score) FROM events"
        assert json.loads(sql(result_query, user="batch")) == expected
        explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
        plan = json.loads(sql(explain + "SELECT score FROM events", user="batch"))[0]["Plan"]
        assert plan["Iceberg file open requested width"] == 32 and plan["Iceberg file open server limit"] == limit, plan
        assert plan["Iceberg file open peak grant"] == plan["Iceberg file open peak wave size"] == limit, plan

        # Compare SQL bags through the normal executor with nullable duplicate keys.
        # The admin enables the optimization, then the scan runs as its mapped role.
        setup = ("SET enable_nestloop=off; SET enable_mergejoin=off; "
                 "SET max_parallel_workers_per_gather=0; ")
        def join_run(mode, statement):
            return sql(setup + f"SET lakehouse.join_key_pruning={mode}; SET ROLE batch; " + statement)

        inner = ("SELECT p.score FROM events p JOIN events b ON p.score=b.score "
                 "WHERE b.customer_key='keep' ORDER BY p.score")
        ordinary = join_run("off", inner)
        assert ordinary and ordinary == join_run("on", inner)
        assert '"Iceberg completed join bound": true' in join_run("on", explain + inner)
        outer = ("SELECT p.score,b.score FROM events p LEFT JOIN events b ON "
                 "p.score=b.score AND b.customer_key='keep' ORDER BY p.score,b.score")
        assert join_run("off", outer) == join_run("on", outer)
        assert '"Iceberg completed join bound"' not in join_run("on", explain + outer)

        # A grouped sibling must still execute when a bound hides every probe
        # row. Grouping and a second key keep the two edges independent.
        guarded = ("SELECT p.score, g.m FROM (events p JOIN "
                   "(SELECT score, max(score) AS m FROM events GROUP BY score) g "
                   "ON p.score=g.score) JOIN events d ON p.disjoint_key=d.score "
                   "WHERE d.customer_key='keep'")
        def guarded_run(mode, statement):
            return join_run(mode, "SET join_collapse_limit=1; SET enable_hashagg=off; " + statement)
        assert guarded_run("off", guarded) == guarded_run("on", guarded) == ""
        guarded_plan = json.loads(guarded_run("on", explain + guarded))[0]["Plan"]
        def plan_nodes(node):
            yield node
            for child in node.get("Plans", []):
                yield from plan_nodes(child)
        nodes = list(plan_nodes(guarded_plan))
        assert any(n.get("Iceberg retried empty bound probe") for n in nodes), guarded_plan
        assert any(n["Node Type"] == "Aggregate" and n["Actual Loops"] == 1 for n in nodes)
        with ThreadPoolExecutor(max_workers=limit + 3) as pool:
            release.clear()
            try:
                # Hold one demanded file per connection. All connections use the same role.
                owners = [pool.submit(sql, "SELECT score FROM " +
                                      ("cut_events" if managed and i % 2 else "events") + " LIMIT 1",
                                      user="batch", app=f"owner{i}",
                                      error={0: "57014", 1: "57P01"}.get(i)) for i in range(limit)]
                with entered:
                    assert entered.wait_for(lambda: held_heads == limit, timeout=10), held_heads
                waiter = pool.submit(sql, "ANALYZE events", user="batch", app="waiting_analyze", error="57P01")
                pid = wait_for_backend(sql, "waiting_analyze")
                assert sql(f"SELECT pg_terminate_backend({pid})") == "t"
                waiter.result()
                waiter = pool.submit(sql, "SELECT count(*) FROM events", user="batch", app="waiting_count", error="57014")
                pid = wait_for_backend(sql, "waiting_count")
                assert sql(f"SELECT pg_cancel_backend({pid})") == "t"
                waiter.result()
                survivor = pool.submit(sql, explain + "SELECT score FROM events", user="batch", app="survivor")
                wait_for_backend(sql, "survivor")
                assert held_heads == limit, held_heads
                assert sql("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='owner0'") == "t"
                owners[0].result()
                # With the other reads still held at the provider, the survivor obtained the released permit.
                with entered:
                    assert entered.wait_for(lambda: held_heads == limit + 1, timeout=5), held_heads
                follower = pool.submit(sql, "SELECT score FROM events LIMIT 1", user="batch", app="follower")
                wait_for_backend(sql, "follower")
                assert sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='owner1'") == "t"
                owners[1].result()
                with entered:
                    assert entered.wait_for(lambda: held_heads == limit + 2, timeout=5), held_heads
            finally:
                release.set()
            assert follower.result()
            for owner in owners[2:]:
                assert owner.result()
            plan = json.loads(survivor.result())[0]["Plan"]
            assert plan["Iceberg file open waits"] >= 1 and plan["Actual Rows"] == len(expected), plan
            if managed:
                assert_recorded(sql, plan)
        # Check that every permit is available again after cancellation and exit.
        plan = json.loads(sql(explain + "SELECT score FROM events", user="batch"))[0]["Plan"]
        assert plan["Iceberg file open peak wave size"] == limit and plan["Iceberg file open waits"] == 0, plan
        if managed:
            assert plan["Iceberg footer lookahead started"] > 0, plan
            assert_recorded(sql, plan)
        print(json.dumps(dict(server=sql("SHOW server_version"), requested=32, limit=limit,
                              idle_wave=plan["Iceberg file open peak wave size"], rows=len(expected), managed_cut=managed, overlay_rows=1 if managed else 0,
                              canceled_waiter="COUNT", terminated_waiter="ANALYZE", canceled_active=True, terminated_active=True)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    parser.add_argument("--server-limit", type=int, choices=range(2, 9), default=2)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with Python assertions enabled")
    args.module = args.module.resolve(strict=True)
    with TemporaryDirectory() as tmp:
        check(args, Path(tmp))
