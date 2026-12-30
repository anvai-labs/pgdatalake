"""Measure reader demand with a disposable instance and loopback origins.

The --validated positive disk control requires a Linux backend with a
disk-backed temporary directory, >1 GiB free and >1,024 available inodes.
The Rust tests also check the ordinary-read fallback on unsupported volumes.
"""
from collections import Counter
from contextlib import closing
from importlib import import_module
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg2
from pinned_receipt import DEFAULT_CACHE_KB, set_block_cache

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src/test/lakehouse/fixtures'))
fixture = import_module("fdw-parallel-check")


def check_capacity(cur, traffic, size):
    """Two identical scans under one live handle. The second must miss under pressure."""
    cur.execute("SET max_parallel_workers_per_gather = 0")
    cur.execute("SET lakehouse.read_window_growth = 'bulk'")
    small, large = 32 * 1024**2, 256 * 1024**2
    for action, limit in [("BEGIN", large), ("SET LOCAL lakehouse.cache_max_bytes_kb='32MB'", small),
                          ("ROLLBACK", large)]:
        cur.execute(action)
        cur.execute("SELECT pg_size_bytes(current_setting('lakehouse.cache_max_bytes_kb'))")
        assert cur.fetchone() == (limit,)
        traffic.clear()
        cur.execute("SELECT sum(score) FROM events UNION ALL SELECT sum(score) FROM events")
        assert cur.fetchall() == [(size * (size-1) // 2,)] * 2
        fetched = sum(n for path, part, n in traffic if part and path.endswith(".parquet"))
        print(json.dumps(dict(limit=limit, range_bytes=fetched)), flush=True)
        if action == "BEGIN":
            baseline = fetched
            assert small < baseline < large
        elif action == "ROLLBACK":
            assert fetched == baseline
        else:
            assert fetched > baseline, "SET LOCAL did not reduce the effective cache capacity"



def memory(cur):
    """This backend's `lakehouse.cache_memory_stats()`, or None where the
    function does not exist (the stock kit); any other SQL error propagates.
    Call it before any SET of the session: the missing-function path rolls back."""
    try:
        cur.execute("SELECT lakehouse.cache_memory_stats()")
        return cur.fetchone()[0]
    except psycopg2.Error as error:
        if error.pgcode != "42883":
            raise
        cur.connection.rollback()
        return None


def section(cur, key):
    cur.execute("SELECT lakehouse.cache_memory_stats()->%s", (key,))
    return cur.fetchone()[0]


def delivered(cur):
    cur.execute("SELECT lakehouse.cache_delivery_stats(true)")
    return cur.fetchone()[0]


def check_validated(cur, traffic, size, files, denied):
    """Isolate the original private policy, including its per-session purge."""
    # Memory plan M0: the private pool's disk service is visible to SQL on the
    # fork; the stock kit has no cache_memory_stats().
    has_memory = memory(cur) is not None
    cur.execute("SET lakehouse.instance_cache=off")
    # Each stored metadata object is checked in every step (spec 23 §6).
    cur.execute("SET lakehouse.metadata_validation_ttl_sec=0")
    cur.execute("SET max_parallel_workers_per_gather = 0")
    cur.execute("SELECT pg_size_bytes(current_setting('lakehouse.cross_execution_cache')), "
                "pg_size_bytes(current_setting('lakehouse.disk_cache_max_bytes')), "
                "current_setting('lakehouse.reuse_metadata')")
    assert cur.fetchone() == (64 * 1024**2, 4 * 1024**3, "auto")
    query = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
    for step in ("cold", "warm", "bypass", "denied", "purge", "refill", "spill", "disk", "disk_off"):
        if step in ("purge", "spill"):
            cur.execute("SET lakehouse.cross_execution_cache=0")
        if step == "refill":
            cur.execute("RESET lakehouse.cross_execution_cache")
        if step == "spill":
            cur.execute("SET lakehouse.cross_execution_cache='512kB'")
        if step == "disk_off":
            cur.execute("SET lakehouse.disk_cache_max_bytes=0")
        if step == "bypass":
            set_block_cache(cur, 0)
        if step == "denied":
            set_block_cache(cur, DEFAULT_CACHE_KB)
            denied.add(denied_path)
            try:
                cur.execute(query)
            except psycopg2.Error as error:
                assert "denied" in str(error).lower(), error
                print(json.dumps(dict(step=step, rejected=True)), flush=True)
            else:
                raise AssertionError("warm data survived revocation")
            finally:
                denied.clear()
            continue
        # A real private spool hit: the SQL counter (memory plan M0) must agree
        # with what this backend reports delivering from its disk tier.
        before = None
        if step == "disk" and has_memory:
            before = (section(cur, "private_ranges")["served_disk_bytes"], delivered(cur)["disk_bytes"])
        traffic.clear()
        cur.execute(query)
        result = tuple(map(int, cur.fetchone()))
        assert result == (size, size * (size - 1) // 2, 3)
        if before is not None:
            served = section(cur, "private_ranges")["served_disk_bytes"] - before[0]
            disk = delivered(cur)["disk_bytes"] - before[1]
            assert served == disk > 0, (served, disk)
        data = [(p, n) for p, part, n in traffic if part and p.endswith(".parquet")]
        denied_path = data[0][0]
        probes = sum(n == 1 for _, n in data)
        fetched = sum(n for _, n in data)
        meta = [n for p, _, n in traffic if p.startswith("/warehouse/") and not p.endswith(".parquet")]
        print(json.dumps(dict(step=step, ranges=len(data), validated=probes, data_bytes=fetched,
                              metadata_bytes=sum(meta),
                              other=len(traffic)-len(data), result=result)), flush=True)
        assert len(set(path for path, _ in data)) == files
        if step == "cold":
            baseline = fetched
            assert baseline > 0
        if step in ("warm", "disk"):
            assert probes == len(data) == files and fetched == files
            assert meta == [1, 1, 1]
        elif step == "disk_off":
            assert fetched > files and probes < files
        else:
            assert probes == 0 and fetched == baseline

    # A changed projection can overlap an earlier spilled footer.
    cur.execute("RESET lakehouse.disk_cache_max_bytes")
    cur.execute("SET lakehouse.read_window_growth='bulk'")
    cur.execute("SET lakehouse.cross_execution_cache=0")
    cur.execute("SET lakehouse.cross_execution_cache='512kB'")
    for step in ("label", "project", "project_repeat"):
        traffic.clear()
        label = step == "label"
        cur.execute("SELECT count(DISTINCT label) FROM events" if label else "SELECT sum(score) FROM events")
        assert cur.fetchone() == ((3,) if label else (size * (size - 1) // 2,))
        data = [n for p, part, n in traffic if part and p.endswith(".parquet")]
        print(json.dumps(dict(step=step, ranges=len(data), validated=data.count(1),
                              data_bytes=sum(data))), flush=True)
        if step == "project_repeat":
            assert len(data) == data.count(1) == files

    # A single projected column overlaps the already cached footer.
    cur.execute("SET lakehouse.cross_execution_cache=0")
    check_projection(cur, traffic, size, files, split_bucket=False)


def check_projection(cur, traffic, size, files, split_bucket):
    """Only data files sharing the actual statement handle can reuse ranges."""
    cur.execute("SET max_parallel_workers_per_gather = 0")
    cur.execute("SET lakehouse.read_window_growth = 'bulk'")
    cur.execute("SET lakehouse.cross_execution_cache='16MB'")
    control = "split" if split_bucket else "one_column"
    for attempt in ("cold", "repeat"):
        traffic.clear()
        cur.execute("SELECT sum(score) FROM events")
        assert cur.fetchone() == (size * (size - 1) // 2,)
        data = [n for p, part, n in traffic if part and p.endswith(".parquet")]
        print(json.dumps(dict(step=f"{control}_{attempt}", ranges=len(data),
                              validated=data.count(1), data_bytes=sum(data))), flush=True)
        if not split_bucket and attempt == "repeat":
            assert len(data) == data.count(1) == files
        else:
            assert data and min(data) > 1


def probe(db, directory, capacity, validated, split_bucket=False, control=None, materialize=None):
    files, rows = (16, 500_000) if capacity else (12, 40_000)
    size = files * rows
    location = f"s3://warehouse/{db}"
    build = materialize or fixture.analyze.materialize
    build(directory, location, uuid4(), files=files, rows_per_file=rows)
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    config = "/v1/config?warehouse=smoke"
    objects[config] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    objects[route] = json.dumps({"metadata-location": f"{location}/metadata.json",
                                 "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    if split_bucket:
        objects[f"/other/{db}/metadata.json"] = objects.pop(f"/warehouse/{db}/metadata.json")
        objects[route] = objects[route].replace(b"s3://warehouse/", b"s3://other/", 1)
    traffic = []
    preconditions = []
    with (fixture.revocable_origins(objects, traffic=traffic, preconditions=preconditions) as (endpoint, calls, denied),
          closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur):
        conn.autocommit = True
        fixture.sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE events (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.events');
            SET lakehouse.instance_cache=off;
            ANALYZE events;
        """)
        cur.execute("SELECT lakehouse.version()")
        cur.execute("SET lakehouse.stats_source = recorded")
        cur.execute("SELECT name, setting, unit FROM pg_settings WHERE name LIKE 'lakehouse.%' "
                    "AND (name LIKE '%cache%' OR name LIKE '%reuse%' OR name LIKE '%skip_file_head' "
                    "OR name = 'lakehouse.range_validation_prefix') "
                    "ORDER BY name")
        print(json.dumps(dict(settings=cur.fetchall(), data_bytes=sum(
            len(body) for path, body in objects.items() if path.endswith('.parquet')))))
        if control:
            return control(cur, traffic, size, files, denied, objects, route, preconditions)
        if split_bucket:
            return check_projection(cur, traffic, size, files, split_bucket=True)
        if validated:
            return check_validated(cur, traffic, size, files, denied)
        # Isolate the per-handle LRU and window controls from automatic reuse.
        cur.execute("SET lakehouse.cross_execution_cache=0")
        cur.execute("SET lakehouse.reuse_metadata=off")
        # every attempt asks the catalog for its config and its table (spec 23 §4)
        cur.execute("SET lakehouse.catalog_config_ttl_sec = 0")
        if capacity:
            return check_capacity(cur, traffic, size)
        cur.execute("SET lakehouse.scan_parallelism = 4")
        cur.execute("SET parallel_setup_cost = 0")
        cur.execute("SET parallel_tuple_cost = 0")
        cur.execute("SET min_parallel_table_scan_size = 0")
        for mode in ("budgeted", "on", "bulk"):
            cur.execute("SET lakehouse.read_window_growth = %s", (mode,))
            for workers in (0, 2, 3):
                cur.execute("SET max_parallel_workers_per_gather = %s", (workers,))
                for attempt in (1, 2):
                    traffic.clear()
                    calls.clear()
                    cur.execute("SELECT * FROM lakehouse.cache_stats()")
                    before = cur.fetchone()
                    cur.execute("""
                        EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, SUMMARY OFF)
                        CREATE TEMP TABLE answer AS
                            SELECT count(*) AS n, sum(score), count(DISTINCT label) AS groups_seen FROM events
                    """)
                    plan = "\n".join(row[0] for row in cur.fetchall())
                    launches = re.findall(r"Workers Launched: (\d+)", plan)
                    assert launches == ([str(workers)] if workers else []), plan
                    cur.execute("SELECT * FROM answer")
                    result = tuple(map(int, cur.fetchone()))
                    assert result == (size, size * (size - 1) // 2, 3), result
                    cur.execute("DROP TABLE answer")
                    cur.execute("SELECT * FROM lakehouse.cache_stats()")
                    after = cur.fetchone()
                    # Every HTTP call has a successful response on a known path.
                    assert len(traffic) == len(calls)
                    assert all(method == "GET" and path in objects for method, path in calls)
                    ranged = [(path, n) for path, part, n in traffic if part]
                    per_file = Counter(Counter(path for path, _ in ranged).values())
                    assert sum(per_file.values()) == files
                    whole = [path for path, part, _ in traffic if not part and path.startswith("/warehouse/")]
                    catalog = [path for path, _, _ in traffic if path.startswith("/v1/")]
                    assert Counter(catalog) == Counter([config, route])
                    assert sorted(Path(x).name for x in whole) == ["data.avro", "metadata.json", "snap.avro"]
                    if mode == "bulk":
                        assert per_file == {2: files}, per_file
                    print(json.dumps(dict(mode=mode, workers=workers, attempt=attempt,
                                          ranges=len(ranged), range_bytes=sum(n for _, n in ranged),
                                          files_by_gets=per_file, whole=len(whole), catalog=len(catalog),
                                          head=0, listing=0, result=result,
                                          leader_hits=after[0]-before[0], leader_misses=after[1]-before[1],
                                          leader_used=after[3], leader_entries=after[4])), flush=True)


if __name__ == "__main__":
    if not __debug__ or not os.environ.get("PGHOST", "").startswith("/"):
        raise SystemExit("Use assertions and a disposable PostgreSQL fork on a local socket.")
    if sys.argv[1:] not in ([], ["--capacity"], ["--validated"]):
        raise SystemExit("Use no arguments, --validated or --capacity")
    validated = "--validated" in sys.argv
    for split in ([False, True] if validated else [False]):
        name = "bulk_" + uuid4().hex
        subprocess.run(["createdb", name], check=True)
        try:
            with TemporaryDirectory() as tmp:
                probe(name, Path(tmp), "--capacity" in sys.argv, validated, split_bucket=split)
        finally:
            subprocess.run(["dropdb", name], check=True)
