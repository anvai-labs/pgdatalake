"""Measure widths one and four against one pinned Iceberg fixture on loopback."""
import argparse
from collections import Counter
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import sleep

from embedded_reader_fixture import VECTOR_PATH, materialize

admission = import_module("fdw-file-open-admission-check")
ROOT = "s3://warehouse/ns/events"
DELAY_MS = 8


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def measure(bindir, module, directory, engine_revision):
    vector = json.loads(VECTOR_PATH.read_text())
    template = vector["data_files"][-1]
    vector["data_files"].extend(
        template | {"id": f"part-{i:02}.parquet", "rows": [[100 + i, "keep"]]} for i in range(38))
    data_files = {f"data/{file['id']}" for file in vector["data_files"]}
    expected = [10, 12, 20, 20, 30, *range(100, 138), None]
    pointer = materialize(vector, directory, ROOT)
    table = vector["table"]
    requests = []
    catalog_loads = []
    delay_ms = 0

    def catalog(method, path, headers):
        if (method, path) != ("GET", admission.catalog_route):
            return 404, [], b""
        catalog_loads.append(path)
        body = json.dumps({"metadata-location": f"{ROOT}/{pointer.relative_to(directory)}"}).encode()
        return 200, [("Content-Length", str(len(body)))], body

    def objects(method, path, headers):
        if not headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 Credential=fixture-key/"):
            return 403, [], b""
        relative = path.removeprefix("/warehouse/ns/events/")
        file = directory / relative
        if not file.is_file():
            return 404, [], b""
        requests.append((method, relative, headers.get("Range", "")))
        if delay_ms and relative.startswith("data/"):
            sleep(delay_ms / 1000)
        body = file.read_bytes()
        response = [("ETag", '"fixture"'), ("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")]
        status = 200
        if "Range" in headers:
            first, last = map(int, headers["Range"].removeprefix("bytes=").split("-"))
            last = min(last, len(body) - 1)
            response.append(("Content-Range", f"bytes {first}-{last}/{len(body)}"))
            body, status = body[first:last + 1], 206
        return status, response + [("Content-Length", str(len(body)))], body

    with (admission.recorder(catalog) as endpoint, admission.recorder(objects) as storage,
          admission.cluster(bindir, module, 4) as sql):
        sql("CREATE SCHEMA lakehouse;\n" + admission.fdw_sql.replace("MODULE_PATHNAME", str(module)) + f"""
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', catalog_prefix 'site', warehouse 'smoke', s3_endpoint '{storage}',
                s3_region 'us-east-1', storage_root '{ROOT}', expected_table_uuid '{table["table_uuid"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                (s3_access_key 'fixture-key', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE events(score bigint, customer_key text) SERVER enrolled
                OPTIONS (table 'ns.events', snapshot_id '{table["snapshot_id"]}');
        """)
        def run(width, query):
            # A HEAD per data file is this benchmark's request observable, so
            # the manifest-length open (on by default, spec 23 §5) is set off.
            return sql(f"SET lakehouse.cache_max_bytes_kb=0; SET lakehouse.skip_file_head=off; "
                       f"SET lakehouse.file_open_concurrency={width}; {query}")

        cache_kb = int(run(1, "SELECT setting FROM pg_settings WHERE name = 'lakehouse.cache_max_bytes_kb'"))
        assert cache_kb == 0, cache_kb
        aggregate = "SELECT json_agg(score ORDER BY score) FROM events"
        for width in (1, 4):
            assert json.loads(run(width, aggregate)) == expected
        requests.clear()
        assert run(4, "SELECT score FROM events LIMIT 1")
        limit_files = {path for _, path, _ in requests if path in data_files}
        assert len(limit_files) == 1, limit_files

        rescan = """SELECT (SELECT json_agg(score ORDER BY score) FROM
                       (SELECT score FROM events WHERE n > 0 OFFSET 0) AS inner_scan)
                    FROM (VALUES (1), (2)) AS outer_scan(n)"""
        catalog_loads.clear()
        assert list(map(json.loads, run(4, rescan).splitlines())) == [expected, expected]
        rescan_loads = len(catalog_loads)
        assert rescan_loads == 1
        plan = run(4, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + rescan)
        assert any("Foreign Scan" in line and "loops=2" in line for line in plan.splitlines()), plan

        delay_ms = DELAY_MS
        samples = []
        reference = None
        for width in (1, 4, 4, 1, 1, 4):
            requests.clear()
            result, = json.loads(run(width, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) " + aggregate))
            scan = result["Plan"]
            while scan["Node Type"] != "Foreign Scan":
                scan, = scan["Plans"]
            assert scan["Actual Rows"] == len(expected), scan
            heads = [path for method, path, _ in requests if method == "HEAD" and path in data_files]
            assert len(heads) == len(set(heads)) == len(data_files), heads
            peak = scan.get("Iceberg file open peak wave size", 1)
            assert peak == width, scan
            counts = Counter(requests)
            if reference is None:
                reference = counts
            assert counts == reference, (width, counts - reference, reference - counts)
            samples.append({"width": width, "execution_ms": result["Execution Time"],
                            "object_requests": len(requests), "data_file_heads": len(heads), "peak_wave": peak})

        return {
            "workload": "40-file FDW scan, local signed HTTP fixture, PostgreSQL EXPLAIN ANALYZE execution time",
            "engine_source_revision": engine_revision, "postgres_version": sql("SHOW server_version"),
            "postgres_sha256": digest(bindir / "postgres"), "module": module.name, "module_sha256": digest(module),
            "benchmark_sha256": digest(Path(__file__)), "vector_sha256": digest(VECTOR_PATH),
            "materializer_sha256": digest(Path(materialize.__code__.co_filename)),
            "table_uuid": table["table_uuid"], "snapshot_id": table["snapshot_id"], "visible_rows": len(expected),
            "limit_one_files": len(limit_files), "catalog_loads_for_two_scan_loops": rescan_loads,
            "data_path_delay_ms": DELAY_MS, "file_open_server_limit": 4,
            "cache_max_bytes_kb": cache_kb, "cache_enabled": cache_kb > 0,
            "samples": samples, "median_ms": {w: median(s["execution_ms"] for s in samples if s["width"] == w)
                                              for w in (1, 4)},
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", required=True, type=Path)
    parser.add_argument("--module", required=True, type=Path)
    parser.add_argument("--engine-revision", required=True, help="source revision used to build the module")
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with Python assertions enabled")
    with TemporaryDirectory() as tmp:
        print(json.dumps(measure(args.bindir.resolve(), args.module.resolve(strict=True), Path(tmp), args.engine_revision), indent=2))
