"""Replay the physical v2 vector through the installed PostgreSQL FDW and fixture S3."""
import argparse
from collections import Counter
from contextlib import contextmanager
from copy import deepcopy
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid

from pyarrow import fs

from embedded_reader_fixture import VECTOR_PATH, materialize
from publication_fixture import sql

scoped = import_module("scoped-read-check")
PREDICATES = {
    "renamed-projection-and-deletes": "",
    "residual-after-deletes": " WHERE score >= 12",
    "residual-on-unprojected-field": " WHERE customer_key = 'keep'",
    "zero-column-count-after-deletes": "",
}


@contextmanager
def registered_table(namespace, pointer):
    catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")

    def rest(path, method="GET", body=None):
        request = Request(catalog + path, method=method, headers={"Content-Type": "application/json"},
                          data=json.dumps(body).encode() if body is not None else None)
        with urlopen(request, timeout=15) as reply:
            return reply.read()

    config = json.loads(rest("/v1/config?warehouse=smoke"))
    prefix = (config.get("defaults", {}) | config.get("overrides", {}))["prefix"]
    namespaces = f"/v1/{prefix}/namespaces"
    route = f"{namespaces}/{namespace}/tables/events"
    rest(namespaces, "POST", {"namespace": [namespace]})
    try:
        rest(f"{namespaces}/{namespace}/register", "POST", {"name": "events", "metadata-location": pointer})
        try:
            yield urlsplit(catalog), prefix, route
        finally:
            rest(route + "?purgeRequested=false", "DELETE")
    finally:
        rest(f"{namespaces}/{namespace}", "DELETE")


def check_queries(db, vector, catalog_calls, route, compare_trino):
    pin = vector["table"]
    assert {case["id"] for case in vector["cases"]} == PREDICATES.keys()
    version = sql(db, "SHOW server_version")
    external = f'iceberg.{db}.events FOR VERSION AS OF {pin["snapshot_id"]}'
    for case in vector["cases"]:
        catalog_calls.clear()
        expected = case["expected"]
        predicate = PREDICATES[case["id"]]
        receipt = {"case": case["id"], "pin": pin["snapshot_id"], "table_uuid": pin["table_uuid"],
                   "server_version": version, "trino_compared": compare_trino}
        if case["projection"]:
            rows = json.loads(sql(db, f"SELECT json_agg(score ORDER BY score) FROM events{predicate}"))
            expected_scores = Counter(row[0] for row in expected["rows_unordered"])
            assert Counter(rows) == expected_scores, (case["id"], rows)
            receipt["scores"] = rows
            count = len(rows)
            if compare_trino:
                result = scoped.trino(f"SELECT coalesce(cast(score AS varchar), 'NULL') FROM {external}{predicate}")
                scores = [None if value == "NULL" else int(value) for value in result.splitlines()]
                assert Counter(scores) == expected_scores, (case["id"], scores)
        else:
            count = int(sql(db, "SELECT count(*) FROM (SELECT FROM events OFFSET 0) AS visible"))
            if compare_trino:
                assert int(scoped.trino(f"SELECT count(*) FROM {external}")) == count
        assert count == expected["row_count"], (case["id"], count)
        assert catalog_calls == [("GET", route)], catalog_calls
        print(json.dumps(receipt | {"count": count, "fdw_catalog_loads": len(catalog_calls)}))


def run(db, vector, local, compare_trino):
    pin = vector["table"]
    root = f"warehouse/{db}"
    location = "s3://" + root
    metadata = materialize(vector, local, location)
    pointer = f"{location}/{metadata.relative_to(local).as_posix()}"
    endpoint = os.getenv("LH_S3", "http://127.0.0.1:9000")
    address = urlsplit(endpoint)
    s3 = fs.S3FileSystem(
        endpoint_override=address.netloc, scheme=address.scheme, region="us-east-1",
        access_key="lakehouse-test", secret_key="lakehouse-test-password",
    )
    uploaded = []
    try:
        for directory in (local / "data", metadata.parent):
            for file in sorted(directory.iterdir()):
                key = f"{root}/{file.relative_to(local).as_posix()}"
                with s3.open_output_stream(key) as dest:
                    dest.write(file.read_bytes())
                uploaded.append(key)

        with registered_table(db, pointer) as (upstream, prefix, route):
            catalog_calls = []

            def load_table(method, path, headers):
                catalog_calls.append((method, path))
                if (method, path) != ("GET", route):
                    return 404, [], b""
                return scoped.upstream(upstream.netloc, method, upstream.path + path, dict(headers))

            with scoped.recorder(load_table) as catalog:
                sql(db, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                        endpoint '{catalog}', catalog_prefix '{prefix}', warehouse 'smoke',
                        s3_endpoint '{endpoint}', s3_region 'us-east-1',
                        storage_root '{location}', expected_table_uuid '{pin["table_uuid"]}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                        (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                    CREATE FOREIGN TABLE events(score bigint, customer_key text) SERVER enrolled
                        OPTIONS (table '{db}.events', snapshot_id '{pin["snapshot_id"]}');
                """)
                check_queries(db, vector, catalog_calls, route, compare_trino)
    finally:
        for key in uploaded:
            s3.delete_file(key)


def check_vector(vector, compare_trino=False):
    db = "embedded_" + uuid.uuid4().hex
    sql("postgres", f"CREATE DATABASE {db}")
    try:
        with TemporaryDirectory() as directory:
            run(db, vector, Path(directory), compare_trino)
    finally:
        sql("postgres", f"DROP DATABASE {db}")


if __name__ == "__main__":
    canonical = json.loads(VECTOR_PATH.read_text())
    parser = argparse.ArgumentParser()
    parser.add_argument("--trino", action="store_true", help="also compare the canonical pin in the Trino fixture")
    check_vector(canonical, parser.parse_args().trino)

    # The two erase rows have identical projected scores. A delete applied to
    # the wrong generation could still give the expected bag at the canonical pin.
    control = deepcopy(canonical)
    control["table"]["table_uuid"] = "ddfdf603-c421-4103-a738-a71fa031d4d7"
    control["table"]["snapshot_id"] = "9007199254740995"
    old, = (file for file in control["data_files"] if file["id"] == "old.parquet")
    erase, = (row for row in old["rows"] if row == ["erase", 12])
    erase[1] = 120
    check_vector(control)
