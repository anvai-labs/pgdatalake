"""Replay the physical v2 vector through the installed PostgreSQL FDW and fixture S3."""
from collections import Counter
from copy import deepcopy
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
import uuid

from pyarrow import fs

from embedded_reader_fixture import VECTOR_PATH, materialize
from publication_fixture import sql

recorder = import_module("scoped-read-check").recorder
SELECTS = {
    "renamed-projection-and-deletes": "SELECT score FROM events",
    "residual-after-deletes": "SELECT score FROM events WHERE score >= 12",
    "residual-on-unprojected-field": "SELECT score FROM events WHERE customer_key = 'keep'",
    "zero-column-count-after-deletes": "SELECT count(*) FROM (SELECT FROM events OFFSET 0) AS visible",
}


def run(db, vector, local):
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
    route = "/v1/fixture/namespaces/vector/tables/events"
    catalog_calls = []

    def load_table(method, path, _headers):
        catalog_calls.append((method, path))
        if (method, path) != ("GET", route):
            return 404, [], b""
        return 200, [], json.dumps({"metadata-location": pointer}).encode()

    uploaded = []
    try:
        for directory in (local / "data", metadata.parent):
            for file in sorted(directory.iterdir()):
                key = f"{root}/{file.relative_to(local).as_posix()}"
                with s3.open_output_stream(key) as dest:
                    dest.write(file.read_bytes())
                uploaded.append(key)

        with recorder(load_table) as catalog:
            sql(db, f"""
                CREATE EXTENSION lakehouse;
                CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                    endpoint '{catalog}', catalog_prefix 'fixture', warehouse 'smoke',
                    s3_endpoint '{endpoint}', s3_region 'us-east-1',
                    storage_root '{location}', expected_table_uuid '{pin["table_uuid"]}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                CREATE FOREIGN TABLE events(score bigint, customer_key text) SERVER enrolled
                    OPTIONS (table 'vector.events', snapshot_id '{pin["snapshot_id"]}');
            """)
            assert {case["id"] for case in vector["cases"]} == SELECTS.keys()
            version = sql(db, "SHOW server_version")
            for case in vector["cases"]:
                catalog_calls.clear()
                expected = case["expected"]
                query = SELECTS[case["id"]]
                receipt = {"case": case["id"], "pin": pin["snapshot_id"],
                           "table_uuid": pin["table_uuid"], "server_version": version}
                if case["projection"]:
                    rows = json.loads(sql(db, f"SELECT json_agg(score ORDER BY score) FROM ({query}) AS results"))
                    expected_scores = Counter(row[0] for row in expected["rows_unordered"])
                    assert Counter(rows) == expected_scores, (case["id"], rows)
                    receipt["scores"] = rows
                    count = len(rows)
                else:
                    count = int(sql(db, query))
                assert count == expected["row_count"], (case["id"], count)
                assert catalog_calls == [("GET", route)], catalog_calls
                print(json.dumps(receipt | {"count": count, "catalog_loads": len(catalog_calls)}))
    finally:
        for key in uploaded:
            s3.delete_file(key)


def check_vector(vector):
    db = "embedded_" + uuid.uuid4().hex
    sql("postgres", f"CREATE DATABASE {db}")
    try:
        with TemporaryDirectory() as directory:
            run(db, vector, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE {db}")


if __name__ == "__main__":
    canonical = json.loads(VECTOR_PATH.read_text())
    check_vector(canonical)

    # The two erase rows have identical projected scores. A delete applied to
    # the wrong generation could still give the expected bag at the canonical pin.
    control = deepcopy(canonical)
    control["table"]["table_uuid"] = "ddfdf603-c421-4103-a738-a71fa031d4d7"
    control["table"]["snapshot_id"] = "9007199254740995"
    old, = (file for file in control["data_files"] if file["id"] == "old.parquet")
    erase, = (row for row in old["rows"] if row == ["erase", 12])
    erase[1] = 120
    check_vector(control)
