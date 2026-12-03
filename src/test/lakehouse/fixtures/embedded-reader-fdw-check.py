"""Compare physical Iceberg v2 and v3 pins through PostgreSQL, Rust, and Trino."""
import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid

from pyarrow import fs

from embedded_reader_fixture import (
    V3_CHILD, V3_GRANDCHILD, V3_PARENT, V3_PARTITIONED_UUID, V3_SCHEMA, V3_UUID, VECTOR_PATH,
    materialize, materialize_v3,
)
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
            yield urlsplit(catalog), prefix, route, rest
        finally:
            rest(route + "?purgeRequested=false", "DELETE")
    finally:
        rest(f"{namespaces}/{namespace}", "DELETE")


def check_rust_query(reader, binding, format_version, schema, case):
    transport = case.get("transport_projection", case["projection"])
    request = binding | {
        "projection": case["projection"], "transport_projection": transport,
        "residual": case.get("residual"),
    }
    result = subprocess.run([reader], input=json.dumps(request), check=True, text=True,
                            stdout=subprocess.PIPE, timeout=60)
    actual = json.loads(result.stdout)
    expected = case["expected"]
    schema_by_id = {field["id"]: field for field in schema}
    assert actual["format_version"] == format_version, actual
    assert actual["transport_fields"] == [schema_by_id[field_id] for field_id in transport], actual
    assert actual["projected_ids"] == expected["schema_field_ids"], actual
    assert actual["row_count"] == expected["row_count"], actual
    expected_rows = Counter(map(tuple, expected.get("rows_unordered", [])))
    assert Counter(map(tuple, actual["rows"])) == expected_rows, (case["id"], actual)
    return actual


def check_queries(db, vector, catalog_calls, route, compare_trino, rust_reader, rust_binding):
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
        receipt["fdw_catalog_loads"] = len(catalog_calls)
        if rust_reader:
            catalog_calls.clear()
            check_rust_query(rust_reader, rust_binding, pin["format_version"], vector["schema"], case)
            assert catalog_calls == [("GET", route)], catalog_calls
            receipt["rust_compared"] = True
            receipt["rust_catalog_loads"] = len(catalog_calls)
        print(json.dumps(receipt | {"count": count}))

    if rust_reader:
        # Also read the residual field first and the projected field twice.
        unprojected = next(case for case in vector["cases"] if case["id"] == "residual-on-unprojected-field")
        projected, = unprojected["projection"]
        residual = unprojected["residual"]["field_id"]
        duplicated = unprojected | {
            "id": "reordered-and-repeated-transport-fields",
            "projection": [projected, projected],
            "transport_projection": [residual, projected, projected],
            "expected": unprojected["expected"] | {
                "schema_field_ids": [projected, projected],
                "rows_unordered": [row * 2 for row in unprojected["expected"]["rows_unordered"]],
            },
        }
        catalog_calls.clear()
        check_rust_query(rust_reader, rust_binding, pin["format_version"], vector["schema"], duplicated)
        assert catalog_calls == [("GET", route)], catalog_calls
        print(json.dumps({
            "case": duplicated["id"], "pin": pin["snapshot_id"], "table_uuid": pin["table_uuid"],
            "count": duplicated["expected"]["row_count"], "rust_compared": True,
            "rust_catalog_loads": len(catalog_calls),
        }))


def check_v3_queries(db, catalog_calls, object_calls, route, compare_trino, rust_reader, rust_binding,
                     metadata_uri, *, partitioned=False, replacement=False):
    version = sql(db, "SHOW server_version")
    prefix = "/" + rust_binding["storage_root"].removeprefix("s3://")
    case_prefix = "v3-partitioned" if partitioned else "v3"

    def check_reads(pin, *, pruned=False):
        assert catalog_calls == [("GET", route)], catalog_calls
        paths = {path.removeprefix(prefix) for _, path in object_calls}
        assert {path for path in paths if path.startswith("/metadata/snap-")} == {
            f"/metadata/snap-{pin}.avro"
        }, paths
        assert ("/data/shared.puffin" in paths) == (pin == V3_CHILD), paths
        assert ("/metadata/deletes.avro" in paths) == (pin == V3_CHILD), paths
        assert ("/data/replacement.puffin" in paths) == (pin == V3_GRANDCHILD), paths
        assert ("/metadata/replacement-deletes.avro" in paths) == (pin == V3_GRANDCHILD), paths
        if pruned:
            assert "/data/a.parquet" not in paths and "/data/b.parquet" in paths, paths
        catalog_calls.clear()
        object_calls.clear()

    pins = [
        ("parent", V3_PARENT, [10, 10, 20, 20] if partitioned else [10, 20, 20, 30]),
        ("child", V3_CHILD, [10, 10, 20] if partitioned else [10, 20, 20]),
    ]
    if replacement:
        pins.append(("grandchild", V3_GRANDCHILD, [10, 20]))
    for name, pin, expected in pins:
        external = f"iceberg.{db}.events FOR VERSION AS OF {pin}"
        if compare_trino:
            scores = list(map(int, scoped.trino(f"SELECT score FROM {external} ORDER BY score").splitlines()))
            assert scores == expected, (name, scores)
            assert int(scoped.trino(f"SELECT count(*) FROM {external}")) == len(expected), name
            if pin == V3_GRANDCHILD:
                trino_version, survivor = scoped.trino(
                    f'SELECT version(), "$path" FROM {external} WHERE score = 20'
                ).split("\t")
                assert survivor == rust_binding["storage_root"] + "/data/a.parquet", survivor

        scores = json.loads(sql(db, f"SELECT json_agg(score ORDER BY score) FROM {name}"))
        assert scores == expected, (name, scores)
        check_reads(pin)

        count = int(sql(db, f"SELECT count(*) FROM (SELECT FROM {name} OFFSET 0) AS visible"))
        assert count == len(expected), (name, count)
        check_reads(pin)

        rust_scores = None
        if rust_reader:
            for projection in ([7], []):
                result = check_rust_query(rust_reader, rust_binding | {"snapshot_id": pin}, 3, V3_SCHEMA, {
                    "id": name, "projection": projection,
                    "expected": {"schema_field_ids": projection, "row_count": len(expected),
                                 "rows_unordered": [[score] for score in expected] if projection else []},
                })
                if projection:
                    rust_scores = [score for score, in result["rows"]]
                check_reads(pin)

        receipt = {"case": f"{case_prefix}-{name}", "pin": pin, "table_uuid": rust_binding["table_uuid"],
                   "scores": scores, "count": count, "server_version": version,
                   "fixture_writer": "embedded_reader_fixture.py",
                   "manifest_entry_snapshot_ids": "inherited",
                   "trino_compared": compare_trino, "rust_compared": rust_reader is not None}
        if pin == V3_GRANDCHILD:
            receipt |= {"puffin_writer": "Rust prepare_file_deletion", "catalog_commit": "Python fixture",
                        "captured_position": ["b.parquet", 0], "prior_deleted_position": ["b.parquet", 1]}
            if compare_trino:
                receipt["surviving_equal_score_file"] = survivor
                receipt["trino_version"] = trino_version
        if partitioned:
            filtered = [score for score in expected if score == 20]
            rows = json.loads(sql(db, f"""
                SELECT coalesce(json_agg(score ORDER BY score), '[]') FROM {name} WHERE score = 20
            """))
            assert rows == filtered, (name, rows)
            check_reads(pin, pruned=True)
            count = int(sql(db, f"SELECT count(*) FROM (SELECT FROM {name} WHERE score = 20 OFFSET 0) AS visible"))
            assert count == len(filtered), (name, count)
            check_reads(pin, pruned=True)
            if compare_trino:
                trino_rows = list(map(
                    int, scoped.trino(f"SELECT score FROM {external} WHERE score = 20 ORDER BY score").splitlines()
                ))
                assert trino_rows == filtered, (name, trino_rows)
                assert int(scoped.trino(f"SELECT count(*) FROM {external} WHERE score = 20")) == count, name
            if rust_scores is not None:
                assert [score for score in rust_scores if score == 20] == filtered, (name, rust_scores)
            receipt |= {"predicate": "score = 20", "filtered_scores": rows, "filtered_count": count,
                        "fdw_pruned_nonmatching_partition": True}
        print(json.dumps(receipt))

    sql(db, "SELECT score FROM unpinned", error="0A000")
    assert not catalog_calls and not object_calls, (catalog_calls, object_calls)
    sql(db, "SELECT score FROM unknown_pin", error="22023")
    assert catalog_calls == [("GET", route)], catalog_calls
    assert object_calls == [("GET", "/" + metadata_uri.removeprefix("s3://"))], object_calls
    print(json.dumps({"case": f"{case_prefix}-pin-refusals", "unpinned_sqlstate": "0A000",
                      "unknown_sqlstate": "22023", "unknown_pin": V3_GRANDCHILD + 1}))


def prepare_position(writer, binding, filename, ordinal, output, *, expect_conflict=False):
    request = binding | {"parent_snapshot_id": V3_CHILD, "data_file": f'{binding["storage_root"]}/data/{filename}',
                         "data_sequence_number": 1, "positions": [ordinal], "output": str(output)}
    result = subprocess.run([writer], input=json.dumps(request), text=True,
                            capture_output=True, timeout=60, check=not expect_conflict)
    if expect_conflict:
        assert result.returncode != 0 and "Conflict" in result.stderr, result
        assert not output.exists(), output
        return None
    return json.loads(result.stdout)


def commit_fixture_replacement(prepared, snapshot, route, rest):
    # Only this test fixture assembles and commits the snapshot.
    commit = json.loads(rest(route, "POST", {
        "requirements": [{"type": "assert-table-uuid", "uuid": prepared["table_uuid"]},
                         {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": prepared["parent_snapshot_id"]},
                         {"type": "assert-current-schema-id", "current-schema-id": prepared["schema_id"]},
                         {"type": "assert-default-spec-id", "default-spec-id": prepared["default_spec_id"]}],
        "updates": [{"action": "add-snapshot", "snapshot": snapshot},
                    {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                     "snapshot-id": V3_GRANDCHILD}],
    }))
    return commit["metadata-location"]


def run(db, vector, local, compare_trino, rust_reader, *, partitioned=False, dv_writer=None):
    root = f"warehouse/{db}"
    location = "s3://" + root
    if vector is None:
        metadata, replacement_snapshot = materialize_v3(local, location, partitioned=partitioned)
        table_uuid = V3_PARTITIONED_UUID if partitioned else V3_UUID
    else:
        metadata = materialize(vector, local, location)
        table_uuid = vector["table"]["table_uuid"]
    pointer = f"{location}/{metadata.relative_to(local).as_posix()}"
    endpoint = os.getenv("LH_S3", "http://127.0.0.1:9000")
    address = urlsplit(endpoint)
    s3 = fs.S3FileSystem(
        endpoint_override=address.netloc, scheme=address.scheme, region="us-east-1",
        access_key="lakehouse-test", secret_key="lakehouse-test-password",
    )
    uploaded = set()

    def upload_new_files():
        for directory in (local / "data", metadata.parent):
            for file in sorted(directory.iterdir()):
                key = f"{root}/{file.relative_to(local).as_posix()}"
                if key in uploaded:
                    continue
                with s3.open_output_stream(key) as dest:
                    dest.write(file.read_bytes())
                uploaded.add(key)

    try:
        upload_new_files()
        with registered_table(db, pointer) as (upstream, prefix, route, rest):
            catalog_calls = []
            object_calls = []

            def load_table(method, path, headers):
                catalog_calls.append((method, path))
                if (method, path) != ("GET", route):
                    return 404, [], b""
                return scoped.upstream(upstream.netloc, method, upstream.path + path, dict(headers))

            def load_object(method, path, headers):
                auth = headers.get("Authorization", "")
                if not auth.startswith("AWS4-HMAC-SHA256 Credential=lakehouse-test/"):
                    return 403, [], b""
                object_calls.append((method, path))
                return scoped.upstream(address.netloc, method, path, dict(headers))

            object_origin = scoped.recorder(load_object) if vector is None else nullcontext(endpoint)
            with scoped.recorder(load_table, record_post=bool(dv_writer)) as catalog, object_origin as storage:
                sql(db, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                        endpoint '{catalog}', catalog_prefix '{prefix}', warehouse 'smoke',
                        s3_endpoint '{storage}', s3_region 'us-east-1',
                        storage_root '{location}', expected_table_uuid '{table_uuid}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                        (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                """)
                rust_binding = {
                    "table_uuid": table_uuid, "storage_root": location,
                    "catalog_endpoint": catalog, "catalog_prefix": prefix, "object_endpoint": storage,
                    "namespace": db,
                }
                if vector is not None:
                    pin = vector["table"]["snapshot_id"]
                    sql(db, f"""
                        CREATE FOREIGN TABLE events(score bigint, customer_key text) SERVER enrolled
                            OPTIONS (table '{db}.events', snapshot_id '{pin}');
                    """)
                    check_queries(db, vector, catalog_calls, route, compare_trino, rust_reader,
                                  rust_binding | {"snapshot_id": int(pin)})
                else:
                    if dv_writer:
                        prepare_position(dv_writer, rust_binding, "b.parquet", 1, local / "already-deleted.puffin",
                                         expect_conflict=True)
                        assert catalog_calls == [("GET", route)], catalog_calls
                        assert ("GET", f"/{root}/data/shared.puffin") in object_calls, object_calls
                        catalog_calls.clear()
                        object_calls.clear()

                        output = local / "data" / "replacement.puffin"
                        prepared = prepare_position(dv_writer, rust_binding, "b.parquet", 0, output)
                        snapshot = replacement_snapshot(prepared, output)
                        upload_new_files()
                        pointer = commit_fixture_replacement(prepared, snapshot, route, rest)
                        assert pointer.startswith(location + "/metadata/"), pointer
                        uploaded.add(pointer.removeprefix("s3://"))
                        assert catalog_calls == [("GET", route)], catalog_calls
                        assert ("GET", f"/{root}/data/shared.puffin") in object_calls, object_calls
                        catalog_calls.clear()
                        object_calls.clear()
                        # a:0 is live at both pins. The old parent alone invalidates the request.
                        prepare_position(dv_writer, rust_binding, "a.parquet", 0, local / "stale.puffin",
                                         expect_conflict=True)
                        assert catalog_calls == [("GET", route)], catalog_calls
                        assert object_calls == [("GET", "/" + pointer.removeprefix("s3://"))], object_calls
                        catalog_calls.clear()
                        object_calls.clear()
                        print(json.dumps({"case": "v3-preparation-refusals", "already_deleted": ["b.parquet", 1],
                                          "stale_parent": V3_CHILD, "current_pin": V3_GRANDCHILD,
                                          "stale_parent_read_manifests": False, "preparer_catalog_post_requests": 0}))
                        sql(db, f"""CREATE FOREIGN TABLE grandchild(score bigint) SERVER enrolled
                                   OPTIONS (table '{db}.events', snapshot_id '{V3_GRANDCHILD}')""")
                    sql(db, f"""
                        CREATE FOREIGN TABLE parent(score bigint) SERVER enrolled
                            OPTIONS (table '{db}.events', snapshot_id '{V3_PARENT}');
                        CREATE FOREIGN TABLE child(score bigint) SERVER enrolled
                            OPTIONS (table '{db}.events', snapshot_id '{V3_CHILD}');
                        CREATE FOREIGN TABLE unknown_pin(score bigint) SERVER enrolled
                            OPTIONS (table '{db}.events', snapshot_id '{V3_GRANDCHILD + 1}');
                        CREATE FOREIGN TABLE unpinned(score bigint) SERVER enrolled
                            OPTIONS (table '{db}.events');
                    """)
                    check_v3_queries(db, catalog_calls, object_calls, route, compare_trino, rust_reader,
                                     rust_binding, pointer, partitioned=partitioned, replacement=bool(dv_writer))
    finally:
        for key in uploaded:
            s3.delete_file(key)


def check_vector(vector, compare_trino=False, rust_reader=None, *, partitioned=False, dv_writer=None):
    db = "embedded_" + uuid.uuid4().hex
    sql("postgres", f"CREATE DATABASE {db}")
    try:
        with TemporaryDirectory() as directory:
            run(db, vector, Path(directory), compare_trino, rust_reader, partitioned=partitioned, dv_writer=dv_writer)
    finally:
        sql("postgres", f"DROP DATABASE {db}")


if __name__ == "__main__":
    canonical = json.loads(VECTOR_PATH.read_text())
    parser = argparse.ArgumentParser()
    parser.add_argument("--trino", action="store_true", help="also compare the canonical v2 and v3 pins in Trino")
    parser.add_argument("--rust-reader", type=Path, help="also compare the pins using the published_reader_fixture example")
    parser.add_argument("--dv-writer", type=Path, help="prepare a replacement DV using the Rust managed API")
    args = parser.parse_args()
    rust_reader = args.rust_reader.resolve() if args.rust_reader else None
    check_vector(canonical, args.trino, rust_reader)

    # The two erase rows have identical projected scores. A delete applied to
    # the wrong generation could still give the expected bag at the canonical pin.
    control = deepcopy(canonical)
    control["table"]["table_uuid"] = "ddfdf603-c421-4103-a738-a71fa031d4d7"
    control["table"]["snapshot_id"] = "9007199254740995"
    old, = (file for file in control["data_files"] if file["id"] == "old.parquet")
    erase, = (row for row in old["rows"] if row == ["erase", 12])
    erase[1] = 120
    check_vector(control, rust_reader=rust_reader)
    check_vector(None, args.trino, rust_reader, dv_writer=args.dv_writer.resolve() if args.dv_writer else None)
    check_vector(None, args.trino, rust_reader, partitioned=True)
