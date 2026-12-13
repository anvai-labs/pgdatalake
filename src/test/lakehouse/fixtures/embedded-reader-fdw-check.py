"""Compare physical Iceberg v2 and v3 pins through PostgreSQL, Rust, and Trino."""
import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager, nullcontext
from copy import deepcopy
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen
import uuid

from pyarrow import fs, parquet as pq
from avro.datafile import DataFileReader
from avro.io import DatumReader

from embedded_reader_fixture import (
    V3_CHILD, V3_GRANDCHILD, V3_PARENT, V3_PARTITIONED_UUID, V3_SCHEMA, V3_UUID, VECTOR_PATH,
    materialize, materialize_v3,
)
from publication_fixture import HDR, MEM, SEG, sql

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


def check_rust_query(reader, binding, format_version, schema, case, *, telemetry=False):
    transport = case.get("transport_projection", case["projection"])
    request = binding | {
        "projection": case["projection"], "transport_projection": transport,
        "residual": case.get("residual"), "telemetry": telemetry,
    }
    result = subprocess.run([reader], input=json.dumps(request), check=True, text=True,
                            stdout=subprocess.PIPE, timeout=60)
    actual = json.loads(result.stdout)
    observation = actual["reader_observation"]
    if telemetry:
        assert observation["groups"]["examined"] > 0
        assert 0 <= observation["groups"]["pruned"] <= observation["groups"]["examined"]
        assert observation["file_open_queue"]["lookahead_buffered"] == 0
    else:
        assert observation is None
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
            check_rust_query(rust_reader, rust_binding, pin["format_version"], vector["schema"], case,
                             telemetry=bool(case["projection"]))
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


def enroll_managed_reader(db, reader, binding, columns, schema_id, spec_id, pin):
    binding_id = uuid.uuid4()
    sql(db, f"""
        CREATE SERVER managed_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{binding["catalog_endpoint"]}', warehouse 'smoke', s3_endpoint '{binding["object_endpoint"]}');
        CREATE TABLE managed({columns}) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('managed', '{db}.events', 'managed_catalog');
        SELECT lakehouse.enroll_managed_capture_with_anchor('managed', '{db}.events', 'managed_catalog',
            '{uuid.uuid4()}', '{binding_id}', '{uuid.uuid4()}', '{binding["table_uuid"]}',
            '{binding["storage_root"]}', {schema_id}, {spec_id}, {pin});
        GRANT SELECT ON managed TO {reader};
        GRANT USAGE ON SCHEMA lakehouse TO {reader};
        CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;
        CREATE USER MAPPING FOR {reader} SERVER reader OPTIONS
            (purpose 'read', token 'fixture', s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        SELECT lakehouse.grant_managed_read('{binding_id}', '{reader}', umid, '{binding["catalog_prefix"]}')
          FROM pg_user_mappings WHERE srvname = 'reader' AND usename = '{reader}';
    """)


def check_v3_queries(db, catalog_calls, object_calls, route, compare_trino, rust_reader, rust_binding,
                     metadata_uri, *, partitioned=False, replacement=False, managed_reader=None):
    version = sql(db, "SHOW server_version")
    prefix = "/" + rust_binding["storage_root"].removeprefix("s3://")
    case_prefix = "v3-partitioned" if partitioned else "v3"

    def recorded_storage():
        return json.loads(sql(db, """
            SELECT reader_event FROM lakehouse.query_stats
            ORDER BY captured_at DESC LIMIT 1
        """)).get("storage")

    def check_storage_attempts(expected_attempts=None):
        storage = recorded_storage()
        assert storage["v"] == 1, storage
        io = storage["scoped_s3"]
        assert io["scope"] == "backend_executor_intervals", io
        assert io["intervals_complete"] and not io["parallel_workers_included"], io
        if expected_attempts is not None:
            assert io["attempts"] == expected_attempts > 0, io
            return io["attempts"]
        assert io["attempts"] == len(object_calls) > 0, (io, object_calls)
        ops = io["operations"]
        expected = Counter(method for method, _ in object_calls)
        assert ops["range_get"]["http_2xx"] + ops["whole_get"]["http_2xx"] == expected["GET"], io
        assert ops["head"]["http_2xx"] == expected["HEAD"], io
        assert not any(ops["list"].values()) and not any(ops["other"].values()), io
        assert all(value["in_flight"] == value["unknown"] == 0 for value in ops.values()), io
        return io["attempts"]

    def check_reads(pin, *, pruned=False):
        assert catalog_calls == [("GET", route)], catalog_calls
        assert all(method in {"GET", "HEAD"} for method, _ in object_calls), object_calls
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
            # These data files inherit row IDs 0..3 and data sequence 1.
            # A DV-only commit preserves lineage for every surviving row.
            raw = scoped.trino(f'SELECT version(), score, "$row_id", "$last_updated_sequence_number", '
                               f'"$path" FROM {external} ORDER BY "$row_id"')
            lineage = []
            for line in raw.splitlines():
                trino_version, score, row_id, sequence, file_path = line.split("\t")
                lineage.append((int(row_id), int(sequence), int(score), file_path))
            file_a, file_b = (rust_binding["storage_root"] + "/data/" + file for file in ("a.parquet", "b.parquet"))
            base = [(0, 1, 10, file_a), (1, 1, 10 if partitioned else 20, file_a),
                    (2, 1, 20, file_b), (3, 1, 20 if partitioned else 30, file_b)]
            live = {V3_PARENT: 4, V3_CHILD: 3, V3_GRANDCHILD: 2}[pin]
            assert lineage == base[:live], (name, lineage, base[:live])
            assert int(scoped.trino(f"SELECT count(*) FROM {external}")) == len(expected), name

        scores = json.loads(sql(db, f"SELECT json_agg(score ORDER BY score) FROM {name}"))
        assert scores == expected, (name, scores)
        if managed_reader:
            assert recorded_storage() is None, "storage attempt telemetry should default off"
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
        if compare_trino:
            receipt["trino_version"] = trino_version
            receipt["trino_row_ids_and_last_updated_sequences"] = [[rid, seq] for rid, seq, _, _ in lineage]
        if pin == V3_GRANDCHILD:
            receipt |= {"puffin_writer": "Rust prepare_file_deletion", "catalog_commit": "Python fixture",
                        "captured_position": ["b.parquet", 0], "prior_deleted_position": ["b.parquet", 1]}
            if compare_trino:
                receipt["surviving_equal_score_file"] = lineage[-1][3]
            if managed_reader:
                meter = "SET lakehouse.telemetry_storage_attempts = on;"

                def managed(statement, *, capture=False):
                    return sql(db, f"{meter if capture else ''} SET ROLE {managed_reader}; {statement}")

                metered_fdw_rows = json.loads(sql(db, meter +
                                                "SELECT json_agg(score ORDER BY score) FROM grandchild"))
                assert metered_fdw_rows == scores, metered_fdw_rows
                fdw_attempts = check_storage_attempts()
                check_reads(pin)

                events_before = sql(db, "SELECT count(*) FROM lakehouse.query_stats")
                disabled = json.loads(sql(db, meter + """
                    SET lakehouse.telemetry = off;
                    SELECT json_agg(score ORDER BY score) FROM grandchild;
                """))
                assert disabled == scores, disabled
                check_reads(pin)
                assert sql(db, "SELECT count(*) FROM lakehouse.query_stats") == events_before

                recovered = sql(db, meter + r"""
                    BEGIN;
                    SAVEPOINT before_error;
                    \set ON_ERROR_STOP off
                    SELECT 100 / (score - 10) FROM grandchild;
                    \echo :SQLSTATE
                    \set ON_ERROR_STOP on
                    ROLLBACK TO before_error;
                    SELECT json_agg(score ORDER BY score) FROM grandchild;
                    COMMIT;
                """).splitlines()
                assert recovered[0] == "22012" and json.loads(recovered[1]) == scores, recovered
                check_storage_attempts(expected_attempts=fdw_attempts)
                assert catalog_calls == [("GET", route)] * 2, catalog_calls
                assert len(object_calls) > fdw_attempts, object_calls
                catalog_calls.clear()
                object_calls.clear()

                managed_rows = json.loads(managed("SELECT json_agg(score ORDER BY score) FROM managed",
                                                  capture=True))
                assert managed_rows == scores, managed_rows
                managed_attempts = check_storage_attempts()
                check_reads(pin)
                query = "SELECT count(*) FROM managed"
                plan = managed("EXPLAIN (VERBOSE, COSTS OFF) " + query)
                assert "managed_count_cut" in plan, plan
                assert not catalog_calls and not object_calls, (catalog_calls, object_calls)
                managed_count = int(managed(query, capture=True))
                assert managed_count == count, managed_count
                count_attempts = check_storage_attempts()
                check_reads(pin)
                ledger = sql(db, f"""SELECT (SELECT count(*) FROM {SEG}), (SELECT count(*) FROM {HDR}),
                                     (SELECT count(*) FROM {MEM}), (SELECT count(*) FROM lakehouse.publication_attempts)""")
                assert ledger == "0|0|0|0", ledger
                receipt |= {"managed_scores": managed_rows, "managed_count": managed_count,
                            "managed_manifest_list_pin": pin, "managed_catalog_writes": 0,
                            "managed_object_writes": 0, "managed_publication_ledger_rows": 0,
                            "fdw_scoped_s3_attempts": fdw_attempts,
                            "managed_scoped_s3_attempts": managed_attempts,
                            "managed_count_scoped_s3_attempts": count_attempts}
        if not partitioned and name in ("parent", "child"):
            # Only b's second group qualifies. Its sole row is live at the
            # parent and deleted at file position 1 by the child's vector.
            query = f"SELECT score FROM {name} WHERE score = 30"
            live = [30] if name == "parent" else []
            rows = [int(v) for v in sql(db, query).splitlines()]
            assert rows == live, (name, rows)
            check_reads(pin)
            plan = json.loads(sql(db, f"EXPLAIN (ANALYZE, FORMAT JSON) {query}"))[0]["Plan"]
            examined = plan["Iceberg row groups examined"]
            pruned = plan["Iceberg row groups pruned"]
            assert (examined, pruned) == (3, 2), (name, plan)
            check_reads(pin)
            if compare_trino:
                trino_rows = [int(v) for v in scoped.trino(
                    f"SELECT score FROM {external} WHERE score = 30").splitlines()]
                assert trino_rows == live, (name, trino_rows)
            receipt |= {"score_30": rows, "row_groups_examined": examined, "row_groups_pruned": pruned}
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


def check_write_observer(endpoint, calls):
    # This path belongs only to the loopback probe. Exercise an extension
    # method too, so observing attempted writes cannot depend on a verb list.
    path = "/fixture-write-observer"
    for method in ("PUT", "DELETE", "POST", "PATCH", "COPY"):
        status, _, _ = scoped.upstream(urlsplit(endpoint).netloc, method, path, {})
        assert status == 405 and calls == [(method, path)], (method, status, calls)
        calls.clear()


def fixture_s3(endpoint):
    address = urlsplit(endpoint)
    return fs.S3FileSystem(
        endpoint_override=address.netloc, scheme=address.scheme, region="us-east-1",
        access_key="lakehouse-test", secret_key="lakehouse-test-password",
    )


def run(db, vector, local, compare_trino, rust_reader, *, partitioned=False, dv_writer=None, managed_reader=None):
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
    s3 = fixture_s3(endpoint)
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
                if method != "GET":
                    return 405, [], b""
                if path != route:
                    return 404, [], b""
                return scoped.upstream(upstream.netloc, method, upstream.path + path, dict(headers))

            def load_object(method, path, headers):
                object_calls.append((method, path))
                if method not in {"GET", "HEAD"}:
                    return 405, [], b""
                auth = headers.get("Authorization", "")
                if not auth.startswith("AWS4-HMAC-SHA256 Credential=lakehouse-test/"):
                    return 403, [], b""
                return scoped.upstream(urlsplit(endpoint).netloc, method, path, dict(headers))

            object_origin = (scoped.recorder(load_object, record_all_methods=bool(managed_reader))
                             if vector is None else nullcontext(endpoint))
            catalog_origin = scoped.recorder(load_table, record_post=bool(dv_writer),
                                             record_all_methods=bool(managed_reader))
            with catalog_origin as catalog, object_origin as storage:
                if managed_reader:
                    check_write_observer(storage, object_calls)
                    check_write_observer(catalog, catalog_calls)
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
                        if managed_reader:
                            enroll_managed_reader(db, managed_reader, rust_binding, "score bigint", 0, 0, V3_GRANDCHILD)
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
                                     rust_binding, pointer, partitioned=partitioned, replacement=bool(dv_writer),
                                     managed_reader=managed_reader)
                    if managed_reader:
                        assert json.loads(rest(route))["metadata-location"] == pointer
    finally:
        for key in uploaded:
            s3.delete_file(key)


def live_file_entries(metadata, pin, s3):
    def records(uri):
        with s3.open_input_file(uri.removeprefix("s3://")) as source:
            with DataFileReader(source, DatumReader()) as reader:
                return list(reader)

    snap = next(s for s in metadata["snapshots"] if s["snapshot-id"] == pin)
    return [(manifest["partition_spec_id"], entry["data_file"])
            for manifest in records(snap["manifest-list"])
            for entry in records(manifest["manifest_path"]) if entry["status"] in (0, 1)]


def evolved_delete_inventory(md, before, after, deleted):
    """Locate the independently written rows and their file-relative positions."""
    s3 = fixture_s3(os.getenv("LH_S3", "http://127.0.0.1:9000"))
    parent_files = live_file_entries(md, before, s3)
    child_files = live_file_entries(md, after, s3)
    assert all(f["content"] == 0 for _, f in parent_files)

    def data_inventory(entries):
        return {(spec, f["file_path"]) for spec, f in entries if f["content"] == 0}

    inventory = data_inventory(parent_files)
    assert inventory == data_inventory(child_files)
    physical = {}
    for spec, uri in inventory:
        with s3.open_input_file(uri.removeprefix("s3://")) as source:
            rows = pq.ParquetFile(source).read(columns=["id", "grp"]).to_pylist()
        for pos, row in enumerate(rows):
            label = (row["id"], row["grp"])
            assert label not in physical
            physical[label] = (spec, uri, pos)
    assert set(physical) == {(1, 10), (2, 20), (3, 20), (4, 30), (5, 20), (6, 30),
                             (7, 30), (3, 30), (8, 30), (9, 40)}
    targets = {(physical[label][0], physical[label][1]) for label in deleted}
    assert len({spec for spec, _ in targets}) == 2
    # Swapping the two one-row vectors must change the visible result.
    offsets = {physical[label][2] for label in deleted}
    assert len(offsets) == 2 and min(offsets) > 0, physical
    delete_files = [(spec, f) for spec, f in child_files if f["content"] != 0]
    assert len(delete_files) == 2
    assert all(f["content"] == 1 and f["file_format"].upper() == "PUFFIN"
               and f["record_count"] == 1 for _, f in delete_files)
    assert {(spec, f["referenced_data_file"]) for spec, f in delete_files} == targets

    return physical, {f["file_path"] for _, f in delete_files}


def check_evolved_deletes(db, table, rust_reader, binding, requests):
    # id=3 appears under both specs. (id,grp) labels one physical row
    # unambiguously so the fixture can compare each survivor to its source.
    scoped.trino(f"INSERT INTO {table} VALUES (7,30), (3,30), (8,30), (9,40)")
    before = scoped.catalog_identity(db)[2]["metadata"]["current-snapshot-id"]
    scoped.trino(f"DELETE FROM {table} WHERE id IN (2,8)")
    enrolled = scoped.catalog_identity(db)[2]
    md = enrolled["metadata"]
    after = md["current-snapshot-id"]
    deleted = {(2, 20), (8, 30)}
    physical, vectors = evolved_delete_inventory(md, before, after, deleted)

    def request_path(uri):
        return "/" + uri.removeprefix("s3://")

    data_paths = {request_path(uri) for _, uri, _ in physical.values()}
    excluded = request_path(physical[9, 40][1])
    puffins = {request_path(uri) for uri in vectors}
    fields = next(s["fields"] for s in md["schemas"] if s["schema-id"] == md["current-schema-id"])
    projected = [next(f["id"] for f in fields if f["name"] == n) for n in ("id", "grp")]
    for name, pin, removed in [("before_delete", before, set()), ("after_delete", after, deleted)]:
        expected = sorted(physical.keys() - removed)
        reference = scoped.trino(f'SELECT id, grp, "$path" FROM {table} FOR VERSION AS OF {pin}')
        reference_rows = sorted((int(a), int(b), uri) for a, b, uri in
                                (line.split("\t") for line in reference.splitlines()))
        assert reference_rows == [(a, b, physical[a, b][1]) for a, b in expected]
        sql(db, f"""CREATE FOREIGN TABLE {name}(id bigint, grp bigint) SERVER enrolled
            OPTIONS (table '{db}.events', snapshot_id '{pin}')""")
        predicate = "WHERE grp BETWEEN 20::bigint AND 30::bigint"
        qualified = [(a, b) for a, b in expected if 20 <= b <= 30]
        expected_ids = [a for a, _ in qualified]
        assert expected_ids.count(3) == 2
        id_only = sql(db, f"SELECT id FROM {name} {predicate} ORDER BY id")
        assert list(map(int, id_only.splitlines())) == expected_ids
        for mode in ("off", "on"):
            requests.clear()
            result = sql(db, f"""SET lakehouse.rowgroup_pruning={mode};
                SELECT id, grp FROM {name} {predicate} ORDER BY id, grp""")
            actual = [tuple(map(int, line.split("|"))) for line in result.splitlines()]
            assert actual == qualified
            assert requests and all(r[4] in (200, 206) and r[5] for r in requests)
            opened = {unquote(urlsplit(r[2]).path) for r in requests}
            data_opened = {path for path in opened if path.endswith(".parquet")}
            vectors_opened = {path for path in opened if path.endswith(".puffin")}
            assert data_opened == (data_paths if mode == "off" else data_paths - {excluded}), data_opened
            assert vectors_opened == (puffins if removed else set()), vectors_opened
            print(json.dumps({"case": "evolved-" + name, "pin": str(pin), "pruning": mode,
                              "ids": [a for a, _ in actual], "object_methods": dict(Counter(r[1] for r in requests)),
                              "object_response_bytes": sum(r[6] for r in requests),
                              "parquet_objects_opened": len(data_opened), "puffin_objects_opened": len(vectors_opened),
                              "deleted_rows": [{"id": k[0], "spec_id": physical[k][0], "position": physical[k][2]}
                                               for k in sorted(removed)]}))
        if rust_reader:
            check_rust_query(rust_reader, binding | {"snapshot_id": pin}, 3, fields, {
                "id": name, "projection": projected, "expected": {"schema_field_ids": projected,
                    "row_count": len(expected), "rows_unordered": expected}})
    return enrolled


def check_cut_pruning(db, role, template, requests, pin):
    query = template.format("managed")
    requests.clear()
    plain = sql(db, role + "EXPLAIN (COSTS OFF) " + query)
    assert "Lakehouse Cut Pruning Candidate" in plain and "Filter:" in plain, plain
    assert not requests, requests

    opened = {}
    for source, mode in (("managed", "off"), ("after_delete", "on"), ("managed", "on")):
        settings = f"SET lakehouse.rowgroup_pruning={mode}; "
        requests.clear()
        rows = sql(db, settings + (role if source == "managed" else "") + template.format(source))
        assert rows.splitlines() == ["3", "3", "4", "5", "6", "7"]
        assert requests and all(r[1] in ("GET", "HEAD") and r[4] in (200, 206) and r[5] for r in requests)
        paths = {unquote(urlsplit(r[2]).path) for r in requests}
        opened[source, mode] = {p for p in paths if p.endswith(".parquet")}
        assert any(p.endswith(".puffin") for p in paths)
        print(json.dumps({"case": "certified-cut-integer-pruning", "source": source, "pruning": mode,
                          "pin": str(pin), "rows": rows.splitlines(), "parquet_objects": len(opened[source, mode]),
                          "object_methods": dict(Counter(r[1] for r in requests)), "bytes": sum(r[6] for r in requests)}))
    all_files = opened["managed", "off"]
    survivors = opened["managed", "on"]
    excluded = {p for p in all_files if "/grp=40/" in p}
    assert excluded and survivors == all_files - excluded and survivors == opened["after_delete", "on"], opened

    explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
    def candidate(plan):
        def nodes(node):
            yield node
            for child in node.get("Plans", []):
                yield from nodes(child)
        scan, = [n for n in nodes(json.loads(plan)[0]["Plan"]) if "Lakehouse Cut Pruning Candidate" in n]
        return scan

    scan = candidate(sql(db, role + explain + query))
    assert scan["Lakehouse Cut Pruning Applied"] and scan["Lakehouse Files Pruned"] == len(excluded), scan
    # A delete-bearing cut admits the predicate and keeps a full-width reader.
    last_column = "SELECT grp FROM {} WHERE grp BETWEEN 20 AND 30 ORDER BY grp"
    narrow = candidate(sql(db, role + explain + last_column.format("managed")))
    assert narrow["Lakehouse Cut Projection Candidate Columns"] == 1, narrow
    assert narrow["Lakehouse Cut Projected Columns Applied"] == 0, narrow
    assert sql(db, role + last_column.format("managed")) == sql(db, last_column.format("after_delete"))
    # Positive IN can exclude a hole inside a wide envelope. A NULL list
    # and NOT IN stay local, including when SQL produces UNKNOWN.
    for clause, expected in [
        ("grp IN (20, 20, 30)", ["3", "3", "4", "5", "6", "7"]),
        ("grp IN (20, NULL)", ["3", "5"]),
        ("grp NOT IN (20, NULL)", []),
    ]:
        select = "SELECT id FROM {} WHERE " + clause + " ORDER BY id"
        for source in ("managed", "after_delete"):
            statement = select.format(source)
            assert sql(db, (role if source == "managed" else "") + statement).splitlines() == expected
        if "NULL" not in clause:
            applied = candidate(sql(db, role + explain + select.format("managed")))
            assert applied["Lakehouse Cut Pruning Applied"], applied

    partial = "SELECT id FROM managed WHERE 20::smallint = grp AND id % 2 = 1 ORDER BY id"
    assert sql(db, role + partial).splitlines() == ["3", "5"]
    assert candidate(sql(db, role + explain + partial))["Lakehouse Cut Pruning Applied"]

    with scoped.login(db, sql(db, "SELECT current_user")) as run:
        run(role)
        run("SET plan_cache_mode=force_generic_plan")
        run("PREPARE fixed AS " + query)
        run("EXECUTE fixed")
        run("SET lakehouse.rowgroup_pruning=off")
        scan = candidate("\n".join(run(explain + "EXECUTE fixed")))
        assert not scan["Lakehouse Cut Pruning Applied"] and scan["Lakehouse Files Pruned"] == 0, scan
        assert run("EXECUTE fixed") == ["3", "3", "4", "5", "6", "7"]
        run("SET lakehouse.rowgroup_pruning=on")
        run("PREPARE param(bigint) AS SELECT id FROM managed WHERE grp=$1 ORDER BY id")
        assert "Lakehouse Cut Pruning Candidate" not in "\n".join(run("EXPLAIN EXECUTE param(20)"))
        assert run("EXECUTE param(20)") == ["3", "5"]


def check_evolved_managed(db, reader, binding, enrolled, requests):
    md = enrolled["metadata"]
    pin = md["current-snapshot-id"]
    enroll_managed_reader(db, reader, binding, "id bigint, grp bigint", md["current-schema-id"],
                          md["default-spec-id"], pin)
    pointer = "/" + enrolled["metadata-location"].removeprefix("s3://")
    refused = import_module("managed-v3-delete-guard").refused
    statements = (
        "SELECT id, grp FROM {} ORDER BY id, grp",
        "SELECT id FROM {} WHERE grp BETWEEN 20::bigint AND 30::bigint ORDER BY id",
        "SELECT count(*) FROM {}",
    )
    requests.clear()
    role = f"SET ROLE {reader}; "
    assert "managed_count_cut" in sql(db, role + "EXPLAIN (VERBOSE, COSTS OFF) SELECT count(*) FROM managed")
    assert not requests, requests
    settings = "SET lakehouse.rowgroup_pruning=on; "
    for statement in statements:
        requests.clear()
        expected = sql(db, settings + statement.format("after_delete"))
        fdw_methods = dict(Counter(r[1] for r in requests))
        fdw_bytes = sum(r[6] for r in requests)
        requests.clear()
        actual = sql(db, settings + role + statement.format("managed"))
        assert actual == expected, (statement, expected, actual)
        assert requests and all(r[1] in ("GET", "HEAD") and r[4] in (200, 206) and r[5] for r in requests)
        opened = {unquote(urlsplit(r[2]).path) for r in requests}
        assert pointer in opened and any(path.endswith(".puffin") for path in opened), opened
        print(json.dumps({"case": "evolved-managed-empty-cut", "pin": str(pin), "statement": statement.format("managed"),
                          "fdw_object_methods": fdw_methods, "fdw_object_response_bytes": fdw_bytes,
                          "rows": actual.splitlines(), "object_methods": dict(Counter(r[1] for r in requests)),
                          "object_response_bytes": sum(r[6] for r in requests)}))

    check_cut_pruning(db, role, statements[1], requests, pin)

    sql(db, f"GRANT DELETE ON managed TO {reader}")
    refused(db, "SET lakehouse.managed_v3_tombstone=on; " + role + "DELETE FROM managed WHERE id=3",
            "0A000", "unpartitioned")
    assert sql(db, "SELECT count(*) FROM lakehouse.managed_v3_tombstones") == "0"

    # A restored ledger row on this read-only layout must fail closed on both paths.
    # The real target belongs to the v2 parent file that remains live at this pin.
    target = scoped.trino(f'SELECT "$path" FROM iceberg.{db}.events FOR VERSION AS OF {pin} WHERE id = 1')
    seed = f"""INSERT INTO lakehouse.managed_v3_tombstones
        (relid, binding_id, authority_id, table_uuid, parent_snapshot_id, data_file, data_sequence_number, row_position)
        SELECT relid, binding_id, authority_id, table_uuid, {pin}, convert_to('{target}', 'UTF8'), 1, 0
        FROM lakehouse.managed_capture_bindings WHERE relid='managed'::regclass;"""
    for statement in statements:
        refused(db, "BEGIN; " + seed + role + statement.format("managed"), "55000",
                "tombstone requires a single enrolled unpartitioned spec")
    assert sql(db, "SELECT count(*) FROM lakehouse.managed_v3_tombstones") == "0"

    # First fetch happens after another backend commits a duplicate ID. Both
    # cursors use their DECLARE snapshots. Fresh statements see the new segment.
    with scoped.login(db, sql(db, "SELECT current_user")) as run:
        run(role)
        run("BEGIN ISOLATION LEVEL READ COMMITTED")
        run("DECLARE held_rows NO SCROLL CURSOR FOR " + statements[1].format("managed"))
        run("DECLARE held_count NO SCROLL CURSOR FOR " + statements[2].format("managed"))
        sql(db, "INSERT INTO managed VALUES (3, 25)")
        assert run("FETCH ALL FROM held_rows") == ["3", "3", "4", "5", "6", "7"]
        assert run("FETCH ALL FROM held_count") == ["8"]
        run("COMMIT")
    assert sql(db, f"SELECT count(*) FROM {SEG} WHERE relid='managed'::regclass") == "1"
    for statement in statements:
        requests.clear()
        refused(db, role + statement.format("managed"), "55000", "no compatible snapshot")
        assert requests and all(r[1] == "GET" and unquote(urlsplit(r[2]).path) == pointer
                                and r[4] in (200, 206) and r[5] for r in requests), requests
        print(json.dumps({"case": "evolved-managed-visible-segment", "pin": str(pin), "statement": statement.format("managed"),
                          "visible_segments": 1, "sqlstate": "55000", "metadata_gets": len(requests)}))


def check_v2_projection_host_domain():
    """An omitted v2 column narrows only when its PostgreSQL type is exact."""
    refused = import_module("managed-v3-delete-guard").refused
    cases = (
        ("id bigint, qty integer", "id bigint, qty smallint", "(1,40000)",
         "SELECT id FROM managed WHERE id > 0", ("22003", "40000", "smallint"), None),
        ("id bigint, label varchar", "id bigint, label varchar(4)", "(1,'toolong')",
         "SELECT id FROM managed WHERE id > 0", ("22001", "too long", "character varying"), None),
        ("id bigint, note varchar, d date, f double",
         "id bigint, note text, d date, f double precision",
         "(1,'a',DATE '2020-01-02',0.5),(2,NULL,NULL,NULL)",
         "SELECT id FROM managed WHERE id > 0 ORDER BY id", None, ["1", "2"]),
    )
    for source, managed, rows, query, failure, expected in cases:
        db = "v2_domain_" + uuid.uuid4().hex[:12]
        reader = db + "_reader"
        table = f"iceberg.{db}.events"
        with ExitStack() as stack:
            sql("postgres", f"CREATE ROLE {reader}")
            stack.callback(sql, "postgres", f"DROP ROLE {reader}")
            sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
            stack.callback(sql, "postgres", f"DROP DATABASE {db}")
            scoped.trino(f"CREATE SCHEMA iceberg.{db}")
            stack.callback(scoped.trino, f"DROP SCHEMA iceberg.{db}")
            scoped.trino(f"CREATE TABLE {table} ({source}) "
                         "WITH (format='PARQUET', format_version=2)")
            stack.callback(scoped.trino, f"DROP TABLE {table}")
            scoped.trino(f"INSERT INTO {table} VALUES {rows}")
            prefix, _, enrollment = scoped.catalog_identity(db)
            md = enrollment["metadata"]
            assert md["format-version"] == 2
            port, _ = stack.enter_context(import_module("fdw-count-check").observe_object_store())
            binding = {
                "catalog_endpoint": os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/"),
                "catalog_prefix": prefix,
                "object_endpoint": f"http://127.0.0.1:{port}",
                "storage_root": md["location"],
                "table_uuid": md["table-uuid"],
            }
            sql(db, "CREATE EXTENSION lakehouse")
            enroll_managed_reader(db, reader, binding, managed,
                                  md["current-schema-id"], md["default-spec-id"], md["current-snapshot-id"])
            role = f"SET lakehouse.rowgroup_pruning=on; SET ROLE {reader}; "
            if failure:
                # A full-width read converts the omitted value and fails as before.
                plan = json.loads(sql(db, role + "EXPLAIN (COSTS OFF, FORMAT JSON) " + query))[0]["Plan"]
                assert plan["Lakehouse Cut Projection Candidate Columns"] == 1, plan
                refused(db, role + query, *failure)
            else:
                explained = json.loads(sql(db, role + "EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) " + query))[0]["Plan"]
                scans = []

                def collect(node):
                    if "Lakehouse Cut Projection Candidate Columns" in node:
                        scans.append(node)
                    for child in node.get("Plans", []):
                        collect(child)

                collect(explained)
                (scan,) = scans
                # Convert text and date even though SQL requests only id.
                assert scan["Lakehouse Cut Projection Candidate Columns"] == 1, scan
                assert scan["Lakehouse Cut Projected Columns Applied"] == 3, scan
                assert sql(db, role + query).splitlines() == expected


def check_partition_evolution(rust_reader, managed_anchor=False):
    """Read Trino's real S3 keys at pins on both sides of partition evolution."""
    db = "partition_" + uuid.uuid4().hex
    table = f"iceberg.{db}.events"
    reader = f"{db}_reader" if managed_anchor else None
    with ExitStack() as stack:
        if reader:
            sql("postgres", f"CREATE ROLE {reader}")
            stack.callback(sql, "postgres", f"DROP ROLE {reader}")
        options = " TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'" if reader else ""
        sql("postgres", f"CREATE DATABASE {db}{options}")
        stack.callback(sql, "postgres", f"DROP DATABASE {db}")
        scoped.trino(f"CREATE SCHEMA iceberg.{db}")
        stack.callback(scoped.trino, f"DROP SCHEMA iceberg.{db}")
        # Sorting makes the two delete targets occupy distinct nonzero file positions.
        scoped.trino(f"CREATE TABLE {table}(id bigint, grp bigint) "
                     "WITH (format='PARQUET', format_version=2, sorted_by=ARRAY['id'])")
        stack.callback(scoped.trino, f"DROP TABLE {table}")

        scoped.trino(f"INSERT INTO {table} VALUES (1,10), (2,20)")
        parent = scoped.catalog_identity(db)[2]["metadata"]["current-snapshot-id"]
        scoped.trino(f"ALTER TABLE {table} SET PROPERTIES format_version=3")
        scoped.trino(f"INSERT INTO {table} VALUES (3,20), (4,30)")
        upgraded = scoped.catalog_identity(db)[2]["metadata"]["current-snapshot-id"]
        scoped.trino(f"ALTER TABLE {table} SET PROPERTIES partitioning=ARRAY['grp']")
        scoped.trino(f"INSERT INTO {table} VALUES (5,20), (6,30)")
        prefix, _, enrolled = scoped.catalog_identity(db)
        md = enrolled["metadata"]
        evolved = md["current-snapshot-id"]
        assert len({parent, upgraded, evolved}) == 3 and len(md["partition-specs"]) == 2
        catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
        port, requests = stack.enter_context(import_module("fdw-count-check").observe_object_store())
        storage = f"http://127.0.0.1:{port}"
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{catalog}', catalog_prefix '{prefix}', warehouse 'smoke',
                s3_endpoint '{storage}', s3_region 'us-east-1',
                storage_root '{md["location"]}', expected_table_uuid '{md["table-uuid"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        for name, pin, expected in [("parent", parent, [2]), ("upgraded", upgraded, [2, 3]),
                                    ("evolved", evolved, [2, 3, 5])]:
            sql(db, f"""CREATE FOREIGN TABLE {name}(id bigint, grp bigint) SERVER enrolled
                OPTIONS (table '{db}.events', snapshot_id '{pin}')""")
            predicate = "WHERE grp = CAST(20 AS BIGINT) ORDER BY id"
            ref = scoped.trino(f"SELECT id FROM {table} FOR VERSION AS OF {pin} {predicate}")
            assert list(map(int, ref.splitlines())) == expected
            opened = {}
            for pruning in (["off", "on"] if pin == evolved else ["on"]):
                requests.clear()
                rows = sql(db, f"SET lakehouse.rowgroup_pruning={pruning}; SELECT id FROM {name} {predicate}")
                assert list(map(int, rows.splitlines())) == expected
                assert requests and all(r[4] in (200, 206) and r[5] for r in requests)
                # Decode the HTTP request target once to compare the observed object keys.
                paths = {unquote(urlsplit(r[2]).path) for r in requests
                         if urlsplit(r[2]).path.endswith(".parquet")}
                opened[pruning] = paths
                print(json.dumps({"case": "partition-evolution-" + name, "pin": str(pin), "rows": expected,
                                  "pruning": pruning, "parquet_objects_opened": len(paths),
                                  "object_methods": dict(Counter(r[1] for r in requests)),
                                  "object_response_bytes": sum(r[6] for r in requests)}))
            if pin == evolved:
                excluded = {path for path in opened["off"] if "/grp=30/" in path}
                assert excluded and any("/grp=20/" in path for path in opened["on"]), opened
                assert opened["on"] == opened["off"] - excluded, opened
        binding = {"table_uuid": md["table-uuid"], "storage_root": md["location"],
                   "catalog_endpoint": catalog, "catalog_prefix": prefix,
                   "object_endpoint": storage, "namespace": db}
        if rust_reader:
            fields = next(s["fields"] for s in md["schemas"] if s["schema-id"] == md["current-schema-id"])
            id_field = next(f["id"] for f in fields if f["name"] == "id")
            check_rust_query(rust_reader, binding | {"snapshot_id": evolved}, 3, fields, {
                "id": "evolved-full-scan", "projection": [id_field],
                "expected": {"schema_field_ids": [id_field], "row_count": 6,
                             "rows_unordered": [[i] for i in range(1, 7)]},
            })
        enrolled = check_evolved_deletes(db, table, rust_reader, binding, requests)
        if reader:
            check_evolved_managed(db, reader, binding, enrolled, requests)


def check_vector(vector, compare_trino=False, rust_reader=None, *, partitioned=False, dv_writer=None, managed_anchor=False):
    db = "embedded_" + uuid.uuid4().hex
    reader = f"{db}_reader" if managed_anchor else None
    db_options = " TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'" if reader else ""
    sql("postgres", f"CREATE DATABASE {db}{db_options}")
    try:
        if reader:
            sql(db, f"CREATE ROLE {reader}")
        with TemporaryDirectory() as directory:
            run(db, vector, Path(directory), compare_trino, rust_reader, partitioned=partitioned, dv_writer=dv_writer,
                managed_reader=reader)
    finally:
        sql("postgres", f"DROP DATABASE {db}")
        if reader:
            sql("postgres", f"DROP ROLE IF EXISTS {reader}")


if __name__ == "__main__":
    canonical = json.loads(VECTOR_PATH.read_text())
    parser = argparse.ArgumentParser()
    parser.add_argument("--trino", action="store_true", help="also compare the canonical v2 and v3 pins in Trino")
    parser.add_argument("--rust-reader", type=Path, help="also compare the pins using the published_reader_fixture example")
    parser.add_argument("--dv-writer", type=Path, help="prepare a replacement DV using the Rust managed API")
    parser.add_argument("--managed-anchor", action="store_true",
                        help="also check the fork's managed SELECT and COUNT at single-spec and evolved v3 anchors")
    args = parser.parse_args()
    if args.managed_anchor and not (args.trino and args.rust_reader and args.dv_writer):
        parser.error("--managed-anchor requires --trino, --rust-reader and --dv-writer")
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
    check_vector(None, args.trino, rust_reader, dv_writer=args.dv_writer.resolve() if args.dv_writer else None,
                 managed_anchor=args.managed_anchor)
    check_vector(None, args.trino, rust_reader, partitioned=True)

    if args.trino:
        check_partition_evolution(rust_reader, args.managed_anchor)
        if args.managed_anchor:
            check_v2_projection_host_domain()
