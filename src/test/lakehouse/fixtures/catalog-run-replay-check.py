"""Reopen a committed run across a real Lakekeeper advance and expiry."""
from collections import Counter
from contextlib import ExitStack
from copy import deepcopy
from hashlib import file_digest, sha256
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from urllib.parse import urlsplit
from urllib.request import Request, urlopen
import uuid

from publication_fixture import sql

scoped = import_module("scoped-read-check")
fixture_s3 = import_module("embedded-reader-fdw-check").fixture_s3


def capture(namespace, s3, kind):
    prefix, route, loaded = scoped.catalog_identity(namespace)
    md = loaded["metadata"]
    pin = md["current-snapshot-id"]
    snapshot, = (s for s in md["snapshots"] if s["snapshot-id"] == pin)
    with s3.open_input_file(snapshot["manifest-list"].removeprefix("s3://")) as source:
        witness = sha256(source.read()).hexdigest()
    schema, = (s for s in md["schemas"] if s["schema-id"] == snapshot["schema-id"])
    field, = schema["fields"]
    assert field["name"] == "score" and field["type"] == "long"
    target = dict(resolved_by="catalog", authority="smoke", profile="direct-rest-s3", binding_id="orders",
                  generation=1, table_uuid=md["table-uuid"], ref="main", field_ids=[field["id"]])
    selection = {"kind": kind}
    exact = {"snapshot_id": str(pin)} if kind == "exact" else {}
    intent = json.dumps({"version": 1, "selection": selection, "inputs": {"orders": target | exact}})
    chosen = target | {"snapshot_id": str(pin), "schema_id": schema["schema-id"],
                       "metadata_identity": {"kind": "manifest_list_sha256", "value": witness}}
    record = {"version": 1, "installation": "trial", "run_id": "job", "intent_sha256": sha256(intent.encode()).hexdigest(),
              "selection": selection, "inputs": {"orders": chosen}}
    return intent, record, prefix, route, loaded, snapshot["manifest-list"]


def exercise(reader, db, table, parent):
    catalog = urlsplit(os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog"))
    storage = urlsplit(os.getenv("LH_S3", "http://127.0.0.1:9000"))
    s3 = fixture_s3(storage.geturl())
    scoped.trino(f"INSERT INTO {table} VALUES (30)")
    child = capture(db, s3, "exact")
    intent, record, prefix, route, loaded, parent_list = parent
    chosen = record["inputs"]["orders"]
    child_pin = child[1]["inputs"]["orders"]["snapshot_id"]
    assert chosen["snapshot_id"] != child_pin
    calls, objects = [], []
    offline = False
    forbidden = None

    def load(method, path, headers):
        calls.append((method, path))
        if offline or (method, path) != ("GET", route):
            return 503, [], b""
        return scoped.upstream(catalog.netloc, method, catalog.path.rstrip("/") + path, dict(headers))

    def read_object(method, path, headers):
        objects.append((method, path))
        if path == forbidden or method not in ("GET", "HEAD") or not headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 Credential=lakehouse-test/"):
            return 403, [], b""
        return scoped.upstream(storage.netloc, method, path, dict(headers))

    with scoped.recorder(load, record_all_methods=True) as rest, scoped.recorder(read_object, record_all_methods=True) as store:
        binding = {"table_uuid": chosen["table_uuid"], "root": loaded["metadata"]["location"], "namespace": db,
                   "prefix": prefix, "catalog": rest, "storage": store, "generation": 1}

        def check(label, status, *, assignment=intent, selected=record, rows=(), **options):
            calls.clear()
            objects.clear()
            payload = binding | options | {"request": assignment, "record": json.dumps(selected)}
            result = subprocess.run([reader], input=json.dumps(payload), text=True, capture_output=True,
                                    check=True, timeout=40)
            answer = json.loads(result.stdout)
            assert answer["status"] == status and Counter(answer["rows"]) == Counter(rows), (label, answer, calls, objects)
            assert calls in ([], [("GET", route)]), calls
            print(json.dumps({"case": label, "pin": selected["inputs"]["orders"]["snapshot_id"],
                              "status": status, "rows": answer["rows"], "catalog_requests": len(calls),
                              "object_requests": len(objects)}), flush=True)

        sql(db, f"""CREATE EXTENSION lakehouse;
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{rest}', catalog_prefix '{prefix}', warehouse 'smoke', s3_endpoint '{store}',
                s3_region 'us-east-1', storage_root '{binding["root"]}', expected_table_uuid '{chosen["table_uuid"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER enrolled OPTIONS
                (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');""")
        for label, (raw, selected, _, _, _, manifest), expected in [
            ("resumed_parent", parent, [10, 20, 20, None]), ("exact_child", child, [10, 20, 20, 30, None]),
        ]:
            pin = selected["inputs"]["orders"]["snapshot_id"]
            check(label, "ok", assignment=raw, selected=selected, rows=expected)
            assert calls == [("GET", route)]
            current_metadata = "/" + child[4]["metadata-location"].removeprefix("s3://")
            list_path = "/" + manifest.removeprefix("s3://")
            assert objects.count(("GET", current_metadata)) == objects.count(("GET", list_path)) == 1
            sql(db, f"CREATE FOREIGN TABLE {label}(score bigint) SERVER enrolled OPTIONS (table '{db}.events', snapshot_id '{pin}')")
            calls.clear()
            pg = json.loads(sql(db, f"SELECT json_agg(score) FROM {label}"))
            assert Counter(pg) == Counter(expected) and calls == [("GET", route)], (pg, calls)
            independent = scoped.trino(f"SELECT coalesce(cast(score AS varchar),'null') FROM {table} FOR VERSION AS OF {pin}")
            trino_rows = list(map(json.loads, independent.splitlines()))
            assert Counter(trino_rows) == Counter(expected)
            print(json.dumps({"case": label + "_oracles", "pin": pin, "input": selected["inputs"]["orders"],
                              "intent_sha256": selected["intent_sha256"], "fdw": pg, "trino": trino_rows}), flush=True)

        for label, status, options in [("rotated_generation", "changed_binding", {"generation": 2}),
                                       ("governed_grant", "unsupported", {"governed": True}),
                                       ("revoked_at_open", "denied", {"deny_check": 1})]:
            check(label, status, **options)
            assert not calls and not objects
        changed = deepcopy(record)
        changed["inputs"]["orders"]["field_ids"] = []
        check("projection_substitution", "changed_binding", selected=changed)
        assert not calls and not objects
        changed = deepcopy(record)
        changed["inputs"]["orders"]["metadata_identity"] = {"kind": "provider_revision", "value": "foreign-profile"}
        check("unsupported_witness", "unsupported", selected=changed)
        assert not calls and not objects
        changed = deepcopy(record)
        changed["inputs"]["orders"]["schema_id"] += 1
        check("schema_changed", "changed_binding", selected=changed)
        assert objects == [("GET", current_metadata)]
        changed = deepcopy(record)
        changed["inputs"]["orders"]["metadata_identity"]["value"] = "0" * 64
        check("manifest_changed", "changed_binding", selected=changed)
        assert objects == [("GET", current_metadata), ("GET", "/" + parent_list.removeprefix("s3://"))]
        for label, forbidden in [("metadata_access_denied", current_metadata),
                                 ("manifest_access_denied", "/" + parent_list.removeprefix("s3://"))]:
            check(label, "denied")
            assert objects[-1] == ("GET", forbidden) and len(objects) == (1 if forbidden == current_metadata else 2)
        forbidden = None
        check("revoked_after_observation", "denied", deny_check=2)
        assert objects == [("GET", current_metadata)]
        check("revoked_at_delivery", "denied", deny_check=6)
        assert any(".parquet" in path for _, path in objects)
        check("rotated_during_open", "changed_binding", rotate_check=2)
        assert objects == [("GET", current_metadata)]
        offline = True
        check("catalog_outage", "unavailable")
        assert calls == [("GET", route)] and not objects
        offline = False

        # Remove the retained parent through the disposable table's catalog.
        update = {"requirements": [{"type": "assert-table-uuid", "uuid": chosen["table_uuid"]},
                                   {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": int(child_pin)}],
                  "updates": [{"action": "remove-snapshots", "snapshot-ids": [int(chosen["snapshot_id"])]}]}
        with urlopen(Request(catalog.geturl().rstrip("/") + route, data=json.dumps(update).encode(),
                             headers={"Content-Type": "application/json"}), timeout=20) as response:
            latest = json.load(response)
        assert chosen["snapshot_id"] not in {str(s["snapshot-id"]) for s in latest["metadata"]["snapshots"]}
        check("expired_parent", "pin_unavailable")
        assert objects == [("GET", "/" + latest["metadata-location"].removeprefix("s3://"))]
        check("retained_child", "ok", assignment=child[0], selected=child[1], rows=[10, 20, 20, 30, None])


def main(reader):
    db = "run_" + uuid.uuid4().hex
    table = f"iceberg.{db}.events"
    with ExitStack() as cleanup:
        sql("postgres", f"CREATE DATABASE {db}")
        cleanup.callback(sql, "postgres", f"DROP DATABASE {db}")
        scoped.trino(f"CREATE SCHEMA iceberg.{db}")
        cleanup.callback(scoped.trino, f"DROP SCHEMA iceberg.{db}")
        scoped.trino(f"CREATE TABLE {table} (score bigint) WITH (format_version=2, location='s3://warehouse/run-fixture/{db}')")
        cleanup.callback(scoped.trino, f"DROP TABLE {table}")
        scoped.trino(f"INSERT INTO {table} VALUES (10),(20),(20),(NULL)")
        parent = capture(db, fixture_s3(os.getenv("LH_S3", "http://127.0.0.1:9000")), "current")
        exercise(reader, db, table, parent)
        with reader.open("rb") as binary:
            print(json.dumps({"profile": "local-lakekeeper-v2-main-direct", "status": "passed",
                              "rust_host_sha256": file_digest(binary, "sha256").hexdigest(),
                              "postgres": sql(db, "SHOW server_version")}), flush=True)


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("usage: python3 catalog-run-replay-check.py PATH_TO_RUST_FIXTURE (assertions enabled)")
    main(Path(sys.argv[1]).resolve())
