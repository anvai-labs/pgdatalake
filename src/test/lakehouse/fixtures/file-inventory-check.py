#!/usr/bin/env python3
"""Run with PG* pointing at a disposable cluster, using a loopback catalog and S3."""
from copy import deepcopy
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import urlsplit
from uuid import uuid4

from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, avro_field, write_avro

ROOT = "s3://warehouse/inventory"
UUID = "98961aa2-d093-4f4a-810a-598a906471dc"
TARGET = 32 * 1024**2
QUARTER = TARGET // 4
HUGE = 2**62
DATABASE = "inventory_" + uuid4().hex


def objects_for(root, version):
    """The files deliberately exist only in manifests. A file read must fail."""
    schema = {"type": "struct", "schema-id": 0,
              "fields": [{"id": 1, "name": "id", "type": "long", "required": False}]}
    metadata = {"format-version": version, "table-uuid": UUID, "location": ROOT,
                "schemas": [schema], "current-schema-id": 0, "last-sequence-number": 8,
                "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
                "properties": {"write.target-file-size-bytes": str(TARGET),
                               "write.parquet.compression-codec": "gzip"},
                "current-snapshot-id": 3, "snapshots": []}
    for pin, sizes in [(1, []), (2, [1]), (3, [QUARTER - 1, 2, QUARTER, HUGE, HUGE, 3]),
                       (4, [1]), (5, [1]), (6, [1]), (7, [123]), (8, [123])]:
        manifests = []
        for content in ([0, 1] if pin in (3, 5, 6) else [0] if sizes else []):
            entries = []
            for i, size in enumerate([17] if content else sizes):
                path = f"{ROOT}/data/{pin}-{content}-{i}.parquet"
                if pin in (7, 8):
                    path = f"{ROOT}/data/readded.parquet"
                if pin == 4 or (pin == 5 and content):
                    path += "?signature=private"
                entries.append({"status": 1, "snapshot_id": pin, "sequence_number": pin,
                                "file_sequence_number": pin,
                                "data_file": {"content": content, "file_path": path,
                                              "file_format": "PARQUET", "partition": {},
                                              "record_count": 10 + i, "file_size_in_bytes": size,
                                              "equality_ids": None}})
            deleted = int(pin == 3 and not content)
            if deleted:
                entries.append({**entries[0], "status": 2, "data_file": {
                    **entries[0]["data_file"], "file_path": f"{ROOT}/data/gone.parquet"}})
            if pin == 7:
                deleted = 1
                entries[0].update(status=2, sequence_number=1, file_sequence_number=1)
            name = f"manifest-{pin}-{content}.avro"
            manifest_schema = MANIFEST_SCHEMA
            if pin == 6 and content:
                manifest_schema = deepcopy(MANIFEST_SCHEMA)
                manifest_schema["fields"][-1]["type"]["fields"].append(
                    avro_field("referenced_data_file", 143, "string", optional=True))
                entries[0]["data_file"]["referenced_data_file"] = f"{ROOT}/data/6-0-0.parquet?signature=private"
            write_avro(root / name, manifest_schema,
                       {"format-version": str(version) if pin == 6 else "2", "schema": json.dumps(schema),
                        "partition-spec": "[]", "partition-spec-id": "0",
                        "content": "deletes" if content else "data"}, entries)
            manifests.append({"manifest_path": f"{ROOT}/{name}",
                              "manifest_length": (root / name).stat().st_size,
                              "partition_spec_id": 0, "content": content, "sequence_number": pin,
                              "min_sequence_number": pin, "added_snapshot_id": pin,
                              "added_files_count": len(entries) - deleted,
                              "existing_files_count": 0, "deleted_files_count": deleted,
                              "added_rows_count": sum(e["data_file"]["record_count"]
                                                      for e in entries if e["status"] == 1),
                              "existing_rows_count": 0, "deleted_rows_count": deleted * 10})
        if pin == 7:
            removed = manifests[0]
            # Older writers used a file ordinal. Its value can exceed
            # even the sequence of the later removal.
            old = dict(entries[0], status=1, snapshot_id=1, file_sequence_number=9)
            write_avro(root / "old.avro", MANIFEST_SCHEMA,
                       {"format-version": "2", "schema": json.dumps(schema),
                        "partition-spec": "[]", "partition-spec-id": "0", "content": "data"}, [old])
            manifests.append(dict(removed, manifest_path=f"{ROOT}/old.avro",
                                  manifest_length=(root / "old.avro").stat().st_size,
                                  sequence_number=1, min_sequence_number=1, added_snapshot_id=1,
                                  added_files_count=1, deleted_files_count=0,
                                  added_rows_count=10, deleted_rows_count=0))
        if pin == 8:
            manifests.append(removed)  # List order is independent of commit order.
        name = f"snap-{pin}.avro"
        write_avro(root / name, MANIFEST_LIST_SCHEMA, {"format-version": "2"}, manifests)
        metadata["snapshots"].append({"snapshot-id": pin, "sequence-number": pin,
                                      "timestamp-ms": 1600000000000 + pin, "schema-id": 0,
                                      "manifest-list": f"{ROOT}/{name}", "summary": {"operation": "append"}})
    objects = {f"/warehouse/inventory/{p.name}": p.read_bytes() for p in root.iterdir()}
    objects["/warehouse/inventory/metadata.json"] = json.dumps(metadata).encode()
    objects["/v1/config"] = b'{"defaults": {}, "overrides": {}}'
    objects["/v1/namespaces/demo/tables/t"] = json.dumps({
        "metadata-location": f"{ROOT}/metadata.json", "metadata": metadata}).encode()
    empty = dict(metadata, snapshots=[])
    empty.update({"current-snapshot-id": -1, "last-sequence-number": 0})
    objects["/v1/namespaces/demo/tables/empty"] = json.dumps({
        "metadata-location": f"{ROOT}/empty.json", "metadata": empty}).encode()
    objects["/warehouse/inventory/empty.json"] = json.dumps(empty).encode()
    unresolved = dict(metadata)
    del unresolved["current-snapshot-id"]
    objects["/v1/namespaces/demo/tables/unresolved"] = json.dumps({
        "metadata-location": f"{ROOT}/unresolved.json", "metadata": unresolved}).encode()
    objects["/warehouse/inventory/unresolved.json"] = json.dumps(unresolved).encode()
    disagreement = dict(metadata, refs={"main": {"type": "branch", "snapshot-id": 2}})
    objects["/v1/namespaces/demo/tables/disagreement"] = json.dumps({
        "metadata-location": f"{ROOT}/disagreement.json", "metadata": disagreement}).encode()
    objects["/warehouse/inventory/disagreement.json"] = json.dumps(disagreement).encode()
    return objects


def query(sql, error=None, db=DATABASE):
    sql = sql.replace("inv_owner", DATABASE + "_owner").replace("inv_reader", DATABASE + "_reader")
    result = subprocess.run(["psql", "-XqAt", "-d", db, "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose"],
                            input=sql, capture_output=True, text=True, timeout=20)
    if error:
        assert result.returncode and error in result.stderr, (sql, result)
        assert "signature=private" not in result.stderr
    else:
        assert result.returncode == 0, (sql, result.stderr)
    return result.stdout.strip()


def check(url, requests):
    default = query("SELECT default_version FROM pg_available_extensions WHERE name='lakehouse'")
    fork = not default.endswith("-fdw")
    prior, version = ("1.43", "1.48") if fork else ("1.1-fdw", "1.5-fdw")
    assert query("CREATE EXTENSION lakehouse; SELECT extversion FROM pg_extension "
                 "WHERE extname='lakehouse'") == version
    query(f"DROP EXTENSION lakehouse; CREATE EXTENSION lakehouse VERSION '{prior}'; "
          "ALTER EXTENSION lakehouse UPDATE;")
    assert query("SELECT to_regprocedure('lakehouse.refresh_distinct(regclass,text[],integer)') IS NOT NULL") == "t"
    assert query("SELECT lakehouse.cache_delivery_stats(false)->>'version'") == "1"
    if fork:
        assert query("SELECT lakehouse.request_stats()->'delivery_v1'->>'version'") == "1"
        # the 1.48 upgrade path carries the memory counters (memory plan M0)
        assert query("SELECT lakehouse.cache_memory_stats()->>'version'") == "1"
        # 1.47 already shipped refresh_distinct. An installed copy must
        # receive memory counters through its own next migration.
        query("DROP EXTENSION lakehouse; CREATE EXTENSION lakehouse VERSION '1.47';")
        assert query("SELECT to_regprocedure('lakehouse.cache_memory_stats()') IS NULL") == "t"
        query("ALTER EXTENSION lakehouse UPDATE;")
        assert query("SELECT extversion FROM pg_extension WHERE extname='lakehouse'") == version
        assert query("SELECT lakehouse.cache_memory_stats()->>'version'") == "1"
        assert query("SELECT to_regprocedure('lakehouse.refresh_distinct(regclass,text[],integer)') IS NOT NULL") == "t"
        query("SELECT lakehouse.request_stats_reset()")
        assert query("SELECT lakehouse.request_stats()->'delivery_v1'->>'memory_hits'") == "0"
    query(f"""
        CREATE ROLE inv_owner;
        CREATE ROLE inv_reader;
        CREATE SERVER inv FOREIGN DATA WRAPPER lakehouse_fdw
            OPTIONS (endpoint '{url}', warehouse 'test', s3_endpoint '{url}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER inv OPTIONS (token 'different');
        CREATE USER MAPPING FOR PUBLIC SERVER inv OPTIONS (token 'different');
        GRANT USAGE ON SCHEMA lakehouse TO inv_owner, inv_reader;
        GRANT USAGE ON FOREIGN SERVER inv TO inv_owner, inv_reader;
        CREATE FOREIGN TABLE inv_fact(id bigint) SERVER inv OPTIONS (table 'demo.t');
        ALTER FOREIGN TABLE inv_fact OWNER TO inv_owner;
        GRANT SELECT ON inv_fact TO inv_reader;
    """)
    files = "SELECT * FROM lakehouse.data_files('inv_fact') ORDER BY file_path"
    health = "SELECT * FROM lakehouse.table_health('inv_fact')"
    owner = "SET ROLE inv_owner; "
    query(owner + "SELECT lakehouse.cache_delivery_stats(true)", "42501")
    for stmt in [files, health]:
        query(owner + stmt, "42501")
    query("GRANT EXECUTE ON FUNCTION lakehouse.table_health(regclass,bigint), "
          "lakehouse.data_files(regclass,bigint) TO inv_owner,inv_reader;")
    for stmt in [files, health]:
        query("SET ROLE inv_reader; " + stmt, "42501")
        query(owner + stmt, "42704")
    query("""CREATE USER MAPPING FOR inv_owner SERVER inv OPTIONS
          (token 'owner', s3_access_key 'fixture', s3_secret_key 'fixture');
          REVOKE USAGE ON FOREIGN SERVER inv FROM inv_owner;""")
    query(owner + files, "42501")
    query("GRANT USAGE ON FOREIGN SERVER inv TO inv_owner;")
    assert not requests, requests
    expected = [f"3|{ROOT}/data/3-0-{i}.parquet|{10+i}|{size}"
                for i, size in enumerate([QUARTER - 1, 2, QUARTER, HUGE, HUGE, 3])]
    assert query(owner + files).splitlines() == expected
    assert requests.count(("GET", "/v1/namespaces/demo/tables/t")) == 1
    query(owner + """SET plan_cache_mode = force_generic_plan;
        PREPARE inv_plan AS SELECT count(*) FROM lakehouse.data_files('inv_fact');
        EXECUTE inv_plan;
        RESET ROLE;
        SET ROLE inv_reader;
        EXECUTE inv_plan;""", "42501")
    assert query(owner + health).rstrip("0") == f"3|{TARGET}|6|{2 * HUGE + 2 * QUARTER + 4}|3|0.5"
    assert query(owner + "SELECT * FROM lakehouse.table_health('inv_fact',1)") == f"1|{TARGET}|0|0|0|"
    query(owner + "SELECT * FROM lakehouse.data_files('inv_fact',99)", "22023")
    for pin in (4, 5, 6):
        query(owner + f"SELECT * FROM lakehouse.data_files('inv_fact',{pin})", "42501")
    assert query(owner + "SELECT * FROM lakehouse.data_files('inv_fact',7)") == ""
    restored = f"8|{ROOT}/data/readded.parquet|10|123"
    assert query(owner + "SELECT * FROM lakehouse.data_files('inv_fact',8)") == restored
    assert query(owner + "SELECT file_count FROM lakehouse.table_health('inv_fact',8)") == "1"
    query("""CREATE FOREIGN TABLE inv_empty(id bigint) SERVER inv OPTIONS (table 'demo.empty');
             ALTER FOREIGN TABLE inv_empty OWNER TO inv_owner;""")
    assert query(owner + files.replace("inv_fact", "inv_empty")) == ""
    assert query(owner + health.replace("inv_fact", "inv_empty")) == f"|{TARGET}|0|0|0|"
    query(owner + "SELECT * FROM lakehouse.data_files('inv_empty',8)", "22023")
    query("""CREATE FOREIGN TABLE inv_unknown(id bigint) SERVER inv OPTIONS (table 'demo.unresolved');
             ALTER FOREIGN TABLE inv_unknown OWNER TO inv_owner;""")
    for stmt in (files, health):
        query(owner + stmt.replace("inv_fact", "inv_unknown"), "22023")
    assert query(owner + "SELECT * FROM lakehouse.data_files('inv_unknown',8)") == restored
    query("""CREATE FOREIGN TABLE inv_disagreement(id bigint) SERVER inv OPTIONS (table 'demo.disagreement');
             ALTER FOREIGN TABLE inv_disagreement OWNER TO inv_owner;""")
    for stmt in (files, health):
        query(owner + stmt.replace("inv_fact", "inv_disagreement"), "22023")
    assert query(owner + "SELECT file_count FROM lakehouse.table_health('inv_disagreement',2)") == "1"
    query("ALTER FOREIGN TABLE inv_fact OPTIONS (ADD target_file_size '64MB');")
    assert query(owner + health).split("|")[1::3] == [str(2 * TARGET), "4"]
    query("ALTER FOREIGN TABLE inv_fact OPTIONS (ADD snapshot_id '2');")
    assert query(owner + files) == f"2|{ROOT}/data/2-0-0.parquet|10|1"
    query(owner + "SELECT * FROM lakehouse.data_files('inv_fact',3)", "22023")
    query("SELECT * FROM lakehouse.data_files('pg_class')", "42809")
    query(f"""
        CREATE SERVER inv_bound FOREIGN DATA WRAPPER lakehouse_fdw
            OPTIONS (endpoint '{url}', warehouse 'test', s3_endpoint '{url}',
                     expected_table_uuid '{UUID}', storage_root '{ROOT}',
                     catalog_prefix '', s3_region 'us-east-1');
        CREATE USER MAPPING FOR inv_owner SERVER inv_bound OPTIONS
            (token 'owner', s3_access_key 'fixture', s3_secret_key 'fixture');
        GRANT USAGE ON FOREIGN SERVER inv_bound TO inv_owner;
        CREATE FOREIGN TABLE inv_pin(id bigint) SERVER inv_bound
            OPTIONS (table 'demo.t', snapshot_id '2');
        ALTER FOREIGN TABLE inv_pin OWNER TO inv_owner;
    """)
    assert query(owner + files.replace("inv_fact", "inv_pin")) == f"2|{ROOT}/data/2-0-0.parquet|10|1"
    query(owner + "SELECT * FROM lakehouse.data_files('inv_pin',3)", "22023")
    query("ALTER FOREIGN TABLE inv_pin OPTIONS (SET snapshot_id '8')")
    assert query(owner + files.replace("inv_fact", "inv_pin")) == restored
    assert query(owner + "SELECT file_count FROM lakehouse.table_health('inv_pin')") == "1"
    query("ALTER FOREIGN TABLE inv_pin OPTIONS (SET snapshot_id '6')")
    for fn in ("data_files", "table_health"):
        query(owner + f"SELECT * FROM lakehouse.{fn}('inv_pin')", "42501")
    query("ALTER FOREIGN TABLE inv_pin OPTIONS (SET snapshot_id '2')")
    query("ALTER SERVER inv_bound OPTIONS (SET expected_table_uuid '98961aa2-d093-4f4a-810a-598a906471dd')")
    query(owner + files.replace("inv_fact", "inv_pin"), "55000")
    if fork:
        query("""CREATE TABLE inv_staged(id bigint) USING lakehouse WITH (write_mode='staged');
                 SELECT lakehouse.attach_table('inv_staged','demo.t','inv');
                 ALTER TABLE inv_staged OWNER TO inv_owner;
                 UPDATE lakehouse.managed_tables SET base_snapshot_id=2
                   WHERE relid='inv_staged'::regclass;""")
        assert query(owner + files.replace("inv_fact", "inv_staged")) == f"2|{ROOT}/data/2-0-0.parquet|10|1"
        query(owner + "SELECT * FROM lakehouse.data_files('inv_staged',3)", "22023")
        query("""CREATE TABLE inv_cow(id bigint) USING lakehouse WITH (write_mode='cow');
                 SELECT lakehouse.attach_table('inv_cow','demo.t','inv');
                 ALTER TABLE inv_cow OWNER TO inv_owner;""")
        assert query(owner + files.replace("inv_fact", "inv_cow")).splitlines() == expected
        query("ALTER TABLE inv_staged ENABLE ROW LEVEL SECURITY;")
        query(owner + files.replace("inv_fact", "inv_staged"), "42501")
    assert requests and all(method == "GET" and "/data/" not in path for method, path in requests), requests
    print(f"PASS {version} owner, mapping, snapshot, health, manifest-only requests ({len(requests)})")


def main(version):
    requests = []
    with TemporaryDirectory() as tmp:
        objects = objects_for(Path(tmp), version)

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            path = urlsplit(self.path).path
            requests.append((self.command, path))
            if path.startswith("/v1/") and self.headers.get("Authorization") != "Bearer owner":
                self.send_error(403)
                return
            if path not in objects:
                self.send_error(404)
                return
            data = objects[path]
            if self.headers.get("Range"):
                start, end = self.headers["Range"].removeprefix("bytes=").split("-")
                start, end = int(start), min(len(data), int(end) + 1 if end else len(data))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{len(data)}")
                data = data[start:end]
            else:
                self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_HEAD = respond

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            query(f"CREATE DATABASE {DATABASE}", db="postgres")
            try:
                check(f"http://127.0.0.1:{server.server_port}", requests)
            finally:
                query(f"DROP DATABASE {DATABASE}", db="postgres")
                query("DROP ROLE IF EXISTS inv_owner, inv_reader", db="postgres")
        except Exception:
            print(requests)
            raise
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    for version in (2, 3):
        main(version)
