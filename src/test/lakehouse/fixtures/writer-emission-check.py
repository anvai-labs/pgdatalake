"""Managed file geometry on the Lakekeeper/SeaweedFS smoke stack.

Run with the publisher off, pg_dump and psql from the tested fork on PATH,
and PyArrow installed. Each staged input is a single transaction and segment.
"""
import base64
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
import subprocess
import uuid

import pyarrow.fs as fs
import pyarrow.parquet as pq


ROWS = 100_000
TARGET = 32 * 1024 * 1024
GROUP = 5_000
MODES = ("staged", "cow")
ROW_WINS = (("target_file_size", "32MB"), ("parquet_compression", "zstd"),
            ("parquet_row_group_size", "8MB"), ("parquet_row_group_rows", str(GROUP)))
ROW_LOSES = (("target_file_size", "256MB"), ("parquet_compression", "snappy"),
             ("parquet_row_group_size", "2MB"), ("parquet_row_group_rows", str(GROUP // 5)))
OVERRIDES = f"""
    SET lakehouse.target_file_size = '128MB';
    SET lakehouse.parquet_compression = 'uncompressed';
    SET lakehouse.parquet_row_group_size = '1MB';
    SET lakehouse.parquet_row_group_rows = {GROUP // 2};
"""


def sql(db, statement):
    result = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db],
                            input=statement, text=True, capture_output=True, timeout=180)
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.strip()


def catalog(method, path, payload=None):
    connection = http.client.HTTPConnection("127.0.0.1", 8181, timeout=30)
    try:
        connection.request(method, "/catalog/v1/" + path,
                           None if payload is None else json.dumps(payload),
                           {"Content-Type": "application/json"})
        reply = connection.getresponse()
        body = reply.read()
        assert 200 <= reply.status < 300, (method, path, reply.status)
        return json.loads(body) if body else None
    finally:
        connection.close()


@contextmanager
def scratch():
    name = "emission_" + uuid.uuid4().hex
    admin = os.getenv("PGDATABASE", "postgres")
    sql(admin, f"CREATE DATABASE {name}")
    try:
        prefix = catalog("GET", "config?warehouse=smoke")["defaults"]["prefix"]
        namespaces = f"{prefix}/namespaces"
        catalog("POST", namespaces, {"namespace": [name], "properties": {}})
        try:
            yield name, f"{namespaces}/{name}/tables"
        finally:
            catalog("DELETE", f"{namespaces}/{name}")
    finally:
        sql(admin, f"DROP DATABASE {name}")


@contextmanager
def remote(tables, name):
    catalog("POST", tables, {
        "name": name,
        "schema": {"type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": False},
            {"id": 2, "name": "val", "type": "string", "required": False}]},
        "properties": {"format-version": "2", "write.target-file-size-bytes": str(8 * TARGET),
                       "write.parquet.compression-codec": "snappy"},
    })
    try:
        yield f"{tables}/{name}"
    finally:
        catalog("DELETE", f"{tables}/{name}?purge=true")


def restore_layout(db):
    sql(db, "CREATE EXTENSION lakehouse")
    names = [f"{mode}_{shape}" for shape in ("narrow", "wide") for mode in MODES]
    for name in names:
        mode = name.split("_")[0]
        sql(db, f"""CREATE TABLE {name}(id bigint, val text) USING lakehouse WITH
              (write_mode={mode}, target_file_size='32MB', parquet_compression=zstd,
               parquet_row_group_size='8MB', parquet_row_group_rows={GROUP});""")
    # Only table definitions cross the dump boundary. Create the mapping later.
    dump = subprocess.check_output([os.getenv("PG_DUMP", "pg_dump"), "--schema-only", "-d", db,
                                    *[f"--table=public.{name}" for name in names]],
                                   text=True, timeout=30)
    sql(db, "DROP TABLE " + ", ".join(names))
    sql(db, dump)
    for name in names:
        assert sql(db, f"""SELECT reloptions @> ARRAY['write_mode={name.split('_')[0]}',
              'target_file_size=32MB','parquet_compression=zstd','parquet_row_group_size=8MB',
              'parquet_row_group_rows={GROUP}'] FROM pg_class WHERE oid='{name}'::regclass""") == "t"
    sql(db, """
        CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
        CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
          (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
    """)


def feed(shape):
    # Duplicate a row at each thousandth position. NULLs cross group and file cuts.
    value = "repeat('a', 1 + (i % 17)::int)"
    if shape == "wide":
        # Seven independent digest blocks give ~44.8 MB of entropy before Base64.
        raw = " || ".join(f"sha512(int8send(8*i + {k}))" for k in range(7))
        value = f"replace(encode({raw}, 'base64'), chr(10), '')"
    return f"""
        SELECT i, CASE WHEN i % 997 <> 0 THEN {value} END
        FROM (SELECT n, (n - (n % 1000 = 0)::int)::bigint AS i
              FROM generate_series(1, {ROWS}) AS s(n)) AS feed ORDER BY n
    """


def expected(shape, position):
    i = position - int(position % 1000 == 0)
    if i % 997 == 0:
        return i, None
    if shape == "narrow":
        return i, "a" * (1 + i % 17)
    raw = b"".join(hashlib.sha512((8 * i + k).to_bytes(8, "big")).digest() for k in range(7))
    return i, base64.b64encode(raw).decode("ascii")


def verify_files(db, name, shape, s3, metadata):
    pin = metadata["current-snapshot-id"]
    snapshot, = metadata["snapshots"]
    assert snapshot["snapshot-id"] == pin and snapshot["summary"]["operation"] == "append"
    inventory = sql(db, OVERRIDES + f"SELECT * FROM lakehouse.data_files('{name}');").splitlines()
    assert len(inventory) == int(snapshot["summary"]["added-data-files"])
    assert len(inventory) == (1 if shape == "narrow" else 2), (name, len(inventory))
    assert int(snapshot["summary"]["added-records"]) == ROWS
    root = metadata["location"].rstrip("/") + "/data/"
    assert root.startswith("s3://warehouse/")
    # File names carry fresh UUIDs. The first ID in the footer orders the files.
    files = []
    max_group_bytes = 0
    for row in inventory:
        resolved, uri, count, length = row.split("|")
        assert int(resolved) == pin and uri.startswith(root)
        key = uri.removeprefix("s3://")
        assert s3.get_file_info(key).size == int(length)
        parquet = pq.ParquetFile(key, filesystem=s3)
        footer = parquet.metadata
        assert footer.num_rows == int(count)
        assert [field.metadata[b"PARQUET:field_id"] for field in parquet.schema_arrow] == [b"1", b"2"]
        for g in range(footer.num_row_groups):
            group = footer.row_group(g)
            assert group.num_rows == GROUP, (name, g, group.num_rows)
            encoded = sum(group.column(c).total_compressed_size for c in range(group.num_columns))
            max_group_bytes = max(max_group_bytes, encoded)
            for c in range(group.num_columns):
                assert group.column(c).compression == "ZSTD", (name, g, c, group.column(c).compression)
        files.append((footer.row_group(0).column(0).statistics.min, int(count), int(length), parquet))
    geometry = []
    seen = total = nonnull = 0
    for _, count, size, parquet in sorted(files, key=lambda f: f[0]):
        geometry.append((count, size))
        for batch in parquet.iter_batches(batch_size=GROUP, use_threads=False):
            for i, value in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist()):
                seen += 1
                assert (i, value) == expected(shape, seen), (name, seen)
                total += i
                nonnull += value is not None
        parquet.close()
    assert seen == ROWS
    assert sql(db, f"SELECT count(id), sum(id), count(val) FROM {name}") == f"{seen}|{total}|{nonnull}"
    total_bytes = sum(size for _, size in geometry)
    assert total_bytes == int(snapshot["summary"]["added-files-size"])
    if shape == "wide":
        # On this uniform feed the first cut should land within one encoded group.
        assert TARGET < total_bytes < 2 * TARGET, geometry
        assert abs(geometry[0][1] - TARGET) <= max_group_bytes, geometry
    health = sql(db, OVERRIDES + f"""
        SELECT target_bytes, file_count, total_bytes FROM lakehouse.table_health('{name}')
    """)
    assert health == f"{TARGET}|{len(files)}|{total_bytes}", health
    return geometry


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with scratch() as (db, tables):
        restore_layout(db)
        for shape in ("narrow", "wide"):
            layouts = {}
            for mode in MODES:
                name = f"{mode}_{shape}"
                with remote(tables, name) as path:
                    sql(db, f"SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'fixture')")
                    # The table's options win over what its row holds (extension 0.12).
                    sql(db, "".join(f"SELECT lakehouse.set_table_option('{name}', '{key}', '{value}');"
                                    for key, value in ROW_LOSES))
                    if name == "staged_narrow":
                        # A rejected legacy member must never block the next publish.
                        try:
                            sql(db, f"INSERT INTO {name} VALUES (42, repeat('x', 134217728))")
                        except RuntimeError as error:
                            assert "writer admission limit" in str(error), error
                        else:
                            raise AssertionError("oversized legacy row committed")
                    sql(db, OVERRIDES + f"INSERT INTO {name} {feed(shape)}")
                    if mode == "staged":
                        ledger = f"FROM lakehouse.lakehouse_delta_segments WHERE relid='{name}'::regclass"
                        assert sql(db, f"SELECT count(*), sum(row_count) {ledger} AND NOT published") == f"1|{ROWS}"
                        assert not sql(db, f"SELECT * FROM lakehouse.data_files('{name}')")
                        assert sql(db, OVERRIDES + f"SELECT lakehouse.publish_staged('{name}');") == "1"
                    metadata = catalog("GET", path)["metadata"]
                    layouts[mode] = verify_files(db, name, shape, s3, metadata)
                    if mode == "staged":
                        assert sql(db, f"SELECT count(*) {ledger}") == "0"
                        published = sql(db, "SELECT base_snapshot_id FROM lakehouse.managed_tables"
                                            f" WHERE relid='{name}'::regclass")
                        assert published == str(metadata["current-snapshot-id"])
            assert layouts["staged"] == layouts["cow"], layouts
            print(f"{shape} staged = cow, ZSTD, target {TARGET}, (rows, bytes) {layouts['cow']}", flush=True)
            # The same layout from a table without one writer option: its row holds
            # the four, and wins over the table's properties and the session.
            for mode in MODES:
                name = f"row_{mode}_{shape}"
                sql(db, f"CREATE TABLE {name}(id bigint, val text) USING lakehouse WITH (write_mode={mode})")
                with remote(tables, name) as path:
                    sql(db, f"SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'fixture')")
                    sql(db, "".join(f"SELECT lakehouse.set_table_option('{name}', '{key}', '{value}');"
                                    for key, value in ROW_WINS))
                    assert sql(db, f"SELECT reloptions FROM pg_class WHERE oid='{name}'::regclass") \
                        == "{write_mode=" + mode + "}"
                    sql(db, OVERRIDES + f"INSERT INTO {name} {feed(shape)}")
                    if mode == "staged":
                        assert sql(db, OVERRIDES + f"SELECT lakehouse.publish_staged('{name}');") == "1"
                    assert verify_files(db, name, shape, s3, catalog("GET", path)["metadata"]) \
                        == layouts[mode], name
                sql(db, f"DROP TABLE {name}")
            print(f"{shape} row settings = table options, staged and cow", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    main()
