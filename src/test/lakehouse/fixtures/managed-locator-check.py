"""Exercise the synthetic CTID boundary on an attached v2 TableAM table.

Run with PG* and psql pointing to a disposable fork cluster. A private
loopback origin serves two Iceberg append snapshots and records requests.
"""
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, parquet_schema, write_avro
from publication_fixture import sql

origins = import_module("managed-v3-delete-guard").origins
FIELDS = [{"id": 1, "name": "score", "type": "long", "required": False}]
PARENT, HEAD = 101, 102


def materialize(directory, location, table_uuid, boundary, *, new_file_first=False):
    schema = {"type": "struct", "schema-id": 0, "fields": FIELDS}
    arrow_schema = parquet_schema(FIELDS)
    duplicate = pa.Table.from_arrays([[20]], schema=arrow_schema)
    a, b = directory / "a.parquet", directory / "b.parquet"
    with pq.ParquetWriter(a, arrow_schema, store_schema=False) as writer:
        writer.write_table(pa.Table.from_arrays([pa.repeat(0, boundary)], schema=arrow_schema))
        writer.write_table(duplicate)
    pq.write_table(duplicate, b, store_schema=False)

    manifests, snapshots = [], []
    for seq, (pin, path, rows) in enumerate(((PARENT, a, boundary + 1), (HEAD, b, 1)), start=1):
        manifest = directory / f"data-{seq}.avro"
        write_avro(manifest, MANIFEST_SCHEMA, {
            "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
            "partition-spec-id": "0", "format-version": "2", "content": "data",
        }, [{
            "status": 1, "snapshot_id": pin,
            "data_file": {"content": 0, "file_path": f"{location}/{path.name}",
                          "file_format": "PARQUET", "record_count": rows, "partition": {},
                          "file_size_in_bytes": path.stat().st_size},
        }])
        manifests.append({
            "manifest_path": f"{location}/{manifest.name}", "manifest_length": manifest.stat().st_size,
            "partition_spec_id": 0, "content": 0, "sequence_number": seq, "min_sequence_number": seq,
            "added_snapshot_id": pin, "added_files_count": 1, "existing_files_count": 0,
            "deleted_files_count": 0, "added_rows_count": rows, "existing_rows_count": 0, "deleted_rows_count": 0,
        })
        listing = directory / f"snap-{pin}.avro"
        write_avro(listing, MANIFEST_LIST_SCHEMA, {
            "snapshot-id": str(pin), "parent-snapshot-id": str(PARENT) if seq == 2 else "null",
            "sequence-number": str(seq), "format-version": "2",
        }, reversed(manifests) if new_file_first else manifests)
        snapshot = {"snapshot-id": pin, "sequence-number": seq, "schema-id": 0, "timestamp-ms": seq,
                    "manifest-list": f"{location}/{listing.name}", "summary": {"operation": "append"}}
        if seq == 2:
            snapshot["parent-snapshot-id"] = PARENT
        snapshots.append(snapshot)

    (directory / "metadata.json").write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location, "last-sequence-number": 2,
        "last-updated-ms": 2, "last-column-id": 1, "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0, "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}], "default-sort-order-id": 0,
        "current-snapshot-id": HEAD, "refs": {"main": {"type": "branch", "snapshot-id": HEAD}},
        "snapshots": snapshots, "snapshot-log": [
            {"snapshot-id": snap["snapshot-id"], "timestamp-ms": snap["timestamp-ms"]} for snap in snapshots],
    }))


def attach(db, endpoint):
    sql(db, f"""
        CREATE EXTENSION lakehouse VERSION '1.20';
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE TABLE events (score bigint) USING lakehouse WITH (write_mode='cow');
        SELECT lakehouse.attach_table('events', '{db}.events', 'catalog');
    """)


def exercise(db, directory):
    # MaxOffsetNumber is BLCKSZ / sizeof(ItemIdData); each block encodes 2048 ordinals.
    fanout = int(sql(db, "SHOW block_size")) // 4
    boundary = fanout * 2048
    table_uuid = uuid4()
    location = f"s3://warehouse/{db}"
    materialize(directory, location, table_uuid, boundary)
    objects = {f"/warehouse/{db}/{path.name}": path.read_bytes() for path in directory.iterdir()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    with origins(objects, route, f"{location}/metadata.json") as (endpoint, calls):
        attach(db, endpoint)
        sql(db, f"""
            CREATE SERVER pinned FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
                 catalog_prefix 'enrolled', s3_region 'us-east-1', storage_root '{location}', expected_table_uuid '{table_uuid}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER pinned OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE prior(score bigint) SERVER pinned
                OPTIONS (table '{db}.events', snapshot_id '{PARENT}');
            CREATE FOREIGN TABLE current_pin(score bigint) SERVER pinned
                OPTIONS (table '{db}.events', snapshot_id '{HEAD}');
        """)

        # Virtual offset 2048 was usable even on small PostgreSQL blocks.
        assert sql(db, "SELECT ctid::text FROM events WHERE score = 0 AND ctid::text = '(0,2048)'") == "(0,2048)"
        a_tail, b_first = "(4294967295,1)", f"({fanout},1)"
        select_dups = "SELECT ctid::text FROM events WHERE score = 20 ORDER BY 1"
        duplicate_tids = sql(db, select_dups).splitlines()
        assert duplicate_tids == sorted([a_tail, b_first]), duplicate_tids
        for statement in ("DELETE FROM events", "UPDATE events SET score = 30"):
            # Casting to text keeps the predicate on the ordinary sequential scan.
            sql(db, f"{statement} WHERE score = 20 AND ctid::text = '{a_tail}'", error="55000")

        # Exercise the other side of the original collision. Each change must
        # affect exactly B:0; A's identical value stays visible within the transaction.
        for statement, extra in (("DELETE FROM events", []), ("UPDATE events SET score = 30", ["30"])):
            survivors = sql(db, f"""
                BEGIN;
                {statement} WHERE score = 20 AND ctid::text = '{b_first}';
                {select_dups};
                SELECT score FROM events WHERE score = 30;
                ROLLBACK;
            """).splitlines()
            assert survivors == [a_tail, *extra], (statement, survivors)

        assert sql(db, select_dups).splitlines() == duplicate_tids
        for table, copies in (("prior", 1), ("current_pin", 2)):
            counts = sql(db, f"""
                SELECT count(score), count(*) FILTER (WHERE score = 0), count(*) FILTER (WHERE score = 20)
                FROM {table}
            """)
            assert counts == f"{boundary + copies}|{boundary}|{copies}", (table, counts)
        writes = [(method, path) for method, path in calls if method not in {"GET", "HEAD"}]
        assert not writes, writes
        print(json.dumps({"case": "managed-ctid-overflow", "first_overflow_ordinal": boundary,
                          "a_tail_ctid": a_tail, "b_first_ctid": b_first, "parent": PARENT, "head": HEAD,
                          "parent_duplicates": 1, "head_duplicates": 2, "delete_sqlstate": "55000",
                          "update_sqlstate": "55000", "origin_writes": len(writes)}))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the managed locator check requires Python assertions")
    db = "locator_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE {db}")
