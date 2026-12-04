#!/usr/bin/env python3
"""Multi-file managed ANALYZE convergence and IMPORT FOREIGN SCHEMA receipt.

Spec 22 Slice 1/2.  A cow managed table with several Iceberg files is
ANALYZED repeatedly: pg_class.reltuples must converge (never inflate
geometrically, never collapse to one file), the synthetic block universe
must stay bounded, and the hollow relfile must not grow past the cap.  The
same fake REST origin then serves listTables/loadTable so IMPORT FOREIGN
SCHEMA's happy path (record parsing, type mapping, NOT NULL, EXCEPT and
the _N collision NOTICE) is observed end to end.

Run with PG* and psql pointing to a disposable fork cluster.
"""
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, parquet_schema, write_avro  # noqa: E402
from publication_fixture import sql  # noqa: E402

from importlib import import_module

origins = import_module("managed-v3-delete-guard").origins

FIELDS = [{"id": 1, "name": "score", "type": "long", "required": False},
          {"id": 2, "name": "label", "type": "string", "required": True}]
HEAD = 501
FILES, ROWS_PER_FILE = 5, 20000
BIG_FILES, BIG_ROWS_PER_FILE = 4, 250000	# 1M rows = 10,000 pages > the 1000-block cap


def materialize(directory, location, table_uuid, files=FILES, rows_per_file=ROWS_PER_FILE):
    schema = {"type": "struct", "schema-id": 0, "fields": FIELDS}
    arrow_schema = parquet_schema(FIELDS)
    paths = []
    for n in range(files):
        path = directory / f"f{n}.parquet"
        scores = pa.array([n * rows_per_file + i for i in range(rows_per_file)], type=pa.int64())
        labels = pa.array([f"g{n % 3}"] * rows_per_file, type=pa.string())
        pq.write_table(pa.Table.from_arrays([scores, labels], schema=arrow_schema), path,
                       store_schema=False)
        paths.append(path)
    # One manifest listing all files keeps the manifest-list simple.
    manifest = directory / "data.avro"
    write_avro(manifest, MANIFEST_SCHEMA, {
        "schema": json.dumps(schema), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "data",
    }, [{
        "status": 1, "snapshot_id": HEAD,
        "data_file": {"content": 0, "file_path": f"{location}/{path.name}",
                      "file_format": "PARQUET", "record_count": rows_per_file, "partition": {},
                      "file_size_in_bytes": path.stat().st_size},
    } for path in paths])
    entry = {
        "manifest_path": f"{location}/{manifest.name}", "manifest_length": manifest.stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": HEAD, "added_files_count": files, "existing_files_count": 0,
        "deleted_files_count": 0, "added_rows_count": files * rows_per_file, "existing_rows_count": 0,
        "deleted_rows_count": 0,
    }
    listing = directory / "snap.avro"
    write_avro(listing, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": str(HEAD), "parent-snapshot-id": "null",
        "sequence-number": "1", "format-version": "2",
    }, [entry])
    (directory / "metadata.json").write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location,
        "last-sequence-number": 1, "last-updated-ms": 1, "last-column-id": 2,
        "schemas": [schema], "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}], "default-spec-id": 0,
        "last-partition-id": 999, "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0, "current-snapshot-id": HEAD,
        "refs": {"main": {"type": "branch", "snapshot-id": HEAD}},
        "snapshots": [{"snapshot-id": HEAD, "sequence-number": 1, "schema-id": 0, "timestamp-ms": 1,
                       "manifest-list": f"{location}/{listing.name}", "summary": {"operation": "append"}}],
        "snapshot-log": [{"snapshot-id": HEAD, "timestamp-ms": 1}],
    }))


def attach(db, endpoint):
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE TABLE events (score bigint, label text) USING lakehouse WITH (write_mode='cow');
        SELECT lakehouse.attach_table('events', '{db}.events', 'catalog');
    """)


def exercise(db, directory):
    table_uuid = uuid4()
    location = f"s3://warehouse/{db}"
    materialize(directory, location, table_uuid)
    objects = {f"/warehouse/{db}/{path.name}": path.read_bytes() for path in directory.iterdir()}
    total = FILES * ROWS_PER_FILE
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    ns = f"/v1/enrolled/namespaces/{db}"
    route = f"{ns}/tables/events"
    # listTables + loadTable for the IMPORT happy path.  The second table
    # carries a NOT NULL column and a comma in its name (LIMIT TO is a JSON
    # array on the wire), and collides with the local `events` relation.
    other = "sales,2024"
    objects[f"{ns}/tables"] = json.dumps({"identifiers": [
        {"namespace": [db], "name": "events"},
        {"namespace": [db], "name": other},
        {"namespace": [db], "name": "skipped"},
    ]}).encode()
    metadata = json.loads((directory / "metadata.json").read_bytes())
    # A real REST catalog answers loadTable (the table URL) with metadata
    # INLINE; the reader then follows metadata-location for the manifest
    # list.  load_table URL-encodes each identifier component (comma -> %2C).
    from urllib.parse import quote
    inline = json.dumps({"metadata-location": f"{location}/metadata.json", "metadata": metadata}).encode()
    objects[route] = inline
    objects[f"{ns}/tables/{quote(other, safe='')}"] = inline
    objects[f"{ns}/tables/skipped"] = inline
    with origins(objects) as (endpoint, calls):
        attach(db, endpoint)
        # The ordinary scan count (ANALYZE reads this stream).  A ctid
        # reference keeps the query off the count(*) / CustomScan shortcuts.
        assert sql(db, "SELECT count(*) FROM events WHERE ctid::text IS NOT NULL") == str(total)

        def analyze_table(name, expected_rows, runs=4, tol=0.15):
            """ANALYZE repeatedly; reltuples must land near the truth and stay there."""
            out = []
            for _ in range(runs):
                sql(db, f"ANALYZE {name}")
                relpages, reltuples = sql(db, f"SELECT relpages || ':' || reltuples FROM pg_class WHERE relname='{name}'").split(":")
                out.append((int(relpages), float(reltuples)))
                assert 0 < float(reltuples) < expected_rows * 1.5, (name, out)
                assert 0 < int(relpages) <= 1000, (name, out)
            assert abs(out[-1][1] - expected_rows) / expected_rows < tol, (name, out)
            assert abs(out[-1][1] - out[0][1]) / max(out[0][1], 1) < 0.05, (name, out)
            return out

        # Slice 1: repeated ANALYZE on a multi-file cow table must converge.
        estimates = analyze_table("events", total)
        first, last = estimates[0][1], estimates[-1][1]
        # 3 distinct labels across every file: absolute ndv (3) or the ratio
        # form (-3/reltuples); both prove the sample saw more than one file.
        # Staged-mode table (no published base, only local delta segments):
        # the ANALYZE window is sized from the delta ledger, so reltuples
        # must track the staged rows across runs instead of inflating.
        sql(db, f"""
            CREATE TABLE staged (score bigint, label text) USING lakehouse
                WITH (table='{db}.nostage', endpoint='http://127.0.0.1:9', write_mode='staged');
        """)
        staged_rows = 2500
        sql(db, f"INSERT INTO staged SELECT g, 's' || (g % 7) FROM generate_series(1, {staged_rows}) g")
        staged_estimates = []
        for _ in range(3):
            sql(db, "ANALYZE staged")
            staged_estimates.append(float(sql(db, "SELECT reltuples::float8 FROM pg_class WHERE relname='staged'")))
        assert all(abs(e - staged_rows) / staged_rows < 0.05 for e in staged_estimates), staged_estimates
        distinct = float(sql(db, "SELECT n_distinct FROM pg_stats WHERE tablename='events' AND attname='label'"))
        assert distinct == 3 or -0.7 < distinct < -0.01, distinct
        ndv = distinct if distinct > 0 else round(-distinct * last)
        assert ndv == 3, (distinct, last)
        size = int(sql(db, "SELECT pg_relation_size('events')"))
        assert 0 < size <= 1000 * 8192, size

        # A table past the 1000-block cap (10,000 pages) must analyze without
        # reading past the (clamped) relfile, with the window re-derived from
        # the manifest so reltuples still lands on the truth.
        big_uuid = uuid4()
        big_location = f"s3://warehouse/{db}big"
        big_dir = directory / "big"
        big_dir.mkdir()
        materialize(big_dir, big_location, big_uuid, BIG_FILES, BIG_ROWS_PER_FILE)
        big_total = BIG_FILES * BIG_ROWS_PER_FILE
        for path in big_dir.iterdir():
            objects[f"/warehouse/{db}big/{path.name}"] = path.read_bytes()
        big_metadata = json.loads((big_dir / "metadata.json").read_bytes())
        objects[f"/v1/enrolled/namespaces/{db}/tables/eventsbig"] = json.dumps(
            {"metadata-location": f"{big_location}/metadata.json", "metadata": big_metadata}).encode()
        sql(db, f"""
            CREATE TABLE eventsbig (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('eventsbig', '{db}.eventsbig', 'catalog');
        """)
        assert sql(db, "SELECT count(*) FROM eventsbig WHERE ctid::text IS NOT NULL") == str(big_total)
        # First ANALYZE: 1-block universe -> exact count; relpages then
        # reflects reltuples/100 clamped to 1000 (core stores it).
        big_estimates = analyze_table("eventsbig", big_total)
        assert sql(db, "SELECT relpages FROM pg_class WHERE relname='eventsbig'") == "1000"
        # The small table's universe is 1000 pages (100k rows / 100) after
        # its first ANALYZE: sampled, not read in full.
        assert sql(db, "SELECT relpages FROM pg_class WHERE relname='events'") == "1000"

        # Slice 2: IMPORT happy path through the same origin.
        sql(db, f"""
            CREATE SCHEMA imported;
            CREATE TABLE imported.events (id int);
            IMPORT FOREIGN SCHEMA {db} EXCEPT (skipped) FROM SERVER catalog INTO imported;
        """)
        rows = sql(db, """
            SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            WHERE n.nspname='imported' AND c.relkind='f' ORDER BY 1, a.attnum
        """)
        # Iceberg `required: true` (label) -> NOT NULL; `score` is optional.
        assert rows == "\n".join([
            'events_1|score|bigint|f',
            'events_1|label|text|t',
            'sales,2024|score|bigint|f',
            'sales,2024|label|text|t',
        ]), rows
        # Pushdown: EXCEPT is applied before load_table, so the excluded
        # table is listed but never loaded.
        listed = [p for (m, p) in calls if m == "GET" and p == f"{ns}/tables"]
        assert len(listed) == 1, listed
        assert not [p for (m, p) in calls if p == f"{ns}/tables/skipped"], "EXCEPT table was loaded"
        # LIMIT TO with a comma-bearing quoted name, pushed as a JSON array.
        # "sales,2024" already exists from the EXCEPT import, and LIMIT TO
        # cannot rename a collision (core would drop the renamed CREATE), so
        # the listing happens and the import fails loudly with 42P07.
        n_before = len(calls)
        err = sql(db, f'IMPORT FOREIGN SCHEMA {db} LIMIT TO ("{other}") FROM SERVER catalog INTO imported', error="42P07")
        new_calls = calls[n_before:]
        assert [p for (m, p) in new_calls if p == f"{ns}/tables"], new_calls
        assert not [p for (m, p) in new_calls if p.endswith("/skipped")], new_calls
        # The failed import created nothing (still events_1 + sales,2024).
        assert sql(db, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='imported' AND c.relkind='f'") == "2"
        # A fresh schema lets LIMIT TO land the comma name and proves the
        # allow-list matched it exactly (only that table is loaded).
        n_before = len(calls)
        sql(db, f'CREATE SCHEMA imported2; IMPORT FOREIGN SCHEMA {db} LIMIT TO ("{other}") FROM SERVER catalog INTO imported2')
        new_calls = calls[n_before:]
        assert [p for (m, p) in new_calls if p == f"{ns}/tables/{quote(other, safe='')}"], new_calls
        assert not [p for (m, p) in new_calls if p == route or p.endswith("/skipped")], new_calls
        assert sql(db, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='imported2' AND c.relkind='f'") == "1"
        print(json.dumps({"case": "managed-analyze-convergence", "files": FILES, "rows": total,
                          "estimates": estimates, "label_n_distinct": distinct,
                          "big_table": {"rows": big_total, "estimates": big_estimates},
                          "staged_table": {"rows": staged_rows, "estimates": staged_estimates},
                          "relation_size": size,
                          "import": {"tables": 2, "except_pushed": True, "collision": "events_1",
                                     "limit_to_collision_sqlstate": "42P07",
                                     "limit_to_comma_name_loaded": True}}))


if __name__ == "__main__":
    db = f"anl_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
