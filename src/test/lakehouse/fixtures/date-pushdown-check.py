#!/usr/bin/env python3
"""Date comparisons in every layer of the reader, against a heap table.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py (no containers; runs on the fork and on stock
PostgreSQL 19). A heap table with the same rows gives each answer.

  spread  one file per range of days, with manifest bounds: files are pruned
  one     the same rows in one file, one row group: the row filter decides alone
  other   a timestamp field read by a date constant and a string field declared
          as date: no layer may decide for them

Pins:
  1. A date column against a finite date constant reaches the reader: `spread`
     skips files, and on `one` PostgreSQL's own condition removes only rows
     whose date is NULL.
  2. infinity, a timestamp or timestamptz constant, and a timestamp or
     timestamptz column against a date constant stay local. Such a column over
     the date field of `spread` skips no file.
  3. Every answer equals the heap table's, with days before 1970 and before
     2000, year 1 and year 9999 among them, serial and in a parallel plan.
  hinted  the rows of `one` in a file whose Arrow schema calls its dates date64,
           as a writer does that keeps the type a column had: the Parquet
           column is in days. Read as date, timestamp and timestamptz, and as a
           whole number beside the same file without that schema
  hinted_deleted
           the same with an equality delete file of that kind

  4. The Arrow schema of a file gives no type. PyArrow reads such a file as
     days, and so does this reader, in every plan: a condition on the date
     gives the heap table's answer, and one on the whole number gives what the
     file without that schema gives.
  5. Legacy INT96 timestamps retain their microseconds across years 1 to
     9999, with and without a stored timestamp schema.
"""
import base64
import io
import json
import os
import sys
from datetime import date, datetime, timedelta
from functools import partial
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
from publication_fixture import sql_recorded as sql  # noqa: E402
from pushdown_fixture import fixture, pruning  # noqa: E402
from scan_helper_checks import has_helpers  # noqa: E402

EPOCH = date(1970, 1, 1)
# Days since 1970: around both epochs, a leap day, and the ends PostgreSQL and
# Python both write.
RANGES = [
    [-719162, -719161],
    [-25567, -366, -2],
    [-1, 0, 1, None],
    [10956, 10957, 10958, 11016],
    [20000, 20001, None],
    [2932895, 2932896],
]
SERIAL = "SET parallel_setup_cost = 1e12; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ")
OPS = ("=", "<", "<=", ">", ">=")
FIELDS = [pruning.fid("d", pa.date32(), 1), pruning.fid("i", pa.int32(), 2)]
ICE = [{"id": 1, "name": "d", "required": False, "type": "date"},
       {"id": 2, "name": "i", "required": False, "type": "int"}]


def write(root, namespace, objects, name, fields, ice, files):
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files)
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


NANOS = [-1999, -1001, -1000, -999, -1, 0, 1, 999, 1000]


# Outside the range of signed 64-bit nanoseconds, but exact in microseconds.
LEGACY = [datetime(1, 1, 1), datetime(1600, 2, 10), datetime(1969, 12, 31, 23, 59, 59, 999999),
          datetime(1970, 1, 1), datetime(2500, 1, 1, 0, 0, 0, 123456), datetime(9999, 12, 31)]


def build(root, namespace):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    fields = FIELDS
    ice = ICE
    number, files = 0, []
    for part, days in enumerate(RANGES):
        known = [day for day in days if day is not None]
        files.append((f"p{part}.parquet", [pa.array(days, type=pa.date32()),
                                         pa.array(range(number, number + len(days)), type=pa.int32())],
                      ({1: pruning.enc_i32(min(known))}, {1: pruning.enc_i32(max(known))})))
        number += len(days)
    write(root, namespace, objects, "spread", fields, ice, files)
    days = [day for part in RANGES for day in part]
    write(root, namespace, objects, "one", fields, ice,
          [("one.parquet", [pa.array(days, type=pa.date32()), pa.array(range(len(days)), type=pa.int32())], None)])
    build_hinted(root, namespace, objects, days)
    for name, stored in (("legacy_hint", True), ("legacy_plain", False)):
        writer = partial(pq.write_table, use_deprecated_int96_timestamps=True, store_schema=stored)
        with patch.object(pruning.pq, "write_table", writer):
            write(root, namespace, objects, name, [pruning.fid("ts", pa.timestamp("us"), 1)],
                  [{"id": 1, "name": "ts", "required": False, "type": "timestamp"}],
                  [(f"ts{i}.parquet", [pa.array(LEGACY[i:i+2], type=pa.timestamp("us"))], None)
                   for i in range(0, len(LEGACY), 2)])
        md = pq.read_metadata(root / name / "ts0.parquet")
        assert md.schema.column(0).physical_type == "INT96"
        assert (b"ARROW:schema" in (md.metadata or {})) == stored
    for name, legacy in (("fractional_legacy", True), ("fractional_modern", False)):
        writer = partial(pq.write_table, use_deprecated_int96_timestamps=legacy)
        with patch.object(pruning.pq, "write_table", writer):
            write(root, namespace, objects, name, [pruning.fid("ts", pa.timestamp("ns"), 1)],
                  [{"id": 1, "name": "ts", "required": False, "type": "timestamp"}],
                  [("ts.parquet", [pa.array(NANOS, type=pa.timestamp("ns"))], None)])
    other = [pruning.fid("ts", pa.timestamp("us"), 1), pruning.fid("s", pa.string(), 2),
             pruning.fid("i", pa.int32(), 3)]
    other_ice = [{"id": 1, "name": "ts", "required": False, "type": "timestamp"},
                 {"id": 2, "name": "s", "required": False, "type": "string"},
                 {"id": 3, "name": "i", "required": False, "type": "int"}]
    middle = [day for day in days if day is not None and -30000 < day < 30000]
    stamps = [datetime(1970, 1, 1) + timedelta(days=day, hours=5) for day in middle]
    write(root, namespace, objects, "other", other, other_ice,
          [("other.parquet", [pa.array(stamps, type=pa.timestamp("us")),
                              pa.array([str(EPOCH + timedelta(days=day)) for day in middle]),
                              pa.array(range(len(middle)), type=pa.int32())], None)])
    return objects, days, middle, stamps


GONE = 2
HELPERS = ("SET parallel_setup_cost = 1e12; SET lakehouse.instance_cache = off; "
           "SET lakehouse.scan_helpers = 2; SET lakehouse.scan_parallelism = 32; ")


def in_milliseconds(table):
    """The file PyArrow writes for `table`, with the Arrow schema beside it
    changed to call `d` date64. PyArrow keeps a schema of its own fields there,
    and the two differ only in that word."""
    buffer = io.BytesIO()
    pq.write_table(table, buffer, row_group_size=256)
    stored = lambda kind: base64.b64encode(pa.schema([  # noqa: E731
        pa.field(field.name, kind() if field.name == "d" else field.type) for field in table.schema
    ]).serialize())
    plain, hinted = stored(pa.date32), stored(pa.date64)
    data = buffer.getvalue()
    assert plain != hinted and len(plain) == len(hinted)
    assert data.count(plain) == 1, "PyArrow writes its Arrow schema otherwise"
    return data.replace(plain, hinted)


def build_hinted(root, namespace, objects, days):
    arrays = [pa.array(days, type=pa.date32()), pa.array(range(len(days)), type=pa.int32())]
    table = pa.Table.from_arrays(arrays, names=["d", "i"])
    gone = [day for day in days if day is not None][:GONE]
    keys = pa.Table.from_arrays([pa.array(gone, type=pa.date32())], names=["d"])
    for name in ("hinted", "hinted_deleted"):
        directory = root / name
        directory.mkdir()
        location = f"s3://warehouse/{namespace}/{name}"
        hint = in_milliseconds(table)
        with patch.object(pruning.pq, "write_table", lambda t, path, **o: path.write_bytes(hint)):
            pruning.write_iceberg_table(directory, location, uuid4(), FIELDS, ICE, [(f"{name}.parquet", arrays, None)])
        if name == "hinted_deleted":
            deletes = directory / "deletes.parquet"
            deletes.write_bytes(in_milliseconds(keys))
            manifest = directory / "deletes.avro"
            metadata = json.loads((directory / "metadata.json").read_text())
            write_avro(manifest, MANIFEST_SCHEMA, {
                "schema": json.dumps(metadata["schemas"][0]), "schema-id": "0", "partition-spec": "[]",
                "partition-spec-id": "0", "format-version": "2", "content": "deletes",
            }, [{"status": 1, "snapshot_id": 1, "data_file": {
                "content": 2, "file_path": f"{location}/{deletes.name}", "file_format": "PARQUET",
                "record_count": len(gone), "partition": {}, "file_size_in_bytes": deletes.stat().st_size,
                "equality_ids": [1]}}])

            def entry(path, content, rows):
                return {"manifest_path": f"{location}/{path.name}", "manifest_length": path.stat().st_size,
                        "partition_spec_id": 0, "content": content, "sequence_number": content + 1,
                        "min_sequence_number": content + 1, "added_snapshot_id": 1, "added_files_count": 1,
                        "existing_files_count": 0, "deleted_files_count": 0, "added_rows_count": rows,
                        "existing_rows_count": 0, "deleted_rows_count": 0}

            (directory / "snap.avro").unlink()
            write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
                "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "2", "format-version": "2",
            }, [entry(directory / "data.avro", 0, len(days)), entry(manifest, 1, len(gone))])
            metadata["last-sequence-number"] = metadata["snapshots"][0]["sequence-number"] = 2
            (directory / "metadata.json").write_text(json.dumps(metadata))
        for path in directory.iterdir():
            objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
        objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata.json",
            "metadata": json.loads((directory / "metadata.json").read_bytes()),
        }).encode()
    return gone


def literal(day):
    return "NULL" if day is None else f"'{EPOCH + timedelta(days=day)}'"


def rows(db, table, predicate, plan=SERIAL):
    return db.scalar(plan, f"SELECT coalesce(string_agg(i::text, ',' ORDER BY i), '') FROM {table} WHERE {predicate}")


def scan(db, table, predicate):
    """Files pruned, and rows PostgreSQL's own condition removed."""
    plan = db.scalar(SERIAL, f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT i FROM {table} WHERE {predicate}")
    node = next(n for n in pruning.iter_plans(plan[0]["Plan"]) if "Iceberg files examined" in n)
    return int(node.get("Iceberg files pruned", 0)), int(node.get("Rows Removed by Filter", 0))


def exercise(db, namespace, days, middle, stamps):
    values = ", ".join(f"({literal(day)}, {i})" for i, day in enumerate(days))
    others = ", ".join(f"('{stamp}', {literal(day)}, {i})" for i, (stamp, day) in enumerate(zip(stamps, middle)))
    sql(db.name, f"""
        CREATE FOREIGN TABLE spread (d date, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE FOREIGN TABLE one (d date, i int) SERVER catalog OPTIONS (table '{namespace}.one');
        CREATE FOREIGN TABLE stamped (ts timestamp, i int) SERVER catalog OPTIONS (table '{namespace}.other');
        CREATE FOREIGN TABLE texted (s date, i int) SERVER catalog OPTIONS (table '{namespace}.other');
        CREATE FOREIGN TABLE midnight (d timestamp, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE FOREIGN TABLE zoned (d timestamptz, i int) SERVER catalog OPTIONS (table '{namespace}.spread');
        CREATE TABLE heap (d date, i int); INSERT INTO heap VALUES {values};
        CREATE TABLE heap_other (ts timestamp, s date, i int); INSERT INTO heap_other VALUES {others};
    """)
    nulls = days.count(None)
    checked = pushed = 0
    known = sorted({day for day in days if day is not None})
    constants = sorted({day + step for day in known for step in (-1, 0, 1) if -719162 <= day + step <= 2932896})
    for day in constants:
        for op in OPS:
            for predicate in (f"d {op} {literal(day)}::date", f"{literal(day)}::date {op} d"):
                want = rows(db, "heap", predicate)
                for table in ("spread", "one"):
                    got = rows(db, table, predicate)
                    assert got == want, (table, predicate, got, want)
                checked += 2
            pruned, removed = scan(db, "spread", f"d {op} {literal(day)}")
            local = scan(db, "one", f"d {op} {literal(day)}")[1]
            # None at all where the statistics exclude the only row group.
            possible = rows(db, "heap", f"d {op} {literal(day)}") != ""
            assert local == nulls or local == 0 and not possible, (
                "the row filter left more than the NULLs", op, literal(day), local)
            pushed += pruned > 0
    assert pushed > len(constants), ("files were rarely pruned", pushed)
    for predicate in ("d BETWEEN '1969-12-31' AND '2000-01-01'", "d > '1970-01-01' AND i < 9", "d <> '1970-01-01'",
                      "d < '2000-01-01' OR i = 13", "d IS NULL", "d = NULL::date", "d >= '4713-01-01 BC'"):
        for plan in (SERIAL, PARALLEL):
            for table in ("spread", "one"):
                assert rows(db, table, predicate, plan) == rows(db, "heap", predicate), (table, predicate, plan)
                checked += 1

    # What stays local: PostgreSQL removes every row it rejects itself.
    for predicate in ("d < 'infinity'", "d > '-infinity'", "d = 'infinity'", "d < '2000-01-01 12:00'::timestamp",
                      "d >= '1970-01-01 00:00+00'::timestamptz"):
        want = rows(db, "heap", predicate)
        for table in ("spread", "one"):
            assert rows(db, table, predicate) == want, (table, predicate)
            pruned, removed = scan(db, table, predicate)
            assert (pruned, removed) == (0, len(days) - len(want.split(",") if want else [])), (table, predicate)
            checked += 1
    for table, column in (("stamped", "ts"), ("texted", "s")):
        for day in ("1969-12-31", "1970-01-01", "2000-01-01", "2024-10-04"):
            for op in OPS:
                predicate = f"{column} {op} '{day}'::date"
                want = rows(db, "heap_other", predicate)
                assert rows(db, table, predicate) == want, (table, predicate)
                pruned, removed = scan(db, table, predicate)
                assert (pruned, removed) == (0, len(middle) - len(want.split(",") if want else [])), (table, predicate)
                checked += 1
    for table in ("midnight", "zoned"):
        for day in ("1969-12-31", "1970-01-01", "2000-01-01"):
            for op in OPS:
                predicate = f"d {op} '{day}'::date"
                want = rows(db, "heap", predicate)
                assert rows(db, table, predicate) == want, (table, predicate)
                pruned, removed = scan(db, table, predicate)
                assert (pruned, removed) == (0, len(days) - len(want.split(",") if want else [])), (table, predicate)
                checked += 1
    checked += exercise_hinted(db, namespace, days)
    return dict(answers_checked=checked, comparisons_that_pruned_files=pushed, constants=len(constants))


def answer(db, table, predicate, plan):
    """The rows a statement returns, or the first line of its error."""
    try:
        return rows(db, table, predicate, plan)
    except Exception as error:
        return str(error).splitlines()[0]


def exercise_hinted(db, namespace, days):
    """A file's Arrow schema gives no type: its dates are in days."""
    gone = [day for day in days if day is not None][:GONE]
    sql(db.name, f"""
        CREATE FOREIGN TABLE hinted_day (d date, i int) SERVER catalog OPTIONS (table '{namespace}.hinted');
        CREATE FOREIGN TABLE hinted_midnight (d timestamp, i int) SERVER catalog OPTIONS (table '{namespace}.hinted');
        CREATE FOREIGN TABLE hinted_zoned (d timestamptz, i int) SERVER catalog OPTIONS (table '{namespace}.hinted');
        CREATE FOREIGN TABLE hinted_deleted (d date, i int) SERVER catalog OPTIONS (table '{namespace}.hinted_deleted');
        CREATE FOREIGN TABLE number (d bigint, i int) SERVER catalog OPTIONS (table '{namespace}.one');
        CREATE FOREIGN TABLE hinted_number (d bigint, i int) SERVER catalog OPTIONS (table '{namespace}.hinted');
    """)
    plans = [SERIAL, PARALLEL]
    if has_helpers(lambda query: db.scalar("", query)):
        plans.append(HELPERS)
    kept = " AND ".join(f"d <> {literal(day)}" for day in gone)
    # Ask for d alone. A predicate can use the filter-first decoder and
    # ordering by i can use the two-column coalesced reader. Either would
    # hide a regression in the main footer reader.
    projected = "SELECT array_agg(d ORDER BY d) FROM "
    expected = db.scalar(SERIAL, projected + "heap")
    checked = 0
    for plan in plans:
        assert db.scalar(plan, projected + "hinted_day") == expected, plan
        checked += 1
    for table in ("fractional_legacy", "fractional_modern"):
        sql(db.name, f"CREATE FOREIGN TABLE {table} (ts timestamp) SERVER catalog "
                     f"OPTIONS (table '{namespace}.{table}');")
        for plan in plans:
            got = db.scalar(plan, f"SELECT array_agg((extract(epoch FROM ts) * 1000000)::int ORDER BY ts) FROM {table}")
            assert got == [-1, -1, -1, 0, 0, 0, 0, 0, 1], (table, plan, got)
            assert db.scalar(plan, f"SELECT count(*) FROM {table} WHERE ts = timestamp 'epoch'") == 5
            checked += 2
    rewrite = db.scalar(SERIAL, "SELECT EXISTS (SELECT FROM pg_proc WHERE proname = 'rewrite_data_files' "
                                "AND pronamespace = 'lakehouse'::regnamespace)")
    writable = ", writable 'true'" if rewrite else ""
    for table in ("legacy_hint", "legacy_plain"):
        sql(db.name, f"CREATE FOREIGN TABLE {table} (ts timestamp) SERVER catalog "
                     f"OPTIONS (table '{namespace}.{table}'{writable});")
        for plan in plans:
            got = db.scalar(plan, f"SELECT array_agg(ts ORDER BY ts) FROM {table}")
            assert got == LEGACY, (table, plan, got)
            checked += 1
        if rewrite:
            status = db.scalar(SERIAL, f"SELECT status FROM lakehouse.rewrite_data_files('{table}', 1, "
                                       "dry_run => true, exact => true)")
            assert status == "exact", (table, status)
            checked += 1
    for day in ("1969-12-31", "1970-01-01", "2000-01-01", "9999-12-31"):
        for op in OPS:
            predicate = f"d {op} '{day}'"
            want = rows(db, "heap", predicate)
            for plan in plans:
                assert rows(db, "hinted_day", predicate, plan) == want, (predicate, plan)
                for table, like in (("hinted_midnight", "midnight"), ("hinted_zoned", "zoned")):
                    assert rows(db, table, predicate, plan) == rows(db, like, predicate, plan), (table, predicate, plan)
                assert rows(db, "hinted_deleted", predicate, plan) == rows(db, "heap", f"({predicate}) AND {kept}"), (
                    "hinted_deleted", predicate, plan)
                checked += 4
    for predicate in ("d = 0", "d = 7", "d > 100", "d < 0", "d = -1", "d = 604800000", "d > 1000000000",
                      "d < 1000000000000", "d BETWEEN 20 AND 60", "d IS NULL"):
        for plan in plans:
            assert answer(db, "hinted_number", predicate, plan) == answer(db, "number", predicate, plan), (predicate, plan)
            checked += 1
    return checked


def main():
    with fixture("dates", build) as (db, data):
        receipt = exercise(db, db.name, *data)
    print(json.dumps({"case": "date-pushdown", **receipt, "all_checks_passed": True}), flush=True)


if __name__ == "__main__":
    main()
