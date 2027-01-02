#!/usr/bin/env python3
"""Gap 2c: typed Decimal64 -> Numeric fast path + virtual tuple slot parity.

Exercises an in-process Iceberg Parquet table with:
  * numeric(7,2) (TPC-DS ss_sales_price shape: 0.00, -0.01, 123.45, -99999.99, NULL)
  * numeric(18,4) (the widest declared precision whose values are checked)
  * numeric(19,2) and numeric(38,10) (declared P > 18 at the scale of the
    file: typed in 64 or 128 bits), numeric(19,5) (another scale: numeric_in)
  * unconstrained numeric
  * C-side DEBUG1 fast-path engagement pins distinguishing admit
    (numeric(7,2), numeric(18,4), numeric(19,2), numeric(38,10) in the scale
    of the file, unconstrained numeric) from decline (another scale)
  * scale mismatch (Parquet scale 2 -> PG numeric(10,3) fallback)
  * typmod overflow (Parquet decimal(7,2) value -99999.99 -> PG numeric(5,2)):
    numeric_in's SQLSTATE 22003 and message
  * wide 23-column projection sparsity (projecting 3 of 23 columns) under
    virtual scan slots and cassert, with the plan shapes asserted via EXPLAIN:
    Hash Join (forced; typed = typed, and typed = unconstrained, on the numeric
    key), HashAggregate (forced; GROUP BY on the numeric column), Sort, and
    Materialize rescanned by a Nested Loop (forced; per-row row_cxt varlena
    lifetime for TEXT + NUMERIC).

Runs on both fork and stock PG19 clusters with zero external container deps.
"""
from collections import Counter
from decimal import Decimal, getcontext
import json
import os
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
from publication_fixture import PSQL, sql_recorded as sql  # noqa: E402

revocable_origins = import_module("fdw-parallel-check").revocable_origins


def error_text(db, statement):
    """psql's stderr for a failing statement (VERBOSITY=verbose)."""
    import subprocess
    result = subprocess.run(PSQL + ["-d", db], input=statement, capture_output=True, text=True,
                            timeout=35, env=dict(os.environ, PGAPPNAME="decimal_check"))
    assert result.returncode, result.stdout
    return result.stderr


def debug_stderr(db, statement):
    """Run a statement at DEBUG1 (serial so leader emits receipts) and return stderr."""
    import subprocess
    stmt = "SET max_parallel_workers_per_gather = 0; SET client_min_messages = debug1; " + statement
    result = subprocess.run(PSQL + ["-d", db], input=stmt, capture_output=True, text=True,
                            timeout=35, env=dict(os.environ, PGAPPNAME="decimal_check"))
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stderr


def build_decimal_table(directory: Path, location: str, table_uuid, *, rows=2000, row_group_size=None):
    """Write a single-file Iceberg v2 table with decimals + text + 18 filler cols."""
    ids = list(range(rows))
    p7_vals = [
        None if i % 10 == 0 else
        Decimal("0.00") if i % 10 == 1 else
        Decimal("-0.01") if i % 10 == 2 else
        Decimal("-99999.99") if i % 10 == 3 else
        Decimal("99999.99") if i % 10 == 4 else
        Decimal(f"{(i * 37) % 10000 - 5000}.{(i * 13) % 100:02d}")
        for i in ids
    ]
    p18_vals = [
        None if i % 7 == 0 else
        Decimal("99999999999999.9999") if i == 1 else
        Decimal("-99999999999999.9999") if i == 2 else
        Decimal("0.0000") if i == 3 else
        Decimal(f"{i - 1000}.{i % 10000:04d}")
        for i in ids
    ]
    p38_vals = [
        None if i % 11 == 0 else
        Decimal("12345678901234567890123456.7890123456") if i == 1 else
        Decimal("-98765432109876543210987654.3210987654") if i == 2 else
        Decimal(f"{i}.0000000001")
        for i in ids
    ]
    labels = [None if i % 13 == 0 else f"row_{i:05d}_" + ("x" * (i % 40)) for i in ids]

    fields = [
        pa.field("id", pa.int32(), metadata={"PARQUET:field_id": "1"}),
        pa.field("price7", pa.decimal128(7, 2), metadata={"PARQUET:field_id": "2"}),
        pa.field("amt18", pa.decimal128(18, 4), metadata={"PARQUET:field_id": "3"}),
        pa.field("big38", pa.decimal128(38, 10), metadata={"PARQUET:field_id": "4"}),
        pa.field("label", pa.string(), metadata={"PARQUET:field_id": "5"}),
    ]
    arrays = [
        pa.array(ids, type=pa.int32()),
        pa.array(p7_vals, type=pa.decimal128(7, 2)),
        pa.array(p18_vals, type=pa.decimal128(18, 4)),
        pa.array(p38_vals, type=pa.decimal128(38, 10)),
        pa.array(labels, type=pa.string()),
    ]
    for k in range(18):
        fields.append(pa.field(f"pad_{k}", pa.int32(), metadata={"PARQUET:field_id": str(6 + k)}))
        arrays.append(pa.array(ids, type=pa.int32()))

    schema = pa.schema(fields)
    table = pa.Table.from_arrays(arrays, schema=schema)
    data_path = directory / "part-0.parquet"
    pq.write_table(table, data_path, row_group_size=row_group_size)
    data_size = data_path.stat().st_size

    ice_fields = [
        {"id": 1, "name": "id", "required": False, "type": "int"},
        {"id": 2, "name": "price7", "required": False, "type": "decimal(7, 2)"},
        {"id": 3, "name": "amt18", "required": False, "type": "decimal(18, 4)"},
        {"id": 4, "name": "big38", "required": False, "type": "decimal(38, 10)"},
        {"id": 5, "name": "label", "required": False, "type": "string"},
    ] + [{"id": 6 + k, "name": f"pad_{k}", "required": False, "type": "int"} for k in range(18)]

    ice_schema = {"type": "struct", "schema-id": 0, "fields": ice_fields}
    manifest_path = directory / "data.avro"
    write_avro(manifest_path, MANIFEST_SCHEMA, {
        "schema": json.dumps(ice_schema), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "data",
    }, [{
        "status": 1, "snapshot_id": 1, "sequence_number": 1, "file_sequence_number": 1,
        "data_file": {
            "content": 0, "file_path": f"{location}/part-0.parquet", "file_format": "PARQUET",
            "partition": {}, "record_count": rows, "file_size_in_bytes": data_size,
        },
    }])
    mlist_path = directory / "snap.avro"
    write_avro(mlist_path, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null",
        "sequence-number": "1", "format-version": "2",
    }, [{
        "manifest_path": f"{location}/data.avro", "manifest_length": manifest_path.stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": 1, "added_files_count": 1, "existing_files_count": 0,
        "deleted_files_count": 0, "added_rows_count": rows, "existing_rows_count": 0,
        "deleted_rows_count": 0,
    }])
    meta = {
        "format-version": 2,
        "table-uuid": str(table_uuid),
        "location": location,
        "last-sequence-number": 1,
        "last-updated-ms": 1700000000000,
        "last-column-id": 23,
        "current-schema-id": 0,
        "schemas": [ice_schema],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "current-snapshot-id": 1,
        "snapshots": [{
            "snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1700000000000,
            "manifest-list": f"{location}/snap.avro", "summary": {"operation": "append"},
            "schema-id": 0,
        }],
    }
    (directory / "metadata.json").write_text(json.dumps(meta))
    return p7_vals, p18_vals, p38_vals, labels


def exercise(db, directory):
    location = f"s3://warehouse/{db}"
    p7, p18, p38, labels = build_decimal_table(directory, location, uuid4())
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    ns = f"/v1/enrolled/namespaces/{db}"
    route = f"{ns}/tables/dec"
    objects[route] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()

    pad_cols = ", ".join(f"pad_{k} int" for k in range(18))
    with revocable_origins(objects) as (endpoint, _calls, _denied):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE dec_typed (
                id int, price7 numeric(7,2), amt18 numeric(18,4),
                big38 numeric(38,10), label text, {pad_cols}
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_unconstrained (
                id int, price7 numeric, amt18 numeric, big38 numeric, label text
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_rescaled (
                id int, price7 numeric(10,3)
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_overflow (
                id int, price7 numeric(5,2)
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_p19 (
                id int, price7 numeric(19,5)
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_p19_same (
                id int, price7 numeric(19,2)
            ) SERVER catalog OPTIONS (table '{db}.dec');
            CREATE FOREIGN TABLE dec_p38 (
                id int, price7 numeric(38,10)
            ) SERVER catalog OPTIONS (table '{db}.dec');
        """)

        # 1. Exact text, scale(), and binary numeric_send() parity for boundary rows.
        sample = sql(db, """
            SELECT id, coalesce(price7::text, 'NULL'), coalesce(scale(price7)::text, 'N'),
                   coalesce(encode(numeric_send(price7), 'hex'), 'NULL'),
                   coalesce(amt18::text, 'NULL'), coalesce(big38::text, 'NULL')
            FROM dec_typed WHERE id IN (0, 1, 2, 3, 4) ORDER BY id
        """).splitlines()
        oracle = sql(db, """
            SELECT v.id, coalesce(v.p7::text, 'NULL'), coalesce(scale(v.p7)::text, 'N'),
                   coalesce(encode(numeric_send(v.p7), 'hex'), 'NULL'),
                   coalesce(v.a18::text, 'NULL'), coalesce(v.b38::text, 'NULL')
            FROM (VALUES
                (0, NULL::numeric(7,2), NULL::numeric(18,4), NULL::numeric(38,10)),
                (1, '0.00'::numeric(7,2), '99999999999999.9999'::numeric(18,4), '12345678901234567890123456.7890123456'::numeric(38,10)),
                (2, '-0.01'::numeric(7,2), '-99999999999999.9999'::numeric(18,4), '-98765432109876543210987654.3210987654'::numeric(38,10)),
                (3, '-99999.99'::numeric(7,2), '0.0000'::numeric(18,4), '3.0000000001'::numeric(38,10)),
                (4, '99999.99'::numeric(7,2), '-996.0004'::numeric(18,4), '4.0000000001'::numeric(38,10))
            ) v(id, p7, a18, b38) ORDER BY v.id
        """).splitlines()
        assert sample == oracle, (sample, oracle)

        # 2. Full-table sums match Python exact Decimal sums across typed & unconstrained.
        getcontext().prec = 60
        want_p7 = sum(v for v in p7 if v is not None)
        want_p18 = sum(v for v in p18 if v is not None)
        want_p38 = sum(v for v in p38 if v is not None)
        want_str = f"{want_p7}|{want_p18}|{want_p38}"
        got_typed = sql(db, "SELECT sum(price7), sum(amt18), sum(big38) FROM dec_typed")
        got_uncon = sql(db, "SELECT sum(price7), sum(amt18), sum(big38) FROM dec_unconstrained")
        assert got_typed == want_str, (got_typed, want_str)
        assert got_uncon == want_str, (got_uncon, want_str)

        # 3. Scale mismatch fallback (scale 2 -> numeric(10,3)) pads trailing zero via numeric_in.
        rescaled = sql(db, "SELECT price7::text FROM dec_rescaled WHERE id = 2")
        assert rescaled == "-0.010", rescaled

        # 3b. A declared precision above 18 reads exactly, as typed values at
        #     the scale of the file and through numeric_in at another.
        assert sql(db, "SELECT price7::text FROM dec_p19 WHERE id IN (1, 3) ORDER BY id"
                       ).splitlines() == ["0.00000", "-99999.99000"]
        assert sql(db, "SELECT price7::text FROM dec_p19_same WHERE id IN (1, 3) ORDER BY id"
                       ).splitlines() == ["0.00", "-99999.99"]
        assert sql(db, "SELECT price7::text FROM dec_p38 WHERE id = 3") == "-99999.9900000000"

        # 3c. Pin C-side LAKE_FAST_DECIMAL64 and 128 engagement (admit vs decline):
        #     an always-decline mutation in batch_fill.c must fail here.
        admit_typed = debug_stderr(db, "SELECT sum(price7), sum(amt18) FROM dec_typed")
        assert "decimal64 fast path for price7 (scale=2)" in admit_typed, admit_typed
        assert "decimal64 fast path for amt18 (scale=4)" in admit_typed, admit_typed
        admit_uncon = debug_stderr(db, "SELECT sum(price7) FROM dec_unconstrained")
        assert "decimal64 fast path for price7 (scale=2)" in admit_uncon, admit_uncon
        admit_p19 = debug_stderr(db, "SELECT sum(price7) FROM dec_p19_same")
        assert "decimal64 fast path for price7 (scale=2)" in admit_p19, admit_p19
        for tbl in ("dec_typed", "dec_unconstrained"):
            admit_wide = debug_stderr(db, f"SELECT sum(big38) FROM {tbl}")
            assert "decimal128 fast path for big38 (scale=10)" in admit_wide, (tbl, admit_wide)
        for tbl in ("dec_rescaled", "dec_p19", "dec_p38"):
            decl = debug_stderr(db, f"SELECT sum(price7) FROM {tbl}")
            assert "fast path for" not in decl, (tbl, decl)

        # 4. Typmod overflow fallback emits numeric_in's SQLSTATE and message.
        sql(db, "SELECT price7 FROM dec_overflow WHERE id = 3", error="22003")
        err = error_text(db, "SELECT price7 FROM dec_overflow WHERE id = 3")
        assert "ERROR:  22003: numeric field overflow" in err and \
            "A field with precision 5, scale 2 must round to an absolute value less than 10^3." in err, err

        # 5. Virtual tuple slots + per-row row_cxt lifetime, each plan shape
        #    asserted via EXPLAIN, projecting sparse columns (3 of 23) carrying
        #    pass-by-ref TEXT and NUMERIC values.  Hash Join and HashAggregate
        #    hash and compare the fast-path encodings (hash_numeric reads the
        #    base-10000 digits), which is where they must equal numeric_in's.
        serial = "SET max_parallel_workers_per_gather = 0; "
        # Heap materialization packs both short varlenas (3 and 12 bytes)
        # and invents a heap xmin. Check the direct scan before any copying
        # operator can choose its own representation.
        direct = sql(db, serial + "SELECT pg_column_size(price7), pg_column_size(label), "
                     "ctid, tableoid::regclass FROM dec_typed WHERE id = 1")
        assert direct == "6|15|(4294967295,0)|dec_typed", direct
        sql(db, serial + "SELECT xmin FROM dec_typed LIMIT 1", error="0A000")

        hash_only = serial + "SET enable_mergejoin = off; SET enable_nestloop = off; "
        live = [i for i in range(len(p7)) if p7[i] is not None]   # a NULL key never matches
        want_labels = sum(len(labels[i]) for i in live if labels[i] is not None)

        hj_q = ("SELECT count(*), sum(a.price7), sum(length(b.label)) "
                "FROM dec_typed a JOIN dec_typed b "
                "ON a.id = b.id AND a.price7 = b.price7")
        hj_plan = sql(db, hash_only + "EXPLAIN (COSTS OFF) " + hj_q)
        assert "Hash Join" in hj_plan and "Merge Join" not in hj_plan and "Nested Loop" not in hj_plan, hj_plan
        assert sql(db, hash_only + hj_q) == f"{len(live)}|{want_p7}|{want_labels}"

        # typed numeric(7,2) = unconstrained numeric: both fast-path, equal digits.
        mixed_q = ("SELECT count(*) FROM dec_typed a JOIN dec_unconstrained u "
                   "ON a.id = u.id AND a.price7 = u.price7")
        mixed_plan = sql(db, hash_only + "EXPLAIN (COSTS OFF) " + mixed_q)
        assert "Hash Join" in mixed_plan, mixed_plan
        assert sql(db, hash_only + mixed_q) == str(len(live))

        no_sort = serial + "SET enable_sort = off; SET enable_hashagg = on; "
        groups = Counter(str(p7[i]) for i in live)
        ga_q = ("SELECT price7::text AS p, count(*) FROM dec_typed "
                "WHERE price7 IS NOT NULL GROUP BY price7 ORDER BY price7")
        ga_plan = sql(db, no_sort + "EXPLAIN (COSTS OFF) " + ga_q)
        assert "HashAggregate" in ga_plan, ga_plan
        ga_got = sql(db, no_sort + ga_q)
        assert ga_got.splitlines() == [f"{v}|{c}" for v, c in sorted(groups.items(), key=lambda kv: Decimal(kv[0]))], ga_got
        assert sql(db, serial + "SELECT count(DISTINCT price7) FROM dec_typed") == str(len(groups))

        sort_q = """
            SELECT count(*), sum(price7), sum(length(label))
            FROM (
                SELECT a.id, a.price7, b.label
                FROM dec_typed a
                JOIN dec_typed b ON a.id = b.id
                ORDER BY b.label NULLS FIRST, a.price7 DESC
            ) s
        """
        sort_plan = sql(db, serial + "EXPLAIN (COSTS OFF) " + sort_q)
        assert "Sort" in sort_plan, sort_plan
        sort_got = sql(db, serial + sort_q)
        assert sort_got == f"2000|{want_p7}|{sum(len(x) for x in labels if x is not None)}", sort_got

        # Materialize + Nested Loop rescan over virtual slots (varlena lifetime check).
        mat_only = serial + "SET enable_hashjoin = off; SET enable_mergejoin = off; "
        mat_q = """
            SELECT count(*), sum(b.price7), sum(length(b.label))
            FROM (SELECT id FROM dec_typed WHERE id < 5) a
            JOIN dec_typed b ON a.id = b.id
        """
        mat_plan = sql(db, mat_only + "EXPLAIN (COSTS OFF) " + mat_q)
        assert "Nested Loop" in mat_plan and "Materialize" in mat_plan, mat_plan
        mat_got = sql(db, mat_only + mat_q)
        want_mat_p7 = sum(p7[i] for i in range(5) if p7[i] is not None)
        want_mat_lbl = sum(len(labels[i]) for i in range(5) if labels[i] is not None)
        assert mat_got == f"5|{want_mat_p7}|{want_mat_lbl}", mat_got

        print(json.dumps({
            "case": "fdw-decimal-virtual-slot",
            "rows": 2000,
            "numeric_send_exact": True,
            "unconstrained_exact": True,
            "rescaled_fallback_exact": True,
            "overflow_22003_exact": True,
            "virtual_slot_operators_exact": True,
        }), flush=True)


if __name__ == "__main__":
    db = f"dec_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
