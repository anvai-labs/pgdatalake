#!/usr/bin/env python3
"""Generic disjunctive predicate pushdown into multiply-referenced CTEs
(`lakehouse.cte_predicate_pushdown`, spec 02).

Data-model- and statistics-agnostic: exercises plain SQL tables (and runs
with zero external containers) across:
  1. q42 / q43 shape: CTE wrapping a grouped subquery (`Subquery Scan on foo`
     with post-agg filter `cov > 1`), self-joined with `inv1.d_moy = 1` and
     `inv2.d_moy = 1 + 1` (plus asymmetric `inv1.cov > 1.5` on q43) -> pushes
     `(d_moy = 1) OR (d_moy = 2)` straight through `foo`'s GROUP BY into the
     base `date_dim` scan filter; A/B parity exact.
  2. Direct GROUP BY CTE with range (`>=` / `<`) and `IN (...)` predicates
     across two references -> pushes disjunctive range / membership into the
     leaf scan; A/B parity exact.
  3. UNION ALL CTE -> PostgreSQL's own appendrel pushdown delivers the
     disjunction to every branch; A/B parity exact.
  4. LIMIT CTE -> wrapper keeps the filter AFTER LIMIT (PostgreSQL's
     `qual_is_pushdown_safe` stops at LIMIT), preserving exact LIMIT rows!
  5. WINDOW CTE -> `PARTITION BY` column pushes before WindowAgg; non-partition
     column stays after WindowAgg; A/B parity exact.
  6. Decline boundaries (exact A/B parity + no pushdown receipt):
     - unconditioned reference (only one ref filters `d_moy`)
     - `LEFT JOIN` with filter in `ON` clause rather than top-level `WHERE`
     - reference inside a `SubLink` (`direct_refs < cterefcount`)
     - sibling CTE reference inside CTE body (`ctelevelsup` protection)
     - explicit `AS MATERIALIZED` / `AS NOT MATERIALIZED`
     - volatile function inside CTE body
     - bare single-table pass-through CTE (no join/agg/subquery/setop)
     - `numeric` distinct scales (`1.0` vs `1.00`) and non-deterministic ICU
       collation preserve exact representations.
  7. Lakehouse producers (fork build): under `dynamic` statistics a pushed
     restriction reaches the base scan only when every referenced column's
     PostgreSQL type covers its Iceberg field's type (`decimal(p, s)` needs
     the field's own scale and at least its precision); otherwise the filter
     stays above the producer and the scan's conversion error is preserved.
     A cached plan that outlives an Iceberg int -> long promotion drops the
     pushed restriction at the scan (the plan's local quals keep the rows
     exact) and raises what the fresh plan raises.
"""
import json
import os
import subprocess
import sys
import threading
import time
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import (  # noqa: E402
    MANIFEST_LIST_SCHEMA,
    MANIFEST_SCHEMA,
    manifest_with_bounds,
    write_avro,
)
from publication_fixture import sql  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

PSQL = [os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose"]


class PsqlSession:
    """A psql process that stays open across calls; every call ends with a
    marker row, so its output is complete when it returns.  Errors do not
    stop the session; they are read from `errors()`."""

    def __init__(self, db):
        self.proc = subprocess.Popen(
            [PSQL[0], "-XqAt", "-v", "ON_ERROR_STOP=0", "-v", "VERBOSITY=verbose", "-d", db],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
        self.err = []
        self.n = 0
        self.reader = threading.Thread(target=self._drain, daemon=True)
        self.reader.start()

    def _drain(self):
        for line in self.proc.stderr:
            self.err.append(line.rstrip("\n"))

    def run(self, statements):
        """Run `statements`; return their output rows once psql has also
        written everything they printed to stderr (a `\\warn` marker follows
        them there), so `self.err` is complete when this returns."""
        self.n += 1
        marker = f"__lakehouse_marker_{self.n}__"
        warned = f"__lakehouse_warned_{self.n}__"
        self.proc.stdin.write(statements.rstrip(";") + f";\nSELECT '{marker}';\n\\warn {warned}\n")
        self.proc.stdin.flush()
        out = []
        while True:
            line = self.proc.stdout.readline()
            if line == "":
                raise RuntimeError(f"psql session ended early: {self.err}")
            if line.rstrip("\n") == marker:
                break
            out.append(line.rstrip("\n"))
        for _ in range(2000):
            if warned in self.err:
                return out
            time.sleep(0.005)
        raise RuntimeError(f"psql did not report {warned}: {self.err}")

    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=20)


def build_promotion_table(directory: Path, location: str, table_uuid, big: int, *, previous_name=None):
    """A two-file Iceberg table whose second snapshot promotes `v` from int
    to long: the promoted file holds `big` in a row group of its own, so a
    restriction on `id` prunes exactly the rows whose conversion can fail."""
    directory.mkdir(parents=True, exist_ok=True)
    ids = [0, 1, 2, 3, 4]

    def write_file(name, ids, v_name, v_phys, values):
        fields = [pa.field("id", pa.int32(), metadata={"PARQUET:field_id": "1"}),
                  pa.field(v_name, v_phys, metadata={"PARQUET:field_id": "2"})]
        table = pa.Table.from_arrays([pa.array(ids, type=pa.int32()), pa.array(values, type=v_phys)],
                                     schema=pa.schema(fields))
        path = directory / name
        pq.write_table(table, path, row_group_size=3)
        return path

    initial_ids = ids if previous_name is None else [8, 9, 10, 11, 12]
    part0 = write_file("part-0.parquet", initial_ids, previous_name or "v", pa.int32(), [1, 2, 5, 3, 3])
    latest_type = pa.int64() if previous_name is None else pa.int32()
    part1 = write_file("part-1.parquet", ids, "v", latest_type, [1, 2, 5, big, 3])
    schema_v0 = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": False, "type": "int"},
        {"id": 2, "name": previous_name or "v", "required": False, "type": "int"}]}
    schema_v1 = {"type": "struct", "schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": False, "type": "int"},
        {"id": 2, "name": "v", "required": False, "type": "long" if previous_name is None else "int"}]}

    def manifest(name, schema, file_path, snapshot_id, file_ids):
        path = directory / name
        write_avro(path, manifest_with_bounds(), {
            "schema": json.dumps(schema), "schema-id": str(schema["schema-id"]),
            "partition-spec": "[]", "partition-spec-id": "0", "format-version": "2", "content": "data",
        }, [{
            "status": 1, "snapshot_id": snapshot_id, "sequence_number": snapshot_id,
            "file_sequence_number": snapshot_id,
            "data_file": {"content": 0, "file_path": f"{location}/{file_path.name}", "file_format": "PARQUET",
                          "partition": {}, "record_count": 5, "file_size_in_bytes": file_path.stat().st_size,
                          "lower_bounds": [{"key": 1, "value": min(file_ids).to_bytes(4, "little", signed=True)}],
                          "upper_bounds": [{"key": 1, "value": max(file_ids).to_bytes(4, "little", signed=True)}]},
        }])
        return path

    m1 = manifest("data.avro", schema_v0, part0, 1, initial_ids)
    m2 = manifest("data2.avro", schema_v1, part1, 2, ids)

    def manifest_entry(manifest_path, snapshot_id, added):
        return {
            "manifest_path": f"{location}/{manifest_path.name}", "manifest_length": manifest_path.stat().st_size,
            "partition_spec_id": 0, "content": 0, "sequence_number": snapshot_id,
            "min_sequence_number": snapshot_id, "added_snapshot_id": snapshot_id,
            "added_files_count": 1 if added else 0, "existing_files_count": 0 if added else 1,
            "deleted_files_count": 0, "added_rows_count": 5 if added else 0,
            "existing_rows_count": 0 if added else 5, "deleted_rows_count": 0,
        }
    write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "1", "format-version": "2",
    }, [manifest_entry(m1, 1, True)])
    # The second snapshot appends a file: both manifests are live in it.
    write_avro(directory / "snap2.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "2", "parent-snapshot-id": "1", "sequence-number": "2", "format-version": "2",
    }, [manifest_entry(m1, 1, False), manifest_entry(m2, 2, True)])
    base = {"format-version": 2, "table-uuid": str(table_uuid), "location": location, "last-column-id": 2,
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}]}
    snapshot1 = {"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1700000000000,
                 "manifest-list": f"{location}/snap.avro", "summary": {"operation": "append"}, "schema-id": 0}
    (directory / "metadata.json").write_text(json.dumps(dict(
        base, **{"last-sequence-number": 1, "last-updated-ms": 1700000000000, "current-schema-id": 0,
                 "schemas": [schema_v0], "current-snapshot-id": 1, "snapshots": [snapshot1]})))
    (directory / "metadata2.json").write_text(json.dumps(dict(
        base, **{"last-sequence-number": 2, "last-updated-ms": 1700000001000, "current-schema-id": 1,
                 "schemas": [schema_v0, schema_v1], "current-snapshot-id": 2, "snapshots": [
                     snapshot1, {"snapshot-id": 2, "sequence-number": 2, "timestamp-ms": 1700000001000,
                                 "manifest-list": f"{location}/snap2.avro", "summary": {"operation": "append"},
                                 "schema-id": 1}]})))


INT_FIELD = (pa.int32(), "int")
LONG_FIELD = (pa.int64(), "long")
TIME_FIELD = (pa.time64("us"), "time")
STRING_FIELD = (pa.string(), "string")


def build_primitive_table(directory: Path, location: str, table_uuid, fields, *, legacy=False, row_group_size=64):
    """A one-file Iceberg table: `fields` is a list of
    `(name, values, (Arrow type, Iceberg type))` in schema order."""
    directory.mkdir(parents=True, exist_ok=True)
    rows = len(fields[0][1])
    schema = pa.schema([pa.field(name, kind[0], metadata=None if legacy else {"PARQUET:field_id": str(i + 1)})
                        for i, (name, _, kind) in enumerate(fields)])
    table = pa.Table.from_arrays([pa.array(values, type=kind[0]) for _, values, kind in fields], schema=schema)
    data_path = directory / "part-0.parquet"
    pq.write_table(table, data_path, row_group_size=row_group_size)
    ice_schema = {"type": "struct", "schema-id": 0, "fields": [
        {"id": i + 1, "name": name, "required": False, "type": kind[1]}
        for i, (name, _, kind) in enumerate(fields)]}
    manifest_path = directory / "data.avro"
    write_avro(manifest_path, MANIFEST_SCHEMA, {
        "schema": json.dumps(ice_schema), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "data",
    }, [{
        "status": 1, "snapshot_id": 1, "sequence_number": 1, "file_sequence_number": 1,
        "data_file": {"content": 0, "file_path": f"{location}/part-0.parquet", "file_format": "PARQUET",
                      "partition": {}, "record_count": rows, "file_size_in_bytes": data_path.stat().st_size},
    }])
    write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "1", "format-version": "2",
    }, [{
        "manifest_path": f"{location}/data.avro", "manifest_length": manifest_path.stat().st_size,
        "partition_spec_id": 0, "content": 0, "sequence_number": 1, "min_sequence_number": 1,
        "added_snapshot_id": 1, "added_files_count": 1, "existing_files_count": 0,
        "deleted_files_count": 0, "added_rows_count": rows, "existing_rows_count": 0, "deleted_rows_count": 0,
    }])
    (directory / "metadata.json").write_text(json.dumps({
        "format-version": 2, "table-uuid": str(table_uuid), "location": location,
        "last-sequence-number": 1, "last-updated-ms": 1700000000000, "last-column-id": len(fields),
        "current-schema-id": 0, "schemas": [ice_schema],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
        "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}],
        "current-snapshot-id": 1,
        "snapshots": [{"snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1700000000000,
                       "manifest-list": f"{location}/snap.avro", "summary": {"operation": "append"},
                       "schema-id": 0}],
    }))


def psql_both(db, statements):
    r = subprocess.run(PSQL + ["-d", db], input=statements,
                       capture_output=True, text=True, timeout=35,
                       env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    if r.returncode:
        raise RuntimeError(r.stderr)
    return r.stdout.strip(), r.stderr


SETUP = """
CREATE TABLE dd (d_date_sk int, d_year int, d_moy int);
INSERT INTO dd SELECT m * 10 + d, 2000, m
FROM generate_series(1, 12) m, generate_series(1, 5) d;

CREATE TABLE wh (w_warehouse_sk int, w_warehouse_name text);
INSERT INTO wh VALUES (1, 'East'), (2, 'West');

CREATE TABLE it (i_item_sk int);
INSERT INTO it SELECT g FROM generate_series(1, 10) g;

CREATE TABLE inv_fact (inv_date_sk int, inv_warehouse_sk int, inv_item_sk int, qty int);
INSERT INTO inv_fact
SELECT d.d_date_sk, w.w_warehouse_sk, i.i_item_sk,
       CASE WHEN (d.d_date_sk % 5) = 0 THEN 100 ELSE 1 END
FROM dd d, wh w, it i;

CREATE TABLE sales_a (region text, dt date, amt int);
CREATE TABLE sales_b (region text, dt date, amt int);
INSERT INTO sales_a VALUES
    ('US', '2025-01-10', 10), ('US', '2025-01-20', 20),
    ('US', '2025-03-10', 30), ('EU', '2025-02-15', 40),
    ('APAC', '2025-04-01', 50);
INSERT INTO sales_b VALUES
    ('US', '2025-01-15', 5), ('EU', '2025-03-12', 15),
    ('APAC', '2025-05-01', 25);

CREATE SEQUENCE pd_seq;
"""


def psql_run(db, statements):
    return subprocess.run(PSQL + ["-d", db], input=statements,
                          capture_output=True, text=True, timeout=35,
                          env=dict(os.environ, PGCONNECT_TIMEOUT="5"))


def ab_error_check(db, label, query, expected_err, expected_sqlstate=None, *, expect_filter=False):
    prefix_off = "SET lakehouse.cte_pivot = off; SET lakehouse.cte_predicate_pushdown = off;\n"
    prefix_on = ("SET client_min_messages = debug1;\n"
                 "SET lakehouse.cte_pivot = off; SET lakehouse.cte_predicate_pushdown = on;\n")
    r_off = psql_run(db, prefix_off + query)
    r_on = psql_run(db, prefix_on + query)
    assert r_off.returncode != 0 and expected_err in r_off.stderr, (
        f"{label}: expected off error {expected_err!r}, got rc={r_off.returncode} err={r_off.stderr!r}")
    assert r_on.returncode != 0 and expected_err in r_on.stderr, (
        f"{label}: pushdown suppressed error {expected_err!r}! rc={r_on.returncode} out={r_on.stdout!r} err={r_on.stderr!r}")
    if expected_sqlstate:
        needle = f"ERROR:  {expected_sqlstate}:"
        assert needle in r_off.stderr and needle in r_on.stderr, (
            f"{label}: expected SQLSTATE {expected_sqlstate!r}, off={r_off.stderr!r} on={r_on.stderr!r}")
    applied = "cte-pred-pushdown: pushed" in r_on.stderr
    assert applied == expect_filter, (
        f"{label}: expected filter={expect_filter} before error, got: {r_on.stderr!r}")


def plan_block(plan_text, needle):
    """The lines of the first plan node whose line holds `needle`, up to the
    next line indented no deeper than that node."""
    lines = plan_text.splitlines()
    for i, line in enumerate(lines):
        if needle in line:
            depth = len(line) - len(line.lstrip(" "))
            block = [line.strip()]
            for later in lines[i + 1:]:
                if later.strip() and len(later) - len(later.lstrip(" ")) <= depth:
                    break
                block.append(later.strip())
            return "\n".join(block)
    return ""


def ab_check(db, label, query, expect_push, explain_must_contain=None):
    prefix_off = "SET lakehouse.cte_pivot = off; SET lakehouse.cte_predicate_pushdown = off;\n"
    prefix_on = ("SET client_min_messages = debug1;\n"
                 "SET lakehouse.cte_pivot = off; SET lakehouse.cte_predicate_pushdown = on;\n")
    out_off, _ = psql_both(db, prefix_off + query)
    out_on, err_on = psql_both(db, prefix_on + query)
    assert out_on == out_off, f"{label}: A/B mismatch ({out_on!r} vs {out_off!r})"
    pushed = "cte-pred-pushdown: pushed" in err_on
    if expect_push:
        assert pushed, f"{label}: expected pushdown receipt, got: {err_on!r}"
        if explain_must_contain:
            plan, _ = psql_both(db, prefix_on + "EXPLAIN (COSTS OFF) " + query)
            for needle in explain_must_contain:
                assert needle in plan, f"{label}: missing {needle!r} in plan:\n{plan}"
    else:
        assert not pushed, f"{label}: expected decline, got: {err_on!r}"
    return out_on


class CatalogObjects(dict):
    """Change a fixture's catalog response after serving one LOAD."""
    switch_after_load = None

    def __getitem__(self, key):
        data = super().__getitem__(key)
        if self.switch_after_load is not None and key == self.switch_after_load[0]:
            self[key] = self.switch_after_load[1]
            self.switch_after_load = None
        return data


def check_lakehouse_scan_boundary(db):
    decimal = import_module("fdw-decimal-virtual-slot-check")
    location = f"s3://warehouse/{db}"
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        # The overflow sits in a separate row group. A foreign-side filter
        # can prune it before PostgreSQL converts the narrower numeric.
        decimal.build_decimal_table(directory, location, uuid4(), rows=4, row_group_size=3)
        objects = CatalogObjects({f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()})
        objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
        objects[f"/v1/enrolled/namespaces/{db}/tables/dec"] = json.dumps({
            "metadata-location": f"{location}/metadata.json",
            "metadata": json.loads((directory / "metadata.json").read_bytes()),
        }).encode()
        with decimal.revocable_origins(objects) as (endpoint, calls, _):
            sql(db, f"""
                CREATE SERVER decimal_catalog FOREIGN DATA WRAPPER lakehouse_fdw
                    OPTIONS (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER decimal_catalog
                    OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                CREATE FOREIGN TABLE dec_overflow(id int, price7 numeric(5,2))
                    SERVER decimal_catalog OPTIONS (table '{db}.dec');
                CREATE FOREIGN TABLE dec_exact(id int, price7 numeric(7,2))
                    SERVER decimal_catalog OPTIONS (table '{db}.dec');
                CREATE FOREIGN TABLE dec_narrow_id(id smallint, price7 numeric(7,2))
                    SERVER decimal_catalog OPTIONS (table '{db}.dec');
                CREATE FOREIGN TABLE dec_rescale(id int, price7 numeric(7,4))
                    SERVER decimal_catalog OPTIONS (table '{db}.dec');
                CREATE FOREIGN TABLE dec_varchar(id int, label varchar(4))
                    SERVER decimal_catalog OPTIONS (table '{db}.dec');
                CREATE FOREIGN TABLE dec_missing(id int, price7 numeric(7,2))
                    SERVER decimal_catalog OPTIONS (table '{db}.no_such_table');
            """)
            settings = "SET lakehouse.stats_source=recorded; SET max_parallel_workers_per_gather=0;"
            query = """
                WITH c AS (SELECT id, price7 FROM (SELECT id, price7 FROM dec_overflow) s)
                SELECT a.price7, b.price7 FROM c a, c b WHERE a.id=1 AND b.id=2;
            """
            ab_error_check(db, "lakehouse row conversion", settings + query, "numeric field overflow",
                           "22003", expect_filter=True)
            # The same producer can answer a count from the manifest without
            # converting any values. A filter above it must preserve that path.
            count_query = """
                WITH c AS (SELECT count(*) AS n FROM dec_overflow)
                SELECT a.n,b.n FROM c a,c b WHERE a.n=4 AND b.n=4;
            """
            assert ab_check(db, "native count across conversion boundary", settings + count_query,
                            expect_push=True) == "4|4"
            count_plan, _ = psql_both(db, settings + """
                SET lakehouse.cte_pivot=off;
                SET lakehouse.cte_predicate_pushdown=on;
                EXPLAIN (COSTS OFF)
            """ + count_query)
            assert "Lakehouse count: resolved on demand" in count_plan, count_plan
            plan, _ = psql_both(db, settings + """
                SET lakehouse.cte_pivot=off;
                SET lakehouse.cte_predicate_pushdown=on;
                EXPLAIN (COSTS OFF)
            """ + query.replace("dec_overflow", "dec_exact"))
            assert "Subquery Scan on lh_cte_f" in plan and "Filter: (lh_cte_f.id = ANY" in plan, plan

            # `dynamic` statistics read the table's Iceberg schema while
            # planning.  When every referenced column's PostgreSQL type covers
            # its field type, a pushed restriction can prune nothing that would
            # have failed to convert, so the shared filter reaches the base
            # scan.  A narrower numeric, a narrower integer, and a cycle without
            # the schema (recorded) keep the filter above the producer.
            dynamic = "SET lakehouse.stats_source=dynamic; SET max_parallel_workers_per_gather=0;"

            def scan_plan(tbl, cols="id, price7", out_col="price7"):
                stmt = query.replace("id, price7", cols).replace("a.price7, b.price7", f"a.{out_col}, b.{out_col}")
                stmt_out, _ = psql_both(db, dynamic + """
                    SET lakehouse.cte_pivot=off;
                    SET lakehouse.cte_predicate_pushdown=on;
                    EXPLAIN (COSTS OFF)
                """ + stmt.replace("dec_overflow", tbl))
                return stmt_out

            assert ab_check(db, "exact lakehouse scan dynamic pushdown",
                            dynamic + query.replace("dec_overflow", "dec_exact"),
                            expect_push=True) == "0.00|-0.01"
            exact_plan = scan_plan("dec_exact")
            assert "Subquery Scan on lh_cte_f" not in exact_plan and \
                "Foreign Scan on dec_exact" in exact_plan and \
                "Filter: (id = ANY ('{1,2}'::integer[]))" in exact_plan, (
                "exact lakehouse scan dynamic pushdown: the shared filter must reach the base scan", exact_plan)
            exact_analyzed, _ = psql_both(db, dynamic + """
                SET lakehouse.cte_pivot=off;
                SET lakehouse.cte_predicate_pushdown=on;
                SET lakehouse.rowgroup_pruning=on;
                EXPLAIN (ANALYZE, COSTS OFF)
            """ + query.replace("dec_overflow", "dec_exact"))
            assert "Iceberg row groups pruned: 1" in exact_analyzed, exact_analyzed
            # An owner-privilege view reads the foreign table under the
            # view owner. Dynamic statistics use the current role's mapping.
            viewer = db + "_viewer"
            sql(db, f"CREATE ROLE {viewer}")
            try:
                sql(db, f"""
                    CREATE VIEW owner_view AS SELECT * FROM dec_exact;
                    GRANT SELECT ON owner_view TO {viewer};
                    CREATE USER MAPPING FOR {viewer} SERVER decimal_catalog
                        OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """)
                through_view = query.replace("dec_overflow", "owner_view")
                view_settings = f"SET ROLE {viewer}; " + dynamic
                assert ab_check(db, "owner-privilege view preserves rows", view_settings + through_view,
                                expect_push=True) == "0.00|-0.01"
                view_plan, _ = psql_both(db, view_settings + """
                    SET lakehouse.cte_pivot=off;
                    SET lakehouse.cte_predicate_pushdown=on;
                    EXPLAIN (COSTS OFF)
                """ + through_view)
                assert "Subquery Scan on lh_cte_f" in view_plan, view_plan
            finally:
                sql(db, f"""
                    DROP USER MAPPING IF EXISTS FOR {viewer} SERVER decimal_catalog;
                    DROP OWNED BY {viewer};
                    DROP ROLE {viewer};
                """)
            singleton, _ = psql_both(db, dynamic + """
                SET lakehouse.cte_pivot=off;
                SET lakehouse.cte_predicate_pushdown=on;
                SET lakehouse.rowgroup_pruning=on;
                EXPLAIN (ANALYZE, COSTS OFF)
            """ + query.replace("dec_overflow", "dec_exact").replace("b.id=2", "b.id=1"))
            assert "Iceberg row groups pruned: 1" in singleton, singleton
            assert "Rows Removed by Filter: 2" in plan_block(singleton, "Foreign Scan on dec_exact"), singleton
            ab_error_check(db, "narrow numeric lakehouse scan dynamic keeps conversion",
                           dynamic + query, "numeric field overflow", "22003", expect_filter=True)
            fenced = scan_plan("dec_overflow")
            assert "Subquery Scan on lh_cte_f" in fenced and "Filter: (lh_cte_f.id = ANY" in fenced, (
                "narrow numeric lakehouse scan dynamic keeps conversion: the filter must stay above the producer", fenced)
            # int -> smallint cannot be proven total; the values here fit, so the
            # pin is the plan: the shared filter stays above the producer.
            assert ab_check(db, "narrow integer lakehouse scan dynamic stays fenced",
                            dynamic + query.replace("dec_overflow", "dec_narrow_id"),
                            expect_push=True) == "0.00|-0.01"
            fenced = scan_plan("dec_narrow_id")
            assert "Subquery Scan on lh_cte_f" in fenced and "Filter: (lh_cte_f.id = ANY" in fenced, (
                "narrow integer lakehouse scan dynamic stays fenced: the filter must stay above the producer", fenced)
            # A bounded varchar over a string field, and a table whose statistics
            # cannot be read (no schema in the cycle), are not proven exact.
            for tbl, cols, out_col, label in (("dec_varchar", "id, label", "label", "bounded varchar"),
                                             ("dec_missing", "id, price7", "price7", "statistics unavailable")):
                fenced = scan_plan(tbl, cols, out_col)
                assert "Subquery Scan on lh_cte_f" in fenced and "Filter: (lh_cte_f.id = ANY" in fenced, (
                    f"{label} lakehouse scan dynamic stays fenced: the filter must stay above the producer", fenced)
            # A scan whose every column is exact still converts nothing when it
            # only counts, and the manifest path stays available.
            assert ab_check(db, "exact manifest count dynamic", dynamic + count_query.replace("dec_overflow", "dec_exact"),
                            expect_push=True) == "4|4"
            # A declared numeric rescales to its own scale before it checks the
            # precision: decimal(7,2) -99999.99 needs 9 digits as numeric(7,4).
            # Matching precision with another scale is not a proof.
            ab_error_check(db, "rescaled numeric lakehouse scan dynamic keeps conversion",
                           dynamic + query.replace("dec_overflow", "dec_rescale"),
                           "numeric field overflow", "22003", expect_filter=True)
            fenced = scan_plan("dec_rescale")
            assert "Subquery Scan on lh_cte_f" in fenced and "Filter: (lh_cte_f.id = ANY" in fenced, (
                "rescaled numeric lakehouse scan dynamic keeps conversion: the filter must stay above the producer",
                fenced)

            # Duplicate field names make the proof ambiguous. The scan also
            # cannot re-check a proof whose attribute name contains the proof's
            # separators. Both cases keep the filter above the producer.
            for name, fields in (("dup", [("id", [9, 1, 2, 5, 3], LONG_FIELD), ("id", [0, 1, 2, 3, 4], INT_FIELD),
                                        ("v", [9, 1, 2, 5, 3], INT_FIELD)]),
                                 ("punct", [("id", [0, 1, 2, 3, 4], INT_FIELD), ("i;d", [9, 1, 2, 5, 3], INT_FIELD)]),
                                 ("casev", [("ID", [3, 1, 2, 3000000000, 4], LONG_FIELD), ("id", [0, 1, 2, 3, 4], INT_FIELD),
                                           ("v", [9, 1, 2, 5, 3], INT_FIELD)])):
                build_primitive_table(directory / name, f"{location}/{name}", uuid4(), fields)

            build_primitive_table(directory / "clock", f"{location}/clock", uuid4(), [
                ("id", [0, 1, 2], INT_FIELD),
                ("v", [0, 900000, 86399999999], TIME_FIELD),
            ])

            build_primitive_table(directory / "text_nul", f"{location}/text_nul", uuid4(), [
                ("id", [0, 1, 2, 3], INT_FIELD),
                ("v", ["a", "b", "c", "contains\x00NUL"], STRING_FIELD),
            ], row_group_size=3)

            # A cached plan outlives a schema promotion.  The proof a pushed
            # restriction was planned under is checked against the schema of
            # the session the scan opens: once `v` is promoted int -> long,
            # the stale generic plan reads without the pushed restriction and
            # raises what a fresh statement raises, and a plan whose promoted
            # values fit keeps its rows.
            for name, big in (("race", 3000000000), ("race_fit", 7)):
                build_promotion_table(directory / name, f"{location}/{name}", uuid4(), big)
            build_promotion_table(directory / "renamed", f"{location}/renamed", uuid4(), 7,
                                  previous_name="v_old")
            # Old name-mapped Parquet can still expose the dropped long
            # field under the re-added int column's name.
            legacy_dir = directory / "legacy"
            build_primitive_table(legacy_dir, f"{location}/legacy", uuid4(), [
                ("id", [0, 1, 2, 3, 4], INT_FIELD),
                ("v", [10, 11, 12, 3000000000, 14], LONG_FIELD),
            ], legacy=True, row_group_size=3)
            legacy_metadata = legacy_dir / "metadata.json"
            legacy = json.loads(legacy_metadata.read_text())
            legacy.update({"last-column-id": 3, "current-schema-id": 1,
                           "last-updated-ms": 1700000001000})
            legacy["schemas"].append({"type": "struct", "schema-id": 1, "fields": [
                legacy["schemas"][0]["fields"][0],
                {"id": 3, "name": "v", "required": False, "type": "int"},
            ]})
            legacy["properties"] = {"schema.name-mapping.default": json.dumps([
                {"field-id": 1, "names": ["id"]},
                {"field-id": 2, "names": ["v"]},
            ])}
            legacy_metadata.write_text(json.dumps(legacy))
            # Rollback changes the current snapshot without changing the table schema.
            rolled_back = json.loads((directory / "race_fit" / "metadata2.json").read_text())
            rolled_back["current-snapshot-id"] = 1
            (directory / "race_fit" / "rollback.json").write_text(json.dumps(rolled_back))
            for path in directory.rglob("*"):
                if path.is_file():
                    objects[f"/warehouse/{db}/{path.relative_to(directory)}"] = path.read_bytes()

            def table_answer(name, meta="metadata.json"):
                return json.dumps({"metadata-location": f"{location}/{name}/{meta}",
                                   "metadata": json.loads((directory / name / meta).read_bytes())}).encode()
            for name in ("dup", "punct", "casev", "race", "race_fit", "legacy", "clock", "text_nul"):
                objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = table_answer(name)
            objects[f"/v1/enrolled/namespaces/{db}/tables/renamed"] = table_answer("renamed", "metadata2.json")
            sql(db, f"""
                CREATE FOREIGN TABLE text_nul(id int, v text) SERVER decimal_catalog OPTIONS (table '{db}.text_nul');
                CREATE FOREIGN TABLE clock_exact(id int, v time(6)) SERVER decimal_catalog OPTIONS (table '{db}.clock');
                CREATE FOREIGN TABLE clock_rounded(id int, v time(0)) SERVER decimal_catalog OPTIONS (table '{db}.clock');
                CREATE FOREIGN TABLE legacy(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.legacy');
                CREATE FOREIGN TABLE renamed(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.renamed');
                CREATE FOREIGN TABLE dup(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.dup');
                CREATE FOREIGN TABLE punct(id int, "i;d" int) SERVER decimal_catalog OPTIONS (table '{db}.punct');
                CREATE FOREIGN TABLE casev(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.casev');
                CREATE FOREIGN TABLE race(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.race');
                CREATE FOREIGN TABLE race_fit(id int, v int) SERVER decimal_catalog OPTIONS (table '{db}.race_fit');
                CREATE FOREIGN TABLE race_checked(id int CHECK (id >= 0), v int)
                    SERVER decimal_catalog OPTIONS (table '{db}.race');
            """)
            for tbl, cols, out_col, label, want in (("dup", "id, v", "v", "twice-named attribute", "1|2"),
                                                    ("punct", 'id, "i;d"', '"i;d"', "separator in attribute name", "1|2")):
                assert ab_check(db, f"{label} lakehouse scan dynamic stays fenced",
                                dynamic + query.replace("id, price7", cols)
                                .replace("a.price7, b.price7", f"a.{out_col}, b.{out_col}")
                                .replace("dec_overflow", tbl),
                                expect_push=True) == want, label
                fenced = scan_plan(tbl, cols, out_col)
                assert "Subquery Scan on lh_cte_f" in fenced and "Filter: (lh_cte_f.id = ANY" in fenced, (
                    f"{label} lakehouse scan dynamic stays fenced: the filter must stay above the producer", fenced)
            # A name matches exactly, in the proof and in the scan's re-check
            # alike: beside `id`, a field `ID` (holding a value `integer`
            # cannot take) leaves the attribute proven, the scan reads `id`,
            # and the re-check agrees with the plan, so nothing is reopened.
            case_query = query.replace("id, price7", "id, v").replace("a.price7, b.price7", "a.v, b.v").replace("dec_overflow", "casev")
            assert ab_check(db, "case-variant field lakehouse scan dynamic pushdown", dynamic + case_query,
                            expect_push=True) == "1|2"
            case_plan = scan_plan("casev", "id, v", "v")
            assert "Subquery Scan on lh_cte_f" not in case_plan and "Filter: (id = ANY" in case_plan, (
                "case-variant field lakehouse scan dynamic pushdown: the filter must reach the base scan", case_plan)
            analyzed, _ = psql_both(db, dynamic + """
                SET lakehouse.cte_pivot=off;
                SET lakehouse.cte_predicate_pushdown=on;
                EXPLAIN (ANALYZE, COSTS OFF)
            """ + case_query)
            assert "Lakehouse exact-scan schema changed" not in analyzed, (
                "case-variant field lakehouse scan dynamic pushdown: the scan's re-check must agree with the plan", analyzed)
            ab_error_check(db, "Iceberg string with NUL keeps conversion",
                           dynamic + case_query.replace("casev", "text_nul"),
                           "interior NUL", "22000", expect_filter=True)
            fenced_text = scan_plan("text_nul", "id, v", "v")
            assert "Subquery Scan on lh_cte_f" in fenced_text, fenced_text
            clock_query = case_query.replace("casev", "clock_rounded")
            assert ab_check(db, "rounded time stays fenced", dynamic + clock_query,
                            expect_push=True) == "00:00:01|24:00:00"
            clock_rounded = scan_plan("clock_rounded", "id, v", "v")
            assert "Subquery Scan on lh_cte_f" in clock_rounded, clock_rounded
            clock_exact = scan_plan("clock_exact", "id, v", "v")
            assert "Subquery Scan on lh_cte_f" not in clock_exact and "Foreign Scan on clock_exact" in clock_exact, clock_exact
            prepared = (dynamic + " SET lakehouse.cte_pivot=off; SET lakehouse.cte_predicate_pushdown=on;"
                        " SET plan_cache_mode=force_generic_plan;")
            race_key = f"/v1/enrolled/namespaces/{db}/tables/race"
            fit_key = f"/v1/enrolled/namespaces/{db}/tables/race_fit"
            race_query = ("WITH c AS (SELECT id, v FROM (SELECT id, v FROM race) s)"
                          " SELECT count(*) FROM c a, c b WHERE a.id=1 AND b.id=2;")
            fit_query = race_query.replace("FROM race)", "FROM race_fit)")
            rename_query = race_query.replace("FROM race)", "FROM renamed)")
            ab_error_check(db, "renamed file column remains visible", dynamic + rename_query,
                           'is written as "v_old"', "58030", expect_filter=True)
            legacy_query = race_query.replace("FROM race)", "FROM legacy)").replace("count(*)", "a.v, b.v")
            ab_error_check(db, "legacy name-mapped physical column keeps conversion",
                           dynamic + legacy_query, "is out of range for type integer", "22003", expect_filter=True)
            # The producer's own restriction is not the rewrite's: a stale
            # plan keeps pushing it, as the fresh statement does, so it
            # prunes (here: `id < 3` drops the second row group, the one
            # holding the promoted value) exactly like the fresh plan and
            # answers the same.
            body_query = ("WITH c AS (SELECT id, v FROM (SELECT id, v FROM race WHERE id < 3) s)"
                          " SELECT count(*) FROM c a, c b WHERE a.id=1 AND b.id=2;")
            # Without parameters a prepared statement keeps its cached plan
            # under every plan_cache_mode (only parameter values trigger a
            # plan per execution): force_custom_plan must answer the same.
            per_exec = prepared.replace("force_generic_plan", "force_custom_plan")
            sess = PsqlSession(db)
            custom = PsqlSession(db)
            try:
                # the sessions read the catalog's new answers at once: no
                # table answers kept (spec 23 §4)
                for session in (sess, custom):
                    assert session.run("SET lakehouse.catalog_table_ttl_sec = 0;") == []
                assert custom.run(per_exec + f"PREPARE cc AS {race_query}; PREPARE cd AS {body_query};"
                                        " EXECUTE cc; EXECUTE cd;") == ["1", "1"], "promotion: cached plan under force_custom_plan, schema 0"
                # Each join strategy can skip an input. Once the inner table
                # promotes v, an empty filtered outer scan must not hide 22003.
                joins = (
                    ("nested", "l.id <= r.id",
                     "SET enable_hashjoin=off; SET enable_mergejoin=off;", "Nested Loop"),
                    ("hashed", "l.id = r.id",
                     "SET enable_nestloop=off; SET enable_mergejoin=off;", "Hash"),
                    ("merged", "l.id = r.id",
                     "SET enable_nestloop=off; SET enable_hashjoin=off;", "Merge"),
                )
                join_queries = {
                    "values_join": (
                        "WITH c AS (SELECT l.id, r.v FROM (VALUES (0), (1)) l(id)"
                        " LEFT JOIN race r ON l.id <= r.id)"
                        " SELECT count(*) FROM c a, c b WHERE a.id >= 9 AND b.id >= 9;",
                        "",
                    ),
                }
                values_query, _ = join_queries["values_join"]
                assert sess.run(prepared + f" PREPARE values_join AS {values_query}; EXECUTE values_join;") == ["0"]
                values_plan = "\n".join(sess.run("EXPLAIN (COSTS OFF) EXECUTE values_join;"))
                assert "Values Scan" in values_plan and "Foreign Scan on race" in values_plan, values_plan
                for label, condition, settings, node in joins:
                    q = (f"WITH c AS (SELECT l.id, r.v FROM casev l LEFT JOIN race r ON {condition})"
                         " SELECT count(*) FROM c a, c b WHERE a.id >= 9 AND b.id >= 9;")
                    join_queries[label] = (q, settings)
                    assert sess.run(settings + f" PREPARE {label} AS {q} EXECUTE {label};") == ["0"]
                    explained = "\n".join(sess.run(f"EXPLAIN (COSTS OFF) EXECUTE {label};"))
                    assert node in plan_block(explained, "CTE c"), explained
                    assert "Subquery Scan on lh_cte_f" in explained and \
                        "Filter: (lh_cte_f.id >= 9)" in explained, explained
                    assert "Filter:" not in plan_block(explained, "Foreign Scan on casev"), explained
                    assert sess.run("RESET enable_nestloop; RESET enable_hashjoin; RESET enable_mergejoin;") == []
                assert sess.run(prepared + f"PREPARE pr AS {race_query}; PREPARE pf AS {fit_query};"
                                        f" PREPARE pb AS {body_query};"
                                        " EXECUTE pr; EXECUTE pf; EXECUTE pb;") == ["1", "1", "1"], "promotion: plan under schema 0"
                assert sess.run("SET lakehouse.cte_predicate_pushdown=off;"
                                f" PREPARE unfiltered AS {fit_query}; EXECUTE unfiltered;") == ["1"]
                body_plan = "\n".join(sess.run(prepared + "EXPLAIN (COSTS OFF) EXECUTE pb;"))
                assert "Subquery Scan on lh_cte_f" in body_plan and "(id < 3)" in body_plan and \
                    "lh_cte_f.id = ANY ('{1,2}'::integer[])" in body_plan, body_plan

                # An execution-time proof is useless if plan-time deductions
                # remove the scan. Exercise an own restriction, a CHECK and
                # multiple shared predicates on aliases of the same key.
                eliminated = {
                    "own_conflict": body_query.replace("id < 3", "id = 3").replace("b.id=2", "b.id=1"),
                    "check_conflict": race_query.replace("FROM race)", "FROM race_checked)")
                    .replace("a.id=1 AND b.id=2", "a.id=-1 AND b.id=-1"),
                    "alias_conflict": (
                        "WITH c AS (SELECT id, id AS alias, v FROM (SELECT id, v FROM race) s)"
                        " SELECT count(*) FROM c a, c b WHERE a.id = 1 AND b.id = 1"
                        " AND a.alias = 2 AND b.alias = 2;"
                    ),
                }
                for label, stmt in eliminated.items():
                    assert sess.run(prepared + " SET constraint_exclusion=on;"
                                    f" PREPARE {label} AS {stmt} EXECUTE {label};") == ["0"]
                    retained = "\n".join(sess.run(f"EXPLAIN (COSTS OFF) EXECUTE {label};"))
                    assert "Foreign Scan on race" in retained and "One-Time Filter: false" not in retained, retained
                    assert sess.run("RESET constraint_exclusion;") == []
                before = "\n".join(sess.run(prepared + "EXPLAIN (ANALYZE, COSTS OFF) EXECUTE pf;"))
                assert "Lakehouse exact-scan schema changed" not in before, before
                plan = "\n".join(sess.run(prepared + "EXPLAIN (COSTS OFF) EXECUTE pr;"))
                assert "Subquery Scan on lh_cte_f" not in plan and \
                    "Filter: (id = ANY ('{1,2}'::integer[]))" in plan, (
                    "promotion: the cached plan must carry the pushed restriction", plan)

                objects[race_key] = table_answer("race", "metadata2.json")
                objects[fit_key] = table_answer("race_fit", "metadata2.json")
                sess.err.clear()
                assert sess.run("EXECUTE pr;") == [], "promotion: the stale plan must raise, not answer"
                stale = "\n".join(sess.err)
                assert "ERROR:  22003:" in stale and 'value "3000000000" is out of range for type integer' in stale, (
                    f"promotion: the stale plan must convert the promoted value, got {stale!r}", stale)
                assert sess.run("EXECUTE pf;") == ["4"], "promotion: the stale plan must keep its rows"
                # A second catalog LOAD would observe a rollback here.
                assert sess.run("SET lakehouse.reuse_scope=off;") == []
                for statement in ("unfiltered", "pf"):
                    objects[fit_key] = table_answer("race_fit", "metadata2.json")
                    objects.switch_after_load = (fit_key, table_answer("race_fit", "rollback.json"))
                    before_load = len(calls)
                    assert sess.run(f"EXECUTE {statement};") == ["4"], statement
                    assert calls[before_load:].count(("GET", fit_key)) == 1, calls[before_load:]
                objects[fit_key] = table_answer("race_fit", "metadata2.json")
                assert sess.run("RESET lakehouse.reuse_scope;") == []
                sess.err.clear()
                assert sess.run("EXECUTE pb;") == ["4"], (
                    "promotion with a producer restriction: the stale plan must answer like the fresh statement")
                assert not [e for e in sess.err if "ERROR" in e], sess.err
                changed = "\n".join(sess.run(prepared + "EXPLAIN (ANALYZE, COSTS OFF) EXECUTE pb;"))
                assert "Iceberg row groups pruned: 2" in changed, changed
                custom.err.clear()
                assert custom.run("EXECUTE cd;") == ["4"], (
                    "promotion, force_custom_plan, with a producer restriction: must answer like the fresh statement")
                assert custom.run("EXECUTE cc;") == [], (
                    "promotion, force_custom_plan: the stale plan must raise like the fresh statement")
                custom_err = "\n".join(custom.err)
                assert "ERROR:  22003:" in custom_err and 'value "3000000000" is out of range for type integer' in custom_err, (
                    f"promotion, force_custom_plan: expected the promoted value's conversion error: {custom_err!r}", custom_err)
                after = "\n".join(sess.run(prepared + "EXPLAIN (ANALYZE, COSTS OFF) EXECUTE pf;"))
                assert "Lakehouse exact-scan schema changed: true" in after, after
                for label, stmt in eliminated.items():
                    sess.err.clear()
                    assert sess.run(f"EXECUTE {label};") == [], label
                    assert "ERROR:  22003:" in "\n".join(sess.err), (label, sess.err)
                    fresh = psql_run(db, prepared + " SET constraint_exclusion=on;" + stmt)
                    assert fresh.returncode and "ERROR:  22003:" in fresh.stderr, (label, fresh.stderr)
                for label, (q, settings) in join_queries.items():
                    sess.err.clear()
                    assert sess.run(f"EXECUTE {label};") == [], label
                    assert "ERROR:  22003:" in "\n".join(sess.err), (label, sess.err)
                    r = psql_run(db, prepared + settings + q)
                    assert r.returncode != 0 and "ERROR:  22003:" in r.stderr, (
                        f"{label}: the fresh statement must raise the promoted value's error: {r.stderr!r}", r.stderr)
                # A statistics read that outlives statement_timeout must end
                # the statement: the timeout is not one of the errors the
                # cycle treats as "statistics unavailable".  Both with the
                # rewrite reading the schema and without it, and the session
                # stays usable afterwards.
                with decimal.revocable_origins(dict(objects), delay=lambda path: 0.3 if "/tables/race" in path else 0) as (slow, slow_calls, _):
                    sql(db, f"""
                        CREATE SERVER slow_cat FOREIGN DATA WRAPPER lakehouse_fdw
                            OPTIONS (endpoint '{slow}', warehouse 'smoke', s3_endpoint '{slow}');
                        CREATE USER MAPPING FOR CURRENT_USER SERVER slow_cat
                            OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                        CREATE FOREIGN TABLE race_slow(id int, v int) SERVER slow_cat OPTIONS (table '{db}.race');
                    """)
                    slow_query = race_query.replace("FROM race)", "FROM race_slow)")
                    timed = PsqlSession(db)
                    try:
                        # every statement asks the slow catalog: no table
                        # answers kept (spec 23 §4)
                        assert timed.run("SET lakehouse.catalog_table_ttl_sec = 0;") == []
                        for pushdown in ("on", "off"):
                            timed.err.clear()
                            out = timed.run(f"SET statement_timeout = '100ms'; SET lakehouse.stats_source=dynamic;"
                                            f" SET lakehouse.cte_pivot=off; SET lakehouse.cte_predicate_pushdown={pushdown};"
                                            " SET max_parallel_workers_per_gather=0;"
                                            f" EXPLAIN (COSTS OFF) {slow_query};")
                            err = "\n".join(timed.err)
                            assert out == [] and "ERROR:  57014: canceling statement due to statement timeout" in err, (
                                f"statement timeout with pushdown {pushdown}: expected 57014, got out={out!r} err={err!r}", err)
                            assert timed.run("SELECT 1;") == ["1"], f"session unusable after the timeout (pushdown {pushdown})"
                        # Compare against core planning's own catalog reads.
                        # Stock PG19 can ask its FDW for ordinary statistics
                        # before it removes the false relation. The rewrite
                        # must make no additional request for either input.
                        dead_where = slow_query.replace("FROM race_slow)", "FROM race_slow WHERE false)")
                        dead_union = (
                            "WITH c AS (SELECT id, v FROM race_slow WHERE false"
                            " UNION ALL SELECT id, v FROM (VALUES (1, 0), (2, 0)) s(id, v))"
                            " SELECT count(*) FROM c a, c b WHERE a.id=1 AND b.id=2;"
                        )
                        for statement, want in ((dead_where, "0"), (dead_union, "1")):
                            calls = {}
                            for pushdown in ("off", "on"):
                                before = len(slow_calls)
                                timed.err.clear()
                                out = timed.run(f"SET lakehouse.cte_predicate_pushdown={pushdown};"
                                                " SET statement_timeout='5s';" + statement)
                                assert out == [want] and not any("ERROR:" in e for e in timed.err), (
                                    statement, pushdown, out, timed.err)
                                calls[pushdown] = slow_calls[before:]
                            assert calls["on"] == calls["off"], (statement, calls)
                    finally:
                        timed.close()
            finally:
                sess.close()
                custom.close()
            fresh_body = psql_both(db, prepared + body_query)
            assert fresh_body[0] == "4", f"promotion: the fresh statement with a producer restriction must answer 4: {fresh_body}"
            fresh = psql_run(db, prepared + race_query)
            assert fresh.returncode != 0 and "ERROR:  22003:" in fresh.stderr and \
                'value "3000000000" is out of range for type integer' in fresh.stderr, (
                f"promotion: a fresh statement under the promoted schema must raise the same error: {fresh.stderr!r}",
                fresh.stderr)


def check_remote_error(db):
    # A local postgres_fdw server can expose a remote view whose expression
    # the local planner cannot see. The ordinary scan must preserve its error.
    host = os.getenv("PGHOST") or sql(db, "SHOW unix_socket_directories").split(",")[0].strip()
    host = host.replace("'", "''")
    port = int(os.getenv("PGPORT") or sql(db, "SHOW port"))
    sql(db, f"""
        CREATE EXTENSION postgres_fdw;
        CREATE SERVER local_mirror FOREIGN DATA WRAPPER postgres_fdw
            OPTIONS (host '{host}', port '{port}', dbname '{db}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER local_mirror;
        CREATE TABLE denominators(k int, d int);
        INSERT INTO denominators VALUES (1,2),(2,4),(3,0);
        CREATE VIEW divides AS SELECT k, 20 / d AS q FROM denominators;
        CREATE FOREIGN TABLE mirror(k int, q int) SERVER local_mirror
            OPTIONS (table_name 'divides');
    """)
    ab_error_check(db, "remote expression", """
        WITH c AS (SELECT * FROM (SELECT * FROM mirror) m)
        SELECT a.q, b.q FROM c a, c b WHERE a.k=1 AND b.k=2;
    """, "division by zero", "22012")


def check_minmax_comparator(db, *, stock):
    # varchar normally uses text_ops. A local default opclass changes the
    # function called by both MinMaxExpr variants without an explicit FuncExpr.
    extra = " UNION ALL SELECT k, NULL::varchar FROM events WHERE false" if stock else ""
    sql(db, """
        CREATE TABLE cmp_case(k int, x varchar, y varchar);
        INSERT INTO cmp_case VALUES (1,'a','b'),(2,'b','a'),(3,'x','c');
    """)
    query = f"""
        WITH c AS (SELECT k, greatest(x,y) AS g FROM (SELECT * FROM cmp_case) t{extra})
        SELECT a.g, b.g FROM c a, c b WHERE a.k=1 AND b.k=2;
    """
    assert ab_check(db, "built-in varchar comparator", query, expect_push=True) == "b|b"
    sql(db, """
        CREATE FUNCTION cmp_varchar(varchar,varchar) RETURNS int IMMUTABLE STRICT
        LANGUAGE plpgsql AS $$
        BEGIN
            IF $1::text='x' OR $2::text='x' THEN
                RAISE EXCEPTION 'cannot compare x';
            END IF;
            RETURN bttextcmp($1::text,$2::text);
        END $$;
        CREATE OPERATOR CLASS cmp_ops DEFAULT FOR TYPE varchar USING btree AS
            FUNCTION 1 cmp_varchar(varchar,varchar);
    """)
    for func in ("greatest", "least"):
        ab_error_check(db, "custom comparator " + func, query.replace("greatest", func),
                       "cannot compare x", "P0001")
    sql(db, "DROP OPERATOR CLASS cmp_ops USING btree;")


def check_group_boundaries(db, *, stock):
    # An empty UNION ALL arm gives stock a real lakehouse reference without
    # touching remote data or introducing an EXISTS into the grouping tests.
    extra = " UNION ALL SELECT k, 0::bigint FROM events WHERE false" if stock else ""
    sql(db, """
        CREATE TABLE num_t (k numeric, v int);
        INSERT INTO num_t VALUES (1.0, 10), (1.00, 20), (2.0, 30);
    """)
    derived = "(SELECT scale(k) AS s, count(*) AS n FROM num_t GROUP BY k) g"
    for label, producer in (
        ("nested grouping", f"SELECT s, max(n) AS n FROM {derived} GROUP BY s"),
        ("join equality", f"SELECT t.s, g.n FROM (VALUES (1),(2)) t(s) JOIN {derived} ON g.s=t.s"),
        ("implicit join", f"SELECT t.s, g.n FROM (VALUES (1),(2)) t(s), {derived} WHERE g.s=t.s"),
    ):
        # Compare against the unmodified plan. The representative of the
        # numeric group can have scale 1 or 2, but its count must stay intact.
        ab_check(db, label, f"""
            WITH c AS ({producer}{extra})
            SELECT sum(a.n), sum(b.n) FROM c a, c b WHERE a.s=1 AND b.s=1;
        """, expect_push=False)

    # The only group has two rows regardless of which scale represents it.
    # A wrapper equality cannot turn that count into one.
    sql(db, "CREATE TABLE alias_t(k numeric); INSERT INTO alias_t VALUES (1.00),(1.0);")
    if stock:
        sql(db, "CREATE FOREIGN TABLE events_big (k bigint) SERVER lh_srv OPTIONS (table 'ns.events');")
    extra_key = " UNION ALL SELECT k FROM events_big WHERE false" if stock else ""
    grouped = "(SELECT count(*) AS p, scale(k) AS s FROM alias_t GROUP BY k) g"
    for label, producer in (
        ("wrapper equality", f"SELECT p FROM {grouped} WHERE p=s"),
        ("nested alias equality", f"SELECT p FROM (SELECT p, s FROM {grouped}) m WHERE p=s"),
    ):
        assert ab_check(db, label, f"""
            WITH c AS ({producer}{extra_key})
            SELECT count(*) FROM c a, c b WHERE a.p=1 AND b.p=1;
        """, expect_push=False) == "0"

    # A pulled-up EXISTS can carry t.s=1 to g.s through a semi-join.
    sql(db, "CREATE TABLE keys_t(s int); INSERT INTO keys_t VALUES (1),(2),(3);")
    source = " UNION ALL SELECT k FROM events WHERE false" if stock else ""
    ab_check(db, "semi-join inference", f"""
        WITH c AS (
            SELECT s FROM (SELECT s FROM keys_t) t
            WHERE EXISTS (SELECT 1 FROM {derived} WHERE g.n=2 AND g.s=t.s){source}
        )
        SELECT count(*) FROM c a, c b WHERE a.s=1 AND b.s=1;
    """, expect_push=False)


def check_later_stages(db):
    # INTERSECT compares under nd_ci even when the enclosing UNION ALL
    # and the consumer compare under different collations.
    sql(db, """CREATE TABLE icu_aux (k text COLLATE "C");
               INSERT INTO icu_aux VALUES ('zz');""")
    ab_check(db, "internal set-operation equality", """
        WITH c AS (
            (SELECT min(k) AS k FROM icu_t WHERE v=10
             INTERSECT SELECT min(k) AS k FROM icu_t WHERE v=20)
            UNION ALL SELECT k FROM icu_aux
        )
        SELECT a.k, b.k FROM c a, c b
        WHERE a.k COLLATE "C"='Ab' AND b.k COLLATE "C"='Ab';
    """, expect_push=False)

    # Only the late result is ineligible. A separate, direct partition
    # key can still be pushed when every reference constrains it.
    win = """
        WITH c AS (
            SELECT DISTINCT ON (v) v, row_number() OVER (PARTITION BY v ORDER BY k) AS rn
            FROM num_t ORDER BY v, k
        )
        SELECT count(*) FROM c a, c b WHERE a.rn=1 AND b.rn=1
    """
    assert ab_check(db, "window before DISTINCT ON", win, expect_push=False) == "9"
    assert ab_check(db, "independent partition key", win + " AND a.v=10 AND b.v=20",
                    expect_push=True, explain_must_contain=["v = ANY"]) == "1"

    # Keep the different second-column types. This exercises UNION ALL with
    # coercion, where the planner can move a filter into a branch's HAVING.
    for label, producer, expected in (
        ("aggregate before window", """
            SELECT min(k) AS k, sum(v) OVER (PARTITION BY min(k)) AS sv
            FROM icu_t GROUP BY v
            UNION ALL SELECT min(k), v FROM icu_t WHERE false GROUP BY v
        """, "30|30"),
        ("aggregate before DISTINCT ON", """
            (SELECT DISTINCT ON (min(k)) min(k) AS k, v AS sv
             FROM icu_t GROUP BY v ORDER BY min(k), v DESC)
            UNION ALL SELECT min(k), sum(v) FROM icu_t WHERE false GROUP BY v
        """, ""),
    ):
        assert ab_check(db, label, f"""
            WITH c AS ({producer})
            SELECT a.sv, b.sv FROM c a, c b
            WHERE a.k COLLATE "C"='Ab' AND b.k COLLATE "C"='Xy';
        """, expect_push=False) == expected


def main():
    if not __debug__:
        raise RuntimeError("cte-pred-pushdown-check requires Python assertions")
    name = "ctepd_" + os.urandom(4).hex()
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        if int(sql(name, "SHOW server_version_num")) < 180000:
            # PostgreSQL 17: the rewrite is not built; only that its setting
            # is not defined.
            sql(name, "CREATE EXTENSION lakehouse")
            try:
                sql(name, "LOAD 'anvai_lake_fdw'; SHOW lakehouse.cte_predicate_pushdown")
            except RuntimeError as error:
                assert 'unrecognized configuration parameter "lakehouse.cte_predicate_pushdown"' in str(error), error
            else:
                raise AssertionError("lakehouse.cte_predicate_pushdown is defined on PostgreSQL 17")
            print("cte-pred-pushdown-check: ok (PostgreSQL 17: not built, no setting)")
            return 0
        sql(name, "CREATE EXTENSION lakehouse;\n" + SETUP)
        default_guc = sql(name, "SHOW lakehouse.cte_predicate_pushdown")
        if default_guc == "off":
            # Stock PG19 package: default is off and enabling requires a
            # lakehouse foreign table with no other FDW across all nested
            # subqueries and EXISTS sublinks.
            sql(name, """
                CREATE FUNCTION public.other_fdw_handler() RETURNS fdw_handler
                    AS '$libdir/anvai_lake_fdw', 'lakehouse_fdw_handler' LANGUAGE C STRICT;
                CREATE FOREIGN DATA WRAPPER other_fdw HANDLER public.other_fdw_handler;
                CREATE SERVER lh_srv FOREIGN DATA WRAPPER lakehouse_fdw
                    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'w');
                CREATE SERVER other_srv FOREIGN DATA WRAPPER other_fdw
                    OPTIONS (endpoint 'http://127.0.0.1:9', warehouse 'w');
                CREATE FOREIGN TABLE events (k int) SERVER lh_srv OPTIONS (table 'ns.events');
                CREATE FOREIGN TABLE other (k int) SERVER other_srv OPTIONS (table 'ns.other');
            """)
            pre = ("SET lakehouse.stats_source = recorded; "
                   "SET lakehouse.cte_predicate_pushdown = on; "
                   "SET client_min_messages = debug1;\n")
            _, err_mix = psql_both(name, pre + """
                EXPLAIN (COSTS OFF)
                WITH c AS (SELECT k FROM (SELECT k FROM events) t
                           WHERE EXISTS (SELECT 1 FROM other WHERE other.k = t.k))
                SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;
            """)
            assert "cte-pred-pushdown: pushed" not in err_mix, (
                "stock scope must decline non-lakehouse FDW inside EXISTS", err_mix)
            _, err_lh = psql_both(name, pre + """
                EXPLAIN (COSTS OFF)
                WITH c AS (SELECT k FROM (SELECT k FROM events) t
                           WHERE EXISTS (SELECT 1 FROM events e2 WHERE e2.k = t.k))
                SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;
            """)
            assert "cte-pred-pushdown: pushed" in err_lh, (
                "stock scope must admit lakehouse-only EXISTS", err_lh)
            ab_check(name, "stock local-only decline", """
                WITH c AS (SELECT d_moy FROM (SELECT d_moy FROM dd) t)
                SELECT count(*) FROM c a, c b WHERE a.d_moy=1 AND b.d_moy=2;
            """, expect_push=False)
            check_lakehouse_scan_boundary(name)
            check_minmax_comparator(name, stock=True)
            check_group_boundaries(name, stock=True)
            print("cte-pred-pushdown-check: ok (stock EXISTS scope: mixed-FDW decline + lakehouse-only push; exact lakehouse scans, cached-plan promotion)")
            return 0
        assert default_guc == "on", default_guc

        # 1a. q42 shape: nested grouped subquery inside CTE + `1 + 1` RHS.
        q42 = """
            WITH inv AS (
                SELECT w_warehouse_name, w_warehouse_sk, i_item_sk, d_moy,
                       stdev, mean, CASE mean WHEN 0 THEN NULL ELSE stdev / mean END AS cov
                FROM (
                    SELECT w.w_warehouse_name, w.w_warehouse_sk, i.i_item_sk, d.d_moy,
                           stddev_samp(f.qty) AS stdev, avg(f.qty) AS mean
                    FROM inv_fact f, it i, wh w, dd d
                    WHERE f.inv_item_sk = i.i_item_sk
                      AND f.inv_warehouse_sk = w.w_warehouse_sk
                      AND f.inv_date_sk = d.d_date_sk
                      AND d.d_year = 2000
                    GROUP BY w.w_warehouse_name, w.w_warehouse_sk, i.i_item_sk, d.d_moy
                ) foo
                WHERE CASE mean WHEN 0 THEN 0 ELSE stdev / mean END > 1
            )
            SELECT inv1.w_warehouse_sk, inv1.i_item_sk, inv1.d_moy, inv2.d_moy
            FROM inv inv1, inv inv2
            WHERE inv1.i_item_sk = inv2.i_item_sk
              AND inv1.w_warehouse_sk = inv2.w_warehouse_sk
              AND inv1.d_moy = 1
              AND inv2.d_moy = 1 + 1
            ORDER BY 1, 2;
        """
        r42 = ab_check(name, "q42", q42, expect_push=True,
                       explain_must_contain=["d_moy = ANY ('{1,2}'::integer[])"])
        assert len(r42.splitlines()) == 20, r42

        # 1c. Decline pin: an UNGUARDED division of aggregate outputs in the CTE
        # body. Filtering unused rows out of the CTE could skip that error, so
        # the wrapper must decline and keep the ordinary plan (the shipped q42
        # text guards it with `CASE mean WHEN 0 ...`, which is admitted above).
        q42_unguarded = q42.replace("CASE mean WHEN 0 THEN NULL ELSE stdev / mean END AS cov",
                                     "stdev / mean AS cov").replace(
            "WHERE CASE mean WHEN 0 THEN 0 ELSE stdev / mean END > 1",
            "WHERE stdev / mean > 1")
        ab_check(name, "unguarded aggregate division", q42_unguarded, expect_push=False)

        # 1b. q43 shape: asymmetric extra qual (`inv1.cov > 1.5`) still pushes shared `d_moy`.
        q43 = q42.replace("AND inv2.d_moy = 1 + 1",
                          "AND inv2.d_moy = 1 + 1 AND inv1.cov > 1.5")
        ab_check(name, "q43", q43, expect_push=True,
                 explain_must_contain=["d_moy = ANY ('{1,2}'::integer[])"])

        # 2. Range predicates + IN (...) over direct GROUP BY CTE.
        q_range = """
            WITH s AS (
                SELECT region, dt, sum(amt) AS tot
                FROM sales_a GROUP BY region, dt
            )
            SELECT a.region, a.tot, b.tot
            FROM s a, s b
            WHERE a.region = b.region
              AND a.dt >= DATE '2025-01-01' AND a.dt < DATE '2025-02-01'
              AND b.dt >= DATE '2025-03-01' AND b.dt < DATE '2025-04-01'
              AND a.region IN ('US', 'EU') AND b.region IN ('US')
            ORDER BY 1, 2, 3;
        """
        r_rng = ab_check(name, "range+in", q_range, expect_push=True,
                         explain_must_contain=["2025-01-01", "2025-03-01"])
        assert len(r_rng.splitlines()) == 2, r_rng

        # 3. UNION ALL CTE: pushdown reaches every branch.
        q_union = """
            WITH u AS (
                SELECT region, dt, sum(amt) AS tot FROM sales_a GROUP BY region, dt
                UNION ALL
                SELECT region, dt, sum(amt) AS tot FROM sales_b GROUP BY region, dt
            )
            SELECT a.region, sum(a.tot), sum(b.tot)
            FROM u a, u b
            WHERE a.region = b.region AND a.region = 'US' AND b.region = 'US'
            GROUP BY a.region;
        """
        ab_check(name, "union_all", q_union, expect_push=True,
                 explain_must_contain=["Filter: (region = 'US'::text)"])

        # 4. LIMIT CTE: wrapper runs filter AFTER LIMIT (exact parity!).
        q_limit = """
            WITH lim AS (
                SELECT region, dt, sum(amt) AS tot
                FROM sales_a GROUP BY region, dt
                ORDER BY dt LIMIT 2
            )
            SELECT a.region, b.region
            FROM lim a, lim b
            WHERE a.region = 'US' AND b.region = 'APAC'
            ORDER BY 1, 2;
        """
        assert ab_check(name, "limit_safe", q_limit, expect_push=True) == ""

        # 5. WINDOW CTE: PARTITION BY pushes safely; row_number stays post-window.
        q_win = """
            WITH w AS (
                SELECT region, dt, row_number() OVER (PARTITION BY region ORDER BY dt) AS rn
                FROM sales_a
            )
            SELECT a.region, a.rn, b.rn
            FROM w a, w b
            WHERE a.region = 'US' AND b.region = 'EU' AND a.rn = 1 AND b.rn = 1
            ORDER BY 1;
        """
        ab_check(name, "window_partition", q_win, expect_push=True,
                 explain_must_contain=["region = ANY ('{US,EU}'::text[])"])

        # 6. Decline pins (must NOT push, exact A/B parity).
        declines = {
            "unconditioned ref": """
                WITH s AS (SELECT region, dt, sum(amt) AS tot FROM sales_a GROUP BY region, dt)
                SELECT count(*) FROM s a, s b WHERE a.region = b.region AND a.region = 'US';
            """,
            "LEFT JOIN filter in ON": """
                WITH s AS (SELECT region, dt, sum(amt) AS tot FROM sales_a GROUP BY region, dt)
                SELECT count(*) FROM s a LEFT JOIN s b ON a.region = b.region AND b.region = 'EU'
                WHERE a.region = 'US';
            """,
            "SubLink CTE ref": """
                WITH s AS (SELECT region, dt, sum(amt) AS tot FROM sales_a GROUP BY region, dt)
                SELECT count(*) FROM s a, s b
                WHERE a.region = 'US' AND b.region = 'EU'
                  AND EXISTS (SELECT 1 FROM s c WHERE c.region = 'APAC');
            """,
            "sibling CTE ref": """
                WITH base AS (SELECT region, dt, amt FROM sales_a),
                     s AS (SELECT region, dt, sum(amt) AS tot FROM base GROUP BY region, dt)
                SELECT count(*) FROM s a, s b
                WHERE a.region = 'US' AND b.region = 'EU';
            """,
            "explicit AS MATERIALIZED": """
                WITH s AS MATERIALIZED (SELECT region, dt, sum(amt) AS tot FROM sales_a GROUP BY region, dt)
                SELECT count(*) FROM s a, s b
                WHERE a.region = 'US' AND b.region = 'EU';
            """,
            "volatile CTE body": """
                WITH s AS (SELECT region, nextval('pd_seq') AS v, sum(amt) AS tot
                           FROM sales_a GROUP BY region)
                SELECT count(*) FROM s a, s b
                WHERE a.region = 'US' AND b.region = 'EU';
            """,
            "bare single-table passthrough": """
                WITH s AS (SELECT region, dt, amt FROM sales_a)
                SELECT count(*) FROM s a, s b
                WHERE a.region = 'US' AND b.region = 'EU';
            """,
        }
        for label, q in declines.items():
            ab_check(name, label, q, expect_push=False)

        # 7. Numeric scale preservation (1.0 vs 1.00) and non-deterministic ICU collation.
        check_lakehouse_scan_boundary(name)
        check_remote_error(name)
        check_minmax_comparator(name, stock=False)
        check_group_boundaries(name, stock=False)
        q_num = """
            WITH n AS (SELECT k, sum(v) AS sv FROM num_t GROUP BY k)
            SELECT a.k::text, scale(a.k), b.k::text, scale(b.k)
            FROM n a, n b WHERE a.k = 1.0 AND b.k = 1.00 ORDER BY 1, 3;
        """
        ab_check(name, "numeric_scale", q_num, expect_push=True)

        sql(name, """
            CREATE COLLATION nd_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
            CREATE TABLE icu_t (k text COLLATE nd_ci, v int);
            INSERT INTO icu_t VALUES ('Ab', 10), ('aB', 20), ('Xy', 30);
        """)
        check_later_stages(name)
        q_icu = """
            WITH c AS (SELECT k, sum(v) AS sv FROM icu_t GROUP BY k)
            SELECT a.k::text, b.k::text
            FROM c a, c b WHERE a.k = 'ab' AND b.k = 'AB' ORDER BY 1, 2;
        """
        ab_check(name, "nondet_icu_collation", q_icu, expect_push=True)

        # 8. Outer joins (LEFT / RIGHT / FULL + non-foldable OR) with strict
        #    top-level WHERE predicates on both CTE references: rebound Vars
        #    must clear outer-query varnullingrels (no Assert / lateral ERROR).
        sql(name, """
            CREATE TABLE oj_t (k int, v int);
            INSERT INTO oj_t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50);
        """)
        for label, join_sql, where_sql in (
            ("LEFT JOIN SAOP", "s a LEFT JOIN s b ON TRUE", "a.k = 2 AND b.k = 4"),
            ("LEFT JOIN matched", "s a LEFT JOIN s b ON a.sv = b.sv", "a.k = 2 AND b.k = 4"),
            ("RIGHT JOIN SAOP", "s a RIGHT JOIN s b ON TRUE", "a.k = 2 AND b.k = 4"),
            ("FULL JOIN SAOP", "s a FULL JOIN s b ON TRUE", "a.k = 2 AND b.k = 4"),
            ("LEFT JOIN OR", "s a LEFT JOIN s b ON TRUE", "a.k >= 2 AND b.k <= 4"),
        ):
            q_oj = f"""
                WITH s AS (SELECT k, sum(v) AS sv FROM oj_t GROUP BY k)
                SELECT a.k, b.k FROM {join_sql} WHERE {where_sql} ORDER BY 1, 2;
            """
            ab_check(name, label, q_oj, expect_push=True)

        # Same LEFT JOIN shape in a preloaded database without CREATE EXTENSION.
        noext = "ctepd_noext_" + os.urandom(4).hex()
        sql("postgres", f"CREATE DATABASE {noext} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(noext, "CREATE TABLE t1 (k int, v int); INSERT INTO t1 VALUES (2, 20), (4, 40);")
            ab_check(noext, "noext LEFT JOIN", """
                WITH s AS (SELECT k, sum(v) AS sv FROM t1 GROUP BY k)
                SELECT a.k, b.k FROM s a LEFT JOIN s b ON TRUE WHERE a.k = 2 AND b.k = 4;
            """, expect_push=True)
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {noext} WITH (FORCE)")

        # 9. Throwing-expression error preservation (strict body allowlist):
        #    filtered-out rows holding bad values must still raise identical
        #    errors when pushdown is enabled.
        sql(name, """
            CREATE TABLE err_t (k int, v int, v8 bigint, v2 smallint, vn numeric, s text);
            INSERT INTO err_t VALUES
                (1, 10, 10, 10, 4, 'hello'),
                (2, 20, 20, 20, 9, 'world'),
                (3, 2000000000, 9000000000000000000, 30000, -1, 'boom');
            CREATE TABLE err_num (k int, vn numeric);
            INSERT INTO err_num VALUES (1, 1), (2, 2), (3, '1e100000'::numeric);
        """)
        for label, q_err, msg in (
            ("int4 add overflow",
             "WITH s AS (SELECT k, v, v + v AS bad FROM err_t GROUP BY k, v) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "integer out of range"),
            ("int4 mul overflow",
             "WITH s AS (SELECT k, v, v * v AS bad FROM err_t GROUP BY k, v) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "integer out of range"),
            ("int8 mul overflow",
             "WITH s AS (SELECT k, v8, v8 * v8 AS bad FROM err_t GROUP BY k, v8) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "bigint out of range"),
            ("int2 add overflow",
             "WITH s AS (SELECT k, v2, v2 + 30000::smallint AS bad FROM err_t GROUP BY k, v2) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "smallint out of range"),
            ("numeric sqrt negative",
             "WITH s AS (SELECT k, vn, sqrt(vn) AS bad FROM err_t GROUP BY k, vn) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "cannot take square root of a negative number"),
            ("numeric ln negative",
             "WITH s AS (SELECT k, vn, ln(vn) AS bad FROM err_t GROUP BY k, vn) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "cannot take logarithm of a negative number"),
            ("numeric power negative",
             "WITH s AS (SELECT k, vn, power(vn, 0.5) AS bad FROM err_t GROUP BY k, vn) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "negative number raised to a non-integer power"),
            ("substr negative length",
             "WITH s AS (SELECT k, s, substr(s, 1, vn::int) AS bad FROM err_t GROUP BY k, s, vn) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "negative substring length not allowed"),
            ("unconstrained numeric mul overflow",
             "WITH s AS (SELECT k, vn, vn * vn AS bad FROM err_num GROUP BY k, vn) "
             "SELECT count(*) FROM s a, s b WHERE a.k = 1 AND b.k = 2;",
             "value overflows numeric format"),
        ):
            ab_error_check(name, label, q_err, msg)

        # 10. Round-2 review pins: nested row marks (two-session lock parity),
        #     scalar SubLink (21000), data-dependent LIKE (22025), unbounded
        #     CASE numeric quotient overflow (22003), multidimensional
        #     ArrayExpr (2202E), plus positive controls for each.
        sql(name, """
            CREATE TABLE r2_t (k int, s text, a numeric, b numeric, u int[], v int[]);
            INSERT INTO r2_t VALUES
                (1, 'ab', 1, 1, '{1}', '{1}'),
                (2, 'xy', 2, 2, '{2}', '{2}'),
                (3, 'a' || chr(92), 1e130000, 1e-16000, '{1}', '{2,3}');
            CREATE TABLE r2_z (k int, x int);
            INSERT INTO r2_z VALUES (3, 1), (3, 2);
            CREATE TABLE r2_bnd (k int, a numeric(10,2), b numeric(10,2));
            INSERT INTO r2_bnd VALUES (1, 10.00, 2.00), (2, 20.00, 4.00), (3, 30.00, 0.00);
        """)
        for label, expr, msg, code in (
            ("scalar SubLink 21000",
             "(SELECT x FROM r2_z WHERE r2_z.k = t.k)",
             "more than one row returned by a subquery used as an expression", "21000"),
            ("data-dependent LIKE 22025",
             "'abc' LIKE s",
             "LIKE pattern must not end with escape character", "22025"),
            ("unbounded CASE numeric div 22003",
             "CASE b WHEN 0 THEN 0 ELSE a / b END",
             "value overflows numeric format", "22003"),
            ("multidimensional ArrayExpr 2202E",
             "ARRAY[u, v]",
             "multidimensional arrays must have array expressions with matching dimensions", "2202E"),
        ):
            q_r2 = (f"WITH c AS (SELECT k, {expr} AS bad FROM (SELECT * FROM r2_t) t) "
                    "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;")
            ab_error_check(name, label, q_r2, msg, code)

        # Positive controls: safe constant LIKE/ILIKE under deterministic collation,
        # bounded numeric(10,2) CASE div, and 1-D scalar ArrayExpr still push cleanly.
        ab_check(name, "constant-pattern LIKE positive",
                 "WITH c AS (SELECT k, s LIKE 'a%' AS m FROM (SELECT * FROM r2_t) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)
        ab_check(name, "deterministic ILIKE positive",
                 "WITH c AS (SELECT k, s ILIKE 'A%' AS m FROM (SELECT * FROM r2_t) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)
        # Round-3 review pin: ILIKE / NOT ILIKE on nondeterministic collation
        # raises 0A000 on every row evaluation; pushdown must decline when
        # rows are filtered out, and indeterminate collation 42P22 must also
        # be preserved.
        sql(name, """
            CREATE TABLE r3_nd (k int, v text COLLATE nd_ci, c1 text COLLATE "C", c2 text COLLATE "POSIX");
            INSERT INTO r3_nd VALUES (5, 'Ab', 'a', 'a'), (6, 'aB', 'b', 'b');
        """)
        for label, expr, msg, code in (
            ("nondet collation ILIKE 0A000",
             "v ILIKE 'a%'",
             "nondeterministic collations are not supported for ILIKE", "0A000"),
            ("nondet collation NOT ILIKE 0A000",
             "v NOT ILIKE 'a%'",
             "nondeterministic collations are not supported for ILIKE", "0A000"),
            ("indeterminate collation 42P22",
             "c1 = c2",
             "could not determine which collation to use", "42P22"),
        ):
            q_r3 = (f"WITH c AS (SELECT k, {expr} AS m FROM (SELECT k, v, c1, c2 FROM r3_nd) t) "
                    "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;")
            ab_error_check(name, label, q_r3, msg, code)
        # Round-3 review pins (GitHub): volatile consumer, nd-collation ILIKE
        # behind CASE, ceil/floor overflow, unresolved collations, implicit
        # composite comparisons (DISTINCT ROW / window ORDER BY / ORDER BY).
        sql(name, """
            CREATE SEQUENCE r3_counter;
            CREATE TABLE vt (k int);
            INSERT INTO vt VALUES (3), (1), (2);
            CREATE FUNCTION tick(n int) RETURNS boolean LANGUAGE plpgsql VOLATILE
                COST 0.0001 AS $$ BEGIN RETURN nextval('r3_counter') = 1; END $$;
            CREATE TABLE nums (k int, x numeric);
            INSERT INTO nums VALUES (1, 1), (2, 3), (3, (repeat('9', 131072) || '.5')::numeric);
            CREATE TABLE cmp (k int, j json, a text COLLATE "C", b text COLLATE "POSIX");
            INSERT INTO cmp VALUES (1, NULL, NULL, NULL), (2, NULL, NULL, NULL),
                                   (3, '1', 'xx', 'yy'), (3, '2', 'zz', 'tt');
            CREATE TABLE r3_ilike (k int, s text COLLATE nd_ci);
            INSERT INTO r3_ilike VALUES (1, 'foo'), (2, 'bar'), (3, 'foo');
        """)
        for mode in ("off", "on"):
            prefix = ("SET lakehouse.cte_pivot = off; "
                      "SET lakehouse.cte_predicate_pushdown = %s;\n" % mode)
            out, _ = psql_both(name, prefix + "ALTER SEQUENCE r3_counter RESTART;\n"
                               + "WITH c AS (SELECT * FROM (SELECT k FROM vt) t)\n"
                               + "SELECT count(*) FROM c a, c b WHERE tick(a.k) AND a.k = 1 AND b.k = 2;\n"
                               + "SELECT last_value FROM r3_counter;")
            assert out == "0\n3", ("volatile consumer must keep result and call count", mode, out)

        ab_error_check(name, "nd-collation ILIKE behind CASE 0A000",
                       "WITH c AS (SELECT k, CASE WHEN k = 3 THEN s ILIKE 'f%' ELSE true END AS z "
                       "FROM (SELECT * FROM r3_ilike) t) "
                       "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                       "nondeterministic collations are not supported for ILIKE")
        ab_check(name, "nd-collation plain LIKE positive",
                 "WITH c AS (SELECT k, CASE WHEN k = 3 THEN s LIKE 'f%' ELSE true END AS z "
                 "FROM (SELECT * FROM r3_ilike) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)
        for label, expr in (
            ("unresolved collation eq 42P22", "a = b"),
            ("unresolved collation lower(coalesce) 42P22", "lower(coalesce(a, b))"),
            ("unresolved collation greatest 42P22", "greatest(a, b)"),
        ):
            ab_error_check(name, label,
                           f"WITH c AS (SELECT k, {expr} AS z FROM (SELECT k, a, b FROM cmp) t) "
                           "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                           "could not determine which collation to use")
        ab_error_check(name, "unresolved collation min(coalesce) 42P22",
                       "WITH c AS (SELECT k, min(coalesce(a, b)) AS z FROM cmp GROUP BY k) "
                       "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                       "could not determine which collation to use")
        for fn in ("ceil", "floor"):
            expr = f"{fn}(x)" if fn == "ceil" else "floor(-x)"
            ab_error_check(name, f"{fn} overflow 22003",
                           f"WITH c AS (SELECT k, {expr} AS z FROM (SELECT k, x FROM nums) t) "
                           "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                           "value overflows numeric format")
        for label, body in (
            ("count(DISTINCT ROW(j)) 42883", "SELECT k, count(DISTINCT ROW(j)) AS z FROM cmp GROUP BY k"),
            ("window ORDER BY ROW(j) 42883",
             "SELECT k, row_number() OVER (PARTITION BY k ORDER BY ROW(j)) AS z FROM cmp"),
            ("ORDER BY ROW(j) 42883",
             "SELECT k, ROW(j) AS z FROM (SELECT * FROM cmp) t ORDER BY k, ROW(j)"),
        ):
            ab_error_check(name, label,
                           f"WITH c AS ({body}) "
                           "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                           "could not identify a comparison function for type json")
        # Positive controls: deterministic collation, safe scalars, bounded rounding.
        ab_check(name, "bounded ceil positive",
                 "WITH c AS (SELECT k, ceil(x) AS z FROM (SELECT k, a AS x FROM r2_bnd) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)
        ab_check(name, "ORDER BY scalar positive",
                 "WITH c AS (SELECT k, a AS z FROM (SELECT k, a FROM r2_t) t ORDER BY k, a) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)

        # Round-5 review pins: omitted volatile DEFAULT arg (positional +
        # named), implicit UNION ALL date->timestamp conversion (22008),
        # INTERSECT ALL / EXCEPT ALL on ROW(j) (42883), and bit_length decline.
        sql(name, """
            CREATE FUNCTION tick0() RETURNS boolean LANGUAGE plpgsql VOLATILE COST 0.0001
                AS $$ BEGIN RETURN nextval('r3_counter') = 1; END $$;
            CREATE FUNCTION via_default(n int, v boolean DEFAULT tick0()) RETURNS boolean
                LANGUAGE plpgsql STABLE COST 0.0001 AS $$ BEGIN RETURN v; END $$;
            CREATE TABLE r5_dates (k int, d date);
            INSERT INTO r5_dates VALUES
                (1, '2025-01-01'), (2, '2025-01-01'),
                (3, '500000-01-01'), (3, '2025-01-01');
            CREATE TABLE r5_items (k int, j json);
            INSERT INTO r5_items VALUES (3, '1'), (3, '2');
        """)
        for label, call in (("positional omitted default", "via_default(a.k)"),
                            ("named omitted default", "via_default(n => a.k)")):
            for mode in ("off", "on"):
                prefix = ("SET client_min_messages = debug1; "
                          "SET lakehouse.cte_pivot = off; "
                          "SET lakehouse.cte_predicate_pushdown = %s;\n" % mode)
                out, err = psql_both(name, prefix + "ALTER SEQUENCE r3_counter RESTART;\n"
                                     + f"WITH c AS (SELECT * FROM (SELECT k FROM vt) t)\n"
                                     + f"SELECT count(*) FROM c a, c b WHERE {call} AND a.k = 1 AND b.k = 2;\n"
                                     + "SELECT last_value FROM r3_counter;")
                assert out == "0\n3", ("omitted volatile default must keep result and call count", label, mode, out)
                if mode == "on":
                    assert "cte-pred-pushdown: pushed" not in err, (label, err)

        ab_error_check(name, "UNION ALL date->timestamp 22008",
                       "WITH c AS (SELECT k, d AS z FROM r5_dates "
                       "UNION ALL SELECT k, TIMESTAMP '2000-01-01' FROM r5_dates) "
                       "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                       "date out of range for timestamp", "22008")
        assert ab_check(name, "UNION ALL matching DATE positive",
                        "WITH c AS (SELECT k, d AS z FROM r5_dates "
                        "UNION ALL SELECT k, DATE '2000-01-01' FROM r5_dates) "
                        "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                        expect_push=True) == "4"
        for setop in ("INTERSECT ALL", "EXCEPT ALL"):
            ab_error_check(name, f"{setop} ROW(j) 42883",
                           f"WITH c AS (SELECT k, ROW(j) AS z FROM r5_items "
                           f"{setop} SELECT k, ROW(j) FROM r5_items) "
                           "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                           "could not identify a comparison function for type json", "42883")
        sql(name, "CREATE TABLE r5_bytes (k int, b bytea); INSERT INTO r5_bytes VALUES (1, E'\\\\x0102'), (2, E'\\\\x0304');")
        ab_check(name, "bit_length(text) decline",
                 "WITH c AS (SELECT k, bit_length(s) AS z FROM (SELECT k, s FROM r2_t) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=False)
        ab_check(name, "bit_length(bytea) decline",
                 "WITH c AS (SELECT k, bit_length(b) AS z FROM (SELECT k, b FROM r5_bytes) t) "
                 "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=False)

        # Round-6 review pins: inherited table GROUP BY (2|1 vs 1|1) + ONLY
        # control; domain CHECK side effect + 23514 + throwing consumer div/0;
        # polymorphic dynamic cast (to_json / JSON_ARRAY); custom ORDER BY USING @<.
        sql(name, """
            CREATE TABLE r6_par (id int PRIMARY KEY, k int);
            CREATE TABLE r6_child () INHERITS (r6_par);
            INSERT INTO r6_par VALUES (1, 1), (2, 2);
            INSERT INTO r6_child VALUES (1, 3);

            CREATE SEQUENCE r6_ctr;
            CREATE DOMAIN r6_chk AS int CHECK (nextval('r6_ctr') > 0);
            CREATE DOMAIN r6_nz AS int CHECK (VALUE <> 3);
            CREATE TYPE r6_tok AS ENUM ('one');
            CREATE FUNCTION r6_tok_json(r6_tok) RETURNS json VOLATILE LANGUAGE plpgsql
                AS $$ BEGIN RETURN (nextval('r6_ctr') = 1)::int::text::json; END $$;
            CREATE CAST (r6_tok AS json) WITH FUNCTION r6_tok_json(r6_tok);
            CREATE TABLE r6_t (k int, v int, token r6_tok DEFAULT 'one');
            INSERT INTO r6_t VALUES (3, 0, 'one'), (1, 10, 'one'), (2, 20, 'one');

            CREATE TABLE r6_ord (k int);
            INSERT INTO r6_ord VALUES (3), (1), (2);
            CREATE FUNCTION r6_cmp(int, int) RETURNS int LANGUAGE plpgsql IMMUTABLE STRICT
                AS $$ BEGIN IF $1 = 3 OR $2 = 3 THEN RAISE EXCEPTION 'cannot compare 3'; END IF;
                            RETURN btint4cmp($1, $2); END $$;
            CREATE FUNCTION r6_lt(int, int) RETURNS boolean LANGUAGE SQL IMMUTABLE STRICT
                AS 'SELECT r6_cmp($1, $2) < 0';
            CREATE FUNCTION r6_eq(int, int) RETURNS boolean LANGUAGE SQL IMMUTABLE STRICT
                AS 'SELECT r6_cmp($1, $2) = 0';
            CREATE OPERATOR @< (PROCEDURE = r6_lt, LEFTARG = int, RIGHTARG = int);
            CREATE OPERATOR @= (PROCEDURE = r6_eq, LEFTARG = int, RIGHTARG = int);
            CREATE OPERATOR CLASS r6_ops FOR TYPE int USING btree AS
                OPERATOR 1 @<, OPERATOR 3 @=, FUNCTION 1 r6_cmp(int, int);
        """)
        assert ab_check(name, "inherited table GROUP BY decline",
                        "WITH c AS (SELECT id, k, count(*) AS n FROM r6_par GROUP BY id) "
                        "SELECT a.n, b.n FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                        expect_push=False) == "2|1"
        assert ab_check(name, "ONLY parent GROUP BY positive",
                        "WITH c AS (SELECT id, k, count(*) AS n FROM ONLY r6_par GROUP BY id) "
                        "SELECT a.n, b.n FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                        expect_push=True) == "1|1"

        for mode in ("off", "on"):
            pre = ("SET client_min_messages = debug1; SET lakehouse.cte_pivot = off; "
                   f"SET lakehouse.cte_predicate_pushdown = {mode};\n")
            out, err = psql_both(name, pre + "ALTER SEQUENCE r6_ctr RESTART;\n"
                                 "WITH c AS (SELECT * FROM (SELECT k, v FROM r6_t) s)\n"
                                 "SELECT count(*) FROM c a, c b WHERE a.k::r6_chk IS NOT NULL AND a.k = 1 AND b.k = 2;\n"
                                 "SELECT last_value FROM r6_ctr;")
            assert out == "1\n3", ("domain CHECK side effect must be preserved", mode, out)
            if mode == "on":
                assert "cte-pred-pushdown: pushed" not in err, err

            out, err = psql_both(name, pre + "ALTER SEQUENCE r6_ctr RESTART;\n"
                                 "WITH c AS (SELECT * FROM (SELECT k, token FROM r6_t) s)\n"
                                 "SELECT count(*) FROM c a, c b "
                                 "WHERE (to_json(a.token)#>>'{}') = '1' "
                                 "  AND a.k IN (1,4,5,6,7,8,9,10) AND b.k = 2;\n"
                                 "SELECT last_value FROM r6_ctr;")
            assert out == "0\n3", ("polymorphic to_json consumer cast must be preserved", mode, out)
            if mode == "on":
                assert "cte-pred-pushdown: pushed" not in err, err

            out, err = psql_both(name, pre + "ALTER SEQUENCE r6_ctr RESTART;\n"
                                 "WITH c AS (SELECT * FROM (SELECT k, token FROM r6_t) s)\n"
                                 "SELECT count(*) FROM c a, c b "
                                 "WHERE (JSON_ARRAY(a.token)->>0) = '1' "
                                 "  AND a.k IN (1,4,5,6,7,8,9,10) AND b.k = 2;\n"
                                 "SELECT last_value FROM r6_ctr;")
            assert out == "0\n3", ("polymorphic JSON_ARRAY consumer cast must be preserved", mode, out)
            if mode == "on":
                assert "cte-pred-pushdown: pushed" not in err, err

        ab_error_check(name, "domain CHECK nz 23514",
                       "WITH c AS (SELECT * FROM (SELECT k, v FROM r6_t) s) "
                       "SELECT count(*) FROM c a, c b WHERE a.k::r6_nz IS NOT NULL AND a.k = 1 AND b.k = 2;",
                       "violates check constraint", "23514")
        ab_error_check(name, "throwing consumer div/0 22012",
                       "WITH c AS (SELECT * FROM (SELECT k, v FROM r6_t) s) "
                       "SELECT count(*) FROM c a, c b "
                       "WHERE 20 / a.v >= 1 AND a.k IN (1,4,5,6,7,8,9,10) AND b.k = 2;",
                       "division by zero", "22012")
        ab_error_check(name, "custom ORDER BY USING @< P0001",
                       "WITH c AS (SELECT k FROM (SELECT * FROM r6_ord) s ORDER BY k USING @<) "
                       "SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                       "cannot compare 3", "P0001")

        # Round-7 review pins: materialized sibling CTEs (and nested WITH CTEs)
        # must be checked by the consumer allowlist so pushdown neither
        # introduces nor suppresses sibling division-by-zero errors, while a
        # safe materialized sibling still allows pushdown into c.
        sql(name, """
            CREATE TABLE r7_src (k int, v int);
            INSERT INTO r7_src VALUES (3, 0), (1, 10), (2, 20);
            CREATE TABLE r7_t (k int);
            INSERT INTO r7_t SELECT g FROM generate_series(1, 500) g;
            CREATE TABLE r7_u (k int, v int);
            INSERT INTO r7_u VALUES (1, 0);
            ANALYZE r7_t;
            ANALYZE r7_u;
        """)
        assert ab_check(name, "unsafe materialized sibling introduces 22012",
                        "WITH c AS (SELECT * FROM (SELECT k, v FROM r7_src) t), "
                        "     aux AS MATERIALIZED (SELECT 20 / v AS d FROM r7_src) "
                        "SELECT count(*) FROM c a, c b, aux "
                        "WHERE a.k = 6 AND b.k = 7 AND aux.d > 0;",
                        expect_push=False) == "0"
        ab_error_check(name, "unsafe materialized sibling suppresses 22012",
                       "WITH c AS (SELECT * FROM (SELECT k FROM r7_t) s), "
                       "     d AS MATERIALIZED (SELECT k, 20 / v AS val FROM r7_u) "
                       "SELECT count(d.val) FROM c a, c b, d WHERE a.k = 0 AND b.k = 1;",
                       "division by zero", "22012")
        assert ab_check(name, "unsafe nested WITH sibling decline",
                        "WITH c AS (SELECT * FROM (SELECT k, v FROM r7_src) t) "
                        "SELECT count(*) FROM c a, c b, "
                        "(WITH aux AS MATERIALIZED (SELECT 20 / v AS d FROM r7_src) "
                        " SELECT d FROM aux) sub "
                        "WHERE a.k = 6 AND b.k = 7 AND sub.d > 0;",
                        expect_push=False) == "0"
        assert ab_check(name, "safe materialized sibling positive",
                        "WITH c AS (SELECT k, sum(v) AS sv FROM r7_src GROUP BY k), "
                        "     aux AS MATERIALIZED (SELECT k FROM r7_src WHERE k <= 2) "
                        "SELECT count(*) FROM c a, c b, aux "
                        "WHERE a.k = 1 AND b.k = 2 AND aux.k = a.k;",
                        expect_push=True) == "1"

        # Round-8 review pins: equality-preservation proof across UNION ALL
        # collations (WindowAgg + DISTINCT ON, plus explicit consumer COLLATE),
        # derived grouping outputs (scale(numeric), octet_length(bpchar),
        # bpchar LIKE / NOT LIKE), and unsupported window IGNORE/RESPECT NULLS.
        assert ab_check(name, "UNION ALL window sum across collations",
                        "WITH c AS ("
                        "  SELECT k, sum(v) OVER (PARTITION BY k) AS sv FROM icu_t "
                        "  UNION ALL SELECT k COLLATE \"C\", v FROM icu_t WHERE false"
                        ") SELECT a.sv, b.sv FROM c a, c b WHERE a.k = 'Ab' AND b.k = 'Xy';",
                        expect_push=False) == "30|30"
        assert ab_check(name, "UNION ALL window sum explicit consumer COLLATE C",
                        "WITH c AS ("
                        "  SELECT k, sum(v) OVER (PARTITION BY k) AS sv FROM icu_t "
                        "  UNION ALL SELECT k, v FROM icu_t WHERE false"
                        ") SELECT a.sv, b.sv FROM c a, c b "
                        "WHERE a.k COLLATE \"C\" = 'Ab' AND b.k COLLATE \"C\" = 'Xy';",
                        expect_push=False) == "30|30"
        assert ab_check(name, "UNION ALL DISTINCT ON across collations",
                        "WITH c AS ("
                        "  (SELECT DISTINCT ON (k) k, v AS sv FROM icu_t ORDER BY k, v DESC) "
                        "  UNION ALL SELECT k COLLATE \"C\", v FROM icu_t WHERE false"
                        ") SELECT count(*) FROM c a, c b WHERE a.k = 'Ab' AND b.k = 'Xy';",
                        expect_push=False) == "0"

        assert ab_check(name, "GROUP BY numeric scale(k) derived output",
                        "WITH c AS (SELECT scale(k) AS s, count(*) AS n FROM num_t GROUP BY k) "
                        "SELECT sum(a.n), sum(b.n) FROM c a, c b WHERE a.s = 1 AND b.s = 1;",
                        expect_push=False) == "6|6"
        sql(name, "CREATE TABLE r8_bp (k bpchar); INSERT INTO r8_bp VALUES ('x'), ('x '), ('y');")
        assert ab_check(name, "GROUP BY bpchar octet_length(k) derived output",
                        "WITH c AS (SELECT octet_length(k) AS s, count(*) AS n FROM r8_bp GROUP BY k) "
                        "SELECT sum(a.n), sum(b.n) FROM c a, c b WHERE a.s = 1 AND b.s = 1;",
                        expect_push=False) == "6|6"
        assert ab_check(name, "GROUP BY bpchar LIKE derived output",
                        "WITH c AS (SELECT (k LIKE 'x') AS s, count(*) AS n FROM r8_bp GROUP BY k) "
                        "SELECT sum(a.n), sum(b.n) FROM c a, c b WHERE a.s = true AND b.s = true;",
                        expect_push=False) == "2|2"
        assert ab_check(name, "GROUP BY bpchar NOT LIKE derived output",
                        "WITH c AS (SELECT (k NOT LIKE 'x ') AS s, count(*) AS n FROM r8_bp GROUP BY k) "
                        "SELECT sum(a.n), sum(b.n) FROM c a, c b WHERE a.s = true AND b.s = true;",
                        expect_push=False) == "6|6"

        sql(name, "CREATE TABLE r8_wsrc (k int, v int); INSERT INTO r8_wsrc VALUES (1, 2), (2, 3), (3, 4);")
        for treat in ("IGNORE NULLS", "RESPECT NULLS"):
            ab_error_check(name, f"row_number {treat} 0A000",
                           f"WITH c AS (SELECT k, row_number() {treat} OVER (PARTITION BY k ORDER BY v) AS r "
                           "FROM r8_wsrc) "
                           "SELECT count(a.r) FROM c a, c b WHERE a.k = 6 AND b.k = 7;",
                           "does not allow RESPECT/IGNORE NULLS", "0A000")
        assert ab_check(name, "unqualified row_number positive",
                        "WITH c AS (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) AS r "
                        "FROM r8_wsrc) "
                        "SELECT count(a.r) FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                        expect_push=True) == "1"

        ab_check(name, "bounded numeric(10,2) CASE div positive",
                 "WITH c AS (SELECT k, CASE b WHEN 0 THEN 0 ELSE a / b END AS q "
                 "FROM (SELECT * FROM r2_bnd) t) "
                 "SELECT a.q, b.q FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)
        ab_check(name, "1-D scalar ArrayExpr positive",
                 "WITH c AS (SELECT k, ARRAY[k, 1] AS arr FROM (SELECT * FROM r2_t) t) "
                 "SELECT a.arr, b.arr FROM c a, c b WHERE a.k = 1 AND b.k = 2;",
                 expect_push=True)

        # Two-session nested row-mark regression: FOR UPDATE and FOR SHARE
        # inside an RTE_SUBQUERY must decline pushdown so row 3 stays locked;
        # without row marks, session B still sees all rows 1, 2, 3.
        for lock_clause, expect_unlocked in (
            ("FOR UPDATE", ""),
            ("FOR SHARE", ""),
            ("", "1\n2\n3"),
        ):
            for mode in ("off", "on"):
                sess_a = subprocess.Popen(
                    PSQL + ["-d", name],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
                try:
                    sess_a.stdin.write(
                        f"BEGIN;\n"
                        f"SET LOCAL lakehouse.cte_pivot = off;\n"
                        f"SET LOCAL lakehouse.cte_predicate_pushdown = {mode};\n"
                        f"WITH c AS (SELECT k FROM (SELECT * FROM r2_t {lock_clause}) t)\n"
                        f"SELECT count(*) FROM c a, c b WHERE a.k = 1 AND b.k = 2;\n"
                        f"SELECT 'LOCKED_READY';\n"
                    )
                    sess_a.stdin.flush()
                    cnt_line = sess_a.stdout.readline().strip()
                    ready_line = sess_a.stdout.readline().strip()
                    assert cnt_line == "1" and ready_line == "LOCKED_READY", (
                        lock_clause, mode, cnt_line, ready_line)
                    seen_b, _ = psql_both(name, "SELECT k FROM r2_t ORDER BY k FOR UPDATE SKIP LOCKED;")
                    assert seen_b == expect_unlocked, (
                        f"nested row mark ({lock_clause or 'none'}, {mode}): "
                        f"session B saw {seen_b!r}, expected {expect_unlocked!r}")
                finally:
                    sess_a.stdin.write("ROLLBACK;\n\\q\n")
                    sess_a.stdin.flush()
                    sess_a.communicate(timeout=10)

        print("cte-pred-pushdown-check: ok (q42/q43, range+IN, UNION ALL, LIMIT, WINDOW, declines, numeric, ICU, outer-joins, throwing-allowlist, r2-locks+errors, exact lakehouse scans, cached-plan promotion)")
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


if __name__ == "__main__":
    sys.exit(main())
