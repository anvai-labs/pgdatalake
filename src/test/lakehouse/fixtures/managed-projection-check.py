"""Check v2 cut projection against a private origin and a disposable fork cluster."""

import argparse
from contextlib import ExitStack, contextmanager, closing
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from publication_fixture import sql

analyze = import_module("managed-analyze-check")
guard = import_module("managed-v3-delete-guard")
reader = import_module("embedded-reader-fdw-check")


@contextmanager
def fixture(columns):
    db = "projection_" + uuid4().hex[:12]
    role = db + "_reader"
    location = f"s3://warehouse/{db}"
    table_uuid = uuid4()
    with ExitStack() as stack:
        root = Path(stack.enter_context(TemporaryDirectory()))
        fields, arrays = [], []
        for i, (name, ice, arrow, values) in enumerate(columns, 1):
            fields.append({"id": i, "name": name, "type": ice, "required": False})
            arrays.append(pa.field(name, arrow, metadata={"PARQUET:field_id": str(i)}))
        data = root / "rows.parquet"
        rows = pa.Table.from_arrays([col[3] for col in columns], schema=pa.schema(arrays))
        pq.write_table(rows, data, store_schema=False)
        analyze.write_snapshot(root, location, table_uuid, fields, [data], rows.num_rows)
        md = json.loads((root / "metadata.json").read_text())
        objects = {f"/warehouse/{db}/{path.name}": path.read_bytes() for path in root.iterdir()}
        md["snapshots"][0]["manifest-list"] = location + "/metadata/snap.avro"
        objects[f"/warehouse/{db}/metadata/snap.avro"] = objects.pop(f"/warehouse/{db}/snap.avro")
        objects[f"/warehouse/{db}/metadata/metadata.json"] = json.dumps(md).encode()
        route = f"/v1/enrolled/namespaces/{db}/tables/events"
        origin, calls = stack.enter_context(guard.origins(objects, route, location + "/metadata/metadata.json"))
        sql("postgres", f"CREATE ROLE {role}")
        stack.callback(sql, "postgres", f"DROP ROLE {role}")
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(sql, "postgres", f"DROP DATABASE {db}")
        yield db, role, origin, md, fields, calls


ID = ("id", "long", pa.int64(), [1, 1, 2])
PAD = ("pad", "int", pa.int32(), [7, None, -2])


def domain(pg_type, ice_type, arrow_type, value, failure=None, applied=None, *, pad=True):
    # A safely omissible column before the sensitive one tests slot numbering.
    columns = [ID, PAD] if pad else [ID]
    columns.append(("val", ice_type, arrow_type, [value, value, None]))
    with fixture(columns) as (db, role, origin, md, _, calls):
        sql(db, "CREATE EXTENSION lakehouse")
        binding = {"catalog_endpoint": origin, "object_endpoint": origin, "catalog_prefix": "enrolled",
                   "storage_root": md["location"], "table_uuid": md["table-uuid"]}
        descriptor = "id bigint, " + ("pad integer, " if pad else "") + "val " + pg_type
        reader.enroll_managed_reader(db, role, binding, descriptor, 0, 0, analyze.HEAD)
        prefix = f"SET lakehouse.stats_source=recorded; SET lakehouse.rowgroup_pruning=on; SET ROLE {role}; "
        query = "SELECT id FROM managed WHERE id > 0"
        plan = json.loads(sql(db, prefix + "EXPLAIN (COSTS OFF, FORMAT JSON) " + query))[0]["Plan"]
        assert plan["Lakehouse Cut Projection Candidate Columns"] == 1, plan
        calls.clear()
        if failure:
            guard.refused(db, prefix + "SELECT * FROM managed WHERE id > 0", *failure)
            guard.refused(db, prefix + query, *failure)
        else:
            assert sql(db, prefix + query + " ORDER BY id").splitlines() == ["1", "1", "2"]
            plan = json.loads(sql(db, prefix + "EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) " + query))[0]["Plan"]
            assert plan["Lakehouse Cut Projected Columns Applied"] == applied, plan
        assert any(path.endswith("rows.parquet") for _, path in calls)
        print("passed", pg_type, failure or applied, flush=True)


def cohort_smoke():
    """Exercise repeated output labels through both layouts, without a live catalog."""
    import psycopg2
    cohort = import_module("ranked-managed-cohort")
    with fixture([ID, PAD, ("val", "string", pa.string(), ["a", "a", None])]) as (
        db, role, origin, md, fields, calls
    ), patch.dict(os.environ, LH_S3=origin), cohort.scale.fdw.observe_object_store() as (port, requests):
        facts = {"events": ("enrolled", md, analyze.HEAD, md["snapshots"][0], fields)}
        with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
            conn.autocommit = True
            cohort.layout(cur, role, db, facts, ["events"], f"http://127.0.0.1:{port}", origin)
        query = "SELECT id AS x, id AS x FROM events WHERE id > 0 ORDER BY id"
        for arm in ("managed", "fdw"):
            calls.clear()
            roots = {"events": f"/warehouse/{db}/"}
            rows, types, result, plan = cohort.run_arm(db, role, arm, query, requests, roots)
            assert result["status"] == "ok", result
            assert rows == [(1, 1), (1, 1), (2, 2)] and types == [20, 20]
            assert result["result_sha256"] == cohort.ranked.scale_hash([types, cohort.canonical(rows)])
            assert result["plan_run"]["gets"] == result["statement"]["gets"] > 0, result
            assert sum(p.endswith("/tables/events") for _, p in calls) == 2, calls
            assert result["scans"][0]["kind"] == arm and plan["Execution Time"] >= 0
            if arm == "managed":
                assert result["scans"][0]["applied"] == 2, result
            print("passed", arm, "repeated labels", flush=True)

        # Reuse this disposable database for both managed observations. The
        # query itself can distinguish the FDW layout by its search path.
        def compare(statement):
            pgport = int(os.environ["PGPORT"])
            return cohort.compare_query(db, role, statement, ["events"], pgport, pgport, requests, roots)

        failed, plans = compare("SELECT 1/0 FROM events WHERE id > 0")
        assert not failed["qualified"] and failed["results_agree"] is None and not plans
        assert all(a["phase"] == "planning" and a["sqlstate"] == "22012"
                   for a in failed["arms"].values()), failed
        mismatch, plans = compare("SELECT current_setting('search_path'), id FROM events WHERE id > 0")
        assert not mismatch["qualified"] and mismatch["results_agree"] is False
        assert len({a["result_sha256"] for a in mismatch["arms"].values()}) == 2 and len(plans) == 3

        # Only the instrumented execution sleeps. Keep the successful
        # SELECT and the separate timeout instead of dropping either one.
        delayed = ("SELECT id, CASE WHEN current_query() LIKE 'EXPLAIN (ANALYZE%' "
                   "THEN pg_sleep(10) END FROM events WHERE id > 0")
        with patch.object(cohort, "CAP_SECONDS", 2):
            rows, types, result, plan = cohort.run_arm(db, role, "managed", delayed, requests, roots)
        assert plan is None and result["status"] == "timeout" and result["phase"] == "explain_analyze", result
        assert result["sqlstate"] == "57014" and result["rows"] == len(rows) == 3
        assert result["result_sha256"] == cohort.ranked.scale_hash([types, cohort.canonical(rows)])
        assert result["statement"]["gets"] and result["tables"]["events"]["request_sha256"]
        assert result["elapsed_ms"] >= 0 and result["coverage"]["managed_relations"] == 1
        successful, plans = compare(query)
        assert successful["qualified"] and successful["results_agree"] and len(plans) == 3
        print("passed planning error, different results, EXPLAIN ANALYZE timeout and recovery", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cohort", action="store_true", help="also run the psycopg2 cohort smoke test")
    args = parser.parse_args()
    domain("smallint", "int", pa.int32(), 40000, ("22003", "40000", "smallint"))
    domain("varchar(4)", "string", pa.string(), "toolong", ("22001", "too long"))
    domain("char(4)", "string", pa.string(), "toolong", ("22001", "too long"))
    domain("name", "string", pa.string(), "x" * 128, ("42622", "identifier too long"))
    for string in ("text", "varchar"):
        domain(string, "string", pa.string(), "a\x00b", ("22000", "interior NUL"))
    domain("date", "date", pa.date32(), -3000000, ("22008", "date value out of range"))
    domain("timestamp", "timestamp", pa.timestamp("us"), -(2**62), ("22008", "timestamp value out of range"))
    domain("timestamptz", "timestamptz", pa.timestamp("us", tz="UTC"), -(2**62),
           ("22008", "timestamp value out of range"))
    domain("text", "string", pa.string(), "valid", applied=0, pad=False)
    domain("text", "string", pa.string(), "valid", applied=2)
    domain("real", "float", pa.float32(), 0.5, applied=1)
    domain("double precision", "double", pa.float64(), 0.5, applied=1)
    if args.cohort:
        cohort_smoke()
