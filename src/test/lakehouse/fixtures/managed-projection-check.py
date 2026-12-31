"""Check managed cut projection against a private origin and a disposable fork cluster."""

import argparse
from collections import ChainMap
from contextlib import ExitStack, contextmanager, closing
from decimal import Decimal
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from embedded_reader_fixture import physical_decimals
from publication_fixture import sql

analyze = import_module("managed-analyze-check")
guard = import_module("managed-v3-delete-guard")
reader = import_module("embedded-reader-fdw-check")


@contextmanager
def disposable():
    db = "projection_" + uuid4().hex[:12]
    role = db + "_reader"
    with ExitStack() as stack:
        sql("postgres", f"CREATE ROLE {role}")
        stack.callback(sql, "postgres", f"DROP ROLE {role}")
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(sql, "postgres", f"DROP DATABASE {db}")
        yield db, role


@contextmanager
def fixture(columns, *, bands=None, responses=None, object_store=None, catalog=None,
            row_group_size=None, field_ids=True, extra_added=False):
    with disposable() as (db, role), ExitStack() as stack:
        location = f"s3://warehouse/{db}"
        table_uuid = uuid4()
        root = Path(stack.enter_context(TemporaryDirectory()))
        fields, arrays = [], []
        for i, (name, ice, arrow, values) in enumerate(columns, 1):
            fields.append({"id": i, "name": name, "type": ice, "required": False})
            metadata = {"PARQUET:field_id": str(i)} if field_ids else None
            arrays.append(pa.field(name, arrow, metadata=metadata))
        rows = pa.Table.from_arrays([col[3] for col in columns], schema=pa.schema(arrays))
        paths, metrics = [], {} if bands else None
        for offset, evidence in (bands or {0: None}).items():
            data = root / (f"band-{offset}.parquet" if bands else "rows.parquet")
            batch = rows
            if bands:
                values = pa.array([v + offset for v in columns[0][3]], type=pa.int64())
                batch = batch.set_column(0, arrays[0], values)
                if extra_added and offset == 0:
                    batch = batch.drop_columns(["extra"])
                metrics[data.name] = evidence
            options = {} if row_group_size is None else {"row_group_size": row_group_size}
            pq.write_table(batch, data, store_schema=False, **options)
            paths.append(data)
        analyze.write_snapshot(root, location, table_uuid, fields, paths, rows.num_rows, metrics=metrics)
        md = json.loads((root / "metadata.json").read_text())
        if extra_added:
            # Only schema 1 remains. Band 0 predates the addition of extra.
            md["schemas"][0]["schema-id"] = md["current-schema-id"] = md["snapshots"][0]["schema-id"] = 1
        objects = {} if object_store is None else object_store
        assert not objects
        objects.update({f"/warehouse/{db}/{path.name}": path.read_bytes() for path in root.iterdir()})
        md["snapshots"][0]["manifest-list"] = location + "/metadata/snap.avro"
        objects[f"/warehouse/{db}/metadata/snap.avro"] = objects.pop(f"/warehouse/{db}/snap.avro")
        objects[f"/warehouse/{db}/metadata/metadata.json"] = json.dumps(md).encode()
        route = f"/v1/enrolled/namespaces/{db}/tables/events"
        entries = {} if catalog is None else catalog
        assert not entries
        entries[route] = json.dumps({"metadata-location": location + "/metadata/metadata.json"}).encode()
        # Keep catalog rows and object bytes independently removable at one loopback origin.
        origin, calls = stack.enter_context(guard.origins(
            ChainMap(entries, objects), responses=responses))
        yield db, role, origin, md, fields, calls


ID = ("id", "long", pa.int64(), [1, 1, 2])
PAD = ("pad", "int", pa.int32(), [7, None, -2])
EXTRA = ("extra", "long", pa.int64(), [11, 12, 13])


@contextmanager
def enrolled_database(*, foreign_peer=False, columns=None,
                      descriptor="id bigint, pad integer, extra bigint", **options):
    with fixture(columns or [ID, PAD, EXTRA], **options) as (db, role, origin, md, _, calls):
        sql(db, "CREATE EXTENSION lakehouse")
        binding = {"catalog_endpoint": origin, "object_endpoint": origin, "catalog_prefix": "enrolled",
                   "storage_root": md["location"], "table_uuid": md["table-uuid"]}
        reader.enroll_managed_reader(db, role, binding, descriptor, md["current-schema-id"], 0, analyze.HEAD)
        if foreign_peer:
            sql(db, f"""
                CREATE SERVER peer FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                    endpoint '{origin}', catalog_prefix 'enrolled', warehouse 'smoke',
                    s3_endpoint '{origin}', s3_region 'us-east-1',
                    storage_root '{md["location"]}', expected_table_uuid '{md["table-uuid"]}');
                CREATE USER MAPPING FOR {role} SERVER peer OPTIONS (
                    s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                CREATE FOREIGN TABLE published(id bigint, pad integer, extra bigint)
                    SERVER peer OPTIONS (table '{db}.events', snapshot_id '{analyze.HEAD}');
                GRANT USAGE ON FOREIGN SERVER peer TO {role};
                GRANT SELECT ON published TO {role};
            """)
        yield db, role, calls


@contextmanager
def enrolled(**options):
    with enrolled_database(**options) as (db, role, calls):
        with import_module("scoped-read-check").login(db, sql(db, "SELECT current_user")) as run:
            run("SET lakehouse.stats_source=recorded")
            run("SET lakehouse.rowgroup_pruning=on")
            run(f"SET ROLE {role}")
            yield db, role, run, calls


def scans(run, query, *, execute=True):
    options = "ANALYZE, COSTS OFF, FORMAT JSON" if execute else "COSTS OFF, FORMAT JSON"
    plan = json.loads("\n".join(run(f"EXPLAIN ({options}) {query}")))[0]["Plan"]

    def visit(node):
        if node.get("Relation Name") == "managed":
            yield node
        for child in node.get("Plans", []):
            yield from visit(child)

    found = list(visit(plan))
    assert found, plan
    return found


def mask_evidence():
    """One group, no possible whole-group exclusion. Isolate final masks."""
    ids = list(range(1000))
    columns = [("id", "long", pa.int64(), ids), ("pad", "int", pa.int32(), ids),
               ("extra", "long", pa.int64(), ids)]
    objects = {}
    with enrolled(foreign_peer=True, columns=columns, object_store=objects) as (db, role, run, _):
        objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
        sql(db, f"""
            CREATE TABLE base (id bigint, pad int, extra bigint) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('base','{db}.events','managed_catalog');
            GRANT SELECT ON base TO {role};
            CREATE USER MAPPING FOR {role} SERVER managed_catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        """)
        run("SET max_parallel_workers_per_gather=0")
        examined = "Iceberg Arrow mask rows examined"
        rejected = "Iceberg Arrow mask rows rejected"
        for face in ("published", "base", "managed", "mixed"):
            if face == "mixed":
                sql(db, "INSERT INTO managed VALUES (20,20,20),(25,25,25)")
            table = "managed" if face == "mixed" else face
            for mode in ("off", "on"):
                run("SET lakehouse.rowgroup_pruning=" + mode)
                masks = mode == "on"
                query = f"SELECT extra FROM {table} WHERE id=20"
                assert run(query) == (["20", "20"] if face == "mixed" else ["20"])
                explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
                plan = json.loads("\n".join(run(explain + query)))[0]["Plan"]
                if face == "published":
                    label = "static predicate candidate" if masks else "no static predicate"
                    assert plan["Lakehouse Pushdown"] == label + "; PostgreSQL recheck", plan
                if masks:
                    assert (plan[examined], plan[rejected]) == (1000, 999), plan
                    assert plan["Rows Removed by Filter"] == int(face == "mixed"), plan
                    # LIMIT stops before the open file's counters reach the closed totals.
                    limited = json.loads("\n".join(run(explain + query + " LIMIT 1")))[0]["Plan"]["Plans"][0]
                    assert (limited[examined], limited[rejected]) == (1000, 999), limited
                else:
                    assert examined not in plan and rejected not in plan, plan
                    assert plan["Rows Removed by Filter"] == 999 + (face == "mixed"), plan
            if face in ("managed", "mixed"):
                for where, expected, cleared in (
                    ("pad >= 998 AND id < 999", ["998"], 999),
                    ("pad = 3 OR id = 997", ["3", "997"], 998),
                    ("id IN (3, 997) OR pad = 998", ["3", "997", "998"], None),
                ):
                    stmt = "SELECT extra FROM managed WHERE " + where
                    assert run(stmt + " ORDER BY extra") == expected
                    scan, = scans(run, stmt)
                    if cleared is None:
                        assert examined not in scan and rejected not in scan, scan
                    else:
                        assert (scan[examined], scan[rejected]) == (1000, cleared), scan
            if face == "managed":
                run("PREPARE cut_mask AS SELECT extra FROM managed WHERE id=20")
                assert run("EXECUTE cut_mask") == ["20"]
                run("SET lakehouse.rowgroup_pruning=off")
                scan, = scans(run, "EXECUTE cut_mask")
                assert examined not in scan and rejected not in scan, scan
                assert scan["Rows Removed by Filter"] == 999, scan
                run("SET lakehouse.rowgroup_pruning=on")
                scan, = scans(run, "EXECUTE cut_mask")
                assert (scan[examined], scan[rejected]) == (1000, 999), scan
            elif face == "mixed":
                assert run("EXECUTE cut_mask") == ["20", "20"]
                scan, = scans(run, "EXECUTE cut_mask")
                assert (scan[examined], scan[rejected]) == (1000, 999), scan
                assert scan["Rows Removed by Filter"] == 1, scan
                assert scan["Lakehouse Cut Projected Columns Applied"] == 0, scan
        print("passed Arrow mask accounting, open handle and cut controls", flush=True)


def boolean_masks():
    flags = ("flag", "boolean", pa.bool_(), [True, False, None])
    with enrolled(columns=[ID, flags, EXTRA], descriptor="id bigint, flag boolean, extra bigint") as (db, _, run, _):
        for mixed in (False, True):
            if mixed:
                sql(db, "INSERT INTO managed VALUES (1,true,11),(4,NULL,14)")
            for condition, base, delta, cleared in (
                ("flag", ["11"], ["11"], 1),
                ("NOT flag", ["12"], [], 1),
                ("flag IS NULL", ["13"], ["14"], 2),
                ("flag IS NOT NULL", ["11", "12"], ["11"], 1),
                ("flag OR id=2", ["11", "13"], ["11"], 1),
                ("id=4", [], ["14"], None),
            ):
                stmt = "SELECT extra FROM managed WHERE " + condition + " ORDER BY extra"
                for mode in ("off", "on"):
                    run("SET lakehouse.rowgroup_pruning=" + mode)
                    assert run(stmt) == sorted(base + (delta if mixed else [])), stmt
                    scan, = scans(run, stmt)
                    if mode == "off" or cleared is None:
                        assert "Iceberg Arrow mask rows examined" not in scan, scan
                    else:
                        assert scan["Iceberg Arrow mask rows examined"] == 3, scan
                        assert scan["Iceberg Arrow mask rows rejected"] == cleared, scan
        print("passed Boolean masks and overlay-only results", flush=True)


def floating_masks():
    for pg, ice, ty, send, zeros, tiny, largest in (
        ("real", "float", pa.float32(), "float4send", 7, 2.0**-149, float.fromhex("0x1.fffffep127")),
        ("float8", "double", pa.float64(), "float8send", 15, 2.0**-1074, float.fromhex("0x1.fffffffffffffp1023")),
    ):
        values = [None, float("nan"), float("inf"), -float("inf"), 0.0, -0.0, tiny, largest]
        ids = list(range(len(values)))
        columns = [("id", "long", pa.int64(), ids), ("val", ice, ty, values),
                   ("extra", "long", pa.int64(), ids)]
        with enrolled(columns=columns, descriptor=f"id bigint, val {pg}, extra bigint") as (db, _, run, _):
            for mixed in (False, True):
                if mixed:
                    sql(db, "INSERT INTO managed VALUES (8,NULL,8),(9,0,9)")
                for where, base, local, rejected in (
                    ("val IS NULL", [0], [8], 7),
                    ("val IS NOT NULL", list(range(1, 8)), [9], 1),
                    ("id = 2 OR val IS NULL", [0, 2], [8], 6),
                    ("val > 42", [1, 2, 7], [], None),
                    ("val = 'NaN'", [1], [], None),
                    ("val = 0", [4, 5], [9], None),
                    ("id = 3 OR val > 42", [1, 2, 3, 7], [], None),
                    ("id < 7 AND val > 42", [1, 2], [], None),
                ):
                    stmt = "SELECT extra FROM managed WHERE " + where + " ORDER BY extra"
                    for mode in ("off", "on"):
                        run("SET lakehouse.rowgroup_pruning=" + mode)
                        assert run(stmt) == list(map(str, base + (local if mixed else []))), stmt
                        scan, = scans(run, stmt)
                        if mode == "off" or rejected is None:
                            assert "Iceberg Arrow mask rows examined" not in scan, scan
                            assert not scan.get("Lakehouse Cut Pruning Applied"), scan
                        else:
                            assert scan["Iceberg Arrow mask rows examined"] == len(values), scan
                            assert scan["Iceberg Arrow mask rows rejected"] == rejected, scan
                signed = f"SELECT encode({send}(val),'hex') FROM managed WHERE id BETWEEN 4 AND 5 ORDER BY id"
                assert run(signed) == ["0" * (zeros + 1), "8" + "0" * zeros]
                scan, = scans(run, signed)
                assert scan["Iceberg Arrow mask rows rejected"] == 6, scan
        print("passed floating side fields, validity and SQL comparisons", ice, flush=True)


def decimal_input(invalid):
    ty = pa.decimal128(4, 2)
    amounts = physical_decimals(ty, [10000 if invalid else 9999, -9999])
    columns = [("id", "long", pa.int64(), [1, 2]), ("amount", "decimal(4, 2)", ty, amounts),
               ("extra", "long", pa.int64(), [11, 12])]
    return dict(columns=columns, descriptor="id bigint, amount numeric(4,2), extra bigint")


def decimal_error_parity():
    for invalid in (True, False):
        with enrolled(**decimal_input(invalid)) as (db, _, run, _):
            for mixed in (False, True):
                if mixed:
                    sql(db, "INSERT INTO managed VALUES (2,5.21,13)")
                for mode in ("off", "on"):
                    run("SET lakehouse.rowgroup_pruning=" + mode)
                    for stmt, base, local in (
                        ("SELECT extra FROM managed WHERE id=2 ORDER BY extra", ["12"], ["13"]),
                        ("SELECT amount FROM managed WHERE id=9", [], []),
                        ("SELECT id FROM managed WHERE amount IS NULL", [], []),
                        ("SELECT amount FROM managed WHERE id>0 ORDER BY extra", ["99.99", "-99.99"], ["5.21"]),
                    ):
                        if invalid:
                            run(stmt, "22003")
                        else:
                            assert run(stmt) == base + (local if mixed else []), stmt
    print("passed numeric projection and disjoint group error parity", flush=True)


def decimal_masks():
    """Every group must reach validation, even in a disjoint file."""
    amounts = ("amount", "decimal(4, 2)", pa.decimal128(4, 2),
               [Decimal("-99.99"), None, Decimal("99.99")])
    bands = {i: bounds(i + 1, i + 3) for i in (0, 10)}
    columns = [("id", "long", pa.int64(), [1, 2, 3]), amounts, EXTRA]
    with enrolled(columns=columns, descriptor="id bigint, amount numeric(4,2), extra bigint",
                  bands=bands, row_group_size=2) as (db, _, run, _):
        for mixed in (False, True):
            if mixed:
                sql(db, "INSERT INTO managed VALUES (1,-99.99,14),(42,NULL,15)")
            for where, base, local, rejected in (
                ("id=1", [1], [1], 5),
                ("id=42", [], [42], 6),
                ("amount IS NULL", [2, 12], [42], 4),
                # Numeric comparison operators lack PostgreSQL's leakproof flag.
                ("amount=-99.99", [1, 11], [1], None),
                ("id=1 AND amount=-99.99", [1], [1], None),
            ):
                stmt = "SELECT id FROM managed WHERE " + where + " ORDER BY id"
                for mode in ("off", "on"):
                    run("SET lakehouse.rowgroup_pruning=" + mode)
                    assert run(stmt) == list(map(str, sorted(base + (local if mixed else [])))), stmt
                    scan, = scans(run, stmt)
                    if mode == "off" or rejected is None:
                        assert "Iceberg Arrow mask rows examined" not in scan, scan
                        continue
                    assert scan["Iceberg Arrow mask rows examined"] == 6, scan
                    assert scan["Iceberg Arrow mask rows rejected"] == rejected, scan
                    assert scan["Rows Removed by Filter"] == int(mixed), scan
                    assert "Iceberg files pruned" not in scan, scan
                    assert scan["Iceberg row groups pruned"] == 0, scan
                    assert "Iceberg rows skipped by page" not in scan, scan
                    assert "Iceberg rows skipped by filter columns" not in scan, scan
    # Without physical IDs, matching names cannot admit this optimization.
    with enrolled(**decimal_input(False), field_ids=False) as (_, _, run, _):
        stmt = "SELECT id FROM managed WHERE id=2"
        assert run(stmt) == ["2"]
        scan, = scans(run, stmt)
        assert "Iceberg Arrow mask rows examined" not in scan, scan

    # An invalid sibling late in the same batch must neither be masked by
    # the first field nor raise ahead of a LIMIT that never reaches it.
    options = decimal_input(False)
    amounts = physical_decimals(pa.decimal128(4, 2), [1, -10000])
    options["columns"].append(("fee", "decimal(4, 2)", amounts.type, amounts))
    options["descriptor"] += ", fee numeric(4,2)"
    with enrolled(**options) as (_, _, run, _):
        for mode in ("off", "on"):
            run("SET lakehouse.rowgroup_pruning=" + mode)
            stmt = "SELECT id FROM managed WHERE id=1"
            assert run(stmt + " LIMIT 1") == ["1"]
            run(stmt, "22003")
    print("passed decimal batch masks and full input coverage", flush=True)


def decimal_batch_boundary():
    """An earlier valid batch must never confer proof on a later one."""
    edge = 10**38 - 1
    for last in (0, -edge - 1):
        amounts = physical_decimals(pa.decimal128(38, 10), [edge, -edge] * 2048 + [last])
        size = len(amounts)
        columns = [("id", "long", pa.int64(), list(range(size))),
                   ("amount", "decimal(38, 10)", amounts.type, amounts)]
        with enrolled(columns=columns, descriptor="id bigint, amount numeric(38,10)",
                      row_group_size=512) as (_, _, run, _):
            for mode in ("off", "on"):
                run("SET lakehouse.rowgroup_pruning=" + mode)
                stmt = "SELECT id FROM managed WHERE id=0"
                assert run(stmt + " LIMIT 1") == ["0"]
                if last:
                    run(stmt, "22003")
                    continue
                assert run(stmt) == ["0"]
                scan, = scans(run, stmt)
                assert scan.get("Iceberg Arrow mask rows examined", 0) == (size if mode == "on" else 0), scan
                assert scan.get("Iceberg Arrow mask rows rejected", 0) == (size - 1 if mode == "on" else 0), scan
                assert scan.get("Iceberg row groups pruned", 0) == 0, scan
    print("passed precision 38, late overflow and LIMIT across groups", flush=True)


def decimal_filter_first():
    """A miss can skip extra only after reading every amount in the group."""
    size = 32768
    ids = list(range(0, 2 * size, 2))
    extra = list(range(100, 100 + size))
    for invalid in (False, True):
        amounts = physical_decimals(pa.decimal128(4, 2), [9999] * (size - 1) + [-10000 if invalid else -9999])
        columns = [("id", "long", pa.int64(), ids), ("amount", "decimal(4, 2)", amounts.type, amounts),
                   ("extra", "long", pa.int64(), extra)]
        responses = []
        with enrolled(columns=columns, descriptor="id bigint, amount numeric(4,2), extra bigint",
                      row_group_size=size, responses=responses) as (db, _, run, _):
            # An odd ID misses every published row but lies inside the group bounds.
            miss = "SELECT extra FROM managed WHERE id=1"
            first = "SELECT extra FROM managed WHERE id=0"
            for mixed in (False, True):
                if mixed:
                    sql(db, "INSERT INTO managed VALUES (1,5.21,42)")
                for mode in ("off", "on"):
                    run("SET lakehouse.rowgroup_pruning=" + mode)
                    assert run(first + " LIMIT 1") == ["100"]
                    if invalid:
                        run(first, "22003")
                        run(miss, "22003")
                        continue
                    assert run(miss) == (["42"] if mixed else [])
                    assert run(f"SELECT extra FROM managed WHERE id={ids[-1]}") == [str(extra[-1])]
                    costs = []
                    for stmt, expected in ((miss, int(mixed)), ("SELECT extra FROM managed WHERE id>=0", size + int(mixed))):
                        responses.clear()
                        scan, = scans(run, stmt)
                        assert scan["Actual Rows"] == expected, scan
                        skipped = scan.get("Iceberg rows skipped by filter columns", 0)
                        assert skipped == (size if stmt == miss and mode == "on" else 0), scan
                        assert scan.get("Iceberg row groups pruned", 0) == 0, scan
                        assert "Iceberg rows skipped by page" not in scan, scan
                        gets = [n for method, path, n in responses
                                if method == "GET" and path.endswith("/rows.parquet")]
                        assert gets and min(gets) > 0
                        costs.append((len(gets), sum(gets)))
                    if mode == "off":
                        baseline = costs
                    else:
                        assert costs[0][0] <= baseline[0][0] and costs[0][1] < baseline[0][1], (baseline, costs)
                        assert costs[1] == baseline[1], (baseline, costs)
                        print("decimal probe GETs and bytes", mixed, baseline, costs, flush=True)
    print("passed decimal filter columns, overlay-only match and late overflow", flush=True)


def cut_mask_rescan():
    """A correlated LIMIT rescans the same cut while an append commits."""
    with enrolled() as (db, _, run, calls):
        run("SET enable_material=off")
        run("SET max_parallel_workers_per_gather=0")
        query = ("SELECT k,s.extra FROM (VALUES (5),(6)) v(k) CROSS JOIN LATERAL "
                 "(SELECT extra FROM managed WHERE id=1 LIMIT v.k) s")
        for mixed in (False, True):
            scan, = scans(run, query)
            assert scan["Node Type"] == "Custom Scan" and scan["Actual Loops"] == 2, scan
            assert scan["Iceberg rescan calls"] > 0, scan
            assert scan["Iceberg Arrow mask rows examined"] == 6, scan
            assert scan["Iceberg Arrow mask rows rejected"] == 2, scan

            run("BEGIN")
            run("DECLARE held NO SCROLL CURSOR FOR " + query)
            first = run("FETCH 1 FROM held")
            assert len(first) == 1
            sql(db, "INSERT INTO managed VALUES (1,7,14)")
            calls.clear()
            held = first + run("FETCH ALL FROM held")
            assert not any(path.endswith("/tables/events") for _, path in calls), calls
            run("COMMIT")
            expected = ["5|11", "5|12", "6|11", "6|12"]
            if mixed:
                expected += ["5|14", "6|14"]
            assert sorted(held) == sorted(expected), held
            assert sorted(run(query)) == sorted(expected + ["5|14", "6|14"])
        print("passed published and mixed cursor rescans across concurrent appends", flush=True)


def projection_only():
    with enrolled() as (db, role, run, calls):
        nulls = "SELECT pad FROM managed WHERE pad IS NULL"
        for query, answer, widths in (
            ("SELECT count(*), sum(extra) FROM managed", ["3|36"], [1]),
            (f"SELECT count(*) FROM ({nulls} INTERSECT ALL {nulls}) s", ["1"], [1, 1]),
            ("SELECT extra FROM managed WHERE pad IS NULL", ["12"], [2]),
            ("SELECT extra FROM managed WHERE abs(pad) = 2", ["13"], [2]),
            ("SELECT id FROM managed ORDER BY id", ["1", "1", "2"], [1]),
        ):
            run("SET lakehouse.rowgroup_pruning=off")
            assert run(query) == answer, query
            run("SET lakehouse.rowgroup_pruning=on")
            calls.clear()
            plan = scans(run, query, execute=False)
            assert not calls, calls
            assert [p.get("Lakehouse Cut Projection Candidate Columns") for p in plan] == widths, plan
            # The plan's list is a candidate: no line may name it as the columns read.
            assert not any("Lakehouse Projection" in p for p in plan), plan
            assert run(query) == answer, query
            plan = scans(run, query)
            assert not any("Lakehouse Projection" in p for p in plan), plan
            assert [p["Lakehouse Cut Projected Columns Applied"] for p in plan] == widths, plan
            assert all(p["Lakehouse Cut Pruning Applied"] == ("pad IS NULL" in query)
                       for p in plan), plan
        # SQL UNKNOWN is retained for exact recheck, IS NULL uses the validity bitmap.
        for condition, expected, rejected, residual in (
            ("pad = 7", ["11"], 1, 1),
            ("pad IS NULL", ["12"], 2, 0),
        ):
            stmt = "SELECT extra FROM managed WHERE " + condition
            assert run(stmt) == expected
            node, = scans(run, stmt)
            assert (node["Iceberg Arrow mask rows examined"], node["Iceberg Arrow mask rows rejected"],
                    node["Rows Removed by Filter"]) == (3, rejected, residual), node
        run("SET plan_cache_mode=force_generic_plan")
        run("PREPARE by_id(bigint) AS SELECT id FROM managed WHERE id=$1")
        run("PREPARE allowed(boolean) AS SELECT id FROM managed WHERE $1")
        for query in ("SELECT * FROM managed", "SELECT m FROM managed m",
                      "SELECT ctid FROM managed", "SELECT id FROM managed WHERE random() > 0",
                      "SELECT a.id FROM managed a LEFT JOIN managed b ON a.id=b.id",
                      "EXECUTE by_id(1)", "EXECUTE allowed(true)"):
            assert all(p["Node Type"] == "Seq Scan" for p in scans(run, query, execute=False)), query
        assert run("EXECUTE allowed(false)") == []
        assert sorted(run("EXECUTE allowed(true)")) == ["1", "1", "2"]
        sql(db, "ALTER TABLE managed ENABLE ROW LEVEL SECURITY; "
                "CREATE POLICY visible ON managed FOR SELECT USING (id=1)")
        calls.clear()
        run("SELECT extra FROM managed", "0A000")
        assert not any(path.endswith(".parquet") for _, path in calls), calls
        sql(db, "ALTER TABLE managed DISABLE ROW LEVEL SECURITY")
        run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        run("DECLARE revoked NO SCROLL CURSOR FOR SELECT extra FROM managed")
        sql(db, f"SELECT lakehouse.revoke_managed_read(binding_id,'{role}') "
                "FROM lakehouse.managed_read_grants WHERE NOT revoked")
        calls.clear()
        run("FETCH ALL FROM revoked", "55000")
        assert not any(path.endswith(".parquet") for _, path in calls), calls
        run("ROLLBACK")
        print("passed projection without a pruning candidate and refusal checks", flush=True)


def inner_join_projection():
    with enrolled(foreign_peer=True) as (db, _, run, calls):
        run("SET max_parallel_workers_per_gather=0")
        assert run("SHOW lakehouse.join_key_pruning") == ["on"]
        run("SET enable_mergejoin=off")
        run("SET enable_nestloop=off")

        def check_cut(nodes):
            for node in nodes:
                assert not node.get("Iceberg completed join bound"), node
                assert not node.get("Iceberg observed join keys"), node
                assert not node.get("Iceberg files skipped by join"), node
            return nodes

        self_join = "SELECT a.extra FROM managed a JOIN managed b ON a.id=b.id ORDER BY a.extra"
        mixed = self_join.replace("JOIN managed b", "JOIN published b")
        expected = ["11", "11", "12", "12", "13"]
        for query, widths in ((self_join, {"a": 2, "b": 1}), (mixed, {"a": 2})):
            run("SET lakehouse.rowgroup_pruning=off")
            assert run(query) == expected
            run("SET lakehouse.rowgroup_pruning=on")
            calls.clear()
            planned = scans(run, query, execute=False)
            assert not calls
            assert {n["Alias"]: n.get("Lakehouse Cut Projection Candidate Columns") for n in planned} == widths
            assert run(query) == expected
            assert {n["Alias"]: n["Lakehouse Cut Projected Columns Applied"] for n in check_cut(scans(run, query))} == widths

        run("SET plan_cache_mode=force_generic_plan")
        # A generic parameter can be absorbed into an equivalence class.
        run("PREPARE shifted(bigint) AS SELECT a.extra FROM managed a "
            "JOIN managed b ON a.id = b.id + $1")
        for query in ("EXECUTE shifted(1)",
                      "SELECT a.id FROM managed a JOIN managed b ON a.id=b.id AND random()<0.5",
                      "SELECT a.id FROM managed a FULL JOIN managed b ON a.id=b.id"):
            assert all(n["Node Type"] == "Seq Scan" for n in scans(run, query, execute=False)), query
        run("PREPARE mixed_cut AS " + mixed)
        assert run("EXECUTE mixed_cut") == expected
        sql(db, "INSERT INTO managed VALUES (1,NULL,14)")
        assert run("EXECUTE mixed_cut") == expected + ["14", "14"]
        scan, = check_cut(scans(run, "EXECUTE mixed_cut"))
        assert scan["Lakehouse Cut Projection Candidate Columns"] == 2, scan
        assert scan["Lakehouse Cut Projected Columns Applied"] == 0, scan
        # The overlay row makes the scan full width: the candidate's names would be wrong.
        assert "Lakehouse Projection" not in scan, scan
        print("passed pure inner join, mixed cut and prepared overlay projection", flush=True)


def semi_join_projection():
    with enrolled() as (db, role, run, _):
        run("SET max_parallel_workers_per_gather=0")
        # A duplicate matching RHS key, a NULL on each side and an unmatched key.
        sql(db, "CREATE TABLE semi_keys(k integer); INSERT INTO semi_keys VALUES (-2),(-2),(NULL),(9),(1),(1)")
        sql(db, f"GRANT SELECT ON semi_keys TO {role}")
        base = "SELECT extra FROM managed WHERE pad IN (SELECT k FROM semi_keys)"
        scalar = base + " AND id = (SELECT max(k)-7 FROM semi_keys)"
        for query in (base, scalar):
            for mode in ("off", "on"):
                run(f"SET lakehouse.rowgroup_pruning={mode}")
                assert run(query) == ["13"]
            scan, = scans(run, query)
            # 'scalar' has a parameterized base restriction, which retains the ordinary path.
            if query == base:
                assert scan.get("Lakehouse Cut Projected Columns Applied") == 2, scan
            else:
                assert scan["Node Type"] == "Seq Scan", scan
        repeated = "SELECT id FROM managed WHERE id IN (SELECT k FROM semi_keys) ORDER BY id"
        assert run(repeated) == ["1", "1"]
        scan, = scans(run, repeated)
        assert scan["Lakehouse Cut Projected Columns Applied"] == 1
        independent = ("SELECT a.extra FROM managed a JOIN semi_keys d ON a.id=d.k "
                       "WHERE a.id IN (SELECT k FROM semi_keys) "
                       "AND d.k+1 = (SELECT max(k)-7 FROM semi_keys) ORDER BY a.extra")
        assert run(independent) == ["11", "11", "12", "12"]
        scan, = scans(run, independent)
        assert scan["Lakehouse Cut Projected Columns Applied"] == 2, scan
        run("SET plan_cache_mode=force_generic_plan")
        run("PREPARE semi_parameter(integer) AS " + base.replace("SELECT k FROM", "SELECT k + $1 FROM"))
        for query in ("EXECUTE semi_parameter(0)", base.replace("pad IN", "pad NOT IN"),
                      "SELECT extra FROM managed a WHERE NOT EXISTS (SELECT 1 FROM semi_keys WHERE k=a.pad)",
                      "SELECT extra, (SELECT sum(k) FROM semi_keys WHERE k=a.id) FROM managed a "
                      "WHERE a.pad IN (SELECT k FROM semi_keys)"):
            scan, = scans(run, query, execute=False)
            assert scan["Node Type"] == "Seq Scan", scan
        assert not run(base.replace("pad IN", "pad NOT IN"))
        print("passed semi-join duplicate and NULL semantics and parameter fallback", flush=True)


def bounds(lo, hi, field=1):
    return {name: [{"key": field, "value": v.to_bytes(8, "little", signed=True)}]
            for name, v in (("lower_bounds", lo), ("upper_bounds", hi))}


def v2_coverage():
    bands = {i: bounds(i + 1, i + 2) for i in (0, 10, 20)}
    objects = {}
    with enrolled(bands=bands, object_store=objects) as (db, role, run, calls):
        def check(statement, keep, *, applied=True):
            calls.clear()
            scan, = scans(run, statement)
            assert scan["Lakehouse Cut Pruning Applied"] is applied, scan
            assert scan["Iceberg files examined"] == len(bands), scan
            # one rule for both faces: the line is printed only when something was pruned
            assert scan.get("Iceberg files pruned", 0) == len(bands) - len(keep), scan
            actual = {path.rsplit("/", 1)[-1] for method, path in calls
                      if method == "GET" and path.endswith(".parquet")}
            assert actual == {f"band-{i}.parquet" for i in keep}, (actual, keep)

        for where, keep, expected in (
            ("id=11", [10], ["11", "11"]),
            ("id BETWEEN 2 AND 11", [0, 10], ["2", "11", "11"]),
            ("id IN (1,22)", [0, 20], ["1", "1", "22"]),
            ("id < 2 OR id > 21", [0, 20], ["1", "1", "22"]),
            ("(id > 10 AND id < 13) OR id = 11", [10], ["11", "11", "12"]),
            ("id > 22", [], []),
            ("id <= 2 AND pad IS NULL", [0], ["1"]),
            ("id >= 1", list(bands), ["1", "1", "2", "11", "11", "12", "21", "21", "22"]),
        ):
            query = f"SELECT id FROM managed WHERE {where} ORDER BY id"
            run("SET lakehouse.rowgroup_pruning=off")
            assert run(query) == expected, where
            run("SET lakehouse.rowgroup_pruning=on")
            assert run(query) == expected, where
            check(query, keep)
        # A partial hint could hide division by zero in an excluded file.
        risky = ("SELECT id FROM managed WHERE 1/(id-11)>0 AND "
                 "(id=1 OR id=2 OR id=3 OR id=4 OR id=5)")
        for mode in ("off", "on"):
            run(f"SET lakehouse.rowgroup_pruning={mode}")
            run(risky, "22012")
        query = "SELECT extra FROM managed WHERE id=1 ORDER BY extra"
        run("PREPARE anchor AS " + query)
        check("EXECUTE anchor", [0])
        run("SET lakehouse.rowgroup_pruning=off")
        check("EXECUTE anchor", bands, applied=False)
        run("SET lakehouse.rowgroup_pruning=on")
        run("BEGIN")
        run("DECLARE prior NO SCROLL CURSOR FOR " + query)
        sql(db, "INSERT INTO managed VALUES (1,NULL,14)")
        assert run("FETCH ALL FROM prior") == ["11", "12"]
        run("COMMIT")
        assert run("EXECUTE anchor") == ["11", "12", "14"]
        check("EXECUTE anchor", bands)
        sql(db, "INSERT INTO managed VALUES (42,NULL,42)")
        only_local = "SELECT extra FROM managed WHERE id=42"
        assert run(only_local) == ["42"]
        check(only_local, bands)
        run("BEGIN")
        sql(db, f"GRANT INSERT ON managed TO {role}")
        run("INSERT INTO managed VALUES (1,NULL,15)")
        calls.clear()
        run("EXECUTE anchor", "0A000")
        assert not any(path.endswith(".parquet") for _, path in calls), calls
        run("ROLLBACK")
        assert run("EXECUTE anchor") == ["11", "12", "14"]
        # With reusable metadata, alternate predicates while reading the same pin.
        run("RESET ROLE")
        run("SET lakehouse.parquet_metadata_cache=full")
        run(f"SET ROLE {role}")
        assert run("SHOW lakehouse.parquet_metadata_cache") == ["full"]
        for width in (1, 4):
            run(f"SET lakehouse.file_open_concurrency={width}")
            assert run(only_local) == ["42"]
            assert run("EXECUTE anchor") == ["11", "12", "14"]
            check("EXECUTE anchor", bands)
            run(risky, "22012")
        # A staged match cannot hide a missing, disjoint published input.
        del objects[next(key for key in objects if key.endswith("band-20.parquet"))]
        run(only_local, "LD001")
    # Absent, inverted or unrelated metrics cannot exclude these files.
    uncertain = {0: {}, 10: bounds(100, 1), 20: bounds(0, 0, field=99)}
    with enrolled(bands=uncertain) as (_, _, run, calls):
        q = "SELECT id FROM managed WHERE id = 11"
        assert run(q) == ["11", "11"]
        scan, = scans(run, q)
        assert "Iceberg files pruned" not in scan, scan      # printed only when something was pruned
    print("passed managed v2 bounds, signed reads, cached plans and mixed task retention", flush=True)


def mixed_schema_validation():
    """A mixed cut must check even a published file whose bounds exclude the only match."""
    bands = {0: bounds(1, 2), 10: bounds(11, 12)}
    with enrolled_database(bands=bands, extra_added=True) as (db, role, _):
        settings = f"SET lakehouse.stats_source=recorded; SET ROLE {role}; "
        query = "SELECT extra FROM managed WHERE id=42"
        # A base-only cut can use the file IDs to rule out the older file.
        assert sql(db, settings + "SET lakehouse.rowgroup_pruning=on; " + query) == ""
        sql(db, "INSERT INTO managed VALUES (42,NULL,42)")
        for mode in ("off", "on"):
            guard.refused(db, settings + f"SET lakehouse.rowgroup_pruning={mode}; " + query,
                          "58030", "band-0.parquet", '"extra"')
    print("passed mixed v2 schema validation after schema expiry", flush=True)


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
            guard.refused(db, prefix + "SELECT id FROM managed", *failure)
            guard.refused(db, prefix + "SELECT id FROM managed WHERE id > 99", *failure)
        else:
            assert sql(db, prefix + query + " ORDER BY id").splitlines() == ["1", "1", "2"]
            plan = json.loads(sql(db, prefix + "EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) " + query))[0]["Plan"]
            assert plan["Lakehouse Cut Projected Columns Applied"] == applied, plan
            if ice_type in ("float", "double"):
                assert plan["Iceberg Arrow mask rows examined"] == 3, plan
                assert plan["Iceberg Arrow mask rows rejected"] == 0, plan
            else:
                assert "Iceberg Arrow mask rows examined" not in plan, plan
                assert "Iceberg Arrow mask rows rejected" not in plan, plan
            # A column whose conversion must not be omitted widens the candidate.
            assert "Lakehouse Projection" not in plan, plan
            if ice_type in ("float", "double"):
                sql(db, "INSERT INTO managed VALUES (1,7,NULL)")
                mixed = json.loads(sql(db, prefix + "EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) "
                                       "SELECT id FROM managed WHERE id = 2"))[0]["Plan"]
                assert mixed["Lakehouse Cut Pruning Applied"], mixed
                assert mixed["Iceberg Arrow mask rows examined"] == 3, mixed
                assert mixed["Iceberg Arrow mask rows rejected"] == 2, mixed
                assert mixed["Rows Removed by Filter"] == 1, mixed
        assert any(path.endswith("rows.parquet") for _, path in calls)
        print("passed", pg_type, failure or applied, flush=True)


def v3_conversion():
    # The parent has no deletes. Projection can only skip a side column
    # whose PostgreSQL conversion is total for the Iceberg type.
    for pg, ice, value, failure in (
        ("smallint", "int", 40000, ("22003", "40000", "smallint")),
        ("varchar(4)", "string", "toolong", ("22001", "too long")),
        ("text", "string", "a\x00b", ("22000", "interior NUL")),
        ("integer", "int", 40000, None),
    ):
        with disposable() as (db, role), TemporaryDirectory() as tmp:
            root = f"s3://warehouse/{db}"
            route = f"/v1/enrolled/namespaces/{db}/tables/events"
            objects, pointer, _, _ = guard.anchor_objects(Path(tmp), root, guard.V3_PARENT, side=(ice, value))
            with guard.origins(objects, route, pointer) as (origin, _):
                sql(db, "CREATE EXTENSION lakehouse")
                binding = {"catalog_endpoint": origin, "object_endpoint": origin, "catalog_prefix": "enrolled",
                           "storage_root": root, "table_uuid": guard.V3_UUID}
                reader.enroll_managed_reader(db, role, binding, "score bigint, side " + pg, 0, 0, guard.V3_PARENT)
                for setting in ("off", "on"):
                    prefix = (f"SET lakehouse.stats_source=recorded; SET lakehouse.rowgroup_pruning={setting}; "
                              f"SET ROLE {role}; ")
                    query = "SELECT score FROM managed"
                    if failure:
                        for statement in ("SELECT * FROM managed", query, query + " WHERE score > 0"):
                            guard.refused(db, prefix + statement, *failure)
                    else:
                        assert sql(db, prefix + query + " ORDER BY score").splitlines() == ["10", "20", "20", "30"]
                        if setting == "on":
                            stmt = prefix + "EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) " + query
                            plan = json.loads(sql(db, stmt))[0]["Plan"]
                            assert plan["Lakehouse Cut Projected Columns Applied"] == 1, plan
                            filtered = json.loads(sql(db, stmt + " WHERE score = 10"))[0]["Plan"]
                            assert "Iceberg Arrow mask rows examined" not in filtered, filtered
                            assert filtered["Rows Removed by Filter"] == 3, filtered
    print("passed v3 conversion checks and safe omission", flush=True)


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
    mask_evidence()
    boolean_masks()
    decimal_error_parity()
    decimal_masks()
    decimal_batch_boundary()
    decimal_filter_first()
    floating_masks()
    cut_mask_rescan()
    v3_conversion()
    projection_only()
    inner_join_projection()
    semi_join_projection()
    v2_coverage()
    mixed_schema_validation()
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
