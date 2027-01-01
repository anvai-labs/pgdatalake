"""Cost-selected grouped membership on pinned and catalog-current Iceberg tables."""
import argparse
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

admission = import_module("fdw-file-open-admission-check")
stock = import_module("stock-pivot-check")
query = (Path(__file__).resolve().parents[4] /
         "scripts/perf/tpcds/queries99/query99.sql").read_text().strip().rstrip(";")
tables = ("web_sales", "web_returns", "date_dim", "customer_address", "web_site", "signals")
data = """
CREATE TABLE signals AS SELECT i::integer AS serial_id, (i % 32)::integer AS device,
    (i % 7)::bigint AS source_id, 1::bigint AS fixed_id,
    (i % 512)::integer AS batch,
    (CASE WHEN i < 400 THEN 0 ELSE i END)::integer AS hot_key FROM range(4096) t(i);
CREATE TABLE web_sales(ws_order_number bigint,ws_warehouse_sk bigint,
  ws_ship_date_sk bigint,ws_ship_addr_sk bigint,ws_web_site_sk bigint,
  ws_ext_ship_cost numeric(7,2),ws_net_profit numeric(7,2));
INSERT INTO web_sales VALUES
  (1,1,1,1,1,2,4),(1,1,1,1,1,2,4),(1,2,3,1,1,5,6),
  (2,1,1,1,1,9,9),(2,NULL,1,1,1,9,9),(3,3,1,1,1,1,1),(3,3,1,1,1,1,1),
  (NULL,2,1,1,1,3,3),(NULL,1,1,1,1,3,3),
  (4,1,2,1,1,2,NULL),(4,4294967297,2,1,1,3,1),
  (5,1,1,1,1,2,3),(5,2,1,1,1,2,3);
CREATE TABLE web_returns(wr_order_number bigint);
INSERT INTO web_returns VALUES (1),(1),(2),(3),(4),(NULL);
CREATE TABLE date_dim(d_date_sk bigint,d_date date);
INSERT INTO date_dim VALUES (1,'2001-04-01'),(2,'2001-05-31'),(3,'2001-06-01');
CREATE TABLE customer_address(ca_address_sk bigint,ca_state varchar);
INSERT INTO customer_address VALUES (1,'VA'),(1,'VA'),(2,'CA');
CREATE TABLE web_site(web_site_sk bigint,web_company_name varchar);
INSERT INTO web_site VALUES (1,'pri'),(2,'other');
"""


class Catalog(dict):
    """Advance one table after returning the old answer to a prepared execution."""

    pending = None

    def __getitem__(self, key):
        answer = super().__getitem__(key)
        if self.pending and key == self.pending[0]:
            self[key] = self.pending[1]
            self.pending = None
        return answer

    def overwrite_after_load(self, route):
        previous = json.loads(self[route])["metadata"]
        fields = previous["schemas"][-1]["fields"]
        # Only the new key has two sources. A stale producer with a fresh
        # consumer would match one row, the reverse would match none.
        rows = [(100, 777, 1, 1, 0, 0), (101, 777, 2, 1, 0, 0), (102, 0, 1, 1, 0, 0)]
        vector = {
            "table": {"table_uuid": previous["table-uuid"], "snapshot_id": "502",
                      "schema_id": 1, "ref": "main", "format_version": 2, "partition_spec": []},
            "schema": fields,
            "data_files": [{"id": "new.parquet", "physical_fields": fields,
                            "rows": rows, "data_sequence_number": 3}],
            "position_deletes": [], "equality_deletes": [],
        }
        location = previous["location"] + "/next"
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata = stock.materialize(vector, root, location)
            prefix = location.removeprefix("s3:/")
            self.update({f"{prefix}/{p.relative_to(root)}": p.read_bytes()
                         for p in root.rglob("*") if p.is_file()})
            self.pending = (route, json.dumps({
                "metadata-location": f"{location}/metadata/{metadata.name}",
                "metadata": json.loads(metadata.read_bytes()),
            }).encode())


def membership(key="device", value="source_id", *, table="signals", outer="AND serial_id >= 100"):
    return f"""
        WITH pairs AS (
            SELECT b.{key}
            FROM {table} a, {table} b
            WHERE b.{value} <> a.{value} AND b.{key} = a.{key})
        SELECT count(*) FROM {table}
        WHERE {key} IN (SELECT {key} FROM pairs)
          AND {key} IN (SELECT {key} FROM pairs)
          {outer}
    """


def check_managed(sql, calls, endpoint):
    # Both table kinds share the same pinned v2 files and position deletes.
    sql("CREATE SCHEMA managed")
    for name in tables:
        sql(f"""
            CREATE TABLE managed.{name} (LIKE remote.{name}) USING lakehouse
                WITH (write_mode='cow');
            SELECT lakehouse.attach_table('managed.{name}', 'membership.{name}', 'catalog');
            UPDATE lakehouse.managed_tables SET snapshot_id='501'
              WHERE relid='managed.{name}'::regclass;
        """)
    sql("GRANT USAGE ON SCHEMA managed TO membership_reader; "
        "GRANT SELECT ON ALL TABLES IN SCHEMA managed TO membership_reader")
    settings = ("SET search_path=managed; SET lakehouse.stats_source=dynamic; "
                "SET max_parallel_workers_per_gather=0; ")
    marker = "SELECT '---NEXT---';"

    def same(statement, grouped, answer=None, force=True, prefix=settings):
        """One answer for off, auto and force. The plan says which one grouped."""
        results = []
        for mode, expected in [("off", False), ("auto", grouped), ("force", force)]:
            text = sql(prefix + f"SET lakehouse.grouped_membership={mode}; " + marker +
                       "EXPLAIN (COSTS OFF, VERBOSE) " + statement + ";" + marker + statement)
            _, plan, result = text.split("---NEXT---")
            assert ("Filter: (count(DISTINCT" in plan) == expected, (mode, plan)
            results.append(result.strip())
        assert len(set(results)) == 1 and results[0] == (answer or results[0]), results

    dense = membership()
    joined = membership("source_id", "device").replace(
        "SELECT source_id FROM pairs)",
        "SELECT wr_order_number FROM web_returns, pairs WHERE wr_order_number = source_id)", 1)
    # Cost decides as on foreign tables: dense keys group, unique keys do not.
    same(dense, True, answer="3996")
    same(membership("serial_id"), False, answer="0")
    same(membership(value="fixed_id"), False, answer="0")
    same(query, False, answer="2|18.00|18.00")
    same(dense, True, prefix=settings + "SET ROLE membership_reader; ", answer="3996")
    # Either kind can produce the keys for the other.
    same(joined, True)
    same(joined.replace("FROM web_returns", "FROM remote.web_returns"), True)
    same(dense.replace("FROM signals a, signals b", "FROM remote.signals a, remote.signals b"), True)
    same(dense.replace("signals b", "remote.signals b"), False, force=False)
    # A scan that names its own snapshot is another input, even for the same one.
    same(joined.replace("FROM web_returns", "FROM remote.web_returns")
         .replace("= source_id)", "= source_id FOR VERSION AS OF 501)"), False, force=False)
    same(dense.replace(" IN (", " NOT IN (", 1), False, force=False)


def check(sql, endpoint, ddl, calls, objects, *, fork):
    sql(f"""
        CREATE EXTENSION lakehouse;
        CREATE SCHEMA remote;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}',warehouse 'smoke',s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
          (s3_access_key 'fixture',s3_secret_key 'fixture-secret');
        {ddl}
    """)
    settings = ("SET search_path=remote; SET lakehouse.stats_source=recorded; "
                "SET max_parallel_workers_per_gather=0; ")
    on = settings + "SET lakehouse.grouped_membership=force; "

    def expect(statement, applied, prefix=on):
        plan = sql(prefix + "EXPLAIN (COSTS OFF, VERBOSE) " + statement)
        assert ("Filter: (count(DISTINCT" in plan) == applied, plan
        return plan

    off = settings + "SET lakehouse.grouped_membership=off; "
    assert sql("SHOW lakehouse.grouped_membership") == "auto"
    expect(query, False, settings)
    assert sql(settings + query) == "2|18.00|18.00"
    expect(query, True)
    assert sql(on + query) == "2|18.00|18.00"
    expect("SELECT count(*) FROM (" + query + ") q", True)
    assert sql(on + "SELECT count(*) FROM (" + query + ") q") == "1"

    # Hold the statement and row count fixed while changing the planner's
    # evidence. No recorded statistics yet. The manifest has integer bounds.
    dynamic = settings + "SET lakehouse.stats_source=dynamic; "
    start = len(calls)
    expect(membership(), False, settings)
    assert calls[start:] == [], calls[start:]
    expect(membership(), False, dynamic + "SET lakehouse.grouped_membership=off; ")
    baseline = calls[start:]
    start = len(calls)
    expect(membership(), True, dynamic)
    assert baseline and sorted(calls[start:]) == sorted(baseline), (baseline, calls[start:])
    assert baseline.count(("GET", "/v1/local/namespaces/membership/tables/signals")) == 1, baseline
    expect(membership("serial_id"), False, dynamic)
    expect(membership(value="fixed_id"), False, dynamic)
    # One hot key dominates the join despite the high global distinct count.
    expect(membership("hot_key"), False, dynamic)
    sql("ANALYZE remote.signals")
    expect(membership("hot_key"), True, settings)
    expect(membership("hot_key"), True, dynamic)
    expect(membership(), True, settings)
    if int(sql("SHOW server_version_num")) >= 190000:
        for budget, spills in [("64kB", True), ("128MB", False)]:
            messages = []
            start = len(calls)
            arm = settings + f"SET client_min_messages=debug1; SET work_mem='{budget}'; "
            baseline_plan = expect(membership(), True, arm)
            shadow = sql(arm + "SET lakehouse.reader_shadow=on; "
                         "EXPLAIN (COSTS OFF, VERBOSE) " + membership(), messages=messages)
            assert shadow == baseline_plan and len(calls) == start
            log = [m for m in messages if "CTE spill shadow" in m]
            assert len(log) == 1 and ("extra_cost=0.00/0.00" not in log[0]) == spills, log
    expect(membership("serial_id"), False, settings)
    expect(membership(value="fixed_id"), False, settings)
    expect(membership(), False, settings + "SET enable_sort=off; ")
    expect(membership("batch"), True, settings)
    expect(membership("batch"), False, settings + "SET cpu_tuple_cost=0; ")
    for stmt, result in [(membership(), "3996"), (membership("serial_id"), "0"),
                         (membership("hot_key"), "300"),
                         (membership(value="fixed_id"), "0")]:
        assert sql(off + stmt) == sql(settings + stmt) == sql(on + stmt) == result

    # No query identifiers, names or literal matching in the optimizer.
    expect(query.replace("ws_wh", "other_name").replace("wh1", "x"), True)
    for old, new in [
        ("ws_wh as", "ws_wh as materialized"),
        ("ws2.ws_warehouse_sk wh2", "ws2.ws_ship_date_sk wh2"),
        ("from ws_wh)", "from ws_wh offset 0)"),
        ("from ws_wh)", "from ws_wh union all select 0)"),
        ("ws_wh as", "ws_wh as not materialized"),
        ("<>", "="),
        ("<>", "IS DISTINCT FROM"),
        ("ws1.ws_warehouse_sk <>", "ws1.ws_ship_date_sk <>"),
        ("ws1.ws_order_number =", "ws1.ws_ship_date_sk ="),
        ("ws2.ws_warehouse_sk)", "ws2.ws_warehouse_sk AND ws1.ws_order_number > 1)"),
        ("ws1.ws_order_number in", "ws1.ws_order_number not in"),
        ("select ws_order_number\n", "select wh1\n"),
        ("from ws_wh)", "from ws_wh limit 1)"),
        ("from ws_wh)", "from ws_wh where wh2>0)"),
        ("wr_order_number = ws_wh.ws_order_number", "wr_order_number = ws_wh.wh1"),
        ("interval '60 days'", "interval '1 month'"),
        ("and ca_state", "and random() > 0 and ca_state"),
        ("ws2.ws_warehouse_sk wh2", "random() wh2"),
        ("sum(ws_net_profit)", "(select count(*) from ws_wh)"),
    ]:
        stmt = query.replace(old, new)
        assert stmt != query, old
        expect(stmt, False)
    producer = query.split("count(distinct", 1)[0]
    expect(producer + "count(*) FROM ws_wh", False)
    expect(producer + "count(distinct ws_order_number) FROM web_sales "
           "WHERE ws_order_number IN (SELECT ws_order_number FROM ws_wh) OR "
           "ws_order_number IN (SELECT ws_order_number FROM ws_wh)", False)
    expect(producer + "count(*) FROM ws_wh a, ws_wh b", False)
    expect(query.replace("ws1.ws_order_number = ws2.ws_order_number",
                         "ws2.ws_order_number = ws1.ws_order_number"), True)
    expect(query.replace(
        "from ws_wh)", "from ws_wh order by ws_order_number)"), False)

    # The extra HAVING comparison is optional. A role change or a change
    # to its EXECUTE privilege must invalidate a cached generic plan.
    sql("""
        CREATE ROLE membership_reader;
        GRANT USAGE ON SCHEMA remote, lakehouse TO membership_reader;
        GRANT USAGE ON FOREIGN SERVER catalog TO membership_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA remote TO membership_reader;
        CREATE USER MAPPING FOR membership_reader SERVER catalog OPTIONS
          (s3_access_key 'fixture',s3_secret_key 'fixture-secret');
    """)
    if fork:
        check_managed(sql, calls, endpoint)
    explain = "EXPLAIN (COSTS OFF) EXECUTE membership_test;"
    acl = "EXECUTE ON FUNCTION pg_catalog.int8gt(bigint,bigint)"
    marker = "SELECT '---NEXT---';"
    plans = sql(on + "SET plan_cache_mode=force_generic_plan; PREPARE membership_test AS " + query +
                ";" + explain + f"REVOKE {acl} FROM PUBLIC; SET ROLE membership_reader;" + marker +
                explain + "RESET ROLE;" + f"GRANT {acl} TO PUBLIC; SET ROLE membership_reader;" + marker +
                explain).split("---NEXT---")
    assert ["Filter: (count(DISTINCT" in plan for plan in plans] == [True, False, True], plans
    # Only a table grant admits the early cost estimate. The same query
    # remains executable with grants on just the referenced columns.
    reader = settings + "SET ROLE membership_reader; "
    expect(membership(), True, reader)
    assert sql(reader + membership()) == "3996"
    sql("REVOKE SELECT ON remote.signals FROM membership_reader; "
        "GRANT SELECT (serial_id, device, source_id) ON remote.signals TO membership_reader")
    expect(membership(), False, reader)
    assert sql(reader + membership()) == "3996"
    # A local relation must stay outside the matcher even when all other
    # tables use our FDW and both aliases refer to that same relation.
    sql("CREATE TABLE remote.local_sales (LIKE remote.web_sales)")
    expect(query.replace("web_sales ws1,web_sales ws2", "local_sales ws1,local_sales ws2"), False)
    # Catalog-current bindings use the same eligibility and cost tests.
    # Rename both the relation and CTE while keeping the underlying table
    # and its column statistics. The dense key wins, a unique key does not.
    sql("ALTER FOREIGN TABLE remote.signals OPTIONS (DROP snapshot_id); "
        "ALTER FOREIGN TABLE remote.signals RENAME TO readings")
    dense = membership().replace("signals", "readings").replace("pairs", "candidates")
    unique = membership("serial_id").replace("signals", "readings")
    expect(dense, False, off)
    expect(dense, False, reader)
    assert sql(reader + dense) == "3996"
    expect(dense.replace(" IN (", " NOT IN (", 1), False)
    for mode in (settings, dynamic):
        expect(dense, True, mode)
        expect(unique, False, mode)
        original = mode + "SET lakehouse.grouped_membership=off; "
        assert sql(mode + dense) == sql(original + dense) == "3996"

    # The grouped producer opens one scan even without reuse. A separate
    # outer read makes two opens, versus three with the original self-join.
    # Each open reads the metadata; the statement asks the catalog once.
    load = ("GET", "/v1/local/namespaces/membership/tables/signals")
    metadata = "/" + json.loads(objects[load[1]])["metadata-location"].split("://", 1)[1]
    independent = "SET lakehouse.reuse_scope=off; "
    for prefix, opens in ((off, 3), (settings, 2)):
        start = len(calls)
        assert sql(prefix + independent + dense) == "3996"
        assert calls[start:].count(load) == 1, calls[start:]
        assert calls[start:].count(("GET", metadata)) == opens, calls[start:]

    # The generic plan must resolve current inputs on each execution. The
    # first execution shares one observation and the second asks again and
    # opens both scans at the new head, even with the same prepared plan.
    objects.overwrite_after_load(load[1])
    start = len(calls)
    plan, result = sql(settings + "SET plan_cache_mode=force_generic_plan; "
                       f"PREPARE current_membership AS {dense}; "
                       "EXPLAIN (COSTS OFF) EXECUTE current_membership;" + marker +
                       "EXECUTE current_membership;" + independent +
                       "EXECUTE current_membership;").split("---NEXT---")
    assert "Filter: (count(DISTINCT" in plan and plan.count("Foreign Scan") == 2, plan
    assert result.split() == ["3996", "2"], result
    assert calls[start:].count(load) == 2, calls[start:]

    # The five-table example is tiny. Use force to isolate legality from
    # cost for a current producer with pinned consumers, then vice versa,
    # then the entirely catalog-current query.
    sql("ALTER FOREIGN TABLE remote.web_sales OPTIONS (DROP snapshot_id)")
    expect(query, True)
    sql("ALTER FOREIGN TABLE remote.web_sales OPTIONS (ADD snapshot_id '501')")
    for table in ("web_returns", "date_dim", "customer_address", "web_site"):
        sql(f"ALTER FOREIGN TABLE remote.{table} OPTIONS (DROP snapshot_id)")
    expect(query, True)
    sql("ALTER FOREIGN TABLE remote.web_sales OPTIONS (DROP snapshot_id)")
    expect(query, True)
    assert sql(off + query) == sql(on + query) == "2|18.00|18.00"
    expect(query.replace("select ws_order_number\n", "select wh1\n"), False)
    print("grouped membership matched the oracle on pinned and current tables and declined unsafe consumers")


def check_reader_vector(sql, db, root, objects):
    # Keep this separate from managed imports and the planner's cost controls.
    path = (Path(__file__).resolve().parents[3] /
            "backend/access/lakehouse/core/pgdatalake-core/tests/fixtures/membership-batches.json")
    vector = json.loads(path.read_text())
    rows = [row for batch in vector["batches"] for row in batch]
    assert vector["columns"] == ["serial_id", "device", "source_id"]
    db.execute("CREATE TABLE probes(serial_id integer, device integer, source_id bigint)")
    db.executemany("INSERT INTO probes VALUES (?, ?, ?)", rows)
    files, ddl = stock.iceberg("membership", db, root, ("probes",))
    objects.update(files)
    sql(ddl)

    # The rewrite accepts aggregate consumers only. Count separately at
    # every outer identity, including duplicates and nonqualifying keys.
    stmt = membership(table="probes", outer="")
    probes = [stmt + f" AND serial_id = {row[0]}" for row in rows]
    for mode in ("off", "force"):
        prefix = f"SET search_path=remote; SET lakehouse.grouped_membership={mode}; "
        plan = sql(prefix + "EXPLAIN (COSTS OFF, VERBOSE) " + probes[0])
        assert ("Filter: (count(DISTINCT" in plan) == (mode == "force"), plan
        counts = sql(prefix + ";".join(probes)).splitlines()
        assert all(n in ("0", "1") for n in counts), counts
        matches = [row for row, n in zip(rows, counts, strict=True) if n == "1"]
        assert [row[0] for row in matches] == vector["outer_ids"], matches
        assert sorted({row[1] for row in matches}) == vector["qualifying_keys"], matches
    print("shared Reader vector matched both SQL plans on membership keys and outer identities")


def check_ordered_membership(sql, db, root, objects):
    # Exercise two full producer batches plus the original edge cases.
    db.execute("""
        CREATE TABLE tail_sales AS SELECT * FROM web_sales;
        DELETE FROM web_sales;
        INSERT INTO web_sales SELECT 100+i//16, 1+i%2, 1, 1, 1, 1.00, -0.50
          FROM range(2048) t(i);
        INSERT INTO web_sales SELECT * FROM tail_sales;
        INSERT INTO web_returns SELECT 100+i FROM range(128) t(i);
    """)
    answer = "130|4114.00|-2030.00"
    row, = db.execute(query).fetchall()
    assert "|".join(map(str, row)) == answer, row
    bounds = {name: [{"key": i, "value": n.to_bytes(8, "little", signed=True)}
                     for i, n in enumerate(values, 1)]
              for name, values in [("lower_bounds", [1, 1]), ("upper_bounds", [227, 4294967297])]}
    files, ddl = stock.iceberg("ordered", db, root, tables[:5], {"web_sales": bounds})
    objects.update(files)
    sql("CREATE SCHEMA ordered_fdw; CREATE SCHEMA ordered_am; " +
        ddl.replace("remote.", "ordered_fdw."))
    for name in tables[:5]:
        sql(f"""
            CREATE TABLE ordered_am.{name} (LIKE ordered_fdw.{name}) USING lakehouse
                WITH (write_mode='cow');
            SELECT lakehouse.attach_table('ordered_am.{name}', 'ordered.{name}', 'catalog');
            UPDATE lakehouse.managed_tables SET snapshot_id='501'
              WHERE relid='ordered_am.{name}'::regclass;
        """)

    def walk(node):
        yield node
        for child in node.get("Plans", []):
            yield from walk(child)

    # Both table kinds get the plan of the statement that groups by itself.
    grouped = """WITH ws_wh AS (
        SELECT ws_order_number FROM web_sales WHERE ws_order_number IS NOT NULL
        GROUP BY ws_order_number HAVING count(DISTINCT ws_warehouse_sk) > 1)
        SELECT """ + query[query.index("count(distinct ws_order_number)"):]
    for schema, scan in (("ordered_fdw", "Foreign Scan"), ("ordered_am", "Custom Scan")):
        for statement in (query, grouped):
            prefix = (f"SET search_path={schema}; SET lakehouse.stats_source=dynamic; "
                      "SET max_parallel_workers_per_gather=0; SET lakehouse.scan_helpers=0; "
                      "SET lakehouse.grouped_membership=auto; ")
            explain = "EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, FORMAT JSON) "
            plan = json.loads(sql(prefix + explain + statement))[0]["Plan"]
            producer, = [n for n in walk(plan) if n.get("Subplan Name", "").startswith("CTE ")]
            read, = [n for n in walk(producer) if n["Node Type"] == scan]
            # The reader leaves out the rows that no key needs.
            assert read["Iceberg membership rows read"] == 2059, producer
            assert read["Actual Rows"] == read["Iceberg membership rows kept"] == 267, producer
            assert producer["Actual Rows"] == 131, producer
            assert sql(prefix + statement) == answer
    print("ordered membership matched both pinned adapters and explicit grouping")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    args = parser.parse_args()
    with TemporaryDirectory() as tmp, duckdb.connect() as db:
        db.execute(data)
        assert db.execute(query).fetchall() == [(2, 18, 18)]
        bounds = {name: [{"key": i, "value": bound.to_bytes(width, "little", signed=True)}
                         for i, (bound, width) in enumerate(zip(values, [4, 4, 8, 8, 4, 4]), 1)]
                  for name, values in [("lower_bounds", [0, 0, 0, 1, 0, 0]),
                                       ("upper_bounds", [4095, 31, 6, 1, 511, 4095])]}
        objects, ddl = stock.iceberg("membership", db, Path(tmp), tables, {"signals": bounds})
        objects = Catalog(objects)
        with stock.origins(objects) as (endpoint, calls), admission.cluster(
                args.bindir, args.module, 4) as sql:
            if int(sql("SHOW server_version_num")) < 180000:
                # PostgreSQL 17: the rewrite is not built; only that its
                # setting is not defined.
                sql("CREATE EXTENSION lakehouse")
                try:
                    sql("LOAD 'anvai_lake_fdw'; SHOW lakehouse.grouped_membership")
                except RuntimeError as error:
                    assert 'unrecognized configuration parameter "lakehouse.grouped_membership"' in str(error), error
                else:
                    raise AssertionError("lakehouse.grouped_membership is defined on PostgreSQL 17")
                print("grouped membership: not built on PostgreSQL 17, no setting")
                return
            check(sql, endpoint, ddl, calls, objects,
                  fork=args.module.name == "lakehouse.so" and int(sql("SHOW server_version_num")) >= 200000)
            check_reader_vector(sql, db, Path(tmp) / "parity", objects)
            if args.module.name == "lakehouse.so" and int(sql("SHOW server_version_num")) >= 200000:
                check_ordered_membership(sql, db, Path(tmp) / "ordered", objects)


if __name__ == "__main__":
    main()
