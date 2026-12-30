"""Cost-selected grouped membership on pinned Iceberg data with position deletes."""
import argparse
from importlib import import_module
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


def membership(key="device", value="source_id"):
    return f"""
        WITH pairs AS (
            SELECT b.{key}
            FROM signals a, signals b
            WHERE b.{value} <> a.{value} AND b.{key} = a.{key})
        SELECT count(*) FROM signals
        WHERE {key} IN (SELECT {key} FROM pairs)
          AND {key} IN (SELECT {key} FROM pairs)
          AND serial_id >= 100
    """


def check(sql, endpoint, ddl, calls):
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
    sql("ALTER FOREIGN TABLE remote.web_sales OPTIONS (DROP snapshot_id)")
    expect(query, False)
    expect(query, False, dynamic)
    print("grouped membership matched the oracle and declined unsafe consumers and unpinned scans")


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
            check(sql, endpoint, ddl, calls)


if __name__ == "__main__":
    main()
