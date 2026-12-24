"""Exercise the stock PG19 pivot with pinned Iceberg inputs and a DuckDB oracle.

Run on a disposable stock cluster. The REST and object origins are loopback
fixtures. Each table has an extra physical row removed by a position delete.
"""
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import duckdb

from embedded_reader_fixture import materialize
from publication_fixture import sql

parity = import_module("cte-pivot-parity")
pivot = import_module("cte-pivot-check")
origins = import_module("managed-v3-delete-guard").origins
TABLES = ("customer", "date_dim", "store_sales", "catalog_sales", "web_sales")
TYPES = {"DATE": "date", "INTEGER": "int", "BIGINT": "long", "DOUBLE": "double", "VARCHAR": "string",
         "DECIMAL(7,2)": "decimal(7, 2)"}
LOAD = "\\pset null '<NULL>'\nLOAD 'anvai_lake_fdw'; SET lakehouse.stats_source = recorded; "


def iceberg(db, oracle, root, tables=TABLES, bounds=None):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "local"}}'}
    foreign = []
    for table in tables:
        result = oracle.execute(f"SELECT * FROM {table}")
        columns = [(col[0], str(col[1])) for col in result.description]
        fields = [{"id": i, "name": name, "type": TYPES[typ], "required": False}
                  for i, (name, typ) in enumerate(columns, 1)]
        rows = result.fetchall()
        vector = {
            "table": {"table_uuid": str(uuid4()), "snapshot_id": "501", "schema_id": 1,
                      "ref": "main", "format_version": 2, "partition_spec": []},
            "schema": fields,
            "data_files": [{"id": "part.parquet", "physical_fields": fields,
                            "rows": rows + [rows[0]], "data_sequence_number": 1}],
            "position_deletes": [{"data_file": "part.parquet", "positions": [len(rows)],
                                  "data_sequence_number": 2}],
            "equality_deletes": [],
        }
        if bounds and table in bounds:
            vector["data_files"][0]["bounds"] = bounds[table]
        location = f"s3://warehouse/{db}/{table}"
        metadata = materialize(vector, root / table, location)
        objects[f"/v1/local/namespaces/{db}/tables/{table}"] = json.dumps({
            "metadata-location": f"{location}/metadata/{metadata.name}",
            "metadata": json.loads(metadata.read_text()),
        }).encode()
        ddl = ", ".join(f"{name} {typ if typ != 'DOUBLE' else 'double precision'}"
                        for name, typ in columns)
        foreign.append(f"CREATE FOREIGN TABLE remote.{table} ({ddl}) SERVER catalog "
                       f"OPTIONS (table '{db}.{table}', snapshot_id '501');")
    objects.update({f"/warehouse/{db}/{p.relative_to(root)}": p.read_bytes()
                    for p in root.rglob("*") if p.is_file()})
    return objects, "\n".join(foreign)


def check_plan(db, query, schema, setting, folded):
    setup = LOAD + f"SET search_path = {schema}; SET client_min_messages = debug1; "
    if setting:
        setup += f"SET lakehouse.cte_pivot = {setting}; "
    plan, trace = pivot.psql_both(db, setup + "EXPLAIN (COSTS OFF, VERBOSE) " + query)
    assert ("Foreign Scan" in plan) == (schema != "public"), plan
    assert ("cte-pivot: folded" in trace) == folded, (schema, setting, trace)
    assert ("any_value(" in plan) == folded, plan
    assert ("FILTER (WHERE" in plan) == folded, plan
    return plan


def check_handler_metadata(db, query):
    # Handler ownership and name restrict planning. Metadata changes alone
    # can leave a previously built generic plan in this backend.
    handler = "lakehouse.lakehouse_fdw_handler()"
    for change in [f"ALTER EXTENSION lakehouse DROP FUNCTION {handler}",
                   f"ALTER FUNCTION {handler} RENAME TO another_handler"]:
        plans = sql(db, LOAD + f"""
            BEGIN;
            SET LOCAL search_path = remote;
            SET LOCAL lakehouse.cte_pivot = on;
            SET LOCAL plan_cache_mode = force_generic_plan;
            PREPARE tagged AS {query.rstrip().rstrip(";")};
            EXPLAIN (COSTS OFF, VERBOSE) EXECUTE tagged;
            {change};
            DISCARD PLANS;
            SELECT 'after_discard';
            EXPLAIN (COSTS OFF, VERBOSE) EXECUTE tagged;
            ROLLBACK;
        """)
        before, after = plans.split("after_discard")
        assert "any_value(" in before and "FILTER (WHERE" in before, (change, before)
        assert "Foreign Scan" in after and "FILTER (WHERE" not in after, (change, after)
        assert "any_value(" not in after, (change, after)
    print("discarded generic plan declined after handler detach and rename")


def exercise(db, oracle, root):
    setup = parity.fixture(288)
    oracle.execute(setup)
    objects, foreign = iceberg(db, oracle, root)
    with origins(objects) as (endpoint, calls):
        sql(db, setup + f"""
            CREATE EXTENSION lakehouse;
            CREATE SCHEMA remote;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {foreign}

            -- Same function name and ABI, outside the extension.
            CREATE FUNCTION public.lakehouse_fdw_handler() RETURNS fdw_handler
                AS '$libdir/anvai_lake_fdw', 'lakehouse_fdw_handler' LANGUAGE C;
            CREATE FOREIGN DATA WRAPPER other_fdw HANDLER public.lakehouse_fdw_handler;
            CREATE SERVER other FOREIGN DATA WRAPPER other_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER other OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE SCHEMA unrelated;
            {foreign.replace("remote.", "unrelated.").replace("SERVER catalog", "SERVER other")}

            -- Only the parent appears in the CTE before core expands its children.
            CREATE TABLE public.partitioned_date (LIKE public.date_dim) PARTITION BY LIST (d_year);
            CREATE FOREIGN TABLE unrelated.date_partition PARTITION OF public.partitioned_date
                DEFAULT SERVER other OPTIONS (table '{db}.date_dim', snapshot_id '501');
            CREATE TABLE public.inherited_date (LIKE public.date_dim);
            CREATE FOREIGN TABLE unrelated.date_child () INHERITS (public.inherited_date)
                SERVER other OPTIONS (table '{db}.date_dim', snapshot_id '501');
        """)
        for n, copies in [(4, 64), (11, 16), (78, 16)]:
            query = (parity.QUERIES / f"query{n}.sql").read_text()
            rows = oracle.execute(query).fetchall()
            assert sum(row[0] == "shared" for row in rows) == copies
            expected = ["|".join("<NULL>" if x is None else x for x in row) for row in rows]
            wrapped = f"SELECT count(*) FROM ({query.strip().rstrip(';')}) q;"
            check_plan(db, wrapped, "public", "on", False)
            check_plan(db, wrapped, "remote", None, False)
            check_plan(db, wrapped, "remote", "on", True)
            for setting in ("off", "on"):
                count = sql(db, LOAD + f"SET search_path = remote; SET lakehouse.cte_pivot = {setting}; "
                            + wrapped)
                assert count == str(len(rows)), (n, setting, count)
            check_plan(db, query, "public", "on", False)
            check_plan(db, query, "unrelated", "on", False)
            check_plan(db, query.replace("store_sales", "unrelated.store_sales"), "remote", "on", False)
            local = query.replace("date_dim", "public.date_dim")
            check_plan(db, local, "remote", "on", True)
            check_plan(db, query.replace("date_dim", "ONLY public.inherited_date"), "remote", "on", True)
            controls = [(query, "off"), (query, "on"), (local, "on")]
            for parent, child in [("partitioned_date", "date_partition"), ("inherited_date", "date_child")]:
                indirect = query.replace("date_dim", f"public.{parent}")
                plan = check_plan(db, indirect, "remote", "on", False)
                assert f"Foreign Scan on unrelated.{child}" in plan, plan
                controls.append((indirect, "on"))
            check_plan(db, query, "remote", None, False)
            check_plan(db, query, "remote", "off", False)
            plan = check_plan(db, query, "remote", "on", True)
            fenced = query.replace("year_total as (", "year_total as materialized (")
            assert fenced != query
            check_plan(db, fenced, "remote", "on", False)
            controls.append((fenced, "on"))
            for statement, setting in controls:
                actual = sql(db, LOAD + f"SET search_path = remote; SET lakehouse.cte_pivot = {setting}; "
                             + statement)
                assert actual.splitlines() == expected, (n, setting, actual, expected)
            print(f"stock q{n} rows={len(rows)} shared={copies} duckdb={duckdb.__version__} "
                  f"foreign_scans={plan.count('Foreign Scan')} filtered_aggregates=yes "
                  "merge=yes heap=unchanged materialized=unchanged partition=unchanged inheritance=unchanged")
            if n == 11:
                grants = """
                    GRANT USAGE ON SCHEMA remote TO {role};
                    GRANT SELECT ON ALL TABLES IN SCHEMA remote TO {role};
                    CREATE USER MAPPING FOR {role} SERVER catalog OPTIONS
                        (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                """
                for statement, result in [(query, expected), (wrapped, [str(len(rows))])]:
                    pivot.check_prepared_permissions(db, statement, result, grants,
                                                     LOAD + "SET search_path = remote; ")
                print("generic plan merged across role/grant changes = yes/no/yes/no")
                check_handler_metadata(db, query)
        assert sql(db, LOAD + "SHOW lakehouse.cte_pivot") == "off"
        paths = {path for method, path in calls if method == "GET"}
        for table in TABLES:
            assert f"/warehouse/{db}/{table}/data/part.parquet" in paths, paths
            assert f"/warehouse/{db}/{table}/data/position-0.parquet" in paths, paths


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires Python assertions")
    db = "stock_pivot_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        if int(sql(db, "SHOW server_version_num")) < 180000:
            # PostgreSQL 17: the CTE pivot is not built; only that its
            # setting is not defined.
            sql(db, "CREATE EXTENSION lakehouse")
            try:
                sql(db, "LOAD 'anvai_lake_fdw'; SHOW lakehouse.cte_pivot")
            except RuntimeError as error:
                assert 'unrecognized configuration parameter "lakehouse.cte_pivot"' in str(error), error
            else:
                raise AssertionError("lakehouse.cte_pivot is defined on PostgreSQL 17")
            print("stock pivot: not built on PostgreSQL 17, no setting")
            raise SystemExit(0)
        pivot.check_registered_setting(db, stock=True)
        with TemporaryDirectory() as directory, duckdb.connect(":memory:") as oracle:
            exercise(db, oracle, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE {db}")
