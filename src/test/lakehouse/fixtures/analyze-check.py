"""ANALYZE for lakehouse foreign tables: real NDV into pg_statistic.

The relsize slice grounded row counts in Iceberg metadata but left join
and qual selectivity on core's DEFAULT_NUM_DISTINCT(200) fallback. With
AnalyzeForeignTable/AcquireSampleRows, ANALYZE (explicit or auto-analyze)
populates real per-column statistics: 5000 rows over 7 distinct grp values
should plan grp = '1' at ~1/7 selectivity after ANALYZE.
"""

import importlib
import os
import re
from uuid import uuid4

from publication_fixture import sql, sql_recorded

trino = importlib.import_module("bound-publication-restart").trino

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")


def plan_rows(name, query):
    plan = sql(name, "EXPLAIN " + query)
    m = re.findall(r"rows=(\d+)", plan)
    assert m, plan
    return [int(x) for x in m]


def main():
    if not __debug__:
        raise RuntimeError("the analyze fixture requires Python assertions")
    ns = "ana_" + uuid4().hex[:12]
    name = "ana_" + uuid4().hex[:8]
    table = f"iceberg.{ns}.events"
    big = f"iceberg.{ns}.events_big"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    trino(f"CREATE TABLE {table} (id bigint, grp varchar) "
          "WITH (format_version = 2)")
    trino(f"INSERT INTO {table} "
          "SELECT x, CAST(x % 7 AS varchar) FROM UNNEST(sequence(1, 5000)) u(x)")
    # multi-task table: 15 INSERTs = 15 data files = 15 scan tasks, well
    # within lakehouse.analyze_budget_mb, so the stratified sampler spreads
    # its 30k positions across all fifteen tasks. (The single-batch
    # 5000-row table holds one task only — it pins selectivity, not the
    # advance across tasks. The reservoir branch is the budget-limited
    # mode's, pinned by fdw-analyze-spread-check.py.) Trino caps sequence()
    # at 10k entries, hence 10k per INSERT.
    trino(f"CREATE TABLE {big} (id bigint, grp varchar) "
          "WITH (format_version = 2)")
    for part in range(15):
        lo = part * 10000 + 1
        trino(f"INSERT INTO {big} "
              f"SELECT x + {part * 10000}, CAST(x % 7 AS varchar) FROM "
              f"UNNEST(sequence(1, 10000)) u(x)")
    try:
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 "
                        f"ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(name, f"""
                CREATE EXTENSION lakehouse;
                CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
                CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS
                    (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                CREATE FOREIGN TABLE events (id bigint, grp varchar) SERVER s
                    OPTIONS (table '{ns}.events');
                CREATE SERVER dead FOREIGN DATA WRAPPER lh OPTIONS
                    (endpoint 'http://localhost:1/catalog', warehouse 'smoke',
                     s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER dead OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                CREATE FOREIGN TABLE dead_events (id bigint, grp varchar) SERVER dead
                    OPTIONS (table '{ns}.events');
            """)

            # The recorded source's fallback before ANALYZE is core's local
            # 1,000-row estimate. The default source (module 06d) has the
            # metadata's rows already, and for a column no statistics describe
            # core's default selectivity: 5,000 rows, one in two hundred.
            recorded = sql_recorded(name, "EXPLAIN SELECT id FROM events WHERE grp = '1'")
            assert [int(x) for x in re.findall(r"rows=(\d+)", recorded)] == [1000], recorded
            r = plan_rows(name, "SELECT id FROM events WHERE grp = '1'")
            assert r == [25], r

            # explicit ANALYZE: sample -> real NDV (7 distinct over 5000)
            sql(name, "ANALYZE events")
            r = plan_rows(name, "SELECT id FROM events WHERE grp = '1'")
            assert len(r) == 1 and 500 <= r[0] <= 950, r

            # row estimate stays the metadata sum (no quals)
            r = plan_rows(name, "SELECT id FROM events")
            assert len(r) == 1 and 4000 <= r[0] <= 6000, r

            # repeat ANALYZE is idempotent and keeps estimates real
            sql(name, "ANALYZE events")
            r = plan_rows(name, "SELECT id FROM events WHERE grp = '1'")
            assert len(r) == 1 and 500 <= r[0] <= 950, r

            # fail-fast contract: ANALYZE over a dead endpoint errors
            # (explicit maintenance, not hot-path — no silent decline)
            sql(name, "ANALYZE dead_events",
                error="08000: lakehouse")

            # multi-task stratified sample: ANALYZE over 15 tasks / 150k
            # rows; selectivity must still reflect the real 7-distinct NDV
            sql(name, "CREATE FOREIGN TABLE events_big (id bigint, "
                      "grp varchar) SERVER s "
                      f"OPTIONS (table '{ns}.events_big');")
            sql(name, "ANALYZE events_big")
            r2 = plan_rows(name, "SELECT id FROM events_big "
                                 "WHERE grp = '2'")
            # root node reports total estimated rows; any child Parallel Foreign
            # Scan reports per-worker rows divided by parallel_divisor
            assert r2 and 17000 <= r2[0] <= 26000, r2

            print(f'{{"case": "analyze", "ndv_selectivity_rows": {r[0]}, '
                  f'"multitask_rows": {r2[0]}}}',
                  flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {big}; DROP TABLE IF EXISTS {table}; "
              f"DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
