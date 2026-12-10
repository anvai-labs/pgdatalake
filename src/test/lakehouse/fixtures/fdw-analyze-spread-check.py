"""ANALYZE must sample a lakehouse foreign table across all of its files.

A table written as twelve data files, each holding one day of a date
column, is the layout that broke the first sampler: it streamed whole files
in random order and stopped after 4x the target, so its sample was the
first four files and it recorded four distinct days for a twelve-day
table. The planner then estimated a one-day predicate at a quarter of the
table instead of a twelfth.

Two modes are pinned (spec 19 §6.5, stats tiering):
- within lakehouse.analyze_budget_mb, one position is drawn per stratum
  of rows across every file, each stratum's point independently, so all
  twelve days are recorded and an alternating column comes out half and
  half (a single random start would sample one stride of 12 rows, one
  parity only);
- beyond the budget, whole files spread across the table are read up to the
  budget: fewer days, but from both ends of the table rather than a prefix.

The row estimate is the table's row count in both modes (the table has
no deletes: the surviving count equals the manifest count).
"""

import importlib
import os
from uuid import uuid4

from publication_fixture import sql

trino = importlib.import_module("bound-publication-restart").trino

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")

FILES = 12
ROWS_PER_FILE = 30000
ROWS = FILES * ROWS_PER_FILE
DEFAULT_BUDGET_MB = 64


def day_stats(db):
    """(n_distinct, sorted list of the sampled days) for the date column."""
    raw = sql(db, "SELECT n_distinct, most_common_vals::text FROM pg_stats "
                  "WHERE tablename = 'spread' AND attname = 'd'")
    ndistinct, values = raw.split("|")
    days = sorted(values.strip("{}").split(",")) if values != "{}" else []
    return float(ndistinct), days


def parity_frequencies(db):
    """The most common frequencies of the alternating column."""
    raw = sql(db, "SELECT most_common_freqs::text FROM pg_stats "
                  "WHERE tablename = 'spread' AND attname = 'parity'")
    values = raw.strip("{}")
    return [float(value) for value in values.split(",")] if values else []


def reltuples(db):
    return int(sql(db, "SELECT reltuples::bigint FROM pg_class "
                      "WHERE relname = 'spread'"))


def main():
    if not __debug__:
        raise RuntimeError("the analyze fixture requires Python assertions")
    ns = "spr_" + uuid4().hex[:12]
    name = "spr_" + uuid4().hex[:8]
    table = f"iceberg.{ns}.days"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    # One INSERT per day: each is one data file, so the table is twelve
    # date-ordered files. Three random numbers per row keep the files large
    # enough that 40% of the table is at least the 2 MB the both-ends
    # assertions need.
    # Trino caps sequence() at 10k entries, hence the cross join for 30k
    # rows per file.
    trino(f"CREATE TABLE {table} (k bigint, d date, parity bigint, pad varchar) "
          "WITH (format_version = 2)")
    for part in range(FILES):
        trino(f"INSERT INTO {table} SELECT "
              f"(x - 1) + (y - 1) * 10000 + {part * ROWS_PER_FILE}, "
              f"DATE_ADD('day', {part}, DATE '2023-01-01'), x % 2, "
              "CAST(random() AS varchar) || CAST(random() AS varchar) || "
              "CAST(random() AS varchar) "
              "FROM UNNEST(sequence(1, 10000)) u(x) "
              "CROSS JOIN UNNEST(sequence(1, 3)) v(y)")
    data_bytes = int(trino(f"SELECT sum(file_size_in_bytes) "
                          f'FROM iceberg.{ns}."days$files" WHERE content = 0'))
    # At least 6 MiB keeps the 40% budget at 2 MiB or more, where the plan
    # reads at least three files and the both-ends assertions below hold for
    # every random start.
    assert data_bytes >= 6 * 1024 * 1024, data_bytes
    # 40% of the table: four of the twelve files, spread across it.
    budget_mb = max(1, data_bytes * 40 // (100 * 1024 * 1024))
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
                CREATE FOREIGN TABLE spread (k bigint, d date, parity bigint,
                    pad varchar) SERVER s OPTIONS (table '{ns}.days');
            """)

            # Within the default budget the sample spans every file.
            sql(name, "ANALYZE spread")
            ndistinct, days = day_stats(name)
            assert ndistinct == FILES, (ndistinct, days)
            assert days == [f"2023-01-{day:02d}" for day in range(1, FILES + 1)], days
            tuples = reltuples(name)
            assert 0.98 * ROWS <= tuples <= 1.02 * ROWS, tuples
            halves = parity_frequencies(name)
            assert len(halves) == 2 and all(0.44 <= f <= 0.56 for f in halves), halves

            # Beyond the budget: fewer files, but spread across the table
            # rather than taken as a prefix of it.
            sql(name, f"SET lakehouse.analyze_budget_mb = {budget_mb}; ANALYZE spread")
            ndistinct, days = day_stats(name)
            assert 2 <= ndistinct <= FILES // 2, (ndistinct, days, budget_mb)
            assert days[0] <= "2023-01-04", days
            assert days[-1] >= f"2023-01-{FILES - 3:02d}", days
            days_limited = list(days)
            tuples = reltuples(name)
            assert 0.98 * ROWS <= tuples <= 1.02 * ROWS, tuples

            # Back within the budget the full spread returns.
            sql(name, f"SET lakehouse.analyze_budget_mb = {DEFAULT_BUDGET_MB}; "
                     "ANALYZE spread")
            ndistinct, days = day_stats(name)
            assert ndistinct == FILES, (ndistinct, days)

            print(f'{{"case": "analyze_spread", "data_bytes": {data_bytes}, '
                  f'"budget_mb": {budget_mb}, "days_within_budget": {FILES}, '
                  f'"days_budget_limited": {len(days_limited)}, '
                  f'"budget_limited_days": {days_limited!r}, '
                  f'"parity_frequencies": {halves}, '
                  f'"reltuples": {tuples}}}', flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {table}; DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
