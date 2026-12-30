"""Dynamic planner statistics for lakehouse foreign tables (spec 19 §6.5).

Under `lakehouse.stats_source = recorded` the planner knows only what
ANALYZE wrote: a table it never analyzed is the 1,000-row default. Under
`dynamic` the snapshot's manifest metrics are the statistics, read while
planning: the row count, the null fraction, the bounds, and the distinct
count of a dense integer or date column. What they cannot supply falls
back to recorded statistics.

A twenty-file table of one day per file pins the estimates; two joined
tables pin the semi, anti and inner join; a widened table pins the
promotion of a 4-byte bound; an all-NaN file pins the decline on partial
coverage; a file added after ANALYZE pins that the metadata never drifts.
The request ledger, a dead origin, a planning error and a role with one
column pin the provider's conduct.
"""

import importlib
import json
import os
import re
import subprocess
from threading import Event
from uuid import uuid4

from publication_fixture import PSQL, sql

trino = importlib.import_module("bound-publication-restart").trino
provider = importlib.import_module("scoped-read-check")
visible = importlib.import_module("fdw-analyze-visible-check")

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")

FILES = 20
ROWS_PER_FILE = 5000
ROWS = FILES * ROWS_PER_FILE
DYNAMIC = "SET lakehouse.stats_source = 'dynamic'; "
RECORDED = "SET lakehouse.stats_source = 'recorded'; "

# One day per file; every column has a known shape.
WIDE_COLUMNS = ("k bigint, d date, n integer, amt decimal(10,2), ratio double, "
                "label varchar, flag boolean, ts timestamp, fixed integer, "
                "seven bigint")
WIDE_ROWS = ("SELECT {off} + x, DATE_ADD('day', {part}, DATE '2023-01-01'), "
             "x % 100, IF(x % 10 = 0, NULL, CAST(x % 5000 AS decimal(10,2))), "
             "x / 5000.0, CAST(x % 4 AS varchar), (x % 2) = 0, "
             "TIMESTAMP '2023-01-01 00:00:00' + x * INTERVAL '1' SECOND, 7, "
             "({off} + x) * 7 "
             "FROM UNNEST(sequence(1, 5000)) u(x)")


def plan(db, prefix, query):
    """The plan of one statement, run after `prefix` in the same session.

    Keep planning serial so per-node `rows=` pins observe full table/join
    estimates rather than per-worker shares under Parallel Hash Join."""
    return sql(db, "SET max_parallel_workers_per_gather = 0; " + prefix + "EXPLAIN " + query)


def scan_rows(db, prefix, query):
    """The rows= of the first Foreign Scan in the plan."""
    text = plan(db, prefix, query)
    match = re.search(r"Foreign Scan on \w+ [^\n]*rows=(\d+)", text)
    assert match, text
    return int(match.group(1))


def managed_rows(db, prefix, table, query):
    """The rows= of the scan of managed `table`, whatever node reads it."""
    text = plan(db, prefix, query)
    match = re.search(r"Scan[^\n]* on %s [^\n]*rows=(\d+)" % table, text)
    assert match, text
    return int(match.group(1))


def join_node(db, prefix, query, kind):
    """(node title, rows) of the join of `kind` in the plan."""
    text = plan(db, prefix, query)
    match = re.search(r"->\s+((?:\w+ )*%s Join)[^\n]*rows=(\d+)" % kind, text)
    assert match, (kind, text)
    return match.group(1), int(match.group(2))


def view(db, table):
    rows = sql(db, f"SELECT attname, type_code, record_count, null_count, value_count, "
                   f"files, files_with_counts, files_with_null_counts, files_with_bounds, "
                   f"coalesce(lower_bound, ''), coalesce(upper_bound, '') "
                   f"FROM lakehouse.column_stats_view('{table}') ORDER BY attname")
    out = {}
    for line in rows.splitlines():
        name, *rest = line.split("|")
        out[name] = dict(zip(("type_code", "record_count", "null_count", "value_count", "files",
                              "files_with_counts", "files_with_null_counts", "files_with_bounds",
                              "lower", "upper"), rest))
    return out


def stats_fetch_logged(db, table):
    """Did planning `table` attempt a statistics fetch? At debug1 every
    attempt logs one line, whatever its outcome: "lakehouse: statistics of"
    (read), "lakehouse: statistics unavailable for unsupported Iceberg
    input", or "lakehouse: dynamic statistics of relation ... unavailable"
    (failed). A declined table logs none of them."""
    result = subprocess.run(PSQL + ["-d", db], capture_output=True, text=True, timeout=35,
                            input=DYNAMIC + f"SET client_min_messages = debug1; EXPLAIN SELECT k FROM {table}")
    assert result.returncode == 0, result.stderr
    return re.search(r"lakehouse: (dynamic )?statistics", result.stderr) is not None


def catalog_batch_logged(db, settings, query):
    """The DEBUG1 line of planning `query`'s catalog batch, or None."""
    result = subprocess.run(PSQL + ["-d", db], capture_output=True, text=True, timeout=35,
                            input=DYNAMIC + settings + "SET client_min_messages = debug1; EXPLAIN " + query)
    assert result.returncode == 0, result.stderr
    batches = [(int(a), int(b)) for a, b in
               re.findall(r"lakehouse: catalog batch: (\d+) of (\d+) table lookups answered together", result.stderr)]
    if len(batches) > 1:
        return batches, result.stderr
    return (batches[0] if batches else None), result.stderr


def within(value, expected, tolerance, label):
    assert expected * (1 - tolerance) <= value <= expected * (1 + tolerance), (label, value, expected)


def main():
    if not __debug__:
        raise RuntimeError("the dynamic statistics fixture requires Python assertions")
    ns = "dyn_" + uuid4().hex[:12]
    name = "dyn_" + uuid4().hex[:8]
    role = "dynr_" + uuid4().hex[:8]
    wide = f"iceberg.{ns}.wide"
    fact = f"iceberg.{ns}.fact"
    dim = f"iceberg.{ns}.dim"
    widen = f"iceberg.{ns}.widen"
    nan = f"iceberg.{ns}.nan"
    kinds = f"iceberg.{ns}.kinds"
    skew = f"iceberg.{ns}.skew"

    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        trino(f"CREATE TABLE {wide} ({WIDE_COLUMNS}) WITH (format_version = 2)")
        for part in range(FILES):
            trino(f"INSERT INTO {wide} " + WIDE_ROWS.format(part=part, off=part * ROWS_PER_FILE))
        trino(f"CREATE TABLE {dim} (item_sk bigint, label varchar) WITH (format_version = 2)")
        trino(f"INSERT INTO {dim} SELECT x, CAST(x % 3 AS varchar) FROM UNNEST(sequence(1, 1000)) u(x)")
        trino(f"CREATE TABLE {fact} (k bigint, item_sk bigint, qty integer) WITH (format_version = 2)")
        for part in range(10):
            trino(f"INSERT INTO {fact} SELECT {part} * 10000 + x, x % 1000 + 1, x % 20 "
                  f"FROM UNNEST(sequence(1, 10000)) u(x)")
        # An integer column widened to bigint: the first file's bounds stay 4 bytes.
        trino(f"CREATE TABLE {widen} (v integer, tag varchar) WITH (format_version = 2)")
        trino(f"INSERT INTO {widen} SELECT x, 'first' FROM UNNEST(sequence(1, 1000)) u(x)")
        trino(f"ALTER TABLE {widen} ALTER COLUMN v SET DATA TYPE bigint")
        trino(f"INSERT INTO {widen} SELECT x + 1000, 'second' FROM UNNEST(sequence(1, 1000)) u(x)")
        # A double column whose second file has no finite bounds at all.
        trino(f"CREATE TABLE {nan} (id bigint, ratio double) WITH (format_version = 2)")
        trino(f"INSERT INTO {nan} SELECT x, x / 10.0 FROM UNNEST(sequence(1, 1000)) u(x)")
        trino(f"INSERT INTO {nan} SELECT x + 1000, nan() "
              f"FROM UNNEST(sequence(1, 1000)) u(x)")
        # The types the wide table leaves out: a 2-byte integer, a time, a
        # timestamp with time zone, and a decimal that runs negative.
        trino(f"CREATE TABLE {kinds} (s smallint, t time(6), "
              "ts timestamp(6) with time zone, d decimal(10,2)) WITH (format_version = 2)")
        trino(f"INSERT INTO {kinds} SELECT CAST(x % 100 AS smallint), "
              "TIME '00:00:00' + x * INTERVAL '1' SECOND, "
              "TIMESTAMP '2023-01-01 00:00:00 UTC' + x * INTERVAL '1' SECOND, "
              f"CAST(x - 500 AS decimal(10,2)) FROM UNNEST(sequence(1, 1000)) u(x)")
        # A skewed column: four values hold 80% of the rows, the rest spread
        # over 10..1009 — the shape only recorded statistics know.
        trino(f"CREATE TABLE {skew} (id bigint, v integer) WITH (format_version = 2)")
        trino(f"INSERT INTO {skew} SELECT x, CASE WHEN x % 5 = 0 THEN 10 + (x % 1000) "
              f"ELSE 1 + (x % 4) END FROM UNNEST(sequence(1, 10000)) u(x)")
        # Slice 3 (occupancy + sparse recorded stadistinct + stale-ANALYZE growth):
        occ_sales = f"iceberg.{ns}.occ_sales"
        occ_ret = f"iceberg.{ns}.occ_ret"
        sparse_k = f"iceberg.{ns}.sparse_k"
        trino(f"CREATE TABLE {occ_sales} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {occ_sales} SELECT x "
              f"FROM UNNEST(sequence(1, 2000)) u(x) CROSS JOIN UNNEST(sequence(1, 10)) v(y)")
        # N = 2,401 > S = 2,000 (span 1..2000, N/S = 1.20): Pigeonhole-proven non-unique.
        trino(f"CREATE TABLE {occ_ret} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {occ_ret} "
              f"SELECT (x % 1200) + 1 FROM UNNEST(sequence(1, 2400)) u(x) "
              f"UNION ALL SELECT BIGINT '2000'")
        # Sparse integer column: 50 distinct codes spread across 1000..50000.
        trino(f"CREATE TABLE {sparse_k} (id bigint, brand_id integer) WITH (format_version = 2)")
        trino(f"INSERT INTO {sparse_k} SELECT x, CAST(((x % 50) + 1) * 1000 AS integer) "
              f"FROM UNNEST(sequence(1, 10000)) u(x)")
        sql("postgres", f"CREATE ROLE {role} LOGIN")
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE); "
                        f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            catalog_requests, object_requests = [], []
            offline = Event()
            catalog = CATALOG
            with (visible.monitor(catalog, catalog_requests, offline) as catalog_proxy,
                  visible.monitor(S3, object_requests, offline) as storage_proxy):
                storage = storage_proxy
                catalog_path = re.sub(r"^http://[^/]+", "", catalog).rstrip("/")
                sql(name, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
                    CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS
                        (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                        (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                    CREATE FOREIGN TABLE wide (k bigint, d date, n integer, amt numeric(10,2),
                        ratio double precision, label varchar, flag boolean, ts timestamp,
                        fixed integer, seven bigint) SERVER s OPTIONS (table '{ns}.wide');
                    CREATE FOREIGN TABLE kinds (s smallint, t time, ts timestamptz,
                        d numeric(10,2)) SERVER s OPTIONS (table '{ns}.kinds');
                    CREATE FOREIGN TABLE skew (id bigint, v integer)
                        SERVER s OPTIONS (table '{ns}.skew');
                    CREATE FOREIGN TABLE occ_sales (k bigint)
                        SERVER s OPTIONS (table '{ns}.occ_sales');
                    CREATE FOREIGN TABLE occ_ret (k bigint)
                        SERVER s OPTIONS (table '{ns}.occ_ret');
                    CREATE FOREIGN TABLE sparse_k (id bigint, brand_id integer)
                        SERVER s OPTIONS (table '{ns}.sparse_k');
                    CREATE FOREIGN TABLE dim (item_sk bigint, label varchar)
                        SERVER s OPTIONS (table '{ns}.dim');
                    CREATE FOREIGN TABLE fact (k bigint, item_sk bigint, qty integer)
                        SERVER s OPTIONS (table '{ns}.fact');
                    CREATE FOREIGN TABLE widen (v bigint, tag varchar)
                        SERVER s OPTIONS (table '{ns}.widen');
                    CREATE FOREIGN TABLE nan (id bigint, ratio double precision)
                        SERVER s OPTIONS (table '{ns}.nan');
                    CREATE SERVER p FOREIGN DATA WRAPPER lh OPTIONS
                        (endpoint '{catalog_proxy}{catalog_path}', warehouse 'smoke',
                         s3_endpoint '{storage}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER p OPTIONS
                        (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                    CREATE FOREIGN TABLE pwide (k bigint, d date, n integer)
                        SERVER p OPTIONS (table '{ns}.wide');
                    CREATE FOREIGN TABLE pdim (item_sk bigint, label varchar)
                        SERVER p OPTIONS (table '{ns}.dim');
                    CREATE FOREIGN TABLE pgone (k bigint)
                        SERVER p OPTIONS (table '{ns}.gone');
                    CREATE SERVER dead FOREIGN DATA WRAPPER lh OPTIONS
                        (endpoint 'http://localhost:1/catalog', warehouse 'smoke',
                         s3_endpoint '{S3}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER dead OPTIONS
                        (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                    CREATE FOREIGN TABLE dead_wide (k bigint, d date)
                        SERVER dead OPTIONS (table '{ns}.wide');
                    CREATE USER MAPPING FOR {role} SERVER s OPTIONS
                        (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                    GRANT USAGE ON SCHEMA public TO {role};
                    GRANT USAGE ON SCHEMA lakehouse TO {role};
                    GRANT USAGE ON FOREIGN SERVER s TO {role};
                    GRANT SELECT (k, d, n) ON wide TO {role};
                """)
                receipt = {"case": "fdw-dynamic-stats"}

                # A managed table keeps its data as Iceberg: the snapshot it
                # reads sizes it as it sizes the foreign table, analyzed or
                # not. A staged one reads a delta the snapshot does not hold
                # and keeps its recorded statistics.
                sql(name, f"""
                    CREATE TABLE mwide (k bigint, d date, n integer, amt numeric(10,2),
                        ratio double precision, label varchar, flag boolean, ts timestamp,
                        fixed integer, seven bigint) USING lakehouse;
                    SELECT lakehouse.attach_table('mwide'::regclass, '{ns}.wide', 's');
                    CREATE TABLE mstaged (k bigint, d date, n integer, amt numeric(10,2),
                        ratio double precision, label varchar, flag boolean, ts timestamp,
                        fixed integer, seven bigint) USING lakehouse WITH (write_mode = 'staged');
                    SELECT lakehouse.attach_table('mstaged'::regclass, '{ns}.wide', 's');
                """)
                assert managed_rows(name, RECORDED, "mwide", "SELECT k FROM mwide") == 1000
                within(managed_rows(name, DYNAMIC, "mwide", "SELECT k FROM mwide"),
                       ROWS, 0.02, "managed rows")
                within(managed_rows(name, DYNAMIC, "mwide",
                                    "SELECT k FROM mwide WHERE d = DATE '2023-01-05'"),
                       ROWS / FILES, 0.02, "managed day equality")
                within(managed_rows(name, DYNAMIC, "mwide",
                                    "SELECT k FROM mwide WHERE amt IS NULL"),
                       ROWS / 10, 0.02, "managed null fraction")
                assert managed_rows(name, DYNAMIC, "mstaged", "SELECT k FROM mstaged") == 1000
                # Options without an Iceberg table name no snapshot: plain
                # EXPLAIN plans it on the default and declines before any
                # fetch. The control, attached through a dead endpoint, shows
                # that a fetch which is tried and fails is logged.
                sql(name, f"""
                    CREATE TABLE munattached (k bigint) USING lakehouse WITH (write_mode = 'cow');
                    CREATE SERVER sdead FOREIGN DATA WRAPPER lh OPTIONS
                        (endpoint 'http://127.0.0.1:1/catalog', warehouse 'smoke');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER sdead OPTIONS
                        (s3_access_key 'none', s3_secret_key 'none');
                    CREATE TABLE mdead (k bigint) USING lakehouse;
                    SELECT lakehouse.attach_table('mdead'::regclass, '{ns}.wide', 'sdead');
                """)
                assert managed_rows(name, DYNAMIC, "munattached",
                                    "SELECT k FROM munattached") == 1000
                assert stats_fetch_logged(name, "mdead"), "control: an attempted fetch is logged"
                assert not stats_fetch_logged(name, "munattached"), "munattached tried a fetch"
                # A bound read option added to the server after the attach:
                # the scan refuses it, and planning keeps the default rather
                # than raising (a constant-false branch never scans).
                sql(name, f"""
                    CREATE SERVER sb FOREIGN DATA WRAPPER lh OPTIONS
                        (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER sb OPTIONS
                        (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                    CREATE TABLE mbound (k bigint, d date, n integer, amt numeric(10,2),
                        ratio double precision, label varchar, flag boolean, ts timestamp,
                        fixed integer, seven bigint) USING lakehouse;
                    SELECT lakehouse.attach_table('mbound'::regclass, '{ns}.wide', 'sb');
                    ALTER SERVER sb OPTIONS (ADD s3_region 'us-east-1');
                """)
                assert managed_rows(name, DYNAMIC, "mbound", "SELECT k FROM mbound") == 1000
                assert sql(name, DYNAMIC + "SELECT count(*) FROM mbound WHERE false").strip() == "0"
                # Through monitored servers, two tables planning must not ask
                # about, counted by the monitored catalog: a bound server under
                # a WITH-option identity, and a table the role may not read
                # (planning precedes the permission check). An attach row whose
                # server was dropped plans in the same window; nothing can reach
                # the catalog for it, so the debug1 log pins its decline.
                wide_cols = ("k bigint, d date, n integer, amt numeric(10,2), ratio double precision, "
                             "label varchar, flag boolean, ts timestamp, fixed integer, seven bigint")
                proxied = (f"FOREIGN DATA WRAPPER lh OPTIONS (endpoint '{catalog_proxy}{catalog_path}', "
                           f"warehouse 'smoke', s3_endpoint '{storage}')")
                mapping = f"OPTIONS (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}')"
                sql(name, f"""
                    CREATE SERVER pb {proxied};
                    CREATE USER MAPPING FOR CURRENT_USER SERVER pb {mapping};
                    CREATE TABLE mwith ({wide_cols}) USING lakehouse WITH (table = '{ns}.wide');
                    SELECT lakehouse.attach_table('mwith'::regclass, '{ns}.wide', 'pb');
                    ALTER SERVER pb OPTIONS (ADD s3_region 'us-east-1');
                    CREATE SERVER pd {proxied};
                    CREATE USER MAPPING FOR CURRENT_USER SERVER pd {mapping};
                    CREATE TABLE mdang ({wide_cols}) USING lakehouse;
                    SELECT lakehouse.attach_table('mdang'::regclass, '{ns}.wide', 'pd');
                    DROP SERVER pd CASCADE;
                    CREATE TABLE mpriv ({wide_cols}) USING lakehouse;
                    SELECT lakehouse.attach_table('mpriv'::regclass, '{ns}.wide', 'p');
                    CREATE USER MAPPING FOR {role} SERVER p {mapping};
                """)
                catalog_requests.clear()
                assert managed_rows(name, DYNAMIC, "mwith", "SELECT k FROM mwith") == 1000
                assert managed_rows(name, DYNAMIC, "mdang", "SELECT k FROM mdang") == 1000
                # Its server is gone, so no request could reach the monitored
                # catalog anyway: the decline itself is what is pinned.
                assert not stats_fetch_logged(name, "mdang"), "mdang tried a fetch"
                assert sql(name, DYNAMIC + "SELECT count(*) FROM mdang WHERE false").strip() == "0"
                sql(name, f"SET ROLE {role}; " + DYNAMIC + "EXPLAIN SELECT k FROM mpriv",
                    error="42501")
                assert catalog_requests == [], ("planning asked the origin", catalog_requests)
                # The same table planned by its owner does ask: the pin is not vacuous.
                assert managed_rows(name, DYNAMIC, "mpriv", "SELECT k FROM mpriv") > 1000
                assert catalog_requests, "the owner's plan made no request"
                catalog_requests.clear()
                # The access method is recognized by its handler, not by the
                # extension's pg_depend membership, which no cache callback
                # reports: dropping the membership changes nothing, in the
                # same session (a verdict cached before the change) or a new
                # one.
                try:
                    dropped = sql(name, DYNAMIC + "EXPLAIN SELECT k FROM mwide; "
                                        "ALTER EXTENSION lakehouse DROP ACCESS METHOD lakehouse; " +
                                        DYNAMIC + "EXPLAIN SELECT k FROM mwide")
                    assert len(re.findall(r"rows=100000\b", dropped)) == 2, dropped
                    within(managed_rows(name, DYNAMIC, "mwide", "SELECT k FROM mwide"),
                           ROWS, 0.02, "managed rows without membership")
                finally:
                    member = sql(name, "SELECT count(*) FROM pg_depend WHERE classid = 'pg_am'::regclass "
                                       "AND objid = (SELECT oid FROM pg_am WHERE amname = 'lakehouse') "
                                       "AND deptype = 'e'").strip()
                    if member == "0":
                        sql(name, "ALTER EXTENSION lakehouse ADD ACCESS METHOD lakehouse")
                receipt["managed_rows"] = managed_rows(name, DYNAMIC, "mwide",
                                                       "SELECT k FROM mwide")

                # The attach row's snapshot pin reaches the statistics as it
                # reaches the scan: pinned to the snapshot that held one file
                # (CREATE TABLE committed an empty one before it), both read
                # that file's rows.
                first = trino(f'SELECT snapshot_id FROM iceberg.{ns}."wide$snapshots" '
                              f"WHERE summary['total-records'] = '{ROWS_PER_FILE}'")
                sql(name, f"""
                    CREATE TABLE mpin ({wide_cols}) USING lakehouse;
                    SELECT lakehouse.attach_table('mpin'::regclass, '{ns}.wide', 's');
                    UPDATE lakehouse.managed_tables SET snapshot_id = '{int(first)}'
                        WHERE relid = 'mpin'::regclass;
                """)
                assert managed_rows(name, DYNAMIC, "mpin", "SELECT k FROM mpin") == ROWS_PER_FILE
                assert sql(name, "SELECT count(*) FROM mpin").strip() == str(ROWS_PER_FILE)

                # Recorded, never analyzed: core's 1,000-row default, no selectivity.
                day = "SELECT k FROM wide WHERE d = DATE '2023-01-05'"
                assert scan_rows(name, RECORDED, day) == 1000
                assert scan_rows(name, RECORDED, "SELECT k FROM wide") == 1000

                # Dynamic, never analyzed: the snapshot's own numbers.
                facts = subprocess.run(
                    PSQL + ["-d", name], capture_output=True, text=True, timeout=35,
                    input=DYNAMIC + "SET client_min_messages = debug1; EXPLAIN SELECT k FROM wide")
                assert facts.returncode == 0, facts.stderr
                assert re.search(rf"published row ceiling {ROWS}, data files [1-9][0-9]*\b",
                                 facts.stderr), facts.stderr
                within(scan_rows(name, DYNAMIC, "SELECT k FROM wide"), ROWS, 0.02, "rows")
                within(scan_rows(name, DYNAMIC, day), ROWS / FILES, 0.02, "day equality")
                within(scan_rows(name, DYNAMIC,
                                 "SELECT k FROM wide WHERE d <= DATE '2023-01-10'"),
                       ROWS / 2, 0.20, "date range")
                within(scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE amt IS NULL"),
                       ROWS / 10, 0.02, "null fraction")
                within(scan_rows(name, DYNAMIC,
                                 "SELECT k FROM wide WHERE fixed = 7"), ROWS, 0.02, "single value")
                assert scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE fixed = 8") <= 1
                within(scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE n = 5"),
                       ROWS / 100, 0.02, "dense integer equality")
                assert scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE k = 12345") <= 2
                within(scan_rows(name, DYNAMIC,
                                 "SELECT k FROM wide WHERE amt BETWEEN 100 AND 200"),
                       1800, 0.60, "decimal range")
                within(scan_rows(name, DYNAMIC,
                                 "SELECT k FROM wide WHERE ts < TIMESTAMP '2023-01-01 00:30:00'"),
                       1799 * FILES, 0.10, "timestamp range")
                # Nothing recorded and nothing in the metrics: core's default.
                for label, query in (("text equality", "SELECT k FROM wide WHERE label = '1'"),
                                     ("boolean equality", "SELECT k FROM wide WHERE flag")):
                    within(scan_rows(name, DYNAMIC, query), 500, 0.02, label)
                receipt["dynamic_day_rows"] = scan_rows(name, DYNAMIC, day)
                receipt["dynamic_null_rows"] = scan_rows(
                    name, DYNAMIC, "SELECT k FROM wide WHERE amt IS NULL")

                # Joins on a dense key: all of the fact rows match, none are left out.
                semi = "SELECT count(*) FROM fact f WHERE EXISTS "
                anti = "SELECT count(*) FROM fact f WHERE NOT EXISTS "
                inner = "SELECT count(*) FROM fact f JOIN dim ON dim.item_sk = f.item_sk"
                exists = "(SELECT 1 FROM dim WHERE dim.item_sk = f.item_sk)"
                # Recorded: the default estimates cost the join at a few hundred
                # rows (a unique-ified inner, no semi-join node).
                recorded_join = join_node(name, RECORDED, semi + exists, "Hash")
                dynamic_semi = join_node(name, DYNAMIC, semi + exists, "Semi")
                dynamic_anti = join_node(name, DYNAMIC, anti + exists, "Anti")
                dynamic_inner = join_node(name, DYNAMIC, inner, "Hash")
                assert 0 < recorded_join[1] <= 1000, recorded_join
                assert "Hash" in dynamic_semi[0] and dynamic_semi[1] == 100000, dynamic_semi
                assert "Hash" in dynamic_anti[0] and dynamic_anti[1] <= 1, dynamic_anti
                assert dynamic_inner[1] == 100000, dynamic_inner
                results = [sql(name, prefix + q) for q in (semi + exists, anti + exists, inner)
                           for prefix in (DYNAMIC,)]
                assert results == ["100000", "0", "100000"], results
                # A sparse key: its range is seven times its number of values,
                # so the distinct count is capped at the values, and a
                # self-join estimates every row matching once.
                sparse = join_node(name, DYNAMIC, "SELECT count(*) FROM wide a "
                                   "JOIN wide b ON a.seven = b.seven", "Hash")
                within(sparse[1], ROWS, 0.02, "sparse key distinct count capped at the values")
                receipt["sparse_self_join"] = list(sparse)
                receipt["recorded_semi_join"] = list(recorded_join)
                receipt["dynamic_joins"] = [list(dynamic_semi), list(dynamic_anti),
                                            list(dynamic_inner)]

                # What the provider sees, per attribute.
                stats = view(name, "wide")
                assert set(stats) == {"k", "d", "n", "amt", "ratio", "label", "flag", "ts",
                                      "fixed", "seven"}
                assert (stats["k"]["type_code"], stats["k"]["lower"], stats["k"]["upper"]) == \
                    ("2", "1", str(ROWS))
                assert (stats["d"]["type_code"], stats["d"]["lower"], stats["d"]["upper"]) == \
                    ("5", "2023-01-01", "2023-01-20")
                assert (stats["n"]["type_code"], stats["n"]["lower"], stats["n"]["upper"]) == \
                    ("1", "0", "99")
                assert (stats["amt"]["type_code"], stats["amt"]["lower"], stats["amt"]["upper"],
                        stats["amt"]["null_count"]) == ("11", "1.00", "4999.00", "10000")
                assert (stats["ratio"]["lower"], stats["ratio"]["upper"]) == ("0.0002", "1")
                assert (stats["ts"]["lower"], stats["ts"]["upper"]) == \
                    ("2023-01-01 00:00:01", "2023-01-01 01:23:20")
                assert (stats["fixed"]["lower"], stats["fixed"]["upper"]) == ("7", "7")
                assert (stats["seven"]["type_code"], stats["seven"]["lower"],
                        stats["seven"]["upper"]) == ("2", "7", str(7 * ROWS))
                # String and boolean bounds are not decoded.
                assert stats["label"]["files_with_bounds"] == "0" and stats["label"]["lower"] == ""
                assert stats["flag"]["type_code"] == "12" and stats["flag"]["lower"] == ""
                for column in stats.values():
                    assert (column["files"], column["files_with_counts"],
                            column["files_with_null_counts"], column["record_count"]) == \
                        (str(FILES), str(FILES), str(FILES), str(ROWS)), column
                # The role may enter the schema; EXECUTE on the view is what it lacks.
                sql(name, f"SET ROLE {role}; SELECT * FROM lakehouse.column_stats_view('wide')",
                    error="42501")
                sql(name, "RESET ROLE")
                receipt["wide_bounds"] = {key: (value["lower"], value["upper"])
                                          for key, value in stats.items()}

                # A 4-byte bound written before the column was widened.
                widened = view(name, "widen")["v"]
                assert (widened["lower"], widened["upper"], widened["files_with_bounds"]) == \
                    ("1", "2000", "2"), widened
                assert scan_rows(name, DYNAMIC, "SELECT tag FROM widen WHERE v = 1") <= 2
                within(scan_rows(name, DYNAMIC, "SELECT tag FROM widen WHERE v BETWEEN 1 AND 200"),
                       200, 0.02, "widened range")

                # Partial coverage: the bounds of a column are exact only when
                # every file reports both; with one all-NaN file they decline.
                partial = view(name, "nan")["ratio"]
                assert partial["files"] == "2" and partial["files_with_bounds"] != "2", partial
                assert partial["lower"] == "" and partial["upper"] == "", partial
                within(scan_rows(name, DYNAMIC, "SELECT id FROM nan WHERE ratio = 0.5"),
                       10, 0.02, "declined bounds fall back to the default")

                # smallint, time, timestamptz and a decimal running negative: the
                # bounds decode through each type's own output function, and the
                # time zone's spelling of a timestamptz is left to the session.
                kstats = view(name, "kinds")
                assert (kstats["s"]["type_code"] in ("1", "2"), kstats["s"]["lower"],
                        kstats["s"]["upper"]) == (True, "0", "99"), kstats["s"]
                assert (kstats["t"]["type_code"], kstats["t"]["lower"], kstats["t"]["upper"]) == \
                    ("6", "00:00:01", "00:16:40"), kstats["t"]
                assert kstats["ts"]["type_code"] == "8" and kstats["ts"]["lower"] and \
                    kstats["ts"]["upper"], kstats["ts"]
                assert (kstats["d"]["type_code"], kstats["d"]["lower"], kstats["d"]["upper"]) == \
                    ("11", "-499.00", "500.00"), kstats["d"]
                within(scan_rows(name, DYNAMIC, "SELECT t FROM kinds WHERE s = 5"),
                       10, 0.05, "smallint equality")
                within(scan_rows(name, DYNAMIC,
                                 "SELECT t FROM kinds WHERE t < TIME '00:08:20'"),
                       499, 0.10, "time range")
                within(scan_rows(name, DYNAMIC, "SELECT t FROM kinds WHERE d < 0"),
                       499, 0.10, "negative decimal range")
                receipt["kinds_bounds"] = {key: (value["lower"], value["upper"])
                                           for key, value in kstats.items()}

                # The request ledger: recorded makes none while planning, dynamic
                # fetches a table once per plan however often it is referenced.
                catalog_requests.clear()
                object_requests.clear()
                plan(name, RECORDED, "SELECT p.k FROM pwide p JOIN pdim ON pdim.item_sk = p.n")
                recorded_requests = len(catalog_requests)
                catalog_requests.clear()
                object_requests.clear()
                plan(name, DYNAMIC, "SELECT p.k FROM pwide p JOIN pdim ON pdim.item_sk = p.n")
                two_tables = (len(catalog_requests), len(object_requests))
                catalog_requests.clear()
                object_requests.clear()
                plan(name, DYNAMIC, "SELECT p.k FROM pwide p JOIN pwide q ON q.k = p.k + 1")
                one_table_twice = (len(catalog_requests), len(object_requests))
                catalog_requests.clear()
                object_requests.clear()
                plan(name, DYNAMIC, "SELECT k FROM pwide")
                one_table = (len(catalog_requests), len(object_requests))
                assert recorded_requests == 0, recorded_requests
                # Two counts the count path answers, also through a pulled-up
                # subquery and a qual that folds away: planning asks nothing,
                # batch or no batch.
                for counts_sql in ("SELECT (SELECT count(*) FROM pwide), (SELECT count(*) FROM pdim)",
                                   "SELECT (SELECT count(*) FROM (SELECT * FROM pwide) s), "
                                   "(SELECT count(*) FROM pdim WHERE true)"):
                    catalog_requests.clear()
                    object_requests.clear()
                    plan(name, DYNAMIC, counts_sql)
                    assert (len(catalog_requests), len(object_requests)) == (0, 0), \
                        (counts_sql, catalog_requests, object_requests)
                # One fetch is one load-table and one metadata, one manifest
                # list and twenty manifests; the configuration is asked for
                # once per plan (spec 23 §4: the walks of one planning cycle
                # share it), here by the first walk of a backend that has
                # just started.
                assert one_table == (2, 22), one_table
                assert one_table_twice == one_table, (one_table, one_table_twice)
                assert two_tables == (3, 25), two_tables
                # The two tables were looked up together, and only then: one
                # table, a concurrency of 1 and the recorded source send none.
                join = "SELECT p.k FROM pwide p JOIN pdim ON pdim.item_sk = p.n"
                # The batch names only tables a walk would ask for: a count
                # the count path answers and a CTE nothing references are
                # left out, as the walks leave them.
                counts = "SELECT (SELECT count(*) FROM pwide), (SELECT count(*) FROM pdim)"
                pulled_up = ("SELECT (SELECT count(*) FROM (SELECT * FROM pwide) s), "
                             "(SELECT count(*) FROM pdim WHERE true)")
                unused_cte = "WITH unused AS (SELECT * FROM kinds) " + join
                for settings, query, expected in (
                        ("", join, (2, 2)),
                        ("", unused_cte, (2, 2)),
                        ("", counts, None),
                        ("", pulled_up, None),
                        ("SET lakehouse.catalog_concurrency = 1; ", join, None),
                        ("", "SELECT k FROM pwide", None),
                        (RECORDED, join, None)):
                    logged, stderr = catalog_batch_logged(name, settings, query)
                    assert logged == expected, (settings, query, logged, stderr[-2000:])
                # A scalar subquery over the outer join's tables: its level
                # batches both, and planning costs what the plain join costs.
                twice_sql = ("SELECT p.k, (SELECT count(*) FROM pwide q JOIN pdim e ON e.item_sk = q.n) "
                             "FROM pwide p JOIN pdim ON pdim.item_sk = p.n")
                logged, stderr = catalog_batch_logged(name, "", twice_sql)
                assert logged == (2, 2), (logged, stderr[-2000:])
                catalog_requests.clear()
                object_requests.clear()
                plan(name, DYNAMIC, twice_sql)
                assert (len(catalog_requests), len(object_requests)) == two_tables, \
                    (catalog_requests, object_requests, two_tables)
                # A table whose walk failed at one level (pgone is not in the
                # catalog) is held by the cycle's memo: the next level does not
                # name it again, so it sends no second batch, and planning
                # costs exactly what it costs one lookup at a time.
                gone_sql = ("SELECT p.k, (SELECT count(*) FROM pgone g JOIN pdim e ON e.item_sk = g.k) "
                            "FROM pgone q JOIN pwide p ON p.n = q.k")
                logged, stderr = catalog_batch_logged(name, "", gone_sql)
                assert logged == (1, 2), (logged, stderr[-2000:])
                gone_ledgers = []
                for setting in ("SET lakehouse.catalog_concurrency = 1; ", ""):
                    catalog_requests.clear()
                    object_requests.clear()
                    plan(name, DYNAMIC + setting, gone_sql)
                    gone_ledgers.append((len(catalog_requests), len(object_requests)))
                assert gone_ledgers[0] == gone_ledgers[1], gone_ledgers
                # Constraint exclusion caches into the planner's structures: a
                # level named for a batch must not leave that cache in memory
                # the batch frees (a directly named partition, and a CHECK that
                # inlines a SQL function, planned once and as a prepared plan).
                sql(name, "CREATE TABLE ce_parent (y int) PARTITION BY RANGE (y); "
                          "CREATE TABLE ce_p1 PARTITION OF ce_parent FOR VALUES FROM (0) TO (10); "
                          "CREATE FUNCTION ce_pos(int) RETURNS boolean LANGUAGE sql IMMUTABLE "
                          "AS 'SELECT $1 > 0'; "
                          "CREATE TABLE ce_chk (y int CHECK (ce_pos(y)))")
                for ce_sql in ("SELECT count(*) FROM pwide p JOIN pdim ON pdim.item_sk = p.n "
                               "JOIN ce_p1 c ON c.y = p.n WHERE c.y < 5",
                               "SELECT count(*) FROM pwide p JOIN pdim ON pdim.item_sk = p.n "
                               "JOIN ce_chk c ON c.y = p.n WHERE c.y < 0"):
                    out = sql(name, DYNAMIC + "SET constraint_exclusion = on; " + ce_sql + "; "
                              "PREPARE ce_q AS " + ce_sql + "; EXECUTE ce_q; EXECUTE ce_q; "
                              "EXECUTE ce_q; EXECUTE ce_q; EXECUTE ce_q; EXECUTE ce_q; DEALLOCATE ce_q")
                    assert out.strip().splitlines()[-1].strip().isdigit(), out
                sql(name, "DROP TABLE ce_parent, ce_chk; DROP FUNCTION ce_pos(int)")
                receipt["plan_requests"] = {"recorded_two_tables": recorded_requests,
                                            "dynamic_one_table": one_table,
                                            "dynamic_one_table_twice": one_table_twice,
                                            "dynamic_two_tables": two_tables}

                # A dead origin fails open: the plan is the recorded one's.
                assert scan_rows(name, DYNAMIC,
                                 "SELECT k FROM dead_wide WHERE d = DATE '2023-01-05'") == 1000
                assert scan_rows(name, DYNAMIC, "SELECT k FROM dead_wide") == 1000

                # A planning error inside the cycle leaves the memo behind nowhere.
                with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                    run(DYNAMIC + "EXPLAIN SELECT k FROM wide WHERE 1/0 = k", "22012")
                    left = run("SELECT count(*) FROM pg_backend_memory_contexts "
                               "WHERE name = 'lakehouse dynamic statistics' OR "
                               "name = 'lakehouse statistics options'")
                    assert left == ["0"], left
                    # ... and the next statement of the same session is served again.
                    rows = run(DYNAMIC + "EXPLAIN SELECT k FROM wide WHERE d = DATE '2023-01-05'")
                    assert re.search(r"rows=5000\b", "\n".join(rows)), rows

                # Statistics only for what the role may read: one column granted.
                granted = sql(name, f"SET ROLE {role}; " + DYNAMIC +
                              "EXPLAIN SELECT k FROM wide WHERE k = 12345")
                assert re.search(r"rows=1 width", granted), granted
                sql(name, f"SET ROLE {role}; EXPLAIN SELECT amt FROM wide", error="42501")
                sql(name, "RESET ROLE")

                # Recorded statistics stand in for what the metrics cannot supply.
                sql(name, "ANALYZE wide")
                label_rows = scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE label = '1'")
                within(label_rows, ROWS / 4, 0.10, "recorded most common values under dynamic")
                within(scan_rows(name, DYNAMIC, "SELECT k FROM wide WHERE amt IS NULL"),
                       ROWS / 10, 0.02, "exact null fraction with recorded statistics")
                receipt["dynamic_with_recorded_label_rows"] = label_rows

                # Beside recorded most common values the recorded histogram
                # stands: a range over the non-common values keeps its shape.
                # (A histogram synthesized over the whole range beside the
                # common values estimated this range at half the truth.)
                sql(name, "ANALYZE skew")
                within(scan_rows(name, DYNAMIC, "SELECT id FROM skew WHERE v >= 500"),
                       1020, 0.25, "recorded histogram beside recorded most common values")
                within(scan_rows(name, DYNAMIC, "SELECT id FROM skew WHERE v = 2"),
                       2000, 0.05, "recorded most common value under dynamic")
                receipt["skew_range_rows"] = {
                    "recorded": scan_rows(name, RECORDED, "SELECT id FROM skew WHERE v >= 500"),
                    "dynamic": scan_rows(name, DYNAMIC, "SELECT id FROM skew WHERE v >= 500")}

                # The backend's memo (module 06d). A plan's first look at a table
                # reads metadata and the manifests; while the catalog answers the
                # same pointer, the next plan costs the load-table and reads
                # nothing. One backend throughout: the memo is the backend's, and
                # so is its memory of the configuration (spec 23 §4): the first
                # look asks for it, the later ones take what was learned.
                # The ledgers below pin the memo with no table answers kept
                # (lakehouse.catalog_table_ttl_sec = 0); the last ones turn them on.
                # Stored metadata is checked on every read throughout
                # (lakehouse.metadata_validation_ttl_sec = 0): the counts are the walks'.
                with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                    run(DYNAMIC)
                    run("SET lakehouse.catalog_table_ttl_sec = 0")
                    run("SET lakehouse.metadata_validation_ttl_sec = 0")

                    def ledger(plan_sql, expected, note):
                        before = (len(catalog_requests), len(object_requests))
                        run(plan_sql)
                        got = (len(catalog_requests) - before[0],
                               len(object_requests) - before[1])
                        assert got == expected, (
                            f"{note}: {got[0]} catalog and {got[1]} object "
                            f"requests, expected {expected[0]} and {expected[1]}")

                    one_table = "EXPLAIN SELECT p.k FROM pwide p"
                    two_tables = one_table + " JOIN pdim ON pdim.item_sk = p.n"
                    ledger(one_table, (2, 22), "a plan's first look reads the table")
                    ledger(one_table, (1, 0), "the memo serves an unchanged pointer")
                    ledger(two_tables, (2, 3), "two tables, one new to this backend")
                    ledger(two_tables, (2, 0), "two tables served")
                    # Without the backend's memory of the configuration, a walk
                    # that finds no scope asks for it again.
                    run("SET lakehouse.catalog_config_ttl_sec = 0")
                    ledger(one_table, (2, 0), "the configuration is asked for again")
                    ledger(two_tables, (3, 0), "once per plan: the cycle's walks share it")
                    # On again, the memory starts empty: nothing replaced what
                    # it held while it was off. The next plan asks once more.
                    run("SET lakehouse.catalog_config_ttl_sec = 600")
                    ledger(one_table, (2, 0), "on again, the memory starts empty")
                    ledger(one_table, (1, 0), "the memory is back in use")
                    # Every way back to the default reaches the core (spec 23
                    # §9): the memory is emptied when the setting turns and is
                    # in use again after it. Inside a transaction that sets it
                    # off locally, two plans in a row both ask.
                    for way in ("RESET lakehouse.catalog_config_ttl_sec",
                                "SET lakehouse.catalog_config_ttl_sec = DEFAULT"):
                        run("SET lakehouse.catalog_config_ttl_sec = 0")
                        run(way)
                        ledger(one_table, (2, 0), f"{way}: the memory starts empty")
                        ledger(one_table, (1, 0), f"{way}: the memory is in use")
                    for end in ("ROLLBACK", "COMMIT"):
                        run("BEGIN")
                        run("SET LOCAL lakehouse.catalog_config_ttl_sec = 0")
                        ledger(one_table, (2, 0), f"off locally before {end}")
                        ledger(one_table, (2, 0), f"off locally before {end}, again")
                        run(end)
                        ledger(one_table, (2, 0), f"after {end}: the memory starts empty")
                        ledger(one_table, (1, 0), f"after {end}: the memory is in use")
                    receipt["memo_requests"] = {"first": [2, 22], "hit": [1, 0]}

                    # Table answers across statements (spec 23 §4): with the
                    # age on, a plan of tables this backend read within it
                    # makes no catalog request at all. Turning the age on
                    # drops what was kept, so the first plan still asks.
                    run("SET lakehouse.catalog_table_ttl_sec = '5min'")
                    ledger(two_tables, (2, 0), "the age on: the first plan asks")
                    ledger(two_tables, (0, 0), "kept table answers: no catalog request")
                    ledger(one_table, (0, 0), "kept table answers: one table")
                    run("SET lakehouse.catalog_table_ttl_sec = 0")
                    ledger(two_tables, (2, 0), "the age at zero asks again")
                    receipt["table_answer_requests"] = {"first": [2, 0], "kept": [0, 0]}

                    # Concurrent table lookups (spec 23 §4): the two-table
                    # plans above sent their load-table requests together, at
                    # the default of 8; one after another they are the same
                    # requests.
                    run("SET lakehouse.catalog_concurrency = 1")
                    ledger(two_tables, (2, 0), "one after another: the same requests")
                    run("RESET lakehouse.catalog_concurrency")
                    ledger(two_tables, (2, 0), "together: the same requests")
                    receipt["catalog_batch_requests"] = {"concurrency_1": [2, 0], "concurrency_8": [2, 0]}

                    # The snapshot the table is at now, twenty files in.
                    pinned = trino(f'SELECT snapshot_id FROM iceberg.{ns}."wide$history" '
                                   'ORDER BY made_current_at DESC LIMIT 1').strip()

                    # A commit moves the pointer: read again, then served.
                    trino(f"INSERT INTO {wide} " + WIDE_ROWS.format(part=FILES, off=FILES * ROWS_PER_FILE))
                    ledger(one_table, (1, 23), "a commit moves the pointer")
                    ledger(one_table, (1, 0), "the memo serves the new pointer")
                    receipt["memo_requests"].update(after_commit=[1, 23], hit_again=[1, 0])

                    # A memo that keeps nothing: every plan reads.
                    run("SET lakehouse.stats_memo_tables = 0")
                    ledger(one_table, (1, 23), "a memo of zero tables keeps nothing")
                    ledger(one_table, (1, 23), "and reads on every plan")
                    run("SET lakehouse.stats_memo_tables = 64")

                    # A pinned snapshot is its own entry: the table's snapshot_id
                    # option selects that snapshot's statistics, the twenty files
                    # it had, whatever the table is at now.
                    run(f"CREATE FOREIGN TABLE pwide_at (k bigint, d date, n integer) "
                        f"SERVER p OPTIONS (table '{ns}.wide', snapshot_id '{pinned}')")
                    ledger("EXPLAIN SELECT k FROM pwide_at", (1, 22),
                           "a pinned snapshot's first look reads its inventory")
                    ledger("EXPLAIN SELECT k FROM pwide_at", (1, 0),
                           "the memo serves the pinned snapshot too")
                    text = "\n".join(run("EXPLAIN SELECT k FROM pwide_at"))
                    match = re.search(r"Foreign Scan on \w+ [^\n]*rows=(\d+)", text)
                    assert match, text
                    assert int(match.group(1)) == ROWS, ("a pinned snapshot's rows", match.group(1), ROWS)
                    receipt["memo_requests"].update(pinned=[1, 22], pinned_hit=[1, 0])
                    receipt["pinned_rows"] = int(match.group(1))

                    # The setting follows its transaction like any other: a SET
                    # LOCAL that is rolled back has emptied the memo for a moment
                    # and leaves the capacity as the session had it.
                    run("BEGIN; SET LOCAL lakehouse.stats_memo_tables = 0; ROLLBACK")
                    ledger(one_table, (1, 23), "a rolled-back SET leaves the memo empty")
                    ledger(one_table, (1, 0), "and its capacity restored")
                    receipt["memo_requests"].update(rollback=[1, 23], rollback_hit=[1, 0])

                    # The statement that runs the plan its own planning cycle
                    # just made starts from the load-table answers planning
                    # received (spec 23 §4): each table is loaded once, by
                    # the planner, and the executor reads the metadata at
                    # that pointer. A cached plan run again plans nothing:
                    # its executor loads afresh and sees a commit made since.
                    def catalog_ledger(statement):
                        before = len(catalog_requests)
                        out = run(statement)
                        got = catalog_requests[before:]
                        return (sum("/config" in path for _, path in got),
                                sum("/tables/" in path for _, path in got)), out

                    probe = "SELECT item_sk FROM pdim ORDER BY item_sk DESC LIMIT 1"
                    (configs, loads), out = catalog_ledger(probe)
                    assert loads == 1 and configs <= 1, ("one table, one load", configs, loads)
                    assert "1000" in out, out
                    join = "SELECT count(*) FROM pwide p JOIN pdim ON pdim.item_sk = p.n"
                    (configs, loads), _ = catalog_ledger(join)
                    assert loads == 2 and configs <= 1, ("two tables, two loads", configs, loads)
                    run("SET plan_cache_mode = force_generic_plan")
                    run(f"PREPARE handoff AS {probe}")
                    (configs, loads), out = catalog_ledger("EXECUTE handoff")
                    assert loads == 1 and "1000" in out, ("planned and run", loads, out)
                    trino(f"INSERT INTO {dim} VALUES (5000, 'new')")
                    (configs, loads), out = catalog_ledger("EXECUTE handoff")
                    assert loads == 1, ("a cached plan's executor loads itself", loads)
                    assert "5000" in out, ("it sees the commit made since planning", out)
                    run("DEALLOCATE handoff")
                    run("RESET plan_cache_mode")

                    # Through the extended protocol a query is planned at
                    # Bind. A SELECT's executor starts there too, and takes
                    # planning's load; a DML statement's starts at Execute,
                    # a later client message, and loads afresh, as its
                    # PostgreSQL snapshot is taken there too.
                    (configs, loads), out = catalog_ledger(
                        "SELECT max(item_sk) FROM pdim \\bind\n")
                    assert loads == 1 and "5000" in out, ("Bind plans and starts", loads, out)
                    run("CREATE TEMP TABLE handoff_sink (v bigint)")
                    (configs, loads), _ = catalog_ledger(
                        "INSERT INTO handoff_sink SELECT item_sk FROM pdim \\bind\n")
                    assert loads == 2, ("an executor started in a later message loads itself", loads)
                    assert run("SELECT count(*) FROM handoff_sink") == run(
                        "SELECT count(*) FROM pdim"), "the insert read every row"

                    # A caught error after planning ends what that cycle
                    # loaded: the cached plan that runs next, in the same
                    # client message, loads afresh. The cursor is planned
                    # (one load) and refused before it starts.
                    (configs, loads), _ = catalog_ledger(
                        "DO $$ DECLARE n bigint; c refcursor; BEGIN "
                        "FOR i IN 1..2 LOOP "
                        "IF i = 2 THEN BEGIN "
                        "OPEN c SCROLL FOR SELECT item_sk FROM pdim FOR SHARE; "
                        "EXCEPTION WHEN feature_not_supported THEN NULL; END; END IF; "
                        "SELECT count(*) INTO n FROM pdim; "
                        "END LOOP; END $$")
                    assert loads == 3, ("plan and run, the refused cursor's plan, "
                                        "then the cached plan's own load", loads)

                    # A scan takes the answer when it opens. A foreign scan
                    # of rows opens at DECLARE, in the message that planned
                    # it: one load there, none at a FETCH in a later message,
                    # and the table as DECLARE planned it.
                    run("BEGIN")
                    (configs, declared), _ = catalog_ledger(
                        "DECLARE handoff_c CURSOR FOR SELECT max(item_sk) FROM pdim")
                    trino(f"INSERT INTO {dim} VALUES (6000, 'later')")
                    (configs, fetched), out = catalog_ledger("FETCH handoff_c")
                    run("COMMIT")
                    assert (declared, fetched) == (1, 0), ("a rows cursor takes at DECLARE",
                                                          declared, fetched)
                    assert "5000" in out and "6000" not in out, ("the pointer DECLARE planned", out)

                    # A whole-table count opens at its first FETCH and plans
                    # no statistics walk, written directly, through a
                    # pulled-up subquery or through a view: the count path
                    # keys on the FROM clause, and so does the planner's
                    # skip. Nothing is handed to it. Its cursor loads at
                    # FETCH, in a later message, and counts the rows
                    # committed since DECLARE.
                    rows = int(run("SELECT count(*) FROM pdim")[0])
                    counted = "SELECT count(*) FROM pdim"
                    run("CREATE VIEW pdim_countable AS SELECT * FROM pdim")
                    through = "SELECT count(*) FROM (SELECT * FROM pdim) s"
                    for shape in (counted, through, "SELECT count(*) FROM pdim_countable"):
                        (configs, loads), _ = catalog_ledger(f"EXPLAIN {shape}")
                        assert loads == 0, ("a count the count path serves plans no statistics walk",
                                            shape, loads)
                    (configs, loads), _ = catalog_ledger("EXPLAIN SELECT count(label) FROM pdim")
                    assert loads == 1, ("an aggregate that reads the rows is walked", loads)

                    # A count the count path does not serve runs a scan, and
                    # is sized like any scan. Until #438 the range-table test
                    # also declined the first five of these, and left their
                    # scan to the estimate without a walk (pg_class's, else
                    # the 1,000-row default).
                    unserved = ("SELECT count(*) FILTER (WHERE true) FROM pdim",
                                "SELECT count(*) FROM pdim OFFSET 1",
                                "SELECT count(*) + 1 FROM pdim",
                                "SELECT DISTINCT count(*) FROM pdim",
                                "SELECT count(*) FROM pdim GROUP BY ()",
                                "SELECT count(*) FROM pdim WHERE label = 'x'")
                    for shape in unserved:
                        (configs, loads), _ = catalog_ledger(f"EXPLAIN {shape}")
                        assert loads == 1, ("a count that runs a scan is sized", shape, loads)

                    # The operator's metadata mode skips the same counts: its
                    # estimate is a superuser's, and no count the count path
                    # serves is estimated, while a plain read's table is.
                    run("SET lakehouse.stats_source = 'recorded'")
                    run("SET lakehouse.plan_rows_mode = 'metadata'")
                    for shape in (counted, through, "SELECT count(*) FROM pdim_countable"):
                        (configs, loads), _ = catalog_ledger(f"EXPLAIN {shape}")
                        assert loads == 0, ("metadata mode estimates no served count", shape, loads)
                    (configs, loads), _ = catalog_ledger("EXPLAIN SELECT item_sk FROM pdim")
                    assert loads == 1, ("metadata mode estimates a plain read's table", loads)
                    run("RESET lakehouse.plan_rows_mode")
                    run(DYNAMIC)
                    run("BEGIN")
                    (configs, declared), _ = catalog_ledger(f"DECLARE handoff_c CURSOR FOR {counted}")
                    trino(f"INSERT INTO {dim} VALUES (7000, 'later')")
                    (configs, fetched), out = catalog_ledger("FETCH handoff_c")
                    run("COMMIT")
                    assert (declared, fetched) == (0, 1), ("the direct count is handed nothing",
                                                          declared, fetched)
                    assert out == [str(rows + 1)], ("it counts the row committed since DECLARE", rows, out)

                    run("BEGIN")
                    (configs, declared), _ = catalog_ledger(f"DECLARE handoff_c CURSOR FOR {through}")
                    trino(f"INSERT INTO {dim} VALUES (8000, 'later')")
                    (configs, fetched), out = catalog_ledger("FETCH handoff_c")
                    run("COMMIT")
                    assert (declared, fetched) == (0, 1), ("a count through a subquery is handed nothing",
                                                          declared, fetched)
                    assert out == [str(rows + 2)], ("it counts the rows committed since DECLARE", rows, out)
                    (configs, loads), out = catalog_ledger(through)
                    assert loads == 1 and out == [str(rows + 2)], ("the count path's one load", loads, out)
                    receipt["plan_handoff_loads"] = {"one_table": 1, "two_tables": 2,
                                                     "cached_plan_again": 1, "bind_select": 1,
                                                     "bind_dml": 2, "caught_error": 3,
                                                     "cursor_rows": [1, 0], "count_cursor": [0, 1],
                                                     "count_cursor_subquery": [0, 1],
                                                     "count_plans_no_walk": 0,
                                                     "counts_that_scan_are_sized": 6}

                # The metadata moved with that commit; the recording did not.
                assert scan_rows(name, RECORDED, "SELECT k FROM wide") == ROWS
                within(scan_rows(name, DYNAMIC, "SELECT k FROM wide"), ROWS + ROWS_PER_FILE, 0.001,
                       "rows after a commit")
                receipt["rows_after_commit"] = {
                    "recorded": scan_rows(name, RECORDED, "SELECT k FROM wide"),
                    "dynamic": scan_rows(name, DYNAMIC, "SELECT k FROM wide")}

                # Slice 3a: never-analyzed Pigeonhole-non-unique (N > S) Anti-Join
                # uses Cardenas occupancy instead of claiming 100% bucket saturation
                # (prevents q82 anti_selec = 0 -> 1-row collapse on sf10_fresh).
                occ_anti_q = ("SELECT count(*) FROM occ_sales s WHERE NOT EXISTS "
                              "(SELECT 1 FROM occ_ret r WHERE r.k = s.k)")
                occ_anti = join_node(name, DYNAMIC, occ_anti_q, "Anti")
                assert occ_anti[1] >= 5000, ("Cardenas occupancy must avoid 1-row Anti-Join collapse", occ_anti)
                assert sql(name, DYNAMIC + occ_anti_q) == "7990"
                receipt["occ_anti_rows"] = occ_anti[1]

                # Slice 3b: analyzed negative-fraction stadistinct (-0.50 on occ_ret,
                # where 1,201/2,401 > 10% of rows) stays below upper_cap (2,000)
                # and gives accurate Anti-Join selectivity (~8,000 vs truth 7,990).
                sql(name, "ANALYZE occ_ret")
                occ_anti_an = join_node(name, DYNAMIC, occ_anti_q, "Anti")
                within(occ_anti_an[1], 7990, 0.25, "analyzed negative-fraction stadistinct Anti-Join")
                receipt["occ_anti_analyzed_rows"] = occ_anti_an[1]

                # Slice 3c: fresh ANALYZE recorded positive stadistinct (50) stands
                # below manifest span_cap (10,000) on a sparse integer key (brand_id).
                sql(name, "ANALYZE sparse_k")
                sp_plan = sql(name, DYNAMIC + "SET max_parallel_workers_per_gather = 0; "
                              "EXPLAIN (FORMAT JSON) SELECT brand_id, count(*) FROM sparse_k GROUP BY brand_id")
                sp_est = json.loads(sp_plan)[0]["Plan"]["Plan Rows"]
                within(sp_est, 50, 0.30, "fresh ANALYZE sparse integer stadistinct")
                receipt["sparse_fresh_groups"] = sp_est

                # Slice 3d: after >2x growth without re-ANALYZE, stale positive
                # stadistinct falls back to manifest occupancy (no stale 50 cap).
                trino(f"INSERT INTO {sparse_k} "
                      f"SELECT 10000 + (y - 1) * 5000 + x, CAST((y - 1) * 5000 + x AS integer) "
                      f"FROM UNNEST(sequence(1, 5000)) u(x) CROSS JOIN UNNEST(sequence(1, 5)) v(y)")
                sp_grown_plan = sql(name, DYNAMIC + "SET max_parallel_workers_per_gather = 0; "
                                    "EXPLAIN (FORMAT JSON) SELECT brand_id, count(*) FROM sparse_k GROUP BY brand_id")
                sp_grown_est = json.loads(sp_grown_plan)[0]["Plan"]["Plan Rows"]
                assert sp_grown_est >= 5000, ("stale ANALYZE after >2x growth must fall back to manifest", sp_grown_est)
                receipt["sparse_stale_grown_groups"] = sp_grown_est

            print(json.dumps(receipt), flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
            sql("postgres", f"DROP ROLE {role}")
    finally:
        for table in (sparse_k, occ_ret, occ_sales, skew, kinds, widen, nan, fact, dim, wide):
            trino(f"DROP TABLE IF EXISTS {table}")
        trino(f"DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
