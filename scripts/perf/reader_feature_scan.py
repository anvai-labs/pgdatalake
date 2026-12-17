"""Compare training projections on sampled local reader events in a temporary table."""

import argparse
import json
from statistics import median

import psycopg2


def measure(cursor, copies=2000, pairs=3):  # RULES §10: at most three
    # Limit source variety and volume independently of production retention.
    cursor.execute("""
        CREATE TEMP TABLE reader_feature_sample AS
        SELECT captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans, reader_event::text AS payload
        FROM lakehouse.query_stats WHERE origin_bytes IS NOT NULL AND row_groups_examined IS NOT NULL
        ORDER BY captured_at DESC LIMIT 10
    """)
    rows = cursor.rowcount * copies
    if not rows:
        raise ValueError("capture a serial published reader execution before measuring")
    cursor.execute("CREATE TEMP TABLE reader_training (LIKE lakehouse.query_stats INCLUDING GENERATED)")
    cursor.execute("CREATE TEMP TABLE reader_raw (LIKE lakehouse.query_stats)")
    cursor.execute("""
        ALTER TABLE reader_raw DROP hash_joins, DROP executor_active_ms, DROP origin_gets,
                               DROP origin_bytes, DROP row_groups_examined, DROP row_groups_pruned
    """)
    # Warm both paths, then alternate ordering. Temp-heap writes exclude WAL and indexes.
    ingest = {"reader_raw": [], "reader_training": []}
    for pair in range(pairs + 1):
        for table in (ingest if pair % 2 == 0 else reversed(ingest)):
            cursor.execute(f"TRUNCATE pg_temp.{table}")
            cursor.execute(f"""
                EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
                INSERT INTO pg_temp.{table} (captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans, reader_event)
                SELECT captured_at, dbid, userid, queryid, rows, total_ms, foreign_scans, payload::jsonb
                FROM reader_feature_sample CROSS JOIN generate_series(1, %s)
            """, (copies,))
            elapsed = cursor.fetchone()[0][0]["Execution Time"]
            if pair:
                ingest[table].append(elapsed)
    sizes = {}
    for table in ingest:
        cursor.execute("SELECT pg_total_relation_size(%s::regclass)", ("pg_temp." + table,))
        sizes[table] = cursor.fetchone()[0]
    cursor.execute("ANALYZE reader_training")
    queries = {
        "columns": "SELECT sum(origin_bytes), sum(row_groups_pruned), sum(hash_joins) FROM reader_training",
        "jsonb": """SELECT sum((reader_event #>> '{origin,whole_bytes}')::bigint +
                               (reader_event #>> '{origin,range_bytes}')::bigint +
                               (reader_event #>> '{origin,stream_bytes}')::bigint),
                           sum((reader_event #>> '{coverage,row_groups_pruned}')::bigint),
                           sum((reader_event #>> '{shape,hash_joins}')::integer) FROM reader_training""",
    }
    sums = []
    for query in queries.values():
        cursor.execute(query)
        sums.append(cursor.fetchone())
    if sums[0] != sums[1]:
        raise ValueError("training projections returned different aggregates")
    times = {key: [] for key in queries}
    for pair in range(pairs):
        for key in (queries if pair % 2 == 0 else reversed(queries)):
            cursor.execute("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + queries[key])
            times[key].append(cursor.fetchone()[0][0]["Execution Time"])
    return dict(rows=rows, pairs=pairs, temp_insert_ms=ingest, total_relation_bytes=sizes, execution_ms=times,
                median_ms={key: median(values) for key, values in times.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", default="", help="connection for the tenant's telemetry reader")
    args = parser.parse_args()
    with psycopg2.connect(args.dsn) as conn, conn.cursor() as cursor:
        print(json.dumps(measure(cursor), indent=2))
