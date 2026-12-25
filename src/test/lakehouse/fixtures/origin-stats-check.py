"""Provider-origin attribution counters (spec 15 §6.3a step 1).

lakehouse.origin_stats() counts logical StorageIo operations above
the block cache. Reset before a serial statement and snapshot after it
in the same backend. Wire attempts and REST catalog calls use separate
evidence.
"""

import importlib
import json
import os
from uuid import uuid4

# These counters are the reader's, and every block compares what two statements
# or two arms made the origin do: by default a plan reads the snapshot's
# manifest metrics (module 06d) and a backend's first plan makes a walk of its
# own, so every statement here runs on the recorded source.
from publication_fixture import sql_recorded as sql

trino = importlib.import_module("bound-publication-restart").trino

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")


def main():
    if not __debug__:
        raise RuntimeError("the origin-stats fixture requires Python assertions")
    ns = "ost_" + uuid4().hex[:12]
    name = "ost_" + uuid4().hex[:8]
    table = f"iceberg.{ns}.events"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    trino(f"CREATE TABLE {table} (id bigint, grp varchar) "
          "WITH (format_version = 2)")
    trino(f"INSERT INTO {table} "
          "SELECT x, CAST(x % 5 AS varchar) FROM UNNEST(sequence(1, 2000)) u(x)")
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
            """)

            def parse(ln):
                f = [int(x) for x in ln.split("|")]
                keys = ("head_gets", "whole_gets", "whole_bytes",
                        "range_gets", "range_bytes", "stream_gets",
                        "stream_bytes")
                return dict(zip(keys, f))

            # reset → scan → snapshot in ONE backend: the counters are
            # per-backend, so separate sql() calls read zeros. The exact
            # aggregate pins the scan: sum(1..2000) = 2001000. This block is
            # about the counters and sets the manifest-length open off, so a
            # file open sends the HEAD the head_gets counter counts; the
            # defaults, set by nothing, have their own block below.
            out = sql(name, """
                SET lakehouse.skip_file_head = off;
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(id) FROM events;
                SELECT head_gets, whole_gets, whole_bytes,
                       range_gets, range_bytes,
                       stream_gets, stream_bytes
                FROM lakehouse.origin_stats();
                SELECT lakehouse.origin_stats_reset();
                SELECT head_gets, whole_gets, whole_bytes,
                       range_gets, range_bytes,
                       stream_gets, stream_bytes
                FROM lakehouse.origin_stats();
            """)
            lines = [l for l in out.splitlines() if "|" in l]
            assert [line for line in out.splitlines() if line.isdigit()] == ["2001000"], out
            assert len(lines) == 2, out
            stats, after_reset = map(parse, lines)

            # every origin must have fired for one full statement:
            # HEADs open the parquet objects, whole-object GETs fetch the
            # metadata objects, and ranged GETs read the data.
            assert stats["head_gets"] >= 1, stats
            assert stats["whole_gets"] >= 1 and stats["whole_bytes"] > 0, stats
            assert stats["range_gets"] >= 1 and stats["range_bytes"] > 0, stats
            # streams are reconciliation-only: zero in a pure read path
            assert stats["stream_gets"] == 0, stats

            # Both snapshots run in one psql backend, with no scan after reset.
            assert all(v == 0 for v in after_reset.values()), after_reset

            # The defaults (spec 23 §9, 2026-12-06), in a backend that sets no
            # reuse setting: a Parquet open sends no HEAD, and the scans of one
            # table inside one statement share one walk. A statement with two
            # scans of `events` therefore fetches no metadata object again and
            # sends no HEAD either. Checks of stored metadata are not kept
            # (lakehouse.validation_max_age = 0): each is counted. Parallel workers have scopes of their own,
            # so the planner is kept serial: the shape is one statement's.
            defaults = sql(name, """
                SET max_parallel_workers_per_gather = 0;
                SET lakehouse.validation_max_age = 0;
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(id) FROM events;
                SELECT head_gets, whole_gets, range_gets, range_bytes
                FROM lakehouse.origin_stats();
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(a.id) FROM events a JOIN events b ON a.id = b.id;
                SELECT head_gets, whole_gets, range_gets, range_bytes
                FROM lakehouse.origin_stats();
            """)
            default_lines = defaults.splitlines()
            assert [line for line in default_lines if line.isdigit()] == ["2001000", "2001000"], defaults
            default_rows = [l for l in default_lines if "|" in l]
            assert len(default_rows) == 2, defaults
            one, two = [[int(x) for x in line.split("|")] for line in default_rows]
            assert one[0] == two[0] == 0, ("a file open sent a HEAD under the defaults", one, two)
            # Cold metadata uses whole GETs. With the Trino S3 fixture
            # the next statement validates each metadata object and data file
            # with one actual byte even though the join reads the table twice.
            assert one[1] >= 1 and two[1] == 0, ("warm metadata refetched", one, two)
            assert two[2] == one[1] + 1, ("expected one data file and one metadata walk", one, two)
            assert two[3] == two[2] < one[3], ("expected one-byte validations", one, two)
            assert one[2] >= 1 and one[3] > 0 and two[2] >= 1 and two[3] > 0, (one, two)
            print(f'{{"case": "reader-reuse-defaults", "head_gets": {two[0]}, '
                  f'"whole_gets_one_scan": {one[1]}, "whole_gets_two_scans": {two[1]}, '
                  f'"range_gets_two_scans": {two[2]}, "range_bytes_two_scans": {two[3]}}}',
                  flush=True)

            # The profile's head_ns phase needs a HEAD: the manifest-length
            # open is set off for it, as above. Its catalog_ns phase needs a
            # catalog request in each statement: no table answers kept
            # (spec 23 §4).
            profiled = sql(name, """
                SET lakehouse.cache_enabled = off;
                SET lakehouse.skip_file_head = off;
                SET lakehouse.table_max_age = 0;
                SELECT lakehouse.read_profile(true);
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(id) FROM events;
                SELECT row_to_json(p) FROM lakehouse.origin_stats() p;
                SELECT row_to_json(p) FROM lakehouse.read_profile(true) p;
                SET lakehouse.read_profile = on;
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(id) FROM events;
                SELECT row_to_json(p) FROM lakehouse.origin_stats() p;
                SELECT row_to_json(p) FROM lakehouse.read_profile(true) p;
                SELECT row_to_json(p) FROM lakehouse.read_profile(false) p;
            """)
            assert [line for line in profiled.splitlines() if line.isdigit()] == ["2001000"] * 2, profiled
            off_ops, off, on_ops, on, reset = [json.loads(line) for line in profiled.splitlines()
                                                if line.startswith("{")]
            assert off_ops == on_ops and off_ops["range_gets"] > 0, (off_ops, on_ops)
            assert all(value == 0 for value in off.values()) and reset == off, (off, reset)
            for phase in ("scan_open_ns", "catalog_ns", "manifest_plan_ns", "task_open_ns",
                          "batch_ns", "head_ns", "range_headers_ns", "range_body_ns", "slot_fill_ns"):
                assert on[phase] > 0, (phase, on)
            assert on["slot_rows"] == 2000, on
            print(json.dumps({"case": "read-phase-profile", "sum": 2001000,
                              "storage_ops": on_ops, "profile_ns": on}), flush=True)

            print(f'{{"case": "origin-stats", "head_gets": {stats["head_gets"]}, '
                  f'"whole_gets": {stats["whole_gets"]}, '
                  f'"range_gets": {stats["range_gets"]}, '
                  f'"range_bytes": {stats["range_bytes"]}}}',
                  flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {table}; DROP SCHEMA iceberg.{ns}")


if __name__ == "__main__":
    main()
