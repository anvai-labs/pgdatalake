"""Provider-origin attribution counters (spec 15 §6.3a step 1).

lakehouse.origin_stats() counts provider requests at their ORIGIN —
above the block cache — with independent origins (HEADs for parquet
opens, whole-object GETs for manifests/catalog, ranged GETs for data,
bounded streams for reconciliation), so statement attribution has no
per-scan interval overlap: reset before a statement, snapshot after.
The block-cache counters never feed these numbers.
"""

import importlib
import json
import os
from uuid import uuid4

from publication_fixture import sql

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
                ALTER EXTENSION lakehouse UPDATE TO '1.26';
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
            # aggregate pins the scan: sum(1..2000) = 2001000.
            out = sql(name, """
                SELECT lakehouse.origin_stats_reset();
                SELECT sum(id) FROM events;
                SELECT head_gets, whole_gets, whole_bytes,
                       range_gets, range_bytes,
                       stream_gets, stream_bytes
                FROM lakehouse.origin_stats();
            """)
            lines = [l for l in out.splitlines() if "|" in l]
            # the sum prints pipe-less ("2001000"); the only pipe line is
            # the origin row
            assert "2001000" in out.split(), out
            stats = parse(lines[-1])

            # every origin must have fired for one full statement:
            # HEADs open the parquet objects, whole-object GETs fetch the
            # manifest/catalog JSON, ranged GETs read the data.
            assert stats["head_gets"] >= 1, stats
            assert stats["whole_gets"] >= 1 and stats["whole_bytes"] > 0, stats
            assert stats["range_gets"] >= 1 and stats["range_bytes"] > 0, stats
            # streams are reconciliation-only: zero in a pure read path
            assert stats["stream_gets"] == 0, stats

            # reset is tested in the SAME backend AFTER a nonzero
            # reading: reset, then read the counters back with NO scan in
            # between — they must be zero (the counters are per-backend;
            # a separate sql() call would open a fresh backend and prove
            # nothing).
            out2 = sql(name, """
                SELECT lakehouse.origin_stats_reset();
                SELECT head_gets, whole_gets, whole_bytes,
                       range_gets, range_bytes,
                       stream_gets, stream_bytes
                FROM lakehouse.origin_stats();
            """)
            stats2 = parse([l for l in out2.splitlines() if "|" in l][-1])
            assert all(v == 0 for v in stats2.values()), stats2

            profiled = sql(name, """
                ALTER EXTENSION lakehouse UPDATE TO '1.27';
                SET lakehouse.cache_enabled = off;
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
