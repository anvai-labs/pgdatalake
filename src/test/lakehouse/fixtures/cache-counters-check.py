"""Measure both scans in one backend across two independently opened handles.

Each statement must read through its current storage authority. Cache hits
within a handle remain covered by the Rust loopback and range tests.
"""

import os
from uuid import uuid4

from publication_fixture import sql
from statistics_fixture import events

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")


def statement_cache_receipts(name, query):
    """Two scans + three counter reads in ONE psql invocation: the block
    cache is per-backend, so separate sql() calls (fresh backend each)
    would all read zeros. Returns (before, after_scan1, after_scan2)."""
    reads = ("SELECT hits, misses, fetched_bytes, used_bytes, entries "
             "FROM lakehouse.cache_stats()")
    # This assertion measures the handle LRU in isolation. Default
    # cross-statement origin traffic is checked by origin-stats-check.
    out = sql(name, "SET lakehouse.cross_execution_cache=0; SET lakehouse.reuse_metadata=off; "
              f"{reads}; {query}; {reads}; {query}; {reads}")
    results = out.splitlines()
    assert [line for line in results if "|" not in line] == ["2001000", "2001000"], out
    lines = [line for line in results if "|" in line]
    assert len(lines) == 3, out

    def parse(ln):
        h, m, f, u, e = [int(x) for x in ln.split("|")]
        return {"hits": h, "misses": m, "fetched": f, "used": u,
                "entries": e}

    return parse(lines[0]), parse(lines[1]), parse(lines[2])


def main(shared=None):
    name = "ccs_" + uuid4().hex[:8]
    with events("counters", shared) as ns:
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

            # Under the handle-only control, closing a statement frees
            # all data entries and the next statement must fetch again.
            a, b, c = statement_cache_receipts(name, "SELECT sum(id) FROM events")
            assert b["fetched"] > a["fetched"], (a, b)
            assert c["fetched"] > b["fetched"], (b, c)
            assert c["misses"] > b["misses"], (b, c)
            # Even the first scan must release every remote entry (spec 15 §6.2).
            for after in (b, c):
                assert (after["used"], after["entries"]) == (a["used"], a["entries"]), (a, after)

            # COUNT takes a separate first-demand path. Start disabled before
            # any scan, then change the budget in this same backend. Zero
            # bypasses reads without resetting the cumulative counters.
            counters = "SELECT hits, misses, fetched_bytes, used_bytes, entries FROM lakehouse.cache_stats()"
            rows = sql(name, f"""
                SET lakehouse.cross_execution_cache = 0;
                SET lakehouse.reuse_metadata = off;
                SET lakehouse.cache_max_bytes_kb = 0;
                SELECT count(*) FROM events; {counters};
                SET lakehouse.cache_max_bytes_kb = 1;
                SELECT sum(id) FROM events; {counters};
                SET lakehouse.cache_max_bytes_kb = 0;
                SELECT sum(id) FROM events; {counters};
                RESET lakehouse.cache_max_bytes_kb;
                SELECT sum(id) FROM events; {counters};
            """).splitlines()
            assert rows[::2] == ["2000"] + ["2001000"] * 3, rows
            cold, small, off, restored = [list(map(int, row.split("|"))) for row in rows[1::2]]
            assert cold == [0] * 5, rows
            assert small[1] > 0 and small[2] > 0, rows
            assert off == small[:3] + [0, 0], rows
            assert restored[1] > off[1] and restored[2] > off[2], rows

            print(f'{{"case": "cache-counters", "hits": {c["hits"]}, '
                  f'"misses": {c["misses"]}, "fetched": {c["fetched"]}}}',
                  flush=True)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")


if __name__ == "__main__":
    main()
