"""What a lookup of one key reads after appends: no sort, tiered sorts, a full sort.

Needs the smoke stack, a server with `lakehouse` preloaded and the usual PG*
variables. Not part of CI. Arguments: the number of appends of 1%, and the pattern
of the new rows (all, same or rising). Every table gets the same rows in the same
appends. A relay in front of the object store records requests.
Files, row groups and bytes come from those and the footers, because EXPLAIN shows
the row groups of the leader only when a scan is parallel.
Run one pattern at a time: the relay opens a connection for each request, and
several runs at once can use up the local ports.
"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import runpy
import sys
from urllib.parse import unquote

import pyarrow.fs as fs
import pyarrow.parquet as pq

FIXTURES = Path(__file__).resolve().parents[3] / "src/test/lakehouse/fixtures"
tier = runpy.run_path(str(FIXTURES / "tiered-sort-check.py"))
sys.path.insert(0, str(FIXTURES))  # that fixture imports its neighbours
observe = runpy.run_path(str(FIXTURES / "fdw-count-check.py"))["observe_object_store"]
sql, run, fill, foreign, sorted_base, current, head, remote = (
    tier[k] for k in ("sql", "run", "fill", "foreign", "sorted_base", "current", "head", "remote"))
COLUMNS, KEYS, BASE = (tier[k] for k in ("COLUMNS", "KEYS", "BASE"))
STEPS, PATTERN = int(sys.argv[1]), sys.argv[2]
SAMPLE = 8
# A key among the appended rows and one that only the base holds.
LOOKUPS = {
    "all": {"any key": lambda i: (i * 8111 + 17) % KEYS},
    "same": {"a key with new rows": lambda i: KEYS // 2 + i * 401 + 3, "another key": lambda i: i * 4001 + 7},
    "rising": {"a key with new rows": lambda i: KEYS + (i * 2 % STEPS) * 1000 + i * 71 + 5,
               "another key": lambda i: i * 8111 + 7},
}
COLUMNS_READ = {"wide": "sum(hashtextextended(note, seq)::numeric)", "narrow": "sum(seq)"}


def scan(plan):
    """The one foreign scan of a plan."""
    if "Iceberg files examined" in plan:
        return plan
    return next(found for child in plan.get("Plans", []) if (found := scan(child)))


def extents(s3, path):
    """Where the key column of each row group is. A footer read can touch the end of the last group."""
    footer = pq.read_metadata(path.removeprefix("s3://"), filesystem=s3)
    keys = [footer.row_group(g).column(0) for g in range(footer.num_row_groups)]
    starts = [min(filter(None, (c.dictionary_page_offset, c.data_page_offset))) for c in keys]
    return [(start, start + c.total_compressed_size) for start, c in zip(starts, keys)]


def lookup(db, name, requests, groups, key, columns, serial=False):
    """Files, row groups, requests and bytes for one key. A serial plan must count the same groups."""
    del requests[:]
    plan = json.loads(sql(db, f"""{"SET max_parallel_workers_per_gather = 0;" if serial else ""}
        EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
        SELECT count(*), {columns} FROM {name}_read WHERE scope = {key}"""))
    files, touched, data = set(), set(), [r for r in requests if r[1] == "GET" and ".parquet" in r[2]]
    for request in data:
        path = unquote(request[2]).lstrip("/")
        files.add(path)
        low, high = map(int, request[3].removeprefix("bytes=").split("-"))
        touched |= {(path, g) for g, (start, end) in enumerate(groups[path]) if low < end and start <= high}
    if serial:
        node = scan(plan[0]["Plan"])
        assert len(touched) == node["Iceberg row groups examined"] - node["Iceberg row groups pruned"], node
    return len(files), len(touched), len(data), sum(r[-1] for r in data)


def prepare(db, pattern, layout, path):
    """Write the same rows, and sort them as the layout says."""
    name = f"{layout}_{pattern}"
    foreign(db, name)
    if layout == "unsorted":
        fill(db, name, "all", 0, 1, BASE)
    else:
        sorted_base(db, name, path)
    for step in range(STEPS):
        fill(db, name, pattern, step, BASE + 1 + step * BASE // 100, BASE // 100)
        if layout == "tiered":
            run(db, name, head(path)["current-snapshot-id"])
    return name


def report(db, s3, pattern, layout, name, path, requests):
    groups = {p.removeprefix("s3://"): extents(s3, p) for p in current(s3, path)[1]}
    for which, key in LOOKUPS[pattern].items():
        answer = "\nUNION ALL ".join(f"SELECT {i}, count(*), {COLUMNS_READ['wide']} FROM {{0}} WHERE scope = {key(i)}"
                                    for i in range(SAMPLE)) + " ORDER BY 1"
        expected = sql(db, answer.format(f"{name}_truth"))
        assert sql(db, answer.format(f"{name}_read")) == expected, (name, which)
        # Each of these keys has rows, or the lookup would measure nothing.
        assert all(line.split("|")[1] != "0" for line in expected.splitlines()), expected
        for width, columns in COLUMNS_READ.items():
            found = [lookup(db, name, requests, groups, key(i), columns) for i in range(SAMPLE)]
            assert found[0][:2] == lookup(db, name, requests, groups, key(0), columns, serial=True)[:2]
            mean = [sum(column) / SAMPLE for column in zip(*found)]
            print(f"{pattern} | {which} | {width} | {layout} | {len(groups)} files | read {mean[0]:.1f} files, "
                  f"{mean[1]:.1f} groups, {mean[2]:.1f} requests, {mean[3] / 1e6:.3f} MB "
                  f"| worst {max(f[0] for f in found)} files, {max(f[1] for f in found)} groups, "
                  f"{max(f[3] for f in found) / 1e6:.3f} MB", flush=True)


def check(db, tables, s3, pattern, layout):
    # One relay for each table, so tables do not mix up their requests.
    with remote(tables, f"{layout}_{pattern}") as path, observe(tcp_nodelay=True) as (port, requests):
        name = prepare(db, pattern, layout, path)
        sql(db, f"""CREATE SERVER {name}_relay FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:{port}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER {name}_relay OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
            CREATE FOREIGN TABLE {name}_read{COLUMNS} SERVER {name}_relay OPTIONS (table '{db}.{name}')""")
        report(db, s3, pattern, layout, name, path, requests)
        if layout == "appends":
            done = run(db, name, head(path)["current-snapshot-id"], strategy="sort")
            assert done["status"] == "replaced", done
            report(db, s3, pattern, "full", name, path, requests)


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with tier["sort"]["scratch"]() as (db, tables):
        sql(db, """
            CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        # A table that was never sorted reads much the same for every pattern, and slowly: one is enough.
        layouts = ["appends", "tiered"] + ["unsorted"] * (PATTERN == "all")
        with ThreadPoolExecutor(3) as pool:
            for result in [pool.submit(check, db, tables, s3, PATTERN, layout) for layout in layouts]:
                result.result()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this check requires assertions")
    main()
