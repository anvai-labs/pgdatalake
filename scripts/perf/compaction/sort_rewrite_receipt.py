"""What a sorted rewrite buys and costs, on the Lakekeeper/SeaweedFS smoke stack.

One table is loaded once and pinned. Its source, binpack and sorted layouts are
measured from that pin, with `main` moved back in between, so they hold the same
rows under one schema and codec. Counts and bytes are the result; times are
from one machine and only compare with each other.

    PGHOST=... PGPORT=... python3 scripts/perf/compaction/sort_rewrite_receipt.py out.json
"""
import json
from pathlib import Path
import runpy
import statistics
import subprocess
import sys
import threading
import time

import pyarrow.fs as fs
import pyarrow.parquet as pq

FIXTURES = Path(__file__).resolve().parents[3] / "src/test/lakehouse/fixtures"
fixture = runpy.run_path(str(FIXTURES / "sort-rewrite-check.py"))
sql, catalog, objects, head, commit = (fixture[k] for k in ("sql", "catalog", "objects", "head", "commit"))

FILES, ROWS = 12, 100_000
REPEATS = 3  # RULES §10 allows no more
WRITER = "SET lakehouse.parquet_row_group_rows = 20000; SET lakehouse.parquet_compression = 'zstd'; "
READER = "SET max_parallel_workers_per_gather = 0; SET lakehouse.instance_cache = off; "
QUERIES = {
    "one scope": "scope = 500",
    "one scope, tenth of its sequence": "scope = 500 AND seq < 120000",
    "ten scopes": "scope BETWEEN 500 AND 509",
    "all rows": "true",
}


def load(name, shape):
    """Every source file spans every scope. `overlapping` files are sorted one by one."""
    by = "ORDER BY scope, seq" if shape == "overlapping" else "ORDER BY hashint8extended(seq, 11)"
    for f in range(FILES):
        yield f"""INSERT INTO {name}
            SELECT scope, seq, encode(sha256(int8send(n)), 'hex')
            FROM (SELECT n::int AS n FROM generate_series({f * ROWS + 1}, {(f + 1) * ROWS}) AS g(n)) AS g,
                 LATERAL (SELECT hashint8extended(n, 3) & 1023 AS scope, n AS seq) AS k {by}"""


def scan(db, name, condition):
    """One read from a fresh backend, whose private cache is empty."""
    text = sql(db, READER + f"""SELECT lakehouse.origin_stats_reset();
        EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(*), sum(seq), count(note), max(note) FROM {name} WHERE {condition};
        SELECT row_to_json(s) FROM lakehouse.origin_stats() AS s""")
    start, end = text.index("["), text.rindex("]") + 1
    plan, = json.loads(text[start:end])
    node = plan["Plan"]
    while "Plans" in node:
        node, = node["Plans"]
    keep = {k: v for k, v in node.items()
            if k.startswith("Iceberg ") and isinstance(v, (int, float)) and k != "Iceberg table answer age"}
    return {"ms": plan["Execution Time"], "rows": node["Actual Rows"], "scan": keep,
            "origin": json.loads(text[end:])}


def measure(db, name, conditions=QUERIES):
    out = {}
    for label, condition in conditions.items():
        runs = [scan(db, name, condition) for _ in range(REPEATS)]
        assert all((r["scan"], r["origin"]) == (runs[0]["scan"], runs[0]["origin"]) for r in runs), \
            "a count changed between equal reads"
        out[label] = {**runs[0], "ms": sorted(round(r["ms"], 2) for r in runs)}
        out[label]["median_ms"] = statistics.median(out[label]["ms"])
    return out


def digest(db, name):
    return sql(db, READER + f"""SELECT count(*), sum(hashint8extended(scope, 1)::numeric),
        sum(hashtextextended(concat_ws('|', scope, seq, note), 7)::numeric) FROM {name}""")


class Watch:
    """Peak memory and unlinked temporary files of one backend, sampled."""

    def __init__(self, db, application):
        self.db, self.application, self.rss, self.temporary = db, application, [], 0
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.sample)

    def sample(self):
        pid = ""
        while not pid and not self.done.is_set():
            pid = sql(self.db, f"SELECT pid FROM pg_stat_activity WHERE application_name = '{self.application}'")
        while pid and not self.done.wait(0.1):
            rss = subprocess.run(["ps", "-o", "rss=", "-p", pid], capture_output=True, text=True).stdout.strip()
            self.rss += [int(rss) * 1024] if rss else []
            listing = subprocess.run(["lsof", "-nP", "-a", "-p", pid, "-s", "-F", "sn"], capture_output=True,
                                     text=True).stdout.split("\n")
            sizes = [int(size[1:]) for size, path in zip(listing, listing[1:])
                     if size[:1] == "s" and "/.tmp" in path]
            self.temporary = max(self.temporary, sum(sizes))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()

    def report(self):
        return {"backend_rss_first": self.rss[0] if self.rss else None,
                "backend_rss_peak": max(self.rss, default=None), "temporary_bytes_peak": self.temporary}


def rewrite(db, name, path, s3, strategy, options="", work_mem="64MB"):
    md = head(path)
    pin, before = md["current-snapshot-id"], objects(s3, md["location"])
    application = f"receipt_{strategy}"
    with Watch(db, application) as watch:
        started = time.monotonic()
        report = json.loads(sql(db, WRITER + f"""SET application_name = '{application}';
            SET maintenance_work_mem = '{work_mem}';
            SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}', {pin}, target_size => '32MB',
              min_input_files => {1 if strategy == 'sort' else 2}, max_input_file_bytes => 1073741824, dry_run => false,
              strategy => '{strategy}'{options}) AS r"""))
        seconds = time.monotonic() - started
    assert report["status"] == "replaced", report
    new = {k: v for k, v in objects(s3, md["location"]).items() if k not in before}
    data = {k: v for k, v in new.items() if k.endswith(".parquet")}
    return {**{k: report[k] for k in ("files_in", "bytes_in", "files_out", "bytes_out")},
            "seconds": round(seconds, 2), "maintenance_work_mem": work_mem, **watch.report(),
            "data_bytes_written": sum(data.values()), "metadata_objects_written": len(new) - len(data),
            "metadata_bytes_written": sum(new.values()) - sum(data.values()),
            "bytes_retained_before": sum(before.values()),
            "bytes_retained_after": sum(before.values()) + sum(new.values())}


def layout(db, name, s3):
    """Files, and how many of them and of their groups can hold one scope."""
    ranges, groups = [], []
    for path in sql(db, f"SELECT file_path FROM lakehouse.data_files('{name}')").splitlines():
        meta = pq.ParquetFile(path.removeprefix("s3://"), filesystem=s3).metadata
        bounds = [meta.row_group(g).column(0).statistics for g in range(meta.num_row_groups)]
        groups += [(b.min, b.max) for b in bounds]
        ranges.append((min(b.min for b in bounds), max(b.max for b in bounds)))
    held = lambda spans: sum(low <= 500 <= high for low, high in spans)
    return {"files": len(ranges), "files_with_scope_500_in_range": held(ranges),
            "groups": len(groups), "groups_with_scope_500_in_range": held(groups)}


def iceberg_reader(db, name, path, order_id):
    """Rows, bounds and claimed order as the reference Python reader sees them."""
    from pyiceberg.expressions import EqualTo
    from pyiceberg.table import StaticTable
    location = catalog("GET", path)["metadata-location"]
    table = StaticTable.from_metadata(location, {
        "s3.endpoint": "http://127.0.0.1:9000", "s3.access-key-id": "lakehouse-test",
        "s3.secret-access-key": "lakehouse-test-password", "s3.region": "us-east-1"})
    files = table.inspect.files().to_pydict()
    assert set(files["sort_order_id"]) == {order_id}, files["sort_order_id"]
    found = table.scan(row_filter=EqualTo("scope", 500)).to_arrow()
    count, total = sql(db, f"SELECT count(*), sum(seq) FROM {name} WHERE scope = 500").split("|")
    assert (found.num_rows, sum(found["seq"].to_pylist())) == (int(count), int(total))
    tasks = len(list(table.scan(row_filter=EqualTo("scope", 500)).plan_files()))
    return {"files": len(files["file_path"]), "sort_order_id": order_id, "files_planned_for_scope_500": tasks,
            "rows": found.num_rows}


def experiment(db, tables, shape, s3):
    out = {"rows": FILES * ROWS}
    order = fixture["order"]([(1, "asc", "nulls-first"), (2, "asc", "nulls-first")])
    with fixture["remote"](tables, shape, order) as path:
        sql(db, f"""CREATE FOREIGN TABLE {shape}(scope bigint, seq integer, note text)
            SERVER fixture OPTIONS (table '{db}.{shape}', writable 'true')""")
        sql(db, WRITER + ";\n".join(load(shape, shape)))
        pin, truth = head(path)["current-snapshot-id"], digest(db, shape)
        out["source"] = {"layout": layout(db, shape, s3), "reads": measure(db, shape)}
        for strategy in ("binpack", "sort"):
            made = rewrite(db, shape, path, s3, strategy)
            assert digest(db, shape) == truth, strategy
            out[strategy] = {"rewrite": made, "layout": layout(db, shape, s3), "reads": measure(db, shape)}
            out[strategy]["pyiceberg"] = iceberg_reader(db, shape, path, 1 if strategy == "sort" else None)
            if strategy == "binpack":
                commit(path, [{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
                               "snapshot-id": pin}])
        if shape == "shuffled":
            out["after_changes"] = changes(db, shape, path, s3)
    return out


def changes(db, name, path, s3):
    """New rows on a sorted table: in one scope, then across all scopes."""
    out = {}
    one = {"one scope": QUERIES["one scope"]}
    for kind, scope in (("concentrated", "500"), ("dispersed", "n % 1024")):
        sql(db, WRITER + f"""INSERT INTO {name} SELECT {scope}, n, encode(sha256(int8send(n)), 'hex')
            FROM generate_series(2000001, 2020000) AS g(n)""")
        truth = digest(db, name)
        grown = measure(db, name, one)
        made = rewrite(db, name, path, s3, "sort")
        assert digest(db, name) == truth
        out[kind] = {"rows": 20000, "reads_before": grown, "rewrite": made, "reads_after": measure(db, name, one)}
    return out


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with fixture["scratch"]() as (db, tables):
        sql(db, """CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');""")
        result = {"assertions": sql(db, "SHOW debug_assertions"), "repeats": REPEATS,
                  "queries": QUERIES, "shapes": {s: experiment(db, tables, s, s3)
                                                 for s in ("shuffled", "overlapping")}}
    Path(sys.argv[1]).write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this receipt requires assertions")
    main()
