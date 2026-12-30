"""Verify four SF10 file sets, then replay shipped Q35 in one read-only backend.

See q35_layouts.md. No connections unless the caller explicitly requests --run.
"""
import argparse
import hashlib
import json
import os
import re
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import pinned_receipt as pinned
from compaction import layout_experiment as packing

HERE = Path(__file__).resolve().parent
NARROW = pinned.TPCDS_PULLUP_COLUMNS["catalog_sales"]
TYPES = dict(re.findall(r"^\s+(cs_\w+) (bigint|numeric\(7,2\))",
                        (HERE / "tpcds/ddl.sql").read_text(), re.MULTILINE))
WIDE = tuple(TYPES)
WIDTHS = ("narrow", "wide")
ARMS = ("many", "few")
NAMES = tuple(f"{width}_{arm}" for width in WIDTHS for arm in ARMS)
ROWS = 14_401_261
# Rows returned by each filtered dimension scan on both shipped
# q35-reuse-defaults*sf10.json pins. Each pin is a single one-group file.
DIMENSION_ROWS = {"date_dim": 91, "item": 28}
SETTINGS = {
    "lakehouse.stats_source": "recorded", "lakehouse.agg_pullup": "on",
    "lakehouse.file_open_concurrency": "1", "lakehouse.range_prefetch_concurrency": "4",
    "lakehouse.read_window_growth": "budgeted", "lakehouse.read_coalescing": "on",
    "lakehouse.parallel_small_ranges": "off", "lakehouse.transport_pool": "off",
    pinned.BLOCK_CACHE: str(pinned.DEFAULT_CACHE_KB),
    **pinned.REUSE_PINNED, **pinned.REUSE_ARMS["defaults"],
}
PROFILE = set(SETTINGS) | set(pinned.Q35_SETTINGS) | {
    "work_mem", "jit", "lakehouse.join_key_pruning", "lakehouse.nestloop_guard",
    "lakehouse.telemetry_plan_rows", "lakehouse.telemetry_storage_attempts",
    "enable_groupagg", "enable_sort", "enable_eager_aggregate", "geqo_threshold",
    "enable_hashjoin", "enable_mergejoin", "enable_nestloop",
    "lakehouse.parquet_range_gap_bytes", "lakehouse.parquet_whole_group_threshold_bps",
    "lakehouse.reuse_max_bytes", "lakehouse.stats_memo_tables",
}
COUNTERS = ("range_gets", "range_bytes", "whole_gets", "whole_bytes",
            "head_gets", "stream_gets", "stream_bytes")
require = packing.require


def utc():
    return datetime.now(UTC).isoformat()


def verify_layouts(cells, expected_rows=ROWS):
    """Check footer geometry and every ordered value before opening a benchmark session."""
    import pyarrow.parquet as pq

    layouts = {}
    codecs = set()
    for name in NAMES:
        paths = cells[name]["files"]
        require(paths and len({p.name for p in paths}) == len(paths), "missing or duplicate file")
        files = packing.file_geometry(paths)
        for path, entry in zip(paths, files, strict=True):
            footer = pq.read_metadata(path)
            cols = WIDE if name.startswith("wide") else NARROW
            require(sorted(footer.schema.names) == sorted(cols), "unexpected columns")
            entry["footer_bytes"] = footer.serialized_size + 8
            entry["projected_bytes"] = 0
            for i in range(footer.num_row_groups):
                group = footer.row_group(i)
                for j in range(group.num_columns):
                    column = group.column(j)
                    codecs.add(column.compression)
                    if column.path_in_schema in NARROW:
                        entry["projected_bytes"] += column.total_compressed_size
            entry["name_sha256"] = hashlib.sha256(entry.pop("file").encode()).hexdigest()
        totals = packing.totals(files)
        require(totals["rows"] == expected_rows, "wrong SF10 row count")
        layouts[name] = {"files": files, "group_rows": totals["row_groups"]}
    require(len(codecs) == 1, "mixed codec")
    for layout in layouts.values():
        layout["codec"] = next(iter(codecs))
        require(layout["group_rows"] == layouts["wide_many"]["group_rows"], "group boundaries differ")
    for arm in ARMS:
        def counts(width, arm=arm):
            return [len(f["row_groups"]) for f in layouts[f"{width}_{arm}"]["files"]]
        require(counts("narrow") == counts("wide"), "packing differs across widths")
    require(len(layouts["wide_many"]["files"]) > len(layouts["wide_few"]["files"]),
            "file count must decrease")

    streams = [packing.read_groups(cells[name]["files"]) for name in NAMES]
    for i, (a, b, c, d) in enumerate(zip(*streams, strict=True)):
        require(a.equals(b) and c.equals(d) and a.select(NARROW).equals(c.select(NARROW)),
                f"ordered values differ in group {i}")
    for width in WIDTHS:
        def sizes(arm, width=width):
            return [n for f in layouts[f"{width}_{arm}"]["files"]
                    for n in f["row_group_compressed_bytes"]]
        require(sizes("many") == sizes("few"), "compressed group bytes differ")
        check_projected_bytes(layouts, width)
    return layouts


def verify_live(rows, pin, layout):
    actual = sorted((s, hashlib.sha256(path.rsplit("/", 1)[-1].encode()).hexdigest(), n, size)
                    for s, path, n, size in rows)
    expected = sorted((pin, f["name_sha256"], f["rows"], f["size_bytes"]) for f in layout["files"])
    require(actual == expected, "live manifest differs from pinned layout")


def check_settings(rows, *, archived=False):
    actual = {k: v for k, v, _ in rows}
    units = {k: unit for k, _, unit in rows}
    required, fixed = PROFILE, SETTINGS
    switch, cap = pinned.LEGACY_CACHE_SETTINGS
    if switch in actual or cap in actual:
        # Historical runs pinned the switch and recorded the capacity. Keep
        # the original rows for exact comparisons across hosts and attempts.
        size = actual.get(cap)
        require(archived and pinned.BLOCK_CACHE not in actual and units.get(switch) is None
                and units.get(cap) == "kB" and isinstance(size, str)
                and re.fullmatch(r"[1-9][0-9]{4,6}", size) and 32768 <= int(size) <= 4194304,
                "invalid historical cache settings")
        required = (PROFILE - {pinned.BLOCK_CACHE}) | {switch, cap}
        fixed = SETTINGS.copy()
        del fixed[pinned.BLOCK_CACHE]
        fixed[switch] = "on"
    else:
        require(units.get(pinned.BLOCK_CACHE) == "kB", "invalid block cache settings unit")
    require(len(rows) == len(actual) and required <= actual.keys()
            and all(isinstance(v, str) and v for v in actual.values())
            and fixed.items() <= actual.items(), "incomplete or changed reader settings")


def sales_columns(cur, table, names):
    cur.execute("SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
                "WHERE attrelid=%s::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", (table,))
    rows = cur.fetchall()
    require(len(WIDE) == 34 and rows == [(n, TYPES[n]) for n in names],
            "sales column order or types differ from shipped DDL")
    return [list(row) for row in rows]


def table_pins(tables):
    return {t: {"uuid": d["server"]["expected_table_uuid"], "snapshot": d["snapshot_id"]}
            for t, d in tables.items()}


def check_pins(pins, reference):
    from uuid import UUID
    original = table_pins(reference)
    facts = set()
    for pin in pins:
        require(pin.keys() == original.keys() and all(pin[t] == original[t] for t in ("item", "date_dim")),
                "wrong SF10 dimension pins")
        fact = pin["catalog_sales"]
        uid = fact.get("uuid")
        require(isinstance(uid, str) and str(UUID(uid)) == uid and uid not in
                {v["uuid"] for v in original.values()}, "invalid fact UUID")
        require(isinstance(fact.get("snapshot"), str) and re.fullmatch(r"[1-9][0-9]{0,18}", fact["snapshot"])
                and int(fact["snapshot"]) < 2**63, "invalid fact snapshot")
        facts.add(uid)
    require(len(facts) == len(NAMES), "expected four distinct fact UUIDs")


def load_cells(path):
    raw = json.loads(path.read_text())
    require(set(raw) == set(NAMES), "expected narrow and wide pairs")
    cells, dimensions, storage = {}, None, None
    reference = HERE.parents[1] / "specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf10.json"
    oracle_ref = json.loads(reference.read_text())["oracle"]
    expected = oracle_ref["queries"]["query35"]
    for name in NAMES:
        entry = raw[name]
        oracle, queries = pinned.load_oracle(path.parent / entry["oracle"], ("query35",),
                                             HERE / "tpcds/queries99")
        require(oracle["queries"]["query35"] == expected, "wrong SF10 oracle")
        tables = oracle["tables"]
        dims = [tables[t] for t in ("item", "date_dim")]
        require(dimensions is None or dimensions == dims, "dimension pins differ")
        dimensions = dims
        current = tuple(tables["catalog_sales"]["server"][k] for k in
                        ("endpoint", "warehouse", "catalog_prefix", "s3_endpoint", "s3_region"))
        require(storage is None or storage == current, "storage or catalog changed across layouts")
        storage = current
        require(re.fullmatch("[a-z][a-z0-9_]{0,62}", entry["schema"]), "invalid schema")
        cells[name] = {"schema": entry["schema"], "tables": tables,
                       "files": [path.parent / f for f in entry["files"]]}
    require(len({c["schema"] for c in cells.values()}) == 4, "expected distinct schemas")
    check_pins([table_pins(c["tables"]) for c in cells.values()], oracle_ref["tables"])
    return cells, queries["query35"], expected


def plan_tree(node):
    """Retain only fields needed to verify this shipped query's join and AVG."""
    keys = ("Node Type", "Parent Relationship", "Join Type", "Strategy", "Partial Mode",
            "Hash Cond", "Merge Cond", "Join Filter", "Group Key", "Relation Name", "Alias")
    result = {key: node[key] for key in keys if key in node}
    if node["Node Type"] == "Aggregate":
        result["Output"] = node.get("Output", [])
    result["Plans"] = [plan_tree(child) for child in node.get("Plans", [])]
    return result


def plan_summary(plans, analyze):
    """Restrict the receipt to plan shape and numeric fields, excluding endpoint text."""
    plan, = plans
    nodes = list(pinned.plan_nodes(plan["Plan"]))
    scans = [n for n in nodes if n["Node Type"] == "Foreign Scan"]
    require(not any(n["Node Type"] in {"Gather", "Gather Merge"} for n in nodes)
            and sorted(n["Relation Name"] for n in scans) ==
            ["catalog_sales", "catalog_sales", "date_dim", "date_dim", "item"]
            and (not analyze or all(n.get("Actual Loops") == 1 for n in scans)), "unexpected Q35 plan")
    pinned.check_q35_pullup(plan["Plan"], "on")
    fields = ("Iceberg scan tasks", "Iceberg files examined", "Iceberg row groups examined",
              "Iceberg row groups pruned", "Iceberg rescan calls", "Projection", "Lakehouse Projection",
              "Actual Rows", "Actual Loops")
    result = {"tree": plan_tree(plan["Plan"]),
              "scans": [{"table": n["Relation Name"], "alias": n["Alias"], **{k: n[k] for k in fields if k in n}}
                        for n in scans]}
    if analyze:
        result.update(planning_ms=plan["Planning Time"], execution_ms=plan["Execution Time"])
    return result


def check_plans(pair, analyzed=True):
    """Keep the physical tree and scan order fixed within a width."""
    reference = dimensions = None
    for arm in ARMS:
        for phase in (("plan", "analyzed") if analyzed else ("plan",)):
            plan = pair["arms"][arm].get(phase, {})
            tree = plan.get("tree")
            require(tree, "missing physical plan")
            pinned.check_q35_pullup(tree, "on")
            nodes = list(pinned.plan_nodes(tree))
            scans = [(n["Relation Name"], n["Alias"]) for n in nodes if n["Node Type"] == "Foreign Scan"]
            require(not any(n["Node Type"] in {"Gather", "Gather Merge"} for n in nodes)
                    and sorted(t for t, _ in scans) ==
                    ["catalog_sales", "catalog_sales", "date_dim", "date_dim", "item"]
                    and scans == [(s["table"], s["alias"]) for s in plan["scans"]],
                    "invalid scan plan")
            require(reference is None or reference == tree, "different physical plans")
            reference = tree
            if phase == "analyzed":
                observed = [scan for scan in plan["scans"] if scan["table"] != "catalog_sales"]
                require(dimensions is None or observed == dimensions, "dimension scans changed")
                dimensions = observed


def check_projected_bytes(layouts, width):
    totals = []
    for arm in ARMS:
        files = layouts[f"{width}_{arm}"]["files"]
        if width == "narrow":
            require(all(f.get("projected_bytes") == sum(f["row_group_compressed_bytes"]) for f in files),
                    "narrow sales must read every column")
        totals.append(sum(f["projected_bytes"] for f in files))
    require(totals[0] == totals[1], "different projected chunk sizes")


def sales_bytes(files):
    """Sum disjoint projected chunks and the footer once per fact file."""
    total = 0
    for file in files:
        tail, chunks = file.get("footer_bytes"), file.get("projected_bytes")
        require(type(tail) is int and tail > 8 and type(chunks) is int
                and 0 < chunks <= sum(file["row_group_compressed_bytes"])
                and 4 + tail + sum(file["row_group_compressed_bytes"]) <= file["size_bytes"],
                "invalid Parquet footer or projection evidence")
        total += tail + chunks
    return total


def valid_io(sample, file_count, minimum_sales_bytes):
    """Necessary counter bounds for this serial, statement-local Q35 profile."""
    def measured(values, keys):
        return isinstance(values, dict) and all(
            type(values.get(k)) is int and 0 <= values[k] < 2**63 for k in keys)

    origin = sample.get("origin")
    cache = sample.get("cache")
    if not measured(origin, COUNTERS) or not measured(cache, ("hits", "misses", "fetched_bytes")):
        return False

    # Each publication adds one sales file and manifest. Even with
    # statement reuse, item and date_dim need distinct files and manifests.
    minimum_files = file_count + len(DIMENSION_ROWS)
    whole, streams = origin["whole_gets"], origin["stream_gets"]
    ranges = origin["range_gets"]
    # The SQL FDW uses plain bound scans, so each table's list is
    # a whole-object read. Only table metadata uses bounded streams.
    metadata = (streams >= 5 and whole >= minimum_files + 3
                and origin["whole_bytes"] >= whole and origin["stream_bytes"] >= streams)
    # A tail and a projected data read per file, plus a separate footer
    # metadata read on the first open of each table. Validation is off.
    # The sales projection excludes both dimensions. Their first files
    # each need a tail plus separate nonempty metadata and data ranges.
    dimension_bytes = len(DIMENSION_ROWS) * (8 + 1 + 1)
    tails = (ranges >= 2 * minimum_files + 3
             and origin["range_bytes"] >= max(ranges + 7 * minimum_files, minimum_sales_bytes + dimension_bytes))
    # Serial file opens use cached footer, range and whole reads. A hit
    # makes no origin request. Bounded streams bypass the block cache.
    return (file_count > 0 and metadata and tails
            and all(test(origin) for _, test in pinned.HEAD_PREDICATE["defaults"])
            and cache["misses"] == whole + ranges
            and cache["fetched_bytes"] == origin["whole_bytes"] + origin["range_bytes"])


def check_scans(plan, files, groups):
    """Both fact scans must have read this layout, without a rescan."""
    for scan in plan["scans"]:
        metrics = ("Iceberg scan tasks", "Iceberg files examined",
                   "Iceberg row groups examined", "Iceberg row groups pruned", "Iceberg rescan calls")
        require(all(type(scan.get(k)) is int and scan[k] >= 0 for k in metrics)
                and scan.get("Actual Loops") == 1 and scan["Iceberg rescan calls"] == 0
                and 0 < scan["Iceberg scan tasks"] <= scan["Iceberg files examined"]
                and scan["Iceberg scan tasks"] <= scan["Iceberg row groups examined"]
                and scan["Iceberg row groups pruned"] < scan["Iceberg row groups examined"],
                "missing, empty or repeated scan")
        # "Projection" in a plan recorded before the one report, "Lakehouse Projection"
        # (the names, then " (N columns)") in one recorded after it.  Only that trailing
        # count is cut: a column name may hold " (" too.
        projection = json.loads(re.sub(r" \(\d+ columns?\)$", "",
                                       scan.get("Projection", scan.get("Lakehouse Projection", "null"))))
        require(isinstance(projection, list)
                and sorted(projection) == sorted(pinned.TPCDS_PULLUP_COLUMNS[scan["table"]]),
                "unexpected projection")
        rows = scan.get("Actual Rows")
        require(type(rows) in (int, float) and rows > 0 and rows == int(rows), "invalid rows")
        if scan["table"] == "catalog_sales":
            require(rows == ROWS and scan["Iceberg files examined"] == scan["Iceberg scan tasks"] == files
                    and scan["Iceberg row groups examined"] == groups
                    and scan["Iceberg row groups pruned"] == 0, "unexpected sales scan geometry")
        else:
            require(rows == DIMENSION_ROWS.get(scan["table"])
                    and scan["Iceberg files examined"] == scan["Iceberg scan tasks"] == 1
                    and scan["Iceberg row groups examined"] == 1 and scan["Iceberg row groups pruned"] == 0,
                    "unexpected pinned dimension scan geometry")


class LayoutPair(pinned.PairedSet):
    arms = ARMS
    capture_cache = capture_origin = True

    def __init__(self, cells):
        self.cells = cells

    def set_arm(self, cur, mode, record):
        from psycopg2 import sql
        cur.execute(sql.SQL("SET LOCAL search_path TO pg_catalog, {}, pg_temp").format(
            sql.Identifier(self.cells[mode]["schema"])))
        cur.execute("SELECT pg_backend_pid()")
        pid, = cur.fetchone()
        require(pid == record["backend_pid"], "backend changed")
        require(read_profile(cur) == record["settings"], "reader profile changed")

    def record_plan(self, cur, mode, arm, query, analyze=False):
        arm["analyzed" if analyze else "plan"] = plan_summary(
            pinned.explain_plan(cur, query, analyze), analyze)
        if analyze:
            check_scans(arm["analyzed"], len(self.cells[mode]["files"]), self.cells[mode]["groups"])

    def begin(self, cur):
        super().begin(cur)
        cur.execute("SELECT lakehouse.origin_stats_reset()")
        self.before = {"started": utc(), "load_before": os.getloadavg()}

    def end(self, cur, mode, sample):
        sample.update(self.before, finished=utc(), load_after=os.getloadavg())
        cur.execute("SELECT to_jsonb(s) FROM lakehouse.origin_stats() AS s")
        origin, = cur.fetchone()
        sample["origin"] = {k: origin[k] for k in COUNTERS if k in origin}
        super().end(cur, mode, sample)

    def before_samples(self, record):
        check_plans(record, analyzed=False)

    def finished(self, record):
        check_plans(record)

    def check(self, record, mode, index, sample):
        cell = self.cells[mode]
        if not valid_io(sample, len(cell["files"]), cell["sales_bytes"]):
            return "missing or inconsistent cache and origin counters"


class Digest:
    def __init__(self):
        self.hasher = hashlib.sha256()

    def write(self, chunk):
        self.hasher.update(chunk)
        return len(chunk)


def all_columns(cur):
    # Sort fixed-width hashes on the server. Duplicate rows are retained.
    result = Digest()
    cur.copy_expert("""COPY (SELECT sha256(record_send(ROW(cs.*))) FROM catalog_sales cs
                             ORDER BY 1) TO STDOUT WITH (FORMAT BINARY)""", result)
    require(cur.rowcount == ROWS, "wide digest row count changed")
    return result.hasher.hexdigest()


def check_digests(digests):
    require(set(digests) == set(ARMS) and len(set(digests.values())) == 1
            and all(isinstance(d, str) and re.fullmatch("[a-f0-9]{64}", d) for d in digests.values()),
            "wide all-column digest mismatch")


def read_profile(cur):
    names = sorted(PROFILE)
    cur.execute("SELECT name, setting, unit FROM pg_settings WHERE name = ANY(%s) "
                "OR starts_with(name, 'enable_') OR starts_with(name, 'geqo') ORDER BY name", (names,))
    rows = cur.fetchall()
    check_settings(rows)
    return rows


def run(cur, cells, query, expected, report):
    cur.execute("SELECT pg_backend_pid(), version(), lakehouse.version(), inet_server_addr() IS NULL")
    pid, pg, lake, local = cur.fetchone()
    require(local, "use a host-local PostgreSQL socket for load sampling")
    report.update(backend_pid=pid, postgres=pg, lakehouse=lake, pairs={})
    for key, value in SETTINGS.items():
        cur.execute("SELECT set_config(%s, %s, true)", (key, value))
        # set_config formats sizes (256MB). read_profile checks the raw kB below.
        if key != pinned.BLOCK_CACHE:
            require(cur.fetchone()[0] == value, "unexpected reader setting")
    report["settings"] = read_profile(cur)
    for name, cell in cells.items():
        report["phase"] = "preflight_" + name
        pinned.preflight(cur, cell["schema"], cell["tables"], 900)
        layout = report["layouts"][name]
        cell["groups"] = len(layout["group_rows"])
        cell["sales_bytes"] = sales_bytes(layout["files"])
        layout["pins"] = table_pins(cell["tables"])
        layout["statistics"] = pinned.collect_pullup_statistics(cur, cell["schema"])
        cols = WIDE if name.startswith("wide") else NARROW
        layout["columns"] = sales_columns(cur, "catalog_sales", cols)
        cur.execute("SELECT * FROM lakehouse.data_files('catalog_sales')")
        verify_live(cur.fetchall(), int(layout["pins"]["catalog_sales"]["snapshot"]), layout)
    for width in WIDTHS:
        require(report["layouts"][width + "_many"]["columns"] ==
                report["layouts"][width + "_few"]["columns"], "foreign column order differs")
        report["phase"] = "sample_" + width
        record = report["pairs"][width] = {"backend_pid": pid, "settings": report["settings"]}
        pair = LayoutPair({arm: cells[f"{width}_{arm}"] for arm in ARMS})
        # RULES §10: at most three timed samples per arm
        pinned.collect_paired_samples(cur, query, expected, 3, True, record, pair)
        require(record["status"] == "PASS", "Q35 sample failed")
        if width == "wide":
            report["phase"] = "all_columns"
            report["wide_digests"] = {}
            for arm in ARMS:
                pair.set_arm(cur, arm, record)
                report["wide_digests"][arm] = all_columns(cur)
            check_digests(report["wide_digests"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("--run", choices=("lan", "dataserver3"))
    parser.add_argument("--source-sha")
    parser.add_argument("--package", type=Path)
    args = parser.parse_args()
    if args.run and not (args.package and re.fullmatch("[0-9a-f]{40}", args.source_sha or "")):
        parser.error("--run requires --source-sha and --package")
    report = {"status": "FAIL", "started": utc(), "host": args.run,
              "scope": "origin counters per query; plan timings from separate analyzed runs"}
    with args.receipt.open("x") as stream:
        try:
            report["phase"] = "manifest"
            cells, query, expected = load_cells(args.manifest)
            report["phase"] = "local_files"
            report.update(expected=expected, layouts=verify_layouts(cells, ROWS))
            if args.run:
                import psycopg2
                report["phase"] = "connect_and_settings"
                report.update(source_sha=args.source_sha, package_sha256=packing.sha256_file(args.package))
                with closing(psycopg2.connect(connect_timeout=10)) as conn:
                    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
                    with conn.cursor() as cur:
                        run(cur, cells, query, expected, report)
            report["status"] = "PASS" if args.run else "OFFLINE_VERIFIED"
            report.pop("phase")
        except Exception as error:  # noqa: BLE001 - diagnostics may expose private locations
            report["failure"] = {"kind": type(error).__name__, "sqlstate": getattr(error, "pgcode", None)}
            return 1
        finally:
            report.update(finished=utc())
            json.dump(report, stream, indent=2, allow_nan=False)
            stream.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
