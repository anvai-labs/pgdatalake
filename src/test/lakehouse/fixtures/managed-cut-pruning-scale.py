"""Measure certified v3 cut pruning on disposable copies of pinned catalog_sales rows.

Requires the fork fixture cluster and the Trino/Lakekeeper/signed S3 smoke rig.
Run directly with --output PATH. The source tables are read only. Input snapshot
IDs, generated table identity, raw timings and audited I/O travel in the receipt.
Pass --source-pin to replay the original input while that snapshot is retained.
"""
import argparse
from collections import Counter
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from hashlib import file_digest, sha256
from importlib import import_module
import json
import os
from pathlib import Path
from statistics import median
import subprocess
from time import perf_counter_ns
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import psycopg2

from publication_fixture import sql

fdw = import_module("fdw-count-check")
reader = import_module("embedded-reader-fdw-check")
scoped = import_module("scoped-read-check")
SOURCES = {"sf1": "tpcds_sf1", "sf10": "tpcds"}
PROJECTION = ("coalesce(cs_sold_date_sk / 91, CAST(-1 AS bigint)) AS grp, "
              "cs_item_sk AS item, cs_quantity AS qty")
COLUMNS = "grp bigint, item bigint, qty bigint"
ARMS = ("managed_off", "managed_on", "fdw_on")


def trino(statement, *, session=None):
    return fdw.trino(statement, session=session, timeout=900)


def grouped(table, predicate):
    return (f"SELECT grp, item % 17 AS item_band, count(*), count(qty), sum(qty) FROM {table} "
            f"WHERE {predicate} GROUP BY grp, item % 17 ORDER BY grp, item_band NULLS LAST")


def reference(table, predicate, *, query=grouped):
    # TSV writes SQL NULL as the literal NULL. Every other cell is an exact integer.
    return [tuple(None if x == "NULL" else int(x) for x in line.split("\t"))
            for line in trino(query(table, predicate)).splitlines()]


def capture(requests, *, allowed_files=None):
    assert requests and all(r[1] in ("GET", "HEAD") and r[4] in (200, 206) and r[5]
                            for r in requests), "missing, unsigned, or failed object operation"
    if allowed_files is not None:
        targets = {unquote(urlsplit(r[2]).path) for r in requests}
        assert all(p in allowed_files for p in targets if p.endswith(".parquet")), "unexpected Parquet target"
    objects = {unquote(urlsplit(r[2]).path) for r in requests if r[1] == "GET"}
    files = {path for path in objects if path.endswith(".parquet")}
    return files, {"methods": dict(Counter(r[1] for r in requests)),
                   "bytes": sum(r[6] for r in requests), "parquet_files": len(files)}


def scan_node(node, relation):
    if node.get("Relation Name") == relation:
        yield node
    for child in node.get("Plans", []):
        yield from scan_node(child, relation)


def configure_reader(cur, role, arm, profile=None):
    cur.execute("SET max_parallel_workers_per_gather=0")
    cur.execute("SET jit=off")
    cur.execute("SET lakehouse.telemetry=on")
    cur.execute("SET lakehouse.telemetry_storage_attempts=on")
    cur.execute("SET lakehouse.rowgroup_pruning=" + ("off" if arm == "managed_off" else "on"))
    if profile is not None:
        cur.execute("SET lakehouse.read_profile=" + ("on" if profile else "off"))
    cur.execute("SET ROLE " + role)


def sample(db, role, arm, predicate, expected, requests, expected_files, admin, explain=False,
           profile=None, *, query=grouped, expected_planner_settings=None):
    relation = "published" if arm == "fdw_on" else "managed"
    statement = query(relation, predicate)
    admin.execute("SELECT count(*) FROM lakehouse.query_stats")
    before, = admin.fetchone()
    with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        configure_reader(cur, role, arm, profile)
        if expected_planner_settings is not None:
            cur.execute("SELECT current_setting('lakehouse.stats_source'), current_setting('lakehouse.stats_memo_tables')")
            assert cur.fetchone() == expected_planner_settings, "reader planning settings differ from calibration"
        requests.clear()
        if explain:
            options = "BUFFERS, COSTS ON" if profile is not None else "COSTS OFF"
            cur.execute(f"EXPLAIN (ANALYZE, TIMING OFF, {options}, FORMAT JSON) " + statement)
            tree = cur.fetchone()[0][0]["Plan"]
            node, = scan_node(tree, relation)
            plan = {k: v for k, v in node.items() if k in ("Node Type", "Custom Plan Provider", "Filter")
                    or k.startswith(("Lakehouse ", "Iceberg "))}
            if arm == "managed_on":
                assert node["Lakehouse Cut Pruning Applied"] and "Filter" in node, node
            return tree if profile is not None else plan
        start = perf_counter_ns()
        cur.execute(statement)
        rows = cur.fetchall()
        elapsed_ms = (perf_counter_ns() - start) / 1e6
        diagnostics = {}
        if profile is not None:
            # Both the GUC and the backend-local diagnostic use the admin;
            # the measured statement ran as the enrolled reader on this fresh connection.
            cur.execute("RESET ROLE")
            cur.execute("SELECT row_to_json(p) FROM lakehouse.read_profile(true) p")
            phases, = cur.fetchone()
            if profile:
                assert phases["slot_rows"] == sum(row[2] for row in expected) and phases["slot_fill_ns"] > 0, phases
            else:
                assert not any(phases.values()), phases
            ranges = sorted((r[1], r[2], r[3] or "", r[4], r[6]) for r in requests)
            diagnostics = {"profiling": profile, "read_profile": phases,
                           "request_sha256": sha256(json.dumps(ranges, separators=(",", ":")).encode()).hexdigest()}
    assert rows == expected, (arm, predicate, "result differs from pinned source")
    files, io = capture(requests, allowed_files=expected_files)
    assert files == expected_files, (arm, predicate, len(files), len(expected_files))

    return {**io, **diagnostics, "client_ms": round(elapsed_ms, 3),
            **scan_event(admin, before, role, arm, requests, io)}


def scan_event(admin, before, role, arm, requests, io):
    admin.execute("SELECT count(*) FROM lakehouse.query_stats")
    assert admin.fetchone()[0] == before + 1, "expected one telemetry event per measured statement"
    admin.execute("SELECT total_ms, reader_event, userid = %s::regrole::oid FROM lakehouse.query_stats "
                  "ORDER BY captured_at DESC LIMIT 1", (role,))
    server_ms, event, effective_reader = admin.fetchone()
    assert effective_reader and event["coverage"]["parallel_plan"] is False, "unexpected telemetry scope"
    storage = event["storage"]["scoped_s3"]
    ops = storage["operations"]
    assert storage["scope"] == "backend_executor_intervals" and storage["intervals_complete"]
    assert not storage["parallel_workers_included"] and storage["attempts"] == len(requests)
    assert ops["whole_get"]["http_2xx"] + ops["range_get"]["http_2xx"] == io["methods"].get("GET", 0)
    assert ops["head"]["http_2xx"] == io["methods"].get("HEAD", 0)
    assert not any(ops["list"].values()) and not any(ops["other"].values())
    coverage = event["coverage"]
    assert coverage["fdw_scans"] == int(arm == "fdw_on")
    # Top-level row-group fields are the historical FDW plan-node totals.
    groups = ({"row_groups_examined": coverage["row_groups_examined"],
               "row_groups_pruned": coverage["row_groups_pruned"]} if arm == "fdw_on" else {})
    if "managed_published" in coverage:
        groups["managed_published"] = coverage["managed_published"]
    return {**groups, "server_ms": server_ms,
            "executor_active_ms": event["executor"]["active_ns"] / 1e6,
            "storage_attempts": storage["attempts"], "whole_gets": ops["whole_get"]["http_2xx"],
            "range_gets": ops["range_get"]["http_2xx"]}


def slot_control(db, role, predicate, expected, requests, files, admin, rounds):
    # Each four-round block balances both arm position and immediate predecessor.
    conditions = (("managed_on", False), ("managed_on", True), ("fdw_on", False), ("fdw_on", True))
    samples = []
    for i in range(rounds):
        for offset in (0, 1, 3, 2):
            arm, profile = conditions[(i + offset) % 4]
            run = sample(db, role, arm, predicate, expected, requests, files, admin, profile=profile)
            samples.append({"round": i + 1, "arm": arm, **run})
        print(f"all-band slot control completed round {i + 1}", flush=True)
    assert len({s["request_sha256"] for s in samples}) == 1, "object ranges differed across arms"
    medians = {}
    for arm, profile in conditions:
        runs = [s for s in samples if (s["arm"], s["profiling"]) == (arm, profile)]
        medians[f"{arm}_profile_{'on' if profile else 'off'}"] = {
            "client_ms": median(s["client_ms"] for s in runs),
            "server_ms": median(s["server_ms"] for s in runs),
            "executor_active_ms": median(s["executor_active_ms"] for s in runs),
            "slot_fill_ms": median(s["read_profile"]["slot_fill_ns"] / 1e6 for s in runs)}
    return samples, medians


def io_totals(requests):
    return {"gets": sum(r[1] == "GET" for r in requests), "heads": sum(r[1] == "HEAD" for r in requests),
            "response_bytes": sum(r[6] for r in requests)}


def file_pass_scope(db, role, admin, md, pin, geometry, reader_profile):
    def digest(value):
        return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    # The fixture never mutates the managed relation after enrollment.
    admin.execute("""SELECT b.binding_id::text, b.incarnation_id::text, b.generation, b.authority_id::text,
                            a.snapshot_id, g.reader_role, g.mapping_id
                     FROM lakehouse.managed_capture_bindings b
                     JOIN lakehouse.managed_read_anchors a USING (binding_id)
                     JOIN lakehouse.managed_read_grants g USING (binding_id)
                     WHERE b.relid='managed'::regclass AND b.table_uuid=%s::uuid AND a.snapshot_id=%s
                       AND g.reader_role=%s::regrole AND NOT g.revoked AND g.expires_at>now()""",
                  (md["table-uuid"], pin, role))
    admission, = admin.fetchall()
    return {"table_uuid": md["table-uuid"], "snapshot_id": str(pin), "visibility": digest([db, admission]),
             "geometry": digest(geometry), "reader_profile": digest(reader_profile)}


def kernel_forecasts(driver, db, role, admin, md, pin, schema, spec, reader_profile,
                     ordered, per_file, fixed, observed, targets):
    scope = file_pass_scope(db, role, admin, md, pin, [ordered, schema, spec, COLUMNS, "identity-band-only"],
                            reader_profile)
    targets["limit_one"] = {"selected": targets["one_band"]["selected"], "demand": "partial_or_unknown"}
    request = {"scope": scope, "shared": fixed, "files": [{k: per_file[p][k] for k in fixed} for p in ordered],
               "observed": observed, "targets": targets}
    predictions = json.loads(subprocess.check_output([driver], input=json.dumps(request), text=True, timeout=30))
    assert predictions["limit_one"] is None
    assert all(predictions[name] is not None for name in targets if name != "limit_one")
    with Path(driver).open("rb") as binary:
        driver_sha = file_digest(binary, "sha256").hexdigest()
    return {"scope": scope, "targets": targets, "driver_sha256": driver_sha,
            "limit_forecast": predictions["limit_one"]}, predictions


def coverage_cost_control(db, role, admin, requests, md, pin, pinned, src, low, high, storage, *, driver=None, reader_profile=None):
    """Forecast unseen filters using one full pass, then check them independently."""
    # The fixture owns this stable, single-spec copy. Check its restricted
    # contract before treating a surviving file as a complete physical pass.
    spec, = md["partition-specs"]
    field, = spec["fields"]
    schema, = md["schemas"]
    group, = [f for f in schema["fields"] if f["name"] == "grp"]
    assert (field["source-id"], field["transform"]) == (group["id"], "identity")
    calibration = list(requests)  # the last audited all-band sample at this pin
    requests.clear()
    entries = reader.live_file_entries(md, pin, reader.fixture_s3(storage))
    _, acquisition = capture(requests)
    per_file = {}
    for spec_id, data in entries:
        assert spec_id == spec["spec-id"] and data["content"] == 0 and data["file_format"].lower() == "parquet"
        path = "/" + data["file_path"].removeprefix("s3://")
        assert path not in per_file
        per_file[path] = {"band": data["partition"][field["name"]], "file_bytes": data["file_size_in_bytes"],
                          "gets": 0, "heads": 0, "response_bytes": 0}
    metadata = []
    for request in calibration:
        path = unquote(urlsplit(request[2]).path)
        if path.endswith(".parquet"):
            item = per_file[path]
            item["gets" if request[1] == "GET" else "heads"] += 1
            item["response_bytes"] += request[6]
        else:
            metadata.append(request)
    assert per_file and all(item["gets"] > 0 for item in per_file.values())
    fixed = io_totals(metadata)

    middle = (low + high) // 2
    forecasts = {}
    ordered = sorted(per_file, key=lambda path: (per_file[path]["band"], path))
    targets = {}
    for name, lo, hi in (("one_band", middle, middle), ("five_bands", middle-2, middle+2)):
        indices = [i for i, p in enumerate(ordered) if lo <= per_file[p]["band"] <= hi]
        chosen = {ordered[i] for i in indices}
        assert 0 < len(chosen) < len(per_file)
        targets[name] = {"selected": indices, "demand": "complete_files_once"}
        forecasts[name] = (chosen, {"predicate": f"grp BETWEEN {lo} AND {hi}", "files": len(chosen),
                                    "selected_file_bytes": sum(per_file[p]["file_bytes"] for p in chosen)})
    binding = {}
    if driver:
        binding, predictions = kernel_forecasts(driver, db, role, admin, md, pin, schema, spec, reader_profile,
                                               ordered, per_file, fixed, io_totals(calibration), targets)
        for name, (_, case) in forecasts.items():
            case["predicted"] = predictions[name]
    else:
        # The original --profile-slots control is standalone and replays #262.
        for chosen, case in forecasts.values():
            case["predicted"] = {k: fixed[k] + sum(per_file[p][k] for p in chosen) for k in fixed}
    # Every prediction is frozen before executing either held-out predicate.
    checks = {}
    for name, (chosen, case) in forecasts.items():
        pred = case["predicate"]
        expected = reference(f"(SELECT {PROJECTION} FROM {src}) AS projected", pred)
        assert expected == reference(pinned, pred)
        sample(db, role, "managed_on", pred, expected, requests, chosen, admin)
        checks[name] = {**case, "actual": io_totals(requests), "result_groups": len(expected),
                        "result_sha256": sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest()}
    control = {"manifest_acquisition": acquisition, "fixed_metadata": fixed,
               "full_pass_io": io_totals(calibration), "file_calibration": [per_file[p] for p in ordered],
               "held_out": checks}
    if driver:
        control["forecast_binding"] = binding
        control["matched"] = all(case["predicted"] == case["actual"] for case in checks.values())
        control["limit_one"] = partial_read(db, role, admin, requests, forecasts["one_band"][0], middle, src, pinned)
    return control


def partial_read(db, role, admin, requests, selected, band, src, pinned):
    statement = "SELECT grp, item, qty FROM managed WHERE grp=%s LIMIT 1"
    admin.execute("SELECT count(*) FROM lakehouse.query_stats")
    before, = admin.fetchone()
    with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        configure_reader(cur, role, "managed_on")
        cur.execute("EXPLAIN (COSTS OFF, FORMAT JSON) " + statement, (band,))
        plan = cur.fetchone()[0][0]["Plan"]
        scan, = scan_node(plan, "managed")
        assert plan["Node Type"] == "Limit" and scan["Custom Plan Provider"] == "LakehouseManagedScan"
        requests.clear()
        cur.execute(statement, (band,))
        row, = cur.fetchall()
    assert row[0] == band
    files, io = capture(requests, allowed_files=selected)
    assert files and files <= selected
    event = scan_event(admin, before, role, "managed_on", requests, io)
    # LIMIT can legitimately return any matching row. Validate the actual row
    # against both pinned relations, including NULLs, without imposing a sort.
    match = " AND ".join(f"{col} IS NOT DISTINCT FROM {v if v is not None else 'NULL'}"
                         for col, v in zip(("grp", "item", "qty"), row))
    for relation in (pinned, f"(SELECT {PROJECTION} FROM {src}) AS projected"):
        assert trino(f"SELECT 1 FROM {relation} WHERE {match} LIMIT 1") == "1"
    return {"predicate_band": band, "row": row, "eligible_files": len(selected), "plan": plan,
            "actual": io_totals(requests), "files_read": len(files), "event": event}



def analyze_control(db, role, maintenance, admin, requests, predicate, expected, files, request_digest, rounds):
    admin.execute("SET ROLE " + maintenance)
    requests.clear()
    start = perf_counter_ns()
    admin.execute("ANALYZE managed")
    analyze_ms = (perf_counter_ns() - start) / 1e6
    admin.execute("RESET ROLE")
    _, analyze_io = capture(requests)
    admin.execute("SELECT relpages, reltuples FROM pg_class WHERE oid='managed'::regclass")
    pages, tuples = admin.fetchone()
    admin.execute("""SELECT attname, n_distinct FROM pg_stats
                     WHERE schemaname='public' AND tablename='managed' ORDER BY attname""")
    distinct = dict(admin.fetchall())
    assert tuples > 0 and set(distinct) == {"grp", "item", "qty"}
    arms = ("managed_on", "fdw_on")
    plans = {arm: sample(db, role, arm, predicate, expected, requests, files, admin, explain=True, profile=False)
             for arm in arms}
    runs = []
    for i in range(rounds):
        for arm in (arms if i % 2 == 0 else reversed(arms)):
            run = sample(db, role, arm, predicate, expected, requests, files, admin, profile=False)
            assert run["request_sha256"] == request_digest, "ANALYZE changed measured object ranges"
            runs.append({"round": i + 1, "arm": arm, **run})
    return {"analyze_ms": analyze_ms, "analyze_io": analyze_io, "relpages": pages,
            "reltuples": tuples, "n_distinct": distinct, "plans": plans, "samples": runs,
            "median_client_ms": {arm: median(r["client_ms"] for r in runs if r["arm"] == arm) for arm in arms}}


@dataclass
class ScaleFixture:
    db: str
    role: str
    maintenance: str
    admin: psycopg2.extensions.cursor
    requests: list
    storage: str
    md: dict
    pin: int
    pinned: str
    src: str
    low: int
    high: int
    layout: dict
    receipt: dict


@contextmanager
def prepared_scale(scale, rounds, source_pin, profile_slots=False, split_files=None, *, sorted_writer=None):
    namespace = SOURCES[scale]
    source = scoped.catalog_identity(namespace, "catalog_sales")[2]["metadata"]
    if source_pin is None:
        source_pin = source["current-snapshot-id"]
    snap = next((s for s in source["snapshots"] if s["snapshot-id"] == source_pin), None)
    if snap is None:
        raise ValueError(f"{namespace}.catalog_sales does not retain snapshot {source_pin}")
    source_rows = int(snap["summary"]["total-records"])
    src = f"iceberg.{namespace}.catalog_sales FOR VERSION AS OF {source_pin}"
    db = "cut_scale_" + uuid4().hex[:16]
    role = db + "_reader"
    table = f"iceberg.{db}.events"
    with ExitStack() as stack:
        sql("postgres", "CREATE ROLE " + role)
        stack.callback(sql, "postgres", "DROP ROLE " + role)
        maintenance = db + "_maint"
        if profile_slots:
            sql("postgres", "CREATE ROLE " + maintenance)
            stack.callback(sql, "postgres", "DROP ROLE " + maintenance)
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        stack.callback(sql, "postgres", "DROP DATABASE " + db)
        trino("CREATE SCHEMA iceberg." + db)
        stack.callback(trino, "DROP SCHEMA iceberg." + db)
        sort = ", sorted_by=ARRAY['item']" if sorted_writer else ""
        trino(f"CREATE TABLE {table} ({COLUMNS}) WITH "
              f"(format='PARQUET', format_version=3, partitioning=ARRAY['grp']{sort})")
        stack.callback(trino, "DROP TABLE " + table)
        if sorted_writer:
            sorted_writer(table, src)
        elif split_files:
            # Two independent appends spread each identity band across files.
            for parity in (0, 1):
                trino(f"INSERT INTO {table} SELECT {PROJECTION} FROM {src} "
                      f"WHERE mod(coalesce(cs_item_sk, 0), 2) = {parity}")
        else:
            trino(f"INSERT INTO {table} SELECT {PROJECTION} FROM {src}")
        prefix, _, enrollment = scoped.catalog_identity(db)
        md = enrollment["metadata"]
        pin = md["current-snapshot-id"]
        pinned = f"{table} FOR VERSION AS OF {pin}"
        n, low, high = map(int, trino(f"SELECT count(*), min(grp) FILTER (WHERE grp>=0), max(grp) FROM {pinned}").split())
        assert n == source_rows and low < high and md["format-version"] == 3
        catalog = os.getenv("LH_CATALOG", "http://127.0.0.1:8181/catalog").rstrip("/")
        port, requests = stack.enter_context(fdw.observe_object_store(tcp_nodelay=True))
        storage = f"http://127.0.0.1:{port}"
        sql(db, f"""CREATE EXTENSION lakehouse;
            CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{catalog}', catalog_prefix '{prefix}', warehouse 'smoke', s3_endpoint '{storage}',
                s3_region 'us-east-1', storage_root '{md["location"]}', expected_table_uuid '{md["table-uuid"]}');
            CREATE USER MAPPING FOR {role} SERVER enrolled OPTIONS
                (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
            CREATE FOREIGN TABLE published({COLUMNS}) SERVER enrolled OPTIONS (table '{db}.events', snapshot_id '{pin}');
            GRANT SELECT ON published TO {role}; GRANT USAGE ON FOREIGN SERVER enrolled TO {role};""")
        binding = {"catalog_endpoint": catalog, "catalog_prefix": prefix, "object_endpoint": storage,
                   "storage_root": md["location"], "table_uuid": md["table-uuid"]}
        reader.enroll_managed_reader(db, role, binding, COLUMNS, md["current-schema-id"], md["default-spec-id"], pin)
        admin_conn = stack.enter_context(closing(psycopg2.connect(dbname=db)))
        admin_conn.autocommit = True
        admin = stack.enter_context(admin_conn.cursor())
        if profile_slots:
            # ANALYZE adopts the table owner's identity. Give the non-login
            # maintenance owner its own approved read mapping on the operator's
            # credential server. Timed SELECTs still run as the original reader.
            admin.execute(f"ALTER TABLE managed OWNER TO {maintenance}")
            admin.execute(f"GRANT USAGE ON SCHEMA lakehouse TO {maintenance}")
            admin.execute(f"""CREATE USER MAPPING FOR {maintenance} SERVER reader OPTIONS
                (purpose 'read', token 'fixture', s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password')""")
            admin.execute("""SELECT lakehouse.grant_managed_read(b.binding_id, %s::regrole, m.umid, %s)
                FROM lakehouse.managed_capture_bindings b, pg_user_mappings m
                WHERE b.relid='managed'::regclass AND m.srvname='reader' AND m.usename=%s""",
                          (maintenance, prefix, maintenance))

        # Derive exact coverage from pinned Trino rows and their physical file paths.
        layout = {}
        for line in trino(f'SELECT DISTINCT grp, "$path" FROM {pinned}').splitlines():
            group, path = line.split("\t")
            layout.setdefault(int(group), set()).add("/" + path.removeprefix("s3://"))
        all_files = set.union(*layout.values())
        admin.execute("SELECT lakehouse.version()")
        admin.execute("""SELECT name, setting FROM pg_settings WHERE name IN (
            'lakehouse.cache_max_bytes_kb', 'lakehouse.reuse_metadata', 'lakehouse.reuse_max_bytes',
            'lakehouse.read_window_growth',
            'lakehouse.file_open_concurrency', 'lakehouse.file_open_server_limit',
            'lakehouse.read_coalescing', 'lakehouse.skip_file_head',
            'lakehouse.transport_pool', 'lakehouse.stats_source', 'lakehouse.stats_memo_tables',
            'work_mem', 'default_statistics_target', 'enable_hashagg') ORDER BY name""")
        policy = dict(admin.fetchall())
        assert "lakehouse.cache_max_bytes_kb" in policy, policy
        module = Path(subprocess.check_output(["pg_config", "--pkglibdir"], text=True).strip()) / "lakehouse.so"
        with module.open("rb") as binary:
            module_sha = file_digest(binary, "sha256").hexdigest()
        receipt = {"scale": scale, "rounds": rounds, "proxy_tcp_nodelay": True,
                   "effective_scan_settings": {"max_parallel_workers_per_gather": 0, "jit": "off",
                                               "telemetry": "on", "telemetry_storage_attempts": "on"},
                   "script_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
                   "local_client_install_module_sha256": module_sha, "reader_settings": policy,
                   "v3_schema_id": md["current-schema-id"], "v3_spec_id": md["default-spec-id"],
                   "source": f"{namespace}.catalog_sales", "source_uuid": source["table-uuid"],
                   "source_pin": str(source_pin), "v3_uuid": md["table-uuid"], "v3_pin": str(pin),
                   "source_rows": n, "v3_files": len(all_files), "identity_values": len(layout),
                   "postgres": sql(db, "SHOW server_version"),
                   "extension": sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'"),
                   "trino": trino("SELECT version()"), "shapes": {}}
        yield ScaleFixture(db, role, maintenance, admin, requests, storage, md, pin, pinned, src,
                           low, high, layout, receipt)


def qualify(scale, rounds, source_pin, profile_slots=False, split_files=None):
    with prepared_scale(scale, rounds, source_pin, profile_slots, split_files) as f:
        receipt = f.receipt
        middle = (f.low + f.high) // 2
        all_files = set.union(*f.layout.values())
        for name, lo, hi in (("one_band", middle, middle), ("five_bands", middle-2, middle+2),
                             ("all_bands", min(f.layout), max(f.layout))):
            if (profile_slots or split_files) and name != "all_bands":
                continue
            predicate = f"grp = {lo}" if lo == hi else f"grp BETWEEN {lo} AND {hi}"
            expected = reference(f"(SELECT {PROJECTION} FROM {f.src}) AS projected", predicate)
            assert expected == reference(f.pinned, predicate)
            selected = set.union(*(files for key, files in f.layout.items() if lo <= key <= hi))
            if name == "all_bands":
                assert selected == all_files and sum(row[2] for row in expected) == receipt["source_rows"]
            else:
                assert 0 < len(selected) < len(all_files)
            info = {"predicate": predicate, "selected_rows": sum(row[2] for row in expected),
                    "result_groups": len(expected), "selected_files": len(selected),
                    "result_sha256": sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest(),
                    "plans": {}, "samples": []}
            receipt["shapes"][name] = info
            if split_files:
                assert all(len(f.layout[k]) >= 2 for k in range(middle-2, middle+3))
                info["samples"].append(sample(f.db, f.role, "managed_on", predicate, expected, f.requests,
                                              all_files, f.admin))
                receipt["coverage_cost_control"] = coverage_cost_control(
                    f.db, f.role, f.admin, f.requests, f.md, f.pin, f.pinned, f.src, f.low, f.high, f.storage, driver=split_files,
                    reader_profile=[receipt["local_client_install_module_sha256"], receipt["reader_settings"],
                                    receipt["effective_scan_settings"], "signed-loopback-s3"])
                continue
            for arm in (("managed_on", "fdw_on") if profile_slots else ARMS):
                info["plans"][arm] = sample(f.db, f.role, arm, predicate, expected, f.requests,
                                             all_files if arm == "managed_off" else selected, f.admin, explain=True,
                                             profile=False if profile_slots else None)
            if profile_slots:
                info["samples"], info["medians"] = slot_control(f.db, f.role, predicate, expected, f.requests,
                                                               all_files, f.admin, rounds)
                receipt["coverage_cost_control"] = coverage_cost_control(
                    f.db, f.role, f.admin, f.requests, f.md, f.pin, f.pinned, f.src, f.low, f.high, f.storage)
                receipt["analyze_control"] = analyze_control(
                    f.db, f.role, f.maintenance, f.admin, f.requests, predicate, expected, all_files,
                    info["samples"][0]["request_sha256"], rounds)
                continue
            # RULES §10: at most three rounds, in the three cyclic orders,
            # so each arm runs first, second and third once at three rounds.
            for i, order in enumerate(ARMS[k:] + ARMS[:k] for k in range(len(ARMS))):
                if i >= rounds:
                    break
                for arm in order:
                    run = sample(f.db, f.role, arm, predicate, expected, f.requests,
                                 all_files if arm == "managed_off" else selected, f.admin)
                    info["samples"].append({"round": i + 1, "arm": arm, **run})
                print(f"{scale} {name} completed round {i + 1}", flush=True)
            info["medians"] = {arm: {key: median(s[key] for s in info["samples"] if s["arm"] == arm)
                                      for key in ("client_ms", "server_ms", "storage_attempts", "bytes", "parquet_files")}
                               for arm in ARMS}
        return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=SOURCES, required=True)
    parser.add_argument("--source-pin", type=int, help="use this retained catalog_sales snapshot (default: current)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--split-files", type=Path, metavar="FORECAST_DRIVER",
                      help="qualify whole-file forecasts and LIMIT after two independent appends")
    mode.add_argument("--profile-slots", action="store_true",
                        help="compare the two all-band readers with read_profile on/off")
    parser.add_argument("--rounds", type=int,
                        help="1–3 for pruning (default 3); 4 for profiling, one balanced block (RULES §10)")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.split_files and args.rounds is not None:
        parser.error("--split-files makes one complete calibration pass per source pin")
    if args.split_files:
        args.split_files = args.split_files.resolve()
        if not args.split_files.is_file() or not os.access(args.split_files, os.X_OK):
            parser.error("--split-files requires the built forecast driver executable")
        args.rounds = 1
    if args.rounds is None:
        args.rounds = 4 if args.profile_slots else 3
    if args.rounds not in ((4,) if args.profile_slots else range(1, 4)):
        parser.error("choose a supported number of rounds for the selected comparison")
    if not __debug__:
        parser.error("qualification requires Python assertions")
    result = qualify(args.scale, args.rounds, args.source_pin, args.profile_slots, args.split_files)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if args.split_files and not result["coverage_cost_control"]["matched"]:
        raise SystemExit("held-out forecast differs from observed requests or bytes; see receipt")
