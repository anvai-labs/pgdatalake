"""TPC-DS sweep with both ledgers: what a plan costs, what an execution costs.

An arm is one long-lived backend with its own settings. Per query, an arm
records:

- ``plan``: the catalog and object requests of ``EXPLAIN`` alone. Both ledgers
  are reset first, so a first look (which reads metadata and the manifests) is
  counted where it is paid. The old driver planned before resetting, so the
  cost of a statistics source that reads at plan time fell outside every
  window.
- the arm's proof that it is in effect: the session's
  ``lakehouse.stats_source``, and that planning made at least one
  load-table request, or used an answer the backend kept from an earlier
  query in its place (``lakehouse.catalog_table_ttl_sec``, spec 23 §4), and no second
  configuration request under ``dynamic``
  (tables whose columns enter no restriction or join, such as unrestricted
  UNION ALL legs, do not invoke ``get_relation_stats_hook``; a planning
  cycle shares one configuration response and a backend that keeps the
  catalog's configuration asks for none, spec 23 §4; an arm whose session
  has ``lakehouse.reuse_scope = off`` may ask once per load) and no catalog
  request under ``recorded``. A backend that has not loaded the library plans on ``recorded``
  under either setting (module 06d, Limitation); a query that disproves its
  arm is recorded ``ARM_INVALID``.
- ``samples``: one timed execution, then, when that finished under
  ``--adaptive-under`` seconds, one warm-up outside the sample count and samples to
  ``--samples-max``; otherwise the one. A pair gives a query the same count
  in both arms.
- ``attempts``: execution outcomes including failures, warm-ups and the
  first attempt before a retry. Samples keep both multiset and fetch-order
  hashes. Only the multiset is compared automatically.
- ``execution``: the per-backend origin ledger (all seven columns), the
  instance-wide delta (Gather workers included) and what the instance saw
  beyond this backend, beside the workers planned; the catalog requests of
  the submitted SQL, including its own planning. Totals cover every execution since the
  reset (samples, warm-ups, a failed attempt); ``executions`` counts them, and
  the CSV reports per-execution means.

The two arms of a pair run interleaved, query by query, alternating which arm
goes first. Both may reuse instance ranges. Isolate owners for cold controls.

Beside the pair (``--pass pair``): ``--pass plan`` explains each query in a
fresh backend and in a warm one (cold and warm planning). Add
``--capture-plan`` to save the same EXPLAIN in verbose JSON without running
the query. Keep these documents private. ``--pass list``
runs once with query telemetry and ``lakehouse.telemetry_storage_attempts`` on and reads the
object-store LIST attempts from ``lakehouse.query_stats`` (the leader's only);
``--pass diagnostic`` runs the arms with ``enable_nestloop = off`` and is
labelled diagnostic: it explains a plan shape and is never a baseline.

Outputs, under ``--out``: ``queries.jsonl`` (one line per query, appended as
it completes), ``sweep-receipt-<cohort>-<pass>.json`` (identity, settings, every record) and
``sweeps-<cohort>-<pass>.csv`` (one row per query and arm with the declared ``CSV_COLUMNS``:
arm, status, latency, execution object-store and catalog per-execution means,
plan ledger, LIST, planning/execution ms, request cost, digest, and reason).
"""

import argparse
import csv
import fcntl
import hashlib
import json
import re
import statistics
import sys
import time
from pathlib import Path

import aws_cost
from pinned_receipt import BLOCK_CACHE, LEGACY_CACHE_SETTINGS, result_fingerprints
from read_policy_preference import S3Usage, s3_cost_usd
from sweep99 import query_files

ORIGIN_KEYS = ("head_gets", "whole_gets", "whole_bytes", "range_gets", "range_bytes",
               "stream_gets", "stream_bytes")
CATALOG_KEYS = ("catalog_config_gets", "catalog_load_table_gets", "catalog_list_gets",
                "validate_gets", "validated_reuses", "invalidated_discards", "auth_failures",
                "table_answers_used", "validations_skipped")
ORIGIN_SQL = ("SELECT head_gets, whole_gets, whole_bytes, range_gets, range_bytes, "
              "stream_gets, stream_bytes FROM lakehouse.{}origin_stats()")
REQUEST_SQL = "SELECT lakehouse.request_stats()::text"
SETTINGS_SQL = ("SELECT name, setting, source FROM pg_settings WHERE name = ANY(%s) "
                "ORDER BY name")
# Missing from pg_settings after loading the module is distinct from off.
REWRITES = ("lakehouse.agg_pullup", "lakehouse.cte_pivot", "lakehouse.cte_predicate_pushdown",
            "lakehouse.cte_stats_hook", "lakehouse.group_estimates", "lakehouse.grouped_membership",
            "lakehouse.nestloop_guard", "lakehouse.join_count_mode",
            "lakehouse.join_count_session", "lakehouse.join_count_capture",
            "lakehouse.reader_shadow")
# A container limit, a tracked reader grant and PostgreSQL spill are distinct.
# Keep paths out of this tuple. Staged clients compare these values directly.
MEMORY_SETTINGS = ("shared_buffers", "work_mem", "hash_mem_multiplier", "temp_file_limit",
                   "lakehouse.memory_budget", "lakehouse.memory_total",
                   "lakehouse.memory_execution_reserve", BLOCK_CACHE,
                   "lakehouse.instance_cache_memory", "lakehouse.disk_cache_max_bytes",
                   "lakehouse.cross_execution_cache", "lakehouse.reuse_max_bytes")
WORKER_SETTINGS = ("max_worker_processes", "max_parallel_workers", "max_parallel_workers_per_gather",
                   "min_parallel_table_scan_size", "parallel_leader_participation",
                   "parallel_setup_cost", "parallel_tuple_cost", "lakehouse.scan_parallelism",
                   "lakehouse.scan_helpers", "lakehouse.scan_helper_server_limit",
                   "lakehouse.file_open_concurrency", "lakehouse.file_open_server_limit")
READ_PREFERENCES = ("lakehouse.read_window_growth", "lakehouse.read_coalescing",
                    "lakehouse.decode_batch_rows", "lakehouse.parallel_small_ranges",
                    "lakehouse.range_prefetch_concurrency", "lakehouse.parquet_range_gap_bytes",
                    "lakehouse.parquet_whole_group_threshold_bps")
# One pg_settings read per connection. A missing setting is not an off value.
# Collect actual legacy switches when comparing an older binary. Their
# absence on current releases is intentional, not a missing rewrite.
LEGACY_JOIN_SETTINGS = ("lakehouse.join_count_estimates", "lakehouse.join_count_shadow")
SETTINGS = (*REWRITES, *LEGACY_JOIN_SETTINGS, *LEGACY_CACHE_SETTINGS,
            *MEMORY_SETTINGS, *WORKER_SETTINGS, *READ_PREFERENCES,
            "jit", "enable_nestloop", "statement_timeout",
            "lakehouse.plan_rows_mode", "lakehouse.plan_rows_scale", "lakehouse.plan_rows_max",
            "lakehouse.join_key_pruning", "lakehouse.rowgroup_pruning",
            "lakehouse.instance_cache", "lakehouse.instance_cache_dirs", "lakehouse.reuse_metadata",
            "lakehouse.manifest_validation_concurrency", "lakehouse.range_validation_prefix",
            "lakehouse.transport_pool", "lakehouse.read_profile",
            "lakehouse.reuse_scope", "lakehouse.cache_catalog_config", "lakehouse.table_max_age",
            "lakehouse.catalog_config_max_age", "lakehouse.catalog_config_ttl",
            "lakehouse.catalog_concurrency", "lakehouse.metadata_validation_ttl_sec",
            "lakehouse.parquet_validation_ttl_sec", "lakehouse.catalog_table_ttl_sec", "lakehouse.catalog_config_ttl_sec",
            "lakehouse.validation_max_age",  # historical builds
            "lakehouse.data_validation_max_age", "lakehouse.validation_age_shadow",
            "lakehouse.skip_file_head",
            "lakehouse.stats_source", "lakehouse.stats_memo_tables",
            "lakehouse.telemetry", "lakehouse.telemetry_storage_attempts",
            "lakehouse.telemetry_plan_rows", "lakehouse.scan_stats_sample_rate")
# AWS S3 Standard, us-east-1, as the earlier receipts used it. Request cost only.
TARIFF = aws_cost.tariff(aws_cost.DEFAULT)
TIMEOUT_SQLSTATE = "57014"       # canceling statement due to statement timeout
FOREIGN_SCAN = re.compile(r"Foreign Scan on ([A-Za-z_][\w$]*)")
DELIVERY_KEYS = ("handle_hits", "handle_bytes", "memory_hits", "memory_bytes",
                 "disk_hits", "disk_bytes", "validation_probes", "validated_objects")
CSV_COLUMNS = ("cohort", "q", "arm", "status", "seconds", "requests", "object_bytes",
               "head", "whole_get", "range_get", "stream_gets", "whole_bytes",
               "range_bytes", "stream_bytes", "rows", "digest", "samples",
               "workers_planned", "foreign_gets",
               "exec_catalog_config_gets", "exec_catalog_load_table_gets",
               "plan_catalog_config_gets", "plan_catalog_load_table_gets",
               "plan_object_gets", "list_gets",
               "planning_ms", "execution_ms", "request_usd", "sql_sha256", "reason",
               "cache_condition", "origin_bytes", "server_requests", "server_request_usd",
               "cache_served_bytes", *DELIVERY_KEYS)


# ---------------------------------------------------------------- pure helpers

def delivery_delta(before, after):
    """Older servers and interrupted/reset measurement intervals have no coverage."""
    for sample in (before, after):
        if not isinstance(sample, dict) or any(type(sample.get(k)) is not int or sample[k] < 0
                                               for k in DELIVERY_KEYS):
            return None
    if any(after[k] < before[k] for k in DELIVERY_KEYS):
        return None
    return {k: after[k] - before[k] for k in DELIVERY_KEYS}


def request_cost_usd(origin, list_attempts=0, catalog=None):
    """The request cost of one ledger: GET and HEAD attempts at the tariff's
    read rate, LIST at its rate. Catalog requests are reported, not priced."""
    usage = S3Usage(get_attempts=(origin["whole_gets"] + origin["range_gets"]
                                  + origin["stream_gets"]),
                    head_attempts=origin["head_gets"],
                    list_attempts=list_attempts or 0)
    return s3_cost_usd(usage, TARIFF)


def sample_plan(first_wall_s, adaptive_under, samples_max=3):
    """(warm-ups, further samples) from the first timed execution: a query
    that finished under the threshold gets one warm-up and samples to the
    maximum; a longer one keeps its single sample."""
    if first_wall_s < adaptive_under and samples_max > 1:
        return 1, samples_max - 1
    return 0, 0


def foreign_scan_relations(plan_lines):
    """The relations the plan's foreign scans read."""
    return sorted({m.group(1) for line in plan_lines for m in [FOREIGN_SCAN.search(line)] if m})


def plan_shape(plan_lines):
    """A plan without its costs, rows and settings block: what two plans share
    when they differ only in their estimates."""
    shape = []
    for line in plan_lines:
        if line.lstrip().startswith("Settings:"):
            break
        text = re.sub(r"\(cost=[^)]*\)", "", line).rstrip()
        if text.strip():
            shape.append(text)
    return "\n".join(shape)


def arm_defect(source, plan_catalog, relations, scope_off=False):
    """Why the arm is not in effect for this query, or None. Under ``dynamic``
    planning makes at least one load-table request, or uses an answer the
    backend kept (``table_answers_used``) in its place (tables whose columns
    enter no restriction, join or group-by — such as unrestricted UNION ALL
    legs — do not call ``get_relation_stats_hook``) and one configuration
    request at most: a planning cycle shares one configuration response, and
    a backend that keeps the catalog's configuration asks for none (spec 23
    §4). Only when the session's ``lakehouse.reuse_scope`` is off
    (``scope_off``) may planning ask once per load: nothing is shared then,
    and a walk asks unless the backend kept the configuration. Under
    ``recorded`` planning makes no catalog request of any kind and uses no
    kept answer."""
    if source is None or not relations:
        return None
    loads = plan_catalog["catalog_load_table_gets"]
    kept = plan_catalog.get("table_answers_used", 0)
    configs = plan_catalog["catalog_config_gets"]
    if source == "dynamic":
        if loads + kept < 1 or configs > (loads if scope_off else 1):
            return (f"{source}: planning made {configs} configuration and {loads} "
                    f"load-table requests and used {kept} kept answers for "
                    f"{len(relations)} planned table(s)")
    else:
        others = sum(plan_catalog.get(k, 0) for k in ("catalog_list_gets", "validate_gets"))
        if loads or kept or configs or others:
            return (f"{source}: planning made {configs} configuration, {loads} load-table, "
                    f"and {others} other catalog requests, and used {kept} kept answers")
    return None


def explain_document(value):
    """The document of an EXPLAIN (FORMAT JSON): the driver library parses a
    ``json`` result itself, and a ``text`` one arrives as a string."""
    return json.loads(value) if isinstance(value, str) else value


def analyze_facts(explain_json):
    """Read foreign scans from JSON EXPLAIN. Without ANALYZE the actuals
    and execution time are absent."""
    root = explain_json[0]
    scans = []

    def visit(node):
        if node.get("Node Type") in ("Foreign Scan", "Foreign Scan on"):
            scans.append({"relation": node.get("Relation Name"),
                          "plan_rows": node.get("Plan Rows"),
                          "actual_rows": node.get("Actual Rows"),
                          "actual_loops": node.get("Actual Loops"),
                          "actual_total_ms": node.get("Actual Total Time"),
                          "parallel_aware": bool(node.get("Parallel Aware"))})
        for child in node.get("Plans", []):
            visit(child)

    visit(root["Plan"])
    return {"planning_ms": root.get("Planning Time"),
            "execution_ms": root.get("Execution Time"),
            "foreign_scans": scans}


def scoped_requests(reader_event):
    """HTTP outcomes on the leader during tracked executor intervals only."""
    try:
        scoped = reader_event["storage"]["scoped_s3"]
        operations = scoped["operations"]
    except (KeyError, TypeError):
        return {}

    def count(*ops):
        try:
            values = [n for op in ops for n in operations[op].values()]
        except (KeyError, TypeError, AttributeError):
            return None
        if not values or any(type(n) is not int or n < 0 for n in values):
            return None
        return sum(values)

    return dict(get=count("whole_get", "range_get"), head=count("head"), listing=count("list"),
                intervals_complete=scoped.get("intervals_complete"),
                parallel_workers_included=scoped.get("parallel_workers_included"))


def list_attempts(reader_event):
    return scoped_requests(reader_event).get("listing")


def delta(after, before, keys):
    return {k: after[k] - before[k] for k in keys}


def sub(a, b, keys):
    return {k: a[k] - b[k] for k in keys}


def p50(rec):
    walls = [s["wall_s"] for s in rec["samples"]]
    return round(statistics.median(walls), 3) if walls else None


# -------------------------------------------------------------------- the arms

def disk_policy(value):
    """Retain the policy and per-mount limits without local directory names."""
    value = value.strip()
    if not value:
        return "automatic"
    if value == "none":
        return "disabled"
    return "configured:" + ",".join(entry.partition(":")[2].strip() or "whole"
                                   for entry in value.split(","))


class Arm:
    """One backend for a whole pass, with its settings."""

    def __init__(self, spec):
        parts = spec.split("|")
        self.name, self.source, self.set_statements = parts[0], None, []
        self.expected_settings = {}
        self.cache_controls = set()
        for part in parts[1:]:
            key, _, value = part.partition("=")
            if key == "source":
                self.source = value
            elif key.startswith("expect."):
                name = key.removeprefix("expect.")
                # Paths are private. Timeouts change between attempts.
                if (name not in SETTINGS or name in ("lakehouse.instance_cache_dirs", "statement_timeout")
                        or name in self.expected_settings or not re.fullmatch(r"[^@]+(@[^@]+)?", value)):
                    raise ValueError(f"arm {self.name}: invalid or duplicate setting check for {name}")
                self.expected_settings[name] = value
            else:
                if key.lower() in (BLOCK_CACHE, *LEGACY_CACHE_SETTINGS):
                    self.cache_controls.add(key.lower())
                self.set_statements.append(f"SET {key} = '{value}'")
        if self.source not in (None, "dynamic", "recorded"):
            raise ValueError(f"arm {self.name}: source must be dynamic or recorded")
        self.conn = self.cur = None
        self.settings = {}
        self.before_planning = None

    def open(self, dsn):
        import psycopg2
        if self.conn is not None:
            self.close()
        self.conn = psycopg2.connect(dsn)
        try:
            self.conn.autocommit = True
            self.cur = self.conn.cursor()
            self._configure()
        except Exception:
            self.close()
            raise

    def _configure(self):
        # The planner hooks exist in a backend only once the library is loaded.
        self.cur.execute("SELECT left(lakehouse.version(), 1)")
        for statement in self.set_statements:
            self.cur.execute(statement)
        self.cur.execute(SETTINGS_SQL, (list(SETTINGS),))
        settings = {name: [setting, source] for name, setting, source in self.cur.fetchall()}
        # A SET accepted as a custom placeholder cannot configure this arm.
        for name in self.cache_controls:
            if name not in settings:
                raise ValueError(f"arm {self.name}: unregistered cache control {name}")
        mounts = settings.get("lakehouse.instance_cache_dirs")
        if mounts:
            mounts[0] = disk_policy(mounts[0])
        for name, expected in self.expected_settings.items():
            value, _, source = expected.partition("@")
            actual = settings.get(name)
            if actual is None or actual[0] != value or (source and actual[1] != source):
                raise ValueError(f"arm {self.name}: {name} expected {expected}, observed {actual}")
        self.cur.execute("SELECT pg_backend_pid()")
        pid = self.cur.fetchone()[0]
        self.cur.execute("SELECT has_function_privilege("
                         "to_regprocedure('lakehouse.cache_delivery_stats(boolean)'), 'EXECUTE')")
        self.has_delivery = self.cur.fetchone()[0]
        # Publish one complete identity, even if a reconnect fails partway through.
        self.settings, self.pid = settings, pid
        self.before_planning = "lakehouse.version()"

    def scope_off(self):
        """Whether the session plans with ``lakehouse.reuse_scope = off``."""
        return (self.settings.get("lakehouse.reuse_scope") or [None])[0] == "off"

    def identity(self):
        statements = [s if not s.lower().startswith("set lakehouse.instance_cache_dirs ")
                      else "SET lakehouse.instance_cache_dirs (see settings)" for s in self.set_statements]
        return {"settings": self.settings, "expected_settings": self.expected_settings,
                "statements": statements, "source": self.source,
                "before_planning": self.before_planning,
                "unavailable_rewrites": [name for name in REWRITES if name not in self.settings],
                "pid": getattr(self, "pid", None)}

    def close(self):
        if self.conn is not None:
            self.conn.close()
        self.conn = self.cur = None

    def timeout(self, seconds):
        self.cur.execute("SELECT set_config('statement_timeout', %s, false)", (f"{int(seconds * 1000)}",))

    def origin(self):
        self.cur.execute(ORIGIN_SQL.format(""))
        return dict(zip(ORIGIN_KEYS, self.cur.fetchone()))

    def server_origin(self):
        self.cur.execute(ORIGIN_SQL.format("server_"))
        return dict(zip(ORIGIN_KEYS, self.cur.fetchone()))

    def catalog(self):
        self.cur.execute(REQUEST_SQL)
        return json.loads(self.cur.fetchone()[0])

    def delivery(self):
        if not self.has_delivery:
            return None
        self.cur.execute("SELECT lakehouse.cache_delivery_stats(true)::text")
        raw = self.cur.fetchone()[0]
        data = json.loads(raw) if raw is not None else None
        if not isinstance(data, dict) or type(data.get("version")) is not int:
            return None
        return data if data["version"] == 1 else None

    def reset(self):
        self.cur.execute("SELECT lakehouse.origin_stats_reset()")
        self.cur.execute("SELECT lakehouse.server_origin_stats_reset()")
        self.cur.execute("SELECT lakehouse.request_stats_reset()")
        self.delivery_start = self.delivery()

    def ledgers(self):
        return (self.origin(), self.server_origin(), self.catalog(),
                delivery_delta(self.delivery_start, self.delivery()))

    def loadavg(self):
        with open("/proc/loadavg") as handle:
            return handle.read().split()[0]


# ------------------------------------------------------------------- measuring

def timed_execution(arm, sql, attempt=None):
    """Time execute and fetch. Return fingerprints or failure details outside the timer."""
    t0 = time.perf_counter()
    try:
        arm.cur.execute(sql)
        rows = arm.cur.fetchall()
    except Exception as e:      # noqa: BLE001 - every failure is a recorded outcome
        wall = time.perf_counter() - t0
        state = getattr(e, "pgcode", None)
        reason = "timeout" if state == TIMEOUT_SQLSTATE else "error"
        if attempt is not None:
            attempt.update(wall_s=round(wall, 3), status=reason, sqlstate=state)
        return reason, str(e)[:200]
    wall = time.perf_counter() - t0
    if attempt is not None:
        # Fetch succeeded. Preserve its time if encoding the result raises.
        attempt.update(wall_s=round(wall, 3), status="fingerprint_error", sqlstate=None)
    fingerprints = result_fingerprints(rows)
    if attempt is not None:
        attempt["status"] = "ok"
    return wall, *fingerprints


def sample_of(outcome):
    """A sample as it is recorded; the digest's calculation is outside the timer."""
    return {"wall_s": round(outcome[0], 3), "rows": outcome[1], "digest": outcome[2],
            "sequence_digest": outcome[3]}


def failed(outcome):
    return isinstance(outcome[0], str)


def optional_origin(arm):
    """Cost-only reads must not suppress a retry or discard a measurement."""
    try:
        return arm.ledgers()[1]
    except Exception:  # noqa: BLE001 - best-effort cost meter
        return None


def record_cost(cost, start, number, label, phase, rec):
    if cost is None:
        return
    origin = rec.get("cost_origin", rec.get("server_origin"))
    if phase == "list":
        counts = rec.get("scoped_requests", {}) if rec["status"] == "ok" else {}
        cost.record(start, number, label, phase, rec["status"], basis="leader_scoped", **counts)
    else:
        cost.record(start, number, label, phase, rec["status"], basis="logical",
                    missing_logical_phases=rec.get("missing_logical_phases", [] if origin else [phase]),
                    get=sum(origin[k] for k in ("whole_gets", "range_gets", "stream_gets"))
                    if origin else None, head=origin["head_gets"] if origin else None)


def measure(arm, sql, opts, samples_for=None, *, record=None):
    """One query in one arm. ``samples_for`` carries the pair's sampling
    decision from the arm that went first and finished, so both arms get the
    same count; an arm that went second after a failed first decides alone."""
    # The caller retains partial evidence even if a later meter read fails.
    rec = {} if record is None else record
    rec.update(status="ok", samples=[], digest=None, workers=[], warmups=0,
               sql_sha256=hashlib.sha256(sql.encode()).hexdigest())
    rec["cache_condition"] = getattr(opts, "cache_condition", "uncontrolled")
    arm.timeout(opts.retry_cap)
    arm.reset()
    try:
        arm.cur.execute("EXPLAIN (COSTS ON, SETTINGS ON) " + sql)
        plan = [line for (line,) in arm.cur.fetchall()]
    except Exception as e:      # noqa: BLE001
        rec["status"] = f"EXPLAIN_FAIL: {str(e)[:150]}"
        rec["cost_origin"] = optional_origin(arm)
        return rec
    o1, s1, c1, d1 = arm.ledgers()
    rec["plan"] = {"origin": o1, "server_origin": s1, "catalog": c1, "delivery_v1": d1}
    rec["cost_origin"] = s1
    rec["plan_text"] = plan
    rec["plan_shape"] = plan_shape(plan)
    rec["relations"] = foreign_scan_relations(plan)
    rec["workers"] = sorted(int(x) for x in re.findall(r"Workers Planned: (\d+)", "\n".join(plan)))
    defect = arm_defect(arm.source, c1, rec["relations"], arm.scope_off())
    if defect:
        rec["status"] = f"ARM_INVALID: {defect}"
        return rec
    if arm.source is not None:
        arm.cur.execute("SELECT current_setting('lakehouse.stats_source')")
        rec["source"] = arm.cur.fetchone()[0]
        if rec["source"] != arm.source:
            rec["status"] = f"ARM_INVALID: session is on {rec['source']}, not {arm.source}"
            return rec

    # Keep attempt history across ledger resets. Only successful timed samples
    # participate in the existing summary and multiset comparison.
    rec["attempts"] = []

    def attempt(phase, cap):
        observation = {"phase": phase, "cap_s": cap}
        rec["attempts"].append(observation)
        return timed_execution(arm, sql, observation)

    arm.timeout(opts.cap)
    arm.reset()
    before_execution = dict(s1)
    attempts = 1
    sample = attempt("sample", opts.cap)
    if failed(sample) and sample[0] == "timeout" and opts.retry_cap > opts.cap:
        # Preserve the first attempt for billing before resetting the sample ledger.
        first = optional_origin(arm)
        if first is None:
            rec["missing_logical_phases"] = ["pre_retry"]
        else:
            before_execution = {k: s1[k] + first[k] for k in ORIGIN_KEYS}
            rec["cost_origin"] = before_execution
        arm.timeout(opts.retry_cap)
        arm.reset()
        rec["retried_at"] = opts.retry_cap
        attempts = 1
        sample = attempt("retry", opts.retry_cap)
    if failed(sample):
        rec["status"] = f"{'TIMEOUT' if sample[0] == 'timeout' else 'RUN_FAIL'}: {sample[1]}"
    if rec["status"] == "ok" and "retried_at" in rec:
        # Exceeded --cap on the first attempt: keep this single retried sample
        # so warm-ups and later samples never run under --retry-cap.
        samples_for = (0, 0)
    elif rec["status"] == "ok" and samples_for is None:
        samples_for = sample_plan(sample[0], opts.adaptive_under, opts.samples_max)
    if rec["status"] == "ok":
        warmups, further = samples_for
        rec["samples"].append(sample_of(sample))
        for _ in range(warmups):
            attempts += 1
            if failed(attempt("warmup", opts.cap)):
                break
            rec["warmups"] += 1
        for _ in range(further):
            attempts += 1
            more = attempt("sample", opts.cap)
            if failed(more):
                rec["status"] = f"RUN_FAIL: {more[1]}"
                break
            rec["samples"].append(sample_of(more))
    # The execution ledger covers every execution attempt since its last reset:
    # the timed samples, the warm-ups, and any failed attempt.
    rec["executions"] = attempts
    time.sleep(0.25)       # a late worker flushes its origin delta at scan end
    o2, s2, c2, d2 = arm.ledgers()
    rec["execution"] = {"origin": o2, "server_origin": s2, "catalog": c2, "delivery_v1": d2,
                        "beyond_backend": sub(s2, o2, ORIGIN_KEYS)}
    rec["cost_origin"] = {k: before_execution[k] + s2[k] for k in ORIGIN_KEYS}
    rec["loadavg"] = arm.loadavg()
    if rec["status"] != "ok":
        return rec
    digests = {s["digest"] for s in rec["samples"]}
    if len(digests) != 1:
        rec["status"] = "RESULT_MISMATCH"
        return rec
    rec["digest"] = digests.pop()
    rec["rows"] = rec["samples"][0]["rows"]
    rec["p50"] = p50(rec)
    rec["range"] = [min(s["wall_s"] for s in rec["samples"]),
                    max(s["wall_s"] for s in rec["samples"])]

    # ---- one ANALYZE for planning time, execution time and the scans' loops
    arm.timeout(opts.retry_cap)
    try:
        capture = getattr(opts, "capture_plan", False)
        detail = "VERBOSE, SETTINGS, " if capture else ""
        arm.cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, {detail}FORMAT JSON) " + sql)
        document = explain_document(arm.cur.fetchone()[0])
        rec["analyze"] = analyze_facts(document)
        if capture:
            rec["analyze"]["document"] = document
    except Exception as e:    # noqa: BLE001
        rec["analyze"] = {"error": str(e)[:150]}
    # No reset since sampling. The final snapshot includes the diagnostic scan.
    through_analysis = optional_origin(arm)
    if through_analysis is None:
        rec.setdefault("missing_logical_phases", []).append("analysis")
    else:
        rec["cost_origin"] = {k: before_execution[k] + through_analysis[k] for k in ORIGIN_KEYS}
    rec["request_usd"] = {
        "plan": request_cost_usd(rec["plan"]["origin"]),
        "execution": request_cost_usd(rec["execution"]["origin"]),
        "beyond_backend": request_cost_usd(rec["execution"]["beyond_backend"]),
    }
    return rec


def explain_plan_arm(arm, sql, retry_cap, capture=False):
    """Explain ``sql`` once on ``arm``, record its plan ledger, and verify
    both the catalog proof and the session's ``lakehouse.stats_source``."""
    arm.timeout(retry_cap)
    arm.reset()
    try:
        extra = {}
        if capture:
            arm.cur.execute("EXPLAIN (COSTS ON, SETTINGS ON, VERBOSE, FORMAT JSON) " + sql)
            document = explain_document(arm.cur.fetchone()[0])
            scans = analyze_facts(document)["foreign_scans"]
            relations = {scan["relation"] for scan in scans}
            extra = dict(document=document, sql_sha256=hashlib.sha256(sql.encode()).hexdigest())
        else:
            arm.cur.execute("EXPLAIN (COSTS ON, SETTINGS ON) " + sql)
            relations = foreign_scan_relations(line for (line,) in arm.cur.fetchall())
        origin, server, catalog, delivery = arm.ledgers()
        defect = arm_defect(arm.source, catalog, relations, arm.scope_off())
        source = None
        if arm.source is not None:
            arm.cur.execute("SELECT current_setting('lakehouse.stats_source')")
            source = arm.cur.fetchone()[0]
            if not defect and source != arm.source:
                defect = f"session is on {source}, not {arm.source}"
        return {"status": "ok" if not defect else f"ARM_INVALID: {defect}",
                "source": source, "origin": origin, "catalog": catalog,
                "server_origin": server, "delivery_v1": delivery, "request_usd": request_cost_usd(origin),
                "arm_defect": defect, **extra}
    except Exception as e:    # noqa: BLE001
        return {"status": f"EXPLAIN_FAIL: {str(e)[:150]}", "error": str(e)[:150],
                "cost_origin": optional_origin(arm)}


def query_texts(directory, only=None, skip=()):
    """Freeze each selected statement once for all engines, arms and ledgers."""
    return {number: path.read_text().strip().rstrip(";")
            for number, path in query_files(directory)
            if (not only or number in only) and number not in skip}


def plan_only(dsn, queries, args, records, *, cost=None):
    """Cold planning (a fresh backend per query) against warm planning (one
    backend): what a plan costs in each usage pattern. Returns invalid count."""
    if len(args.arms) != 1:
        raise ValueError("plan pass requires one arm for both cold and warm planning")
    _, separator, settings = args.arms[0].partition("|")
    warm = Arm("warm" + separator + settings)
    warm.open(dsn)
    invalid = 0
    try:
        for number, sql in queries.items():
            entry = {"pass": "plan"}
            for label, arm in (("cold", Arm("cold" + separator + settings)), ("warm", warm)):
                start = time.monotonic_ns()
                if label == "cold":
                    arm.open(dsn)
                capture = getattr(args, "capture_plan", False)
                entry[label] = explain_plan_arm(arm, sql, args.retry_cap, capture)
                entry[label]["connection"] = arm.identity()
                if entry[label]["status"].startswith("ARM_INVALID"):
                    invalid += 1
                if label == "cold":
                    arm.close()
                record_cost(cost, start, number, label, "plan", entry[label])
            records[number] = entry
            write_line(args.out / "queries.jsonl", {str(number): entry})
            print(f"plan {number}: cold={entry['cold'].get('catalog', entry['cold'])} "
                  f"warm={entry['warm'].get('catalog', entry['warm'])}", flush=True)
    finally:
        warm.close()
    return invalid


def list_pass(arms, dsn, queries, args, records, *, cost=None):
    """One execution per query with telemetry attempts on, and the LIST
    attempts of its reader event. "unknown" for a query that did not finish."""
    for arm in arms:
        # Apply the diagnostic opt-in before open() records effective settings.
        arm.set_statements.extend(("SET lakehouse.telemetry = on",
                                   "SET lakehouse.telemetry_storage_attempts = on"))
        arm.open(dsn)
    try:
        for number, sql in queries.items():
            for arm in arms:
                start = time.monotonic_ns()
                arm.timeout(args.retry_cap)
                arm.cur.execute("SELECT coalesce(max(captured_at), 'epoch'::timestamptz) "
                                "FROM lakehouse.query_stats")
                before = arm.cur.fetchone()[0]
                sample = timed_execution(arm, sql)
                time.sleep(0.25)
                arm.cur.execute("SELECT reader_event FROM lakehouse.query_stats "
                                "WHERE captured_at > %s ORDER BY captured_at DESC LIMIT 1", (before,))
                row = arm.cur.fetchone()
                counts = scoped_requests(row[0]) if row else {}
                entry = {"status": sample[0] if failed(sample) else "ok",
                         "list": counts.get("listing"), "scoped_requests": counts}
                record_cost(cost, start, number, arm.name, "list", entry)
                records.setdefault(number, {"pass": "list"})[arm.name] = entry
            write_line(args.out / "queries.jsonl", {str(number): records[number]})
            print(f"list {number}: " + " ".join(f"{a.name}={records[number][a.name]}" for a in arms), flush=True)
    finally:
        for arm in arms:
            arm.close()


# ----------------------------------------------------------------------- output

def write_line(path, obj):
    with open(path, "a") as handle:
        handle.write(json.dumps(obj) + "\n")
        handle.flush()


def per_execution(total, executions):
    """A ledger total as a per-execution mean; the warm-ups are not samples,
    so totals are divided by every execution the ledger covered."""
    return round(total / executions, 2) if total is not None else None


def gets(origin):
    return (origin["head_gets"] + origin["whole_gets"] + origin["range_gets"]
            + origin["stream_gets"])


def csv_row(**cells):
    """A row in the declared column order. A column this pass does not fill
    stays empty; a misspelled column name is an error, not a silent extra."""
    unknown = set(cells) - set(CSV_COLUMNS)
    if unknown:
        raise KeyError(f"not sweep columns: {sorted(unknown)}")
    return {name: cells.get(name) for name in CSV_COLUMNS}


def sweep_rows(cohort, number, sql, arm, rec):
    """One CSV row for one query in one arm: the execution's requests per
    execution, then its plan's."""
    def each(origin, key):
        return per_execution(origin[key], executions) if origin else None

    plan = rec.get("plan", {})
    execution = rec.get("execution", {})
    origin = execution.get("origin", {})
    plan_origin = plan.get("origin", {})
    server = execution.get("server_origin")
    plan_server = plan.get("server_origin")
    delivery = execution.get("delivery_v1")
    analyze = rec.get("analyze", {})
    request_usd = rec.get("request_usd", {})
    executions = rec.get("executions", 1)
    ok = rec["status"] == "ok"
    return csv_row(
        cohort=cohort, q=number, arm=arm, status=rec["status"],
        samples=len(rec["samples"]), digest=rec.get("digest"),
        workers_planned=" ".join(map(str, rec.get("workers", []))),
        sql_sha256=rec.get("sql_sha256") or hashlib.sha256(sql.encode()).hexdigest(),
        reason=rec["status"] if not ok else "",
        seconds=rec.get("p50"),
        cache_condition=rec.get("cache_condition"),
        server_requests=per_execution(gets(server), executions) if server else None,
        origin_bytes=(per_execution(sum(server[k] for k in ("whole_bytes", "range_bytes", "stream_bytes")),
                                    executions) if server else None),
        server_request_usd=(round(request_cost_usd(plan_server) + request_cost_usd(server) / executions, 9)
                            if plan_server and server else None),
        cache_served_bytes=(per_execution(sum(delivery[k] for k in ("handle_bytes", "memory_bytes",
                                                                    "disk_bytes")), executions)
                            if delivery else None),
        **{k: each(delivery, k) for k in DELIVERY_KEYS},
        requests=per_execution(gets(origin), executions) if origin else None,
        object_bytes=(per_execution(origin.get("whole_bytes", 0) + origin.get("range_bytes", 0)
                                    + origin.get("stream_bytes", 0), executions) if origin else None),
        head=each(origin, "head_gets"), whole_get=each(origin, "whole_gets"),
        range_get=each(origin, "range_gets"), stream_gets=each(origin, "stream_gets"),
        whole_bytes=each(origin, "whole_bytes"), range_bytes=each(origin, "range_bytes"),
        stream_bytes=each(origin, "stream_bytes"), rows=rec.get("rows"),
        foreign_gets=(per_execution(gets(execution["beyond_backend"]), executions)
                      if execution.get("beyond_backend") else None),
        exec_catalog_config_gets=(per_execution(execution["catalog"]["catalog_config_gets"], executions)
                                 if execution.get("catalog") else None),
        exec_catalog_load_table_gets=(per_execution(execution["catalog"]["catalog_load_table_gets"], executions)
                                     if execution.get("catalog") else None),
        plan_catalog_config_gets=plan.get("catalog", {}).get("catalog_config_gets"),
        plan_catalog_load_table_gets=plan.get("catalog", {}).get("catalog_load_table_gets"),
        plan_object_gets=gets(plan_origin) if plan_origin else None,
        planning_ms=analyze.get("planning_ms"), execution_ms=analyze.get("execution_ms"),
        request_usd=(round(request_usd.get("plan", 0)
                           + request_usd.get("execution", 0) / executions, 9)
                     if request_usd else None))


def sweep_list_row(cohort, number, sql, arm, rec):
    """The LIST pass's row: the object-store LIST attempts of one execution,
    or empty when the query did not finish and they are unknown."""
    if rec["status"] != "ok":
        reason = f"unknown: the query did not finish ({rec['status']})"
    elif rec.get("list") is None:
        reason = "unknown: no reader event was recorded"
    else:
        reason = ""
    return csv_row(cohort=cohort, q=number, arm=arm, status=rec["status"],
                   sql_sha256=hashlib.sha256(sql.encode()).hexdigest(),
                   list_gets=rec.get("list"), reason=reason)


def sweep_plan_row(cohort, number, sql, arm, rec):
    """The plan pass's row: what one EXPLAIN cost in a cold or a warm backend."""
    reason = rec.get("arm_defect") or rec.get("error") or ""
    return csv_row(cohort=cohort, q=number, arm=arm,
                   status=rec["status"] if "status" in rec else ("ok" if not reason else "INVALID"),
                   sql_sha256=hashlib.sha256(sql.encode()).hexdigest(),
                   plan_catalog_config_gets=rec.get("catalog", {}).get("catalog_config_gets"),
                   plan_catalog_load_table_gets=rec.get("catalog", {}).get("catalog_load_table_gets"),
                   plan_object_gets=gets(rec["origin"]) if rec.get("origin") else None,
                   request_usd=rec.get("request_usd"), reason=reason)


def run_pair_pass(arms, queries, args, records, out=None, dsn=None, cost=None):
    """Run ``queries`` across ``arms``, interleaving arms per query and
    alternating which arm goes first. Returns ``(mismatches, invalid,
    driver_errors)``."""
    mismatches, invalid, driver_errors = [], 0, 0
    reconnect = set()
    for index, (number, sql) in enumerate(queries):
        entry, decided = {}, None
        order = arms if index % 2 == 0 else arms[::-1]
        for arm in order:
            start = time.monotonic_ns()
            rec = entry[arm.name] = {"connection": None, "samples": []}
            try:
                # Finish recording the failed query before trying another connection.
                if arm.name in reconnect:
                    arm.open(dsn)
                    reconnect.remove(arm.name)
                rec["connection"] = arm.identity()
                measure(arm, sql, args, decided, record=rec)
            except Exception as e:      # noqa: BLE001 - recorded; the pass goes on
                rec["status"] = f"DRIVER_ERROR: {type(e).__name__}: {str(e)[:150]}"
                rec.setdefault("missing_logical_phases", []).append("driver_error")
                rec.pop("p50", None)
                driver_errors += 1
                print(f"DRIVER_ERROR {number} {arm.name}: {type(e).__name__}: {e}", flush=True)
                if dsn is not None:
                    reconnect.add(arm.name)
            record_cost(cost, start, number, arm.name, getattr(args, "pass_kind", "pair"),
                        entry[arm.name])
            if decided is None and entry[arm.name]["status"] == "ok":
                decided = sample_plan(entry[arm.name]["samples"][0]["wall_s"],
                                      args.adaptive_under, args.samples_max)
        done = [a for a in arms if entry[a.name]["status"] == "ok"]
        if len(done) == 2 and entry[done[0].name]["digest"] != entry[done[1].name]["digest"]:
            entry["pair"] = "DIGEST_MISMATCH"
            mismatches.append(number)
        entry["first"] = order[0].name
        entry["pass"] = getattr(args, "pass_kind", "pair")
        records[number] = entry
        invalid += sum(1 for a in arms if entry[a.name]["status"].startswith("ARM_INVALID"))
        if out is not None:
            write_line(out / "queries.jsonl", {str(number): entry})
        print(f"{number}: " + " ".join(
            f"{a.name}={entry[a.name]['status']} p50={entry[a.name].get('p50', '-')} "
            f"plan={entry[a.name].get('plan', {}).get('catalog', '-')}" for a in arms), flush=True)
    return mismatches, invalid, driver_errors


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--query-dir", default="scripts/perf/tpcds/queries99")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cohort", required=True, help="a name for the sweep rows, e.g. sf10-smoke10")
    parser.add_argument("--arm", action="append", required=True, dest="arms",
                        help="NAME|source=dynamic|setting=value|expect.setting=raw_value[@source] "
                             "(checks pg_settings at connect, without SET)")
    parser.add_argument("--pass", dest="pass_kind", choices=("pair", "plan", "list", "diagnostic"), default="pair")
    parser.add_argument("--capture-plan", action="store_true",
                        help="retain plain EXPLAIN plans for plan passes or separate ANALYZE "
                             "plans for successful pair/diagnostic runs "
                             "(private output, may contain SQL literals and settings)")
    parser.add_argument("--samples-max", type=int, default=3)
    parser.add_argument("--adaptive-under", type=float, default=120.0)
    parser.add_argument("--cap", type=int, default=300)
    parser.add_argument("--retry-cap", type=int, default=900)
    parser.add_argument("--only", type=lambda s: {int(x) for x in s.split(",") if x})
    parser.add_argument("--skip", type=lambda s: {int(x) for x in s.split(",") if x}, default=set())
    parser.add_argument("--source-sha", default="")
    parser.add_argument("--package-sha256", default="")
    parser.add_argument("--cache-condition", choices=("cold", "warm", "disabled", "uncontrolled"),
                        default="uncontrolled", help="Declared preparation, independent of observed hits")
    parser.add_argument("--configuration", default="")
    parser.add_argument("--profile-id", default="")
    parser.add_argument("--lock-file", default="/home/vsingh/lh-rig/.rig.lock",
                        help="taken exclusively for the pass; '' disables")
    aws_cost.add_options(parser)
    args = parser.parse_args()
    if not 1 <= len(args.arms) <= 2:
        parser.error("one or two --arm")
    if args.capture_plan and args.pass_kind == "list":
        parser.error("--capture-plan requires a plan, pair or diagnostic pass")
    if args.pass_kind == "diagnostic":
        args.arms = [spec + "|enable_nestloop=off" for spec in args.arms]
    args.out.mkdir(parents=True, exist_ok=True)
    lock = None
    if args.lock_file:
        lock = open(args.lock_file, "w")      # noqa: SIM115
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"RIG_LOCK_HELD {args.lock_file}: another driver is using the rig", flush=True)
            return 3

    cost = aws_cost.RunCost(args)
    arms = [Arm(spec) for spec in args.arms]
    records, mismatches, invalid, driver_errors = {}, [], 0, 0
    started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    try:
        queries = query_texts(args.query_dir, args.only, args.skip)
        if args.pass_kind == "plan":
            invalid = plan_only(args.dsn, queries, args, records, cost=cost)
        elif args.pass_kind == "list":
            list_pass(arms, args.dsn, queries, args, records, cost=cost)
        else:
            for arm in arms:
                arm.open(args.dsn)
            mismatches, invalid, driver_errors = run_pair_pass(
                arms, queries.items(), args, records, out=args.out, dsn=args.dsn, cost=cost)
    finally:
        for arm in arms:
            arm.close()
        if lock is not None:
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()

    estimate = cost.finish()
    rows = []
    for number, entry in sorted(records.items()):
        for label, rec in entry.items():
            if not isinstance(rec, dict):
                continue            # the pair's own notes ("first", "pair") are strings
            sql = queries[number]
            if "samples" in rec:
                rows.append(sweep_rows(args.cohort, number, sql, label, rec))
            elif "list" in rec:
                rows.append(sweep_list_row(args.cohort, number, sql, label, rec))
            elif args.pass_kind == "plan":
                rows.append(sweep_plan_row(args.cohort, number, sql, label, rec))
    csv_path = args.out / f"sweeps-{args.cohort}-{args.pass_kind}.csv"
    with open(csv_path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    ok_labels = ("cold", "warm") if args.pass_kind == "plan" else [a.name for a in arms]
    ok = {label: sum(1 for e in records.values() if isinstance(e.get(label), dict)
                     and e[label].get("status") == "ok") for label in ok_labels}
    if args.pass_kind == "plan":
        # Cold connections change for every query. Keep each connection above
        # and the final pair here, as for a reconnected execution arm.
        last = records[next(reversed(records))] if records else {}
        identities = {k: last[k]["connection"] for k in ok_labels if k in last}
    else:
        identities = {a.name: a.identity() for a in arms}
    receipt = {"aws_cost": estimate, "pass": args.pass_kind, "cohort": args.cohort, "started_utc": started,
               "source_sha": args.source_sha, "package_sha256": args.package_sha256,
               "configuration": args.configuration, "profile_id": args.profile_id,
               "dsn": re.sub(r"://[^@/]*@", "://", args.dsn),
               "options": {k: (sorted(v) if isinstance(v, set) else v) for k, v in vars(args).items()
                           if k not in ("dsn", "arms")},
               "arms": identities,
               "tariff": {"get_head_usd_per_1000": TARIFF.get_head_usd_per_1000,
                          "list_usd_per_1000": TARIFF.list_usd_per_1000,
                          "scope": "object-store requests only; transfer in bytes, not priced"},
               "ok": ok, "queries": len(records), "digest_mismatches": mismatches,
               "arm_invalid": invalid, "driver_errors": driver_errors}
    with open(args.out / f"sweep-receipt-{args.cohort}-{args.pass_kind}.json", "w") as handle:
        json.dump({"receipt": receipt, "queries": {str(k): v for k, v in records.items()}}, handle,
                  indent=1, default=str)
    print(f"SWEEP_SUMMARY pass={args.pass_kind} cohort={args.cohort} ok={ok} "
          f"queries={len(records)} digest_mismatches={mismatches} arm_invalid={invalid} "
          f"driver_errors={driver_errors}", flush=True)
    return 2 if mismatches or invalid else (4 if driver_errors else 0)


if __name__ == "__main__":
    sys.exit(main())
