"""Stock PG19 grouped execution telemetry in a disposable local database.

Synthetic data only. auto_explain can log SQL. Enable it only for the
generated SELECTs. The receipt retains counts and loopback I/O only.
"""
from contextlib import closing
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from grouped_cte import (catalog_domain, connect_local, explain_count, history_inputs, io_counts,
                         require_stock_socket, setup_source, source_objects, walk)


ROOT = Path(__file__).resolve().parents[2]


def captured_plan(messages, sql, enabled):
    """Require one complete plan for this statement or none with capture off."""
    if not enabled and not messages:
        return None
    if enabled and len(messages) == 1:
        try:
            msg = messages[0]
            payload = json.loads(msg[msg.index("{"):])
            if payload["Query Text"] == sql and isinstance(payload["Plan"], dict):
                return payload["Plan"]
        except (KeyError, ValueError, TypeError):
            pass
    raise ValueError("unexpected plan count, content or statement")


def event(root, *, key_only_join=False, **proofs):
    """Require a complete binary join on just the unique key.

    The host must certify the entire join from a controlled query template
    or expression tree. PostgreSQL can fold extra comparisons into a hash
    or merge condition without a separate Join Filter. Never derive this
    proof from a rendered condition or the absence of a filter.
    """
    if key_only_join is not True:
        return None
    sample = history_inputs(root, **proofs)
    if sample is None:
        return None
    groups, counts = sample
    condition = {"Hash Join": "Hash Cond", "Merge Join": "Merge Cond"}.get(root["Node Type"])
    if (len(counts) != 2 or not condition or not root.get(condition)
            or "Join Filter" in root or "Filter" in root):
        return None
    producer, = [n for n in walk(root) if n.get("Parent Relationship") == "InitPlan"]
    scans = [n for n in walk(root) if n["Node Type"] == "CTE Scan"]
    sources = [n for n in walk(producer) if n.get("Node Type") == "Foreign Scan"]
    if len(scans) != 2 or len(sources) != 1:
        return None
    planned = [n.get("Plan Rows") for n in (producer, root, *scans)]
    try:
        if explain_count(sources[0].get("Actual Loops")) != 1:
            return None
        input_rows = explain_count(sources[0].get("Actual Rows"))
        actual = explain_count(root.get("Actual Rows"))
        planned = [explain_count(n) for n in planned]
    except ValueError:
        return None
    # Both observed subsets lie in the same unique key universe. With
    # no residual, every shared key must appear in the complete join.
    (left, _), (right, _) = counts
    if input_rows < groups or not max(0, left + right - groups) <= actual <= min(left, right):
        return None
    return dict(version=1, input_rows=input_rows, groups=groups, planned_groups=planned[0],
                equality=actual, planned_equality=planned[1],
                consumers=[[n, p, r] for n, (p, r) in zip(planned[2:], counts)])


def forecast(domain, prior):
    """Send only marginal statistics to the portable model, outside timing."""
    row = [domain, prior["groups"]]
    for _, passed, removed in prior["consumers"]:
        row.extend((passed, removed))
    out = subprocess.run(
        ["cargo", "run", "--offline", "--locked", "--quiet", "-p", "pgdatalake-core",
         "--example", "grouped_overlap", "--", *map(str, row)],
        cwd=ROOT / "src/backend/access/lakehouse/core", check=True, text=True, capture_output=True)
    low, high, left, right = out.stdout.split()
    model = None if (left, right) == ("-", "-") else [int(left), int(right)]
    return dict(possible=[int(low), int(high)], independent=model)


QUERY = """WITH totals AS MATERIALIZED (
    SELECT k, max(variant) AS x, max(period) AS y
      FROM {} WHERE amount {} 0 GROUP BY k
)
SELECT a.k FROM totals a JOIN totals b ON a.k=b.k
 WHERE {} AND {}"""


def execute(cur, calls, responses, sql, enabled, *, warmup=False):
    notices = cur.connection.notices
    cur.execute("SET LOCAL auto_explain.log_min_duration = %s", (0 if enabled else -1,))
    notices.clear()
    calls.clear()
    responses.clear()
    start = None if warmup else perf_counter_ns()
    cur.execute(sql)
    rows = cur.fetchall()
    elapsed = None if warmup else perf_counter_ns() - start
    messages = notices[:]
    notices.clear()
    cur.execute("SET LOCAL auto_explain.log_min_duration = -1")
    plan = captured_plan(messages, sql, enabled)
    return sorted(rows), plan, dict(capture=enabled, elapsed_ns=elapsed, io=io_counts(calls, responses))


def trial(cur, calls, responses, domain, op, left, right):
    # All statements stay in the same transaction with the same role, local
    # input, immutable snapshot and reader settings. No cross-session reuse.
    cur.execute(QUERY.format("pg_temp.source", op, left, right))
    expected = sorted(cur.fetchall())
    sql = QUERY.format("cte_probe.sales", op, left, right)
    rows, plan, training = execute(cur, calls, responses, sql, True, warmup=True)
    if rows != expected:
        raise ValueError("training result mismatch")
    # The fixed template groups on a non-null key, joins strictly on that
    # same key and has no residual. Verify that the whole producer ran.
    scope = ("same owner", sql, "same pin and reader")
    proofs = dict(target=scope, observed=scope, complete=True, unique_key=True,
                  strict_equality=True, key_only_join=True)
    prior = event(plan, **proofs)
    if (prior is None or prior["groups"] != domain or prior["equality"] != len(rows)
            or any(p + r != domain for _, p, r in prior["consumers"])):
        raise ValueError("incomplete producer, consumer or join")
    prediction = forecast(domain, prior)
    # Freeze the prediction before collecting the next six observations.
    later = []
    for enabled in (False, True, True, False, False, True):
        rows, plan, sample = execute(cur, calls, responses, sql, enabled)
        if rows != expected or not prediction["possible"][0] <= len(rows) <= prediction["possible"][1]:
            raise ValueError("later result mismatch or impossible overlap")
        if enabled:
            observed = event(plan, **proofs)
            if observed != prior:
                raise ValueError("plan or observed counts changed")
        later.append(dict(sample, rows=len(rows)))
    return dict(prior=prior, prediction=prediction, training=training, later=later)


def receipt(domain, cases):
    """Deduplicate origin profiles without concealing capture-dependent I/O."""
    origins, records = [], []
    schedule = None
    for case in cases:
        samples = [case["training"], *case["later"]]
        capture = [s["capture"] for s in samples]
        if schedule is not None and schedule != capture:
            raise ValueError("inconsistent capture order")
        schedule = capture
        indices = []
        for sample in samples:
            io = sample["io"]
            if io not in origins:
                origins.append(io)
            indices.append(origins.index(io))
        records.append(dict(prior=case["prior"], prediction=case["prediction"],
                            later_rows=[s["rows"] for s in case["later"]],
                            origin=indices, elapsed_ns=[s["elapsed_ns"] for s in case["later"]]))
    return dict(domain=domain, capture=schedule, origins=origins, cases=records)


def setup_capture(cur, endpoint):
    setup_source(cur, endpoint)
    cur.execute("""
        LOAD 'auto_explain';
        SET LOCAL auto_explain.log_min_duration = -1;
        SET LOCAL auto_explain.log_format = json;
        SET LOCAL auto_explain.log_level = notice;
        SET LOCAL auto_explain.sample_rate = 1;
        SET LOCAL auto_explain.log_analyze = on;
        SET LOCAL auto_explain.log_timing = off;
        SET LOCAL auto_explain.log_nested_statements = off;
        SET LOCAL client_min_messages = notice;
        SET LOCAL enable_mergejoin = off;
        SET LOCAL enable_nestloop = off;
        SET LOCAL work_mem = '8MB';
        SELECT 'cte_probe.sales'::regclass::oid
    """)
    return cur.fetchone()[0]


def exercise(cur, endpoint, calls, responses):
    oid = setup_capture(cur, endpoint)
    setup_io = io_counts(calls, responses)
    calls.clear()
    responses.clear()
    domain = catalog_domain(cur, oid, 1)
    cur.execute("SELECT count(DISTINCT k), count(*) - count(k) FROM pg_temp.source")
    if cur.fetchone() != (domain, 0) or calls or responses:
        raise ValueError("inconsistent domain or unexpected remote lookup")
    cases = []
    for op in (">", ">="):
        for left, right in (("a.x = 0", "b.y < 32"), ("a.x = 0", "b.x = 0"),
                            ("a.x = 0", "b.x = 1"), ("a.y = 63", "b.x = 1"),
                            ("a.y = 63", "b.y = 63")):
            cases.append(trial(cur, calls, responses, domain, op, left, right))
    return dict(receipt(domain, cases), setup_io=setup_io)


def main():
    import psycopg2
    sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
    origins = import_module("managed-v3-delete-guard").origins
    start = perf_counter_ns()
    connection = connect_local(psycopg2.connect, os.environ.get("PGHOST", ""))
    with closing(connection) as db, db.cursor() as cur, TemporaryDirectory() as tmp:
        require_stock_socket(db, cur)
        cur.execute("""
            SET LOCAL search_path = pg_catalog;
            CREATE EXTENSION IF NOT EXISTS lakehouse;
            LOAD 'anvai_lake_fdw';
            CREATE TEMP TABLE source AS
            SELECT i AS k, i % 2 AS variant, (i / 2) % 64 AS period, 1 AS amount
              FROM generate_series(0, 4095) AS g(i)
            UNION ALL SELECT 0, 0, 0, 0 FROM generate_series(1, 12288)
        """)
        objects = source_objects(cur, Path(tmp))
        responses = []
        with origins(objects, responses=responses) as (endpoint, calls):
            report = exercise(cur, endpoint, calls, responses)
        db.rollback()
    report["pass_ns"] = perf_counter_ns() - start
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
