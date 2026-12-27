"""TAP control for the test-only PG19 grouped predicate observer."""
from contextlib import closing
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from grouped_capture import ROOT, captured_plan, event, setup_capture
from grouped_cte import connect_local, io_counts, require_stock_socket, walk
from grouped_scope import fixture, predict_tokens


QUERY = """WITH rollup_rows AS MATERIALIZED (
    SELECT k, max(variant) AS x, min(period) AS y
    FROM {} WHERE k IS NOT NULL GROUP BY k
)
SELECT l.k FROM rollup_rows l JOIN rollup_rows r ON l.k = r.k
WHERE l.x = 0 AND r.x = 0"""


def cases():
    same = [(2, 1), (2, 1)]
    yield "same", QUERY, same, [2048, 2048]
    yield "right_key", QUERY.replace("SELECT l.k", "SELECT r.k"), same, [2048, 2048]
    yield "exclusive", QUERY.replace("r.x = 0", "r.x = 1"), [(2, 1), (2, 2)], [0, 0]
    yield "different_outputs", QUERY.replace("r.x = 0", "r.y = 63"), [(2, 1), (3, 1)], [0, 64]
    moved = QUERY.replace("rollup_rows", "inventory").replace(
        "k, max(variant) AS x, min(period) AS y", "min(period) AS z, k, max(variant) AS x")
    moved = moved.replace("l.k = r.k", "r.k = l.k").replace(
        "l.x = 0 AND r.x = 0", "63 = r.z AND 63 = l.z")
    yield "renamed_reordered", moved, [(1, 1), (1, 1)], [64, 64]
    for label, old, new in (
        ("wrong_null_check", "WHERE k IS NOT NULL", "WHERE amount IS NOT NULL"),
        ("widen", "r.x = 0", "r.x::bigint = 0"),
        ("identity_cast", "r.x = 0", "r.x::integer = 0"),
        ("folded_cast", "r.x = 0", "r.x = '0'::integer"),
        ("unknown_literal", "r.x = 0", "r.x = '0'"),
        ("null", "r.x = 0", "r.x = NULL"),
        ("null_safe", "r.x = 0", "r.x IS NOT DISTINCT FROM 0"),
        ("other_operator", "r.x = 0", "r.x OPERATOR(cte_probe.===) 0"),
        ("other_comparison", "r.x = 0", "r.x >= 0"),
        ("join_residual", "l.k = r.k", "l.k = r.k AND l.y < r.y"),
        ("filter_residual", "r.x = 0", "r.x = 0 AND l.y = 0"),
        ("same_side", "r.x = 0", "l.y = 0"),
        ("or", "AND r.x", "OR r.x"),
        ("nullable_domain", "WHERE k IS NOT NULL", ""),
        ("wrong_key", "l.k = r.k", "l.k = r.y"),
        ("extra_group", "GROUP BY k", "GROUP BY k, period"),
        ("outer", "l JOIN", "l LEFT JOIN"),
        ("limit", "r.x = 0", "r.x = 0 ORDER BY l.k LIMIT 1"),
        ("aggregate_filter", "max(variant)", "max(variant) FILTER (WHERE amount > 0)"),
        ("aggregate_argument", "max(variant)", "max(variant + 0)"),
        ("other_aggregate", "max(variant)", "bit_or(variant)"),
        ("projection", "SELECT l.k", "SELECT l.k + 0"),
        ("inline", "AS MATERIALIZED", "AS NOT MATERIALIZED"),
    ):
        yield label, QUERY.replace(old, new), None, None


def notices(messages, sql):
    prefix = "grouped-proof "
    proof, = [m.split(prefix, 1)[1].strip() for m in messages if prefix in m]
    plan = captured_plan([m for m in messages if prefix not in m], sql, True)
    if proof == "unknown":
        return None, plan
    a, b, c, d = map(int, proof.split())
    return [(a, b), (c, d)], plan


def statement(cur, calls, responses, query, load):
    """Keep one executed statement per arm and compare stable plan fields."""
    sql = query.format("cte_probe.sales")
    cur.execute("SET LOCAL auto_explain.log_min_duration = 0")
    cur.connection.notices.clear()
    calls.clear()
    responses.clear()
    cur.execute(sql)
    rows = sorted(cur.fetchall())
    cur.execute("SET LOCAL auto_explain.log_min_duration = -1")
    if load:
        proof, plan = notices(cur.connection.notices, sql)
    else:
        proof, plan = None, captured_plan(cur.connection.notices, sql, True)
    fields = ("Node Type", "Parent Relationship", "Strategy", "Join Type",
              "Startup Cost", "Total Cost", "Plan Rows", "Plan Width",
              "Actual Rows", "Actual Loops", "Rows Removed by Filter",
              "Rows Removed by Join Filter")
    signature = [tuple(n.get(f) for f in fields) for n in walk(plan)]
    return proof, plan, (rows, signature, io_counts(calls, responses))


def run_case(cur, calls, responses, query, expected, bounds, control, groups):
    proof, plan, observed = statement(cur, calls, responses, query, True)
    if observed != control:
        raise ValueError("result, plan counters, costs or origin I/O changed")
    rows, _, io = observed
    if proof != expected:
        raise ValueError(f"unexpected proof {proof}")
    sample = dict(rows=len(rows), proof=proof, io=io)
    if proof is not None:
        sql = query.format("cte_probe.sales")
        # One execution supplies both the measured plan and the proof.
        # There is no history lookup across statements or sessions.
        scope = ("fixture owner", sql, "pinned serial")
        prior = event(plan, target=scope, observed=scope, complete=True,
                      unique_key=True, strict_equality=True, key_only_join=True)
        aliases = [n["Alias"] for n in walk(plan) if n["Node Type"] == "CTE Scan"]
        if (prior is None or sorted(aliases) != ["l", "r"] or prior["equality"] != len(rows)
                or prior["groups"] != groups or any(p + r != groups for _, p, r in prior["consumers"])):
            raise ValueError("missing complete grouped observation")
        mapped = dict(zip(aliases, prior["consumers"]))
        prior["consumers"] = [mapped["l"], mapped["r"]]
        result = predict_tokens(prior, proof)
        if result != bounds or not result[0] <= len(rows) <= result[1]:
            raise ValueError("unexpected equality bounds")
        sample.update(bounds=result, groups=prior["groups"], consumers=prior["consumers"])
    return sample


def main():
    import psycopg2
    sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
    origins = import_module("managed-v3-delete-guard").origins
    start = perf_counter_ns()
    connection = connect_local(psycopg2.connect, os.environ.get("PGHOST", ""))
    with closing(connection) as db, db.cursor() as cur, TemporaryDirectory() as tmp:
        require_stock_socket(db, cur)
        cur.execute("""SET LOCAL search_path = pg_catalog;
                       CREATE EXTENSION IF NOT EXISTS lakehouse;
                       LOAD 'anvai_lake_fdw'""")
        _, objects = fixture(cur, Path(tmp))
        responses = []
        with origins(objects, responses=responses) as (endpoint, calls):
            setup_capture(cur, endpoint)
            setup = io_counts(calls, responses)
            cur.execute("""CREATE OPERATOR cte_probe.=== (LEFTARG = int4, RIGHTARG = int4,
                           FUNCTION = pg_catalog.int4eq)""")
            cur.execute("SELECT count(DISTINCT k) FROM pg_temp.input_501")
            groups, = cur.fetchone()
            report, controls = {}, {}
            tests = list(cases())
            for name, query, _, _ in tests:
                cur.execute(query.format("pg_temp.input_501"))
                reference = sorted(cur.fetchall())
                _, _, control = statement(cur, calls, responses, query, False)
                if control[0] != reference:
                    raise ValueError(f"native comparison failed for {name}")
                controls[name] = control
            cur.execute("LOAD %s", (str(Path(sys.argv[1]).resolve(strict=True)),))
            print(f"1..{len(tests)}")
            for i, (name, query, expected, bounds) in enumerate(tests, 1):
                try:
                    report[name] = run_case(cur, calls, responses, query, expected, bounds,
                                            controls[name], groups)
                except Exception:
                    print(f"not ok {i} - {name}")
                    raise
                print(f"ok {i} - {name}")
        db.rollback()
    print("# " + json.dumps(dict(cases=report, setup=setup, pass_ns=perf_counter_ns() - start)))


if __name__ == "__main__":
    main()
