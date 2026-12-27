"""TAP checks for the disposable PG19 grouped proof observer on cached plans."""
from contextlib import closing
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from grouped_capture import ROOT, captured_plan, event, setup_capture
from grouped_cte import connect_local, io_counts, require_stock_socket, walk
from grouped_scope import IntEquality, fixture, predict, scope
from grouped_tree import QUERY


# Deliberately reverse the slots and leave the middle argument unused.
TEMPLATE = QUERY.replace("l.x = 0 AND r.x = 0", "l.x = $3 AND $1 = r.x")
PREPARE = "PREPARE measured(int, int, int) AS " + TEMPLATE.format("cte_probe.sales")
STEPS = (
    # pin, left, right, expected prior bounds
    (501, 0, 0, None), (501, 0, 0, [2048, 2048]),
    (501, 0, 1, None), (501, 0, 1, [0, 0]),
    (501, 1, 1, None), (501, 0, 0, None),
    (501, None, 0, None), (501, 0, 0, None),
    (502, 0, 0, None), (502, 0, 0, [1024, 1024]),
)


def run(cur, table, mode, calls, responses, observe, *, guard=False):
    policy = "auto" if mode == "auto" else f"force_{mode}_plan"
    cur.execute("SET LOCAL plan_cache_mode = %s", (policy,))
    # The same grouped row must satisfy both strict integer equalities.
    # Retain every original predicate, join and projection.
    statement = PREPARE + (" AND $1 = $3" if guard else "")
    cur.execute(statement)
    previous = None
    history = []
    last_pin = 501
    uses = (0, 0)
    for i, (pin, left, right, expected) in enumerate(STEPS):
        changed = pin != last_pin
        if changed:
            cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id %s)", (str(pin),))
            last_pin = pin
        cur.execute("""SELECT current_user, o.option_value::bigint FROM pg_foreign_table f,
                          pg_options_to_table(f.ftoptions) o
                       WHERE f.ftrelid = 'cte_probe.sales'::regclass AND o.option_name = 'snapshot_id'""")
        owner, actual_pin = cur.fetchone()
        if actual_pin != pin:
            raise ValueError("wrong pin")
        key = scope(visibility=owner, profile=mode, table=table, snapshot=actual_pin,
                    template=statement, bindings=(IntEquality(2, left), IntEquality(2, right)))
        forecast = predict(*previous, key) if previous else None
        if observe and forecast != expected:
            raise ValueError("stale or missing historical prediction")
        cur.execute(QUERY.format(f"pg_temp.input_{pin}").replace("= 0", "= %s"), (left, right))
        native = sorted(cur.fetchall())
        cur.execute("SET LOCAL auto_explain.log_min_duration = 0")
        calls.clear()
        responses.clear()
        cur.connection.notices.clear()
        cur.execute("EXECUTE measured(%s, 17, %s)", (right, left))
        rows = sorted(cur.fetchall())
        messages = cur.connection.notices[:]
        cur.execute("SET LOCAL auto_explain.log_min_duration = -1")
        files = {path for _, path in calls if path.endswith(".parquet")}
        pinned = {f"/warehouse/probe/sales/{pin}/data/part.parquet"}
        if rows != native or ((files or rows) and files != pinned):
            raise ValueError(f"wrong result or pinned file in {mode} step {i}")
        planned = [m for m in messages if "grouped-proof " in m]
        bound = [m for m in messages if "grouped-bound " in m]
        cur.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name='measured'")
        current = cur.fetchone()
        delta = (current[0] - uses[0], current[1] - uses[1])
        origin = {(1, 0): "generic", (0, 1): "custom"}.get(delta)
        if origin is None or mode not in ("auto", origin):
            raise ValueError("unexpected plan cache mode")
        if observe:
            should_plan = origin == "custom" or not uses[0] or changed
            if (len(planned) != int(should_plan) or
                    any(not m.strip().endswith("grouped-proof deferred 2 3 2 1") for m in planned)):
                raise ValueError(f"unexpected planner evidence in {mode} step {i}")
            proof = "unknown" if key is None else " ".join(str(n) for pair in key.tokens() for n in pair)
            if len(bound) != 1 or not bound[0].strip().endswith(f"grouped-bound {origin} {proof}"):
                raise ValueError(f"invalid execution evidence in {mode} step {i}")
        plan = captured_plan([m for m in messages if m not in planned + bound], statement, True)
        loops = sum(n["Actual Loops"] for n in walk(plan) if n["Node Type"] == "Foreign Scan")
        one_time = any("One-Time Filter" in n for n in walk(plan))
        if guard and (left is None or right is None or left != right):
            if loops or files or not one_time:
                raise ValueError(f"failed to skip producer in {mode} step {i}")
        if forecast and not forecast[0] <= len(rows) <= forecast[1]:
            raise ValueError("observed overlap outside forecast")
        previous = None
        if observe and key is not None:
            # Record only fully consumed, verified executions. Equality
            # classes alone cannot identify a binding across executions.
            proof_scope = (owner, sha256(repr(key).encode()).hexdigest(), mode)
            sample = event(plan, target=proof_scope, observed=proof_scope, complete=True,
                           unique_key=True, strict_equality=True, key_only_join=True)
            if (sample is None or sample["equality"] != len(rows) or
                    any(p + r != sample["groups"] for _, p, r in sample["consumers"])):
                raise ValueError("incomplete consumer counts")
            aliases = [n["Alias"] for n in walk(plan) if n["Node Type"] == "CTE Scan"]
            if sorted(aliases) != ["l", "r"]:
                raise ValueError("ambiguous consumer aliases")
            mapped = dict(zip(aliases, sample["consumers"], strict=True))
            sample["consumers"] = [mapped["l"], mapped["r"]]
            previous = sample, key
        uses = current
        history.append(dict(origin=origin, rows=len(rows), forecast=forecast, planned=bool(planned) if observe else None,
                            cost=plan["Total Cost"], estimate=plan["Plan Rows"], loops=loops,
                            one_time=one_time, io=io_counts(calls, responses)))
    cur.execute("DEALLOCATE measured")
    cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id '501')")
    return history


def check_declines(cur, calls, responses):
    from psycopg2 import errors
    calls.clear()
    responses.clear()
    cur.execute("SET LOCAL plan_cache_mode = force_generic_plan")
    cur.execute(PREPARE)
    cur.connection.notices.clear()
    cur.execute("EXPLAIN EXECUTE measured(0, 17, 0)")
    if (not any("grouped-proof deferred" in m for m in cur.connection.notices) or
            any("grouped-bound" in m for m in cur.connection.notices)):
        raise ValueError("non-executing EXPLAIN emitted a proof or lost the descriptor")
    cur.execute("SAVEPOINT missing_argument")
    cur.connection.notices.clear()
    try:
        cur.execute("EXECUTE measured(0, 17)")
    except errors.SyntaxError:
        cur.execute("ROLLBACK TO SAVEPOINT missing_argument")
    else:
        raise ValueError("missing parameter was accepted")
    if any("grouped-bound" in m for m in cur.connection.notices):
        raise ValueError("missing argument emitted a proof")
    cur.execute("RELEASE SAVEPOINT missing_argument")
    cur.execute("DEALLOCATE measured")
    cur.execute(QUERY.format("pg_temp.input_501"))
    native = sorted(cur.fetchall())
    for other in (PREPARE.replace("$3", "0"), PREPARE.replace("$3", "$3::int"),
                  PREPARE.replace("int, int, int", "int, int, bigint")):
        cur.execute(other)
        cur.connection.notices.clear()
        cur.execute("EXECUTE measured(0, 17, 0)")
        if (sorted(cur.fetchall()) != native or not any("grouped-proof unknown" in m for m in cur.connection.notices)
                or any("grouped-bound" in m for m in cur.connection.notices)):
            raise ValueError("new statement inherited a proof")
        cur.execute("DEALLOCATE measured")
    return io_counts(calls, responses)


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
        table, objects = fixture(cur, Path(tmp))
        responses = []
        with origins(objects, responses=responses) as (endpoint, calls):
            setup_capture(cur, endpoint)
            cur.execute("SET LOCAL auto_explain.log_parameter_max_length = 0")
            setup = io_counts(calls, responses)
            modes = ("generic", "custom", "auto")
            controls = {m: run(cur, table, m, calls, responses, False) for m in modes}
            guarded = {m: run(cur, table, m, calls, responses, False, guard=True) for m in modes}
            cur.execute("LOAD %s", (str(Path(sys.argv[1]).resolve(strict=True)),))
            results = {}
            print("1..4")
            for i, mode in enumerate(modes, 1):
                try:
                    results[mode] = run(cur, table, mode, calls, responses, True)
                    for a, b in zip(controls[mode], results[mode], strict=True):
                        if a != dict(b, forecast=None, planned=None):
                            raise ValueError("paired result, root estimate, cost or I/O changed")
                except Exception:
                    print(f"not ok {i} - {mode}")
                    raise
                print(f"ok {i} - {mode}")
            checks = check_declines(cur, calls, responses)
            print("ok 4 - explain, missing argument and statement replacement")
        db.rollback()
    report = dict(results=results, guarded=guarded, setup=setup, checks=checks,
                  pass_ns=perf_counter_ns() - start)
    print("# " + json.dumps(report))


if __name__ == "__main__":
    main()
