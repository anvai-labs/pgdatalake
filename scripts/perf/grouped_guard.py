"""Isolated PG19 proof and paired cost checks for a parameter equality guard."""
from contextlib import closing
from enum import Enum, auto
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter_ns

from grouped_capture import ROOT, setup_capture
from grouped_cte import connect_local, io_counts, require_stock_socket
from grouped_prepared import PREPARE
from grouped_scope import fixture
from grouped_tree import QUERY


class SkipSafety(Enum):
    UNKNOWN = auto()
    REQUIRED = auto()
    VERIFIED = auto()


def guard_slots(proof, safety, *, full_demand):
    """PG19 experiment only. The observer certifies the complete join shape."""
    if safety is not SkipSafety.VERIFIED or full_demand is not True:
        return None
    fields = proof.split()
    if len(fields) != 5 or fields[0] != "deferred":
        return None
    # The observer emits positive AttrNumbers and PARAM_EXTERN indices.
    if any(len(s) > 10 or not s.isascii() or not s.isdecimal() for s in fields[1:]):
        return None
    a, left, b, right = map(int, fields[1:])
    if a != b or not 0 < a <= 32767 or left == right:
        return None
    if min(left, right) <= 0 or max(left, right) > 2147483647:
        return None
    return min(left, right), max(left, right)


def decision(cur, statement, safety):
    """Consume only a certified descriptor from this exact prepared query."""
    cur.execute(statement)
    cur.connection.notices.clear()
    cur.execute("EXPLAIN EXECUTE measured(0, 17, 0)")
    proof, = [m.partition("grouped-proof ")[2].strip() for m in cur.connection.notices
              if "grouped-proof " in m]
    cur.execute("DEALLOCATE measured")
    # This fixed workload drains both references. The observer vetoes LIMIT.
    slots = guard_slots(proof, safety, full_demand=True)
    if slots is None:
        return None
    left, right = slots
    return f" AND ${left} OPERATOR(pg_catalog.=) ${right}"


def qualify(cur, module):
    cur.execute("LOAD %s", (module,))
    cur.execute("""SET LOCAL plan_cache_mode = force_generic_plan;
                   CREATE TEMP SEQUENCE ticks;
                   CREATE VIEW cte_probe.masked WITH (security_barrier=true) AS
                       SELECT * FROM cte_probe.sales""")
    # Only the immutable, synthetic, authorized fixture is certified skippable.
    guard = decision(cur, PREPARE, SkipSafety.VERIFIED)
    if guard != " AND $1 OPERATOR(pg_catalog.=) $3":
        raise ValueError("wrong guard for reversed slots")
    if any(decision(cur, PREPARE, safety) for safety in (SkipSafety.UNKNOWN, SkipSafety.REQUIRED)):
        raise ValueError("candidate without a skip-safety certificate")
    for old, new in (
        ("r.x", "r.y"), ("$3", "$1"), ("r.x", "r.x::int"),
        ("l JOIN", "l LEFT JOIN"), ("r.x", "r.x LIMIT 1"),
        ("r.x", "r.x AND EXISTS (SELECT FROM rollup_rows)"),
        ("cte_probe.sales", "cte_probe.masked"),
        ("max(variant)", "max(variant / (amount - amount))"),
        ("max(variant)", "max(nextval('pg_temp.ticks')::int)"),
    ):
        if decision(cur, PREPARE.replace(old, new), SkipSafety.VERIFIED) is not None:
            raise ValueError(f"unexpected guard for {new}")
    # Counterexample to applying the condition without a safety proof.
    # A bypass can suppress an error even when no rows would join.
    from psycopg2 import errors
    unsafe = PREPARE.replace("max(variant)", "max(variant / (amount - amount))")
    for suffix in ("", guard):
        cur.execute(unsafe + suffix)
        cur.execute("SAVEPOINT error_check")
        try:
            cur.execute("EXECUTE measured(1, 17, 0)")
        except errors.DivisionByZero:
            cur.execute("ROLLBACK TO SAVEPOINT error_check")
            if suffix:
                raise
        else:
            if not suffix or cur.fetchall():
                raise ValueError("expected an observable short-circuit difference")
        cur.execute("RELEASE SAVEPOINT error_check")
        cur.execute("DEALLOCATE measured")
    return guard


def block(cur, calls, responses, expected, schedule, suffix):
    cur.execute("SELECT pg_temp.guard_meter()")
    before, = cur.fetchone()
    calls.clear()
    responses.clear()
    results = []
    start = perf_counter_ns()
    cur.execute(PREPARE + suffix)
    for different in schedule:
        cur.execute("EXECUTE measured(%s, 17, 0)", (different,))
        results.append(cur.fetchall())
    elapsed = perf_counter_ns() - start
    cur.execute("SELECT pg_temp.guard_meter()")
    after, = cur.fetchone()
    plans, cpu, planning, runs, execution = (a - b for a, b in zip(after, before, strict=True))
    if runs != len(schedule) or not 0 < plans <= runs + 1 or min(cpu, planning, execution) <= 0:
        raise ValueError("incomplete planner or executor measurements")
    for rows, different in zip(results, schedule, strict=True):
        if sorted(rows) != expected[different]:
            raise ValueError("result multiset changed")
    cur.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name='measured'")
    generic, custom = cur.fetchone()
    if generic + custom != runs:
        raise ValueError("missing plan cache uses")
    cur.execute("DEALLOCATE measured")
    return dict(plans=plans, generic=generic, custom=custom, planner_cpu_ns=cpu,
                planner_ns=planning, run_ns=execution, client_ns=elapsed, **io_counts(calls, responses))


def measure(cur, calls, responses, guard, meter):
    cur.execute("""CREATE FUNCTION pg_temp.guard_meter() RETURNS bigint[]
                   AS %s, 'guard_meter' LANGUAGE C VOLATILE""", (meter,))
    expected = {}
    for different in (0, 1):
        cur.execute(QUERY.format("pg_temp.input_501").replace("r.x = 0", "r.x = %s"), (different,))
        expected[different] = sorted(cur.fetchall())
    if not expected[0] or expected[1]:
        raise ValueError("incorrect conflict fixture")
    cases = []
    for mode in ("force_generic_plan", "force_custom_plan", "auto"):
        cur.execute("SET LOCAL plan_cache_mode = %s", (mode,))
        for pattern in ("0000000000", "1000000000", "0000000001", "0101010101", "1111111111"):
            schedule = tuple(map(int, pattern))
            pairs = []
            for order in (("", guard), (guard, ""), ("", guard)):
                pair = {}
                for suffix in order:
                    pair["guard" if suffix else "base"] = block(cur, calls, responses, expected, schedule, suffix)
                pairs.append(pair)
            cases.append(dict(mode=mode, pattern=pattern, pairs=pairs))
    return cases


def session(task):
    import psycopg2
    sys.path.insert(0, str(ROOT / "src/test/lakehouse/fixtures"))
    origins = import_module("managed-v3-delete-guard").origins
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
            calls.clear()
            responses.clear()
            result = task(cur, calls, responses)
        db.rollback()
        return setup, result


def main():
    proof, meter = [str(Path(arg).resolve(strict=True)) for arg in sys.argv[1:]]
    print("1..2")
    start = perf_counter_ns()

    def proof_checks(cur, calls, responses):
        suffix = qualify(cur, proof)
        return suffix, io_counts(calls, responses)

    setup, (guard, checks) = session(proof_checks)
    print("ok 1 - proof and rejection controls")
    other, result = session(lambda cur, calls, responses: measure(cur, calls, responses, guard, meter))
    print("ok 2 - workload comparison")
    print("# " + json.dumps(dict(setup=[setup, other], checks=checks, cases=result, pass_ns=perf_counter_ns() - start)))


if __name__ == "__main__":
    main()
