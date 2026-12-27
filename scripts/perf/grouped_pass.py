"""Stock PG19 test-only capture on actual CTE scan passes."""
import json
from pathlib import Path
import sys

from grouped_cte import io_counts, walk
from grouped_guard import session
from grouped_joint import Profile, bounds, collect, summarize
from grouped_prepared import PREPARE
from grouped_scope import IntEquality, Scope
from grouped_selectivity import observe


def install(cur, module):
    cur.execute("""LOAD %s;
        CREATE FUNCTION pg_temp.pass_arm(integer) RETURNS void
          AS %s, 'pass_arm' LANGUAGE C STRICT VOLATILE;
        CREATE FUNCTION pg_temp.pass_take() RETURNS bytea
          AS %s, 'pass_take' LANGUAGE C VOLATILE""", (module, module, module))


STATEMENT = PREPARE.replace("$1 = r.x", "$1 = r.y")
FRAME = 4096


def decode(sample, covered, payload):
    """Accept only two whole masks consistent with full pass counts."""
    if (type(covered) is not int or not 0 < covered <= sample[1] <= FRAME
            or payload is None or len(sample[2]) != 2):
        return None
    n = (covered + 7) // 8
    if len(payload) != 2 * n:
        return None
    masks = tuple(int.from_bytes(payload[i:i + n], "little") for i in (0, n))
    for mask, (passed, removed) in zip(masks, sample[2], strict=True):
        if (mask.bit_length() > covered or passed + removed != sample[1]
                or mask.bit_count() > passed or covered - mask.bit_count() > removed):
            return None
    return Profile(sample, covered, masks)


def take(cur):
    cur.execute("SELECT pg_temp.pass_take()")
    data, = cur.fetchone()
    return data


def signature(plan):
    fields = ("Node Type", "Parent Relationship", "Strategy", "Join Type", "Alias",
              "Hash Cond", "Filter", "Startup Cost", "Total Cost", "Plan Rows", "Plan Width",
              "Actual Rows", "Actual Loops", "Rows Removed by Filter", "Rows Removed by Join Filter")
    return [tuple(n.get(f) for f in fields) for n in walk(plan)]


def check_arm(cur, calls, responses, cap, module):
    if module:
        install(cur, module)
    cur.execute("""SET LOCAL lakehouse.stats_source = dynamic;
                   SET LOCAL lakehouse.reuse_scope = statement""")
    plans, cases, forecasts = [], [], []
    for pin in (501, 502):
        if pin == 502:
            cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id '502')")
        for mode in ("force_generic_plan", "force_custom_plan"):
            cur.execute("SET LOCAL plan_cache_mode = %s", (mode,))
            cur.execute(STATEMENT)
            if calls or responses:
                raise ValueError("unexpected setup or PREPARE request")
            cur.execute("EXPLAIN (FORMAT JSON) EXECUTE measured(1, 17, 0)")
            plans.append(signature(cur.fetchone()[0][0]["Plan"]))
            explain = io_counts(calls, responses)
            calls.clear()
            responses.clear()
            cur.execute("DEALLOCATE measured")
            cur.execute(STATEMENT)
            history, runs = [], []
            for i, (x, y) in enumerate(((0, 1), (1, 0), (0, 0), (1, 1))):
                cur.execute("""SELECT current_user, f.ftrelid::text, o.option_value::bigint
                                 FROM pg_foreign_table f, pg_options_to_table(f.ftoptions) o
                                WHERE f.ftrelid = 'cte_probe.sales'::regclass
                                  AND o.option_name = 'snapshot_id'""")
                owner, relation, actual = cur.fetchone()
                if actual != pin:
                    raise ValueError("fixture pin changed")
                key = Scope(owner, mode, relation, pin, STATEMENT,
                            (IntEquality(2, x), IntEquality(3, y)))
                training = i < 2
                if training and module:
                    cur.execute("SELECT pg_temp.pass_arm(%s)", (cap,))
                if not training and module:
                    stats = summarize(history, key, cap)
                    if stats is None:
                        raise ValueError("missing prior evidence")
                    forecasts.append(bounds(stats))
                if calls or responses:
                    raise ValueError("unexpected control or forecast request")
                payload = []

                def inspect(plan):
                    plans.append(signature(plan))
                    if module:
                        payload.append(take(cur))
                        if take(cur) is not None:
                            raise ValueError("stale capture")

                sample, result = observe(cur, calls, responses, key, False, on_plan=inspect)
                files = {path for _, path in calls if path.endswith(".parquet")}
                if files != {f"/warehouse/probe/sales/{pin}/data/part.parquet"}:
                    raise ValueError("wrong Parquet source")
                calls.clear()
                responses.clear()
                if training and cap:
                    profile = decode(sample, cap, payload[0])
                    # Independent native validation only. No heap or join
                    # outcomes supply the masks used to predict later runs.
                    cur.execute(f"""SELECT k, variant = %s, period = %s
                                      FROM pg_temp.input_{pin} ORDER BY k""", (x, y))
                    if profile is None or profile != collect(key, cur, FRAME, limit=cap):
                        raise ValueError("incorrect membership")
                    history.append(profile)
                elif module:
                    if payload != [None]:
                        raise ValueError("unexpected capture")
                    if training:
                        # Disabled observer. Only complete existing EXPLAIN
                        # counts are available. There are no covered keys.
                        history.append(Profile(sample, 0, (0, 0)))
                if not training and module:
                    low, high = forecasts[-1]
                    if not low <= result["join_actual"] <= high or (cap == FRAME and low != high):
                        raise ValueError("incorrect held-out bounds")
                runs.append(result)
            cur.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name='measured'")
            if cur.fetchone() != ((4, 0) if mode == "force_generic_plan" else (0, 4)):
                raise ValueError("unexpected plan cache use")
            cur.execute("DEALLOCATE measured")
            cases.append(dict(snapshot=pin, mode=mode, explain=explain, runs=runs))
    return plans, cases, forecasts


def stable_path(plans, interval):
    """Abstain on possible zero, missing observations or any interior switch."""
    low, high = interval
    if not 0 < low <= high or high - low >= len(plans):
        return None
    path = plans.get(low)
    if path and all(plans.get(i) == path for i in range(low + 1, high + 1)):
        return path
    return None


def sensitivity(cur, calls, responses, forecasts):
    # Local surrogate for a downstream indexed lookup. Restore all join
    # choices. EXPLAIN only, no cardinality overrides or executions.
    cur.execute("""SET LOCAL enable_mergejoin = on;
                   SET LOCAL enable_nestloop = on;
                   SET LOCAL enable_hashjoin = on;
                   CREATE UNIQUE INDEX ON pg_temp.input_501(k);
                   ANALYZE pg_temp.input_501""")
    plans = {}
    changes = []
    for n in range(1, max(high for _, high in forecasts) + 1):
        cur.execute("""EXPLAIN (FORMAT JSON)
                        SELECT p.k, d.variant FROM generate_series(0, %s) AS p(k)
                          JOIN pg_temp.input_501 d ON d.k = p.k""", (n - 1,))
        plan = cur.fetchone()[0][0]["Plan"]
        series, = [node for node in walk(plan) if node["Node Type"] == "Function Scan"]
        if series["Plan Rows"] != n or plan.get("Join Type") != "Inner":
            raise ValueError("uncontrolled lookup input")
        path = [node["Node Type"] for node in walk(plan)]
        if path != plans.get(n - 1):
            changes.append(dict(first=n, path=path))
        plans[n] = path
    if calls or responses:
        raise ValueError("local EXPLAIN contacted the origin")
    tests = []
    for interval in sorted(set(map(tuple, forecasts))):
        tests.append(dict(bounds=interval, stable=stable_path(plans, interval)))
    return dict(through=len(plans), changes=changes, intervals=tests)


def declines(cur, calls, responses, module):
    from psycopg2 import errors

    install(cur, module)
    local = STATEMENT.replace("cte_probe.sales", "pg_temp.input_501")
    for stmt, interrupt in ((local + " LIMIT 1", None), (local, "SELECT 1"),
                            (local, "SAVEPOINT barrier"), (local, None)):
        cur.execute(stmt)
        cur.execute("SELECT pg_temp.pass_arm(9)")
        cur.execute("EXECUTE measured(1, 17, 0)")
        cur.fetchall()
        if interrupt:
            cur.execute(interrupt)
        payload = take(cur)
        if interrupt or stmt != local:
            if payload is not None:
                raise ValueError("stale or limited observation")
        elif payload is None or len(payload) != 4:
            raise ValueError("missing partial-byte observation")
        if interrupt == "SAVEPOINT barrier":
            cur.execute("RELEASE SAVEPOINT barrier")
        cur.execute("DEALLOCATE measured")
    cur.execute(local.replace("max(variant)", "max(variant / (amount - amount))"))
    for limit in (-1, FRAME + 1, FRAME):
        cur.execute("SAVEPOINT bad")
        try:
            cur.execute("SELECT pg_temp.pass_arm(%s)", (limit,))
            if limit == FRAME:
                cur.execute("EXECUTE measured(1, 17, 0)")
        except (errors.DivisionByZero, errors.InvalidParameterValue) as error:
            if error.pgcode != ("22012" if limit == FRAME else "22023"):
                raise
            cur.execute("ROLLBACK TO SAVEPOINT bad")
        else:
            raise ValueError("expected capacity or producer error")
        cur.execute("RELEASE SAVEPOINT bad")
        if take(cur) is not None:
            raise ValueError("capture survived error")
    cur.execute("DEALLOCATE measured")
    if calls or responses:
        raise ValueError("native decline check contacted the origin")


def main(module):
    print("1..3")
    validation_setup, _ = session(lambda cur, calls, responses: declines(cur, calls, responses, module))
    print("ok 1 - reject stale, truncated and failed observations")
    baseline = None
    arms = []
    for cap in (None, 0, FRAME // 2, FRAME):
        setup, (plans, cases, forecasts) = session(
            lambda cur, calls, responses: check_arm(cur, calls, responses, cap, module if cap is not None else None))
        if baseline is None:
            baseline = setup, plans, cases
        elif baseline != (setup, plans, cases):
            raise ValueError("plan signature, rows or origin requests changed")
        arms.append(dict(coverage=cap, bounds=forecasts))
    print("ok 2 - existing passes, plan signatures and origin counts matched")
    ranges = [b for arm in arms for b in arm["bounds"]]
    lookup_setup, lookup = session(lambda cur, calls, responses: sensitivity(cur, calls, responses, ranges))
    if not validation_setup == setup == lookup_setup:
        raise ValueError("setup requests changed")
    print("ok 3 - local lookup sensitivity at every positive count")
    print("# " + json.dumps(dict(setup=setup, cases=cases, arms=arms, lookup=lookup)))


if __name__ == "__main__":
    main(str(Path(sys.argv[1]).resolve(strict=True)))
