"""Untimed PG19 control for two separately bound materialized CTE consumers."""
from dataclasses import replace
from hashlib import sha256
import json

from grouped_capture import captured_plan, event
from grouped_cte import io_counts, walk
from grouped_guard import session
from grouped_prepared import PREPARE
from grouped_scope import IntEquality, Scope, predict_tokens


def project(history, target, *, separable=False):
    """Join two complete local observations by alias and exact typed predicate.

    The host must certify one fixed producer independent of both slots and
    each consumer independent of the sibling slot, for the whole window.
    Never accept join counts, query IDs or equality classes as lookup keys.
    """
    if (separable is not True or type(target) is not Scope or not target.tokens()
            or len(target.bindings) != 2 or type(history) not in (tuple, list) or len(history) != 2):
        return None
    matched = [None, None]
    groups = None
    seen, totals = {}, {}
    for observation in history:
        if type(observation) is not tuple or len(observation) != 3:
            return None
        source, size, counts = observation
        if (type(source) is not Scope or not source.tokens()
                or replace(source, bindings=target.bindings) != target
                or len(source.bindings) != 2 or type(counts) is not tuple or len(counts) != 2
                or type(size) is not int or not 0 < size < 2**64
                or groups is not None and groups != size):
            return None
        groups = size
        for i, (term, pair) in enumerate(zip(source.bindings, counts)):
            if (term.output != target.bindings[i].output or type(pair) is not tuple
                    or len(pair) != 2 or any(type(n) is not int or n < 0 for n in pair)
                    or sum(pair) != size):
                return None
            # Equal terms must agree even across aliases. Distinct values
            # of one output consume disjoint portions of the same universe.
            if term not in seen:
                seen[term] = pair
                totals[term.output] = totals.get(term.output, 0) + pair[0]
            if seen[term] != pair or totals[term.output] > size:
                return None
            if term == target.bindings[i]:
                matched[i] = (None, *pair)
    if None in matched:
        return None
    return dict(groups=groups, consumers=matched)


def observe(cur, calls, responses, key, skew, *, on_plan=None):
    left, right = key.bindings
    cur.execute("SET LOCAL auto_explain.log_min_duration = 0")
    cur.connection.notices.clear()
    calls.clear()
    responses.clear()
    cur.execute("EXECUTE measured(%s, 17, %s)", (right.value, left.value))
    rows = sorted(cur.fetchall())
    messages = cur.connection.notices[:]
    cur.execute("SET LOCAL auto_explain.log_min_duration = -1")
    plan = captured_plan(messages, key.template, True)
    if on_plan is not None:
        on_plan(plan)
    io = io_counts(calls, responses)
    if not any(path.endswith(f"/{key.snapshot}/data/part.parquet") for _, path in calls):
        raise ValueError("missing pinned data read")
    # This fixture has exactly one row per non-null k. Check the entire
    # result multiset and both individual counts against ungrouped rows.
    cur.execute(f"SELECT k, variant, period FROM pg_temp.input_{key.snapshot}")
    native = []
    for k, variant, period in cur.fetchall():
        x = 1 if skew and k < 1024 else variant
        y = x if right.output == 2 else period
        native.append((k, x == left.value, y == right.value))
    keys = {k for k, _, _ in native}
    if None in keys or len(keys) != len(native) or rows != sorted((k,) for k, l, r in native if l and r):
        raise ValueError("native key or join mismatch")
    proof = (key.visibility, sha256(repr(key).encode()).hexdigest(), key.profile)
    sample = event(plan, target=proof, observed=proof, complete=True, unique_key=True,
                   strict_equality=True, key_only_join=True)
    if not sample or sample["groups"] != len(keys) or sample["equality"] != len(rows):
        raise ValueError("incomplete producer or join")
    aliases = [n["Alias"] for n in walk(plan) if n["Node Type"] == "CTE Scan"]
    if sorted(aliases) != ["l", "r"]:
        raise ValueError("ambiguous consumer aliases")
    by_alias = dict(zip(aliases, sample["consumers"], strict=True))
    ordered = [by_alias["l"], by_alias["r"]]
    counts = tuple((passed, removed) for _, passed, removed in ordered)
    if any(p + r != len(keys) or p != sum(row[i] for row in native)
           for i, (p, r) in enumerate(counts, 1)):
        raise ValueError("incomplete or misbound consumer")
    return (key, len(keys), counts), dict(
        groups=len(keys), planned=[n for n, _, _ in ordered], actual=[p for p, _ in counts],
        join_plan=sample["planned_equality"], join_actual=len(rows), io=io)


def exercise(cur, calls, responses):
    cur.execute("""SET LOCAL lakehouse.stats_source = dynamic;
                   SET LOCAL lakehouse.reuse_scope = statement""")
    cases = []
    for pin in (501, 502):
        if pin == 502:
            cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id '502')")
        for mode in ("force_generic_plan", "force_custom_plan"):
            cur.execute("SET LOCAL plan_cache_mode = %s", (mode,))
            for output, name, skew in ((2, "x", False), (2, "x", True), (3, "y", False)):
                # Only the three certified templates. Neither parameter occurs
                # in the producer or in the other reference's predicate.
                sql = PREPARE.replace("$1 = r.x", f"$1 = r.{name}")
                if skew:
                    sql = sql.replace("max(variant)", "max(CASE WHEN k < 1024 THEN 1 ELSE variant END)")
                cur.execute(sql)
                training, observations = [], []
                for i, (left, right) in enumerate(((0, 1), (1, 0), (0, 0), (1, 1))):
                    cur.execute("""SELECT current_user, f.ftrelid::text, o.option_value::bigint
                                     FROM pg_foreign_table f, pg_options_to_table(f.ftoptions) o
                                    WHERE f.ftrelid = 'cte_probe.sales'::regclass
                                      AND o.option_name = 'snapshot_id'""")
                    owner, relation, actual_pin = cur.fetchone()
                    if actual_pin != pin:
                        raise ValueError("unexpected pin")
                    key = Scope(owner, mode, relation, pin, sql,
                                (IntEquality(2, left), IntEquality(output, right)))
                    forecast = None
                    if i >= 2:
                        # Freeze both training samples. Never train on a holdout.
                        prior = project(training, key, separable=True)
                        if prior is None or any(source == key for source, _, _ in training):
                            raise ValueError("missing or repeated target")
                        forecast = dict(consumers=[p for _, p, _ in prior["consumers"]],
                                        bounds=predict_tokens(prior, key.tokens()))
                    sample, result = observe(cur, calls, responses, key, skew)
                    if forecast is None:
                        training.append(sample)
                    else:
                        low, high = forecast["bounds"]
                        if (forecast["consumers"] != result["actual"]
                                or not low <= result["join_actual"] <= high
                                or (output == 2 and low != high)):
                            raise ValueError("held-out forecast failed")
                    observations.append(dict(forecast=forecast, **result))
                cur.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name='measured'")
                if cur.fetchone() != ((4, 0) if mode == "force_generic_plan" else (0, 4)):
                    raise ValueError("unexpected plan cache use")
                cur.execute("DEALLOCATE measured")
                cases.append(dict(snapshot=pin, mode=mode, same_output=output == 2, skew=skew, runs=observations))
    return cases


if __name__ == "__main__":
    print("1..1")
    setup, cases = session(exercise)
    print("ok 1 - grouped consumer counts and held-out join bounds")
    print("# " + json.dumps(dict(setup=setup, cases=cases)))
