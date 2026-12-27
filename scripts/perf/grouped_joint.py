"""Offline PG19 joint statistics control. Only synthetic dense integer keys."""
from dataclasses import dataclass
import json
import subprocess

from grouped_capture import ROOT
from grouped_cte import io_counts
from grouped_guard import session
from grouped_prepared import PREPARE
from grouped_scope import IntEquality, Scope
from grouped_selectivity import observe, project


@dataclass(frozen=True)
class Profile:
    observation: tuple
    covered: int
    masks: tuple


def collect(key, rows, groups, *, limit=None):
    """Build aligned local masks. Never treat scan order as key identity."""
    if type(groups) is not int or groups <= 0:
        raise ValueError("invalid group count")
    if limit is None:
        limit = groups
    if type(limit) is not int or not 0 <= limit <= groups:
        raise ValueError("invalid covered count")
    masks = [bytearray((limit + 7) // 8) for _ in range(2)]
    passed = [0, 0]
    size = 0
    for k, x, y in rows:
        if type(k) is not int or k != size or size >= groups or type(x) is not bool or type(y) is not bool:
            raise ValueError("invalid ordinal or predicate")
        for i, keep in enumerate((x, y)):
            if keep:
                passed[i] += 1
                if k < limit:
                    masks[i][k // 8] |= 1 << (k % 8)
        size += 1
    if size != groups:
        raise ValueError("incomplete frame")
    counts = tuple((p, groups - p) for p in passed)
    return Profile((key, groups, counts), limit, tuple(int.from_bytes(m, "little") for m in masks))


def summarize(history, target, covered):
    """Only for the separable template below in one authorized transaction."""
    prior = project([p.observation for p in history], target, separable=True)
    if not prior or type(covered) is not int or not 0 <= covered <= prior["groups"]:
        return None
    masks = []
    counts = []
    for i, term in enumerate(target.bindings):
        matches = [p for p in history if p.observation[0].bindings[i] == term]
        if len(matches) != 1 or matches[0].covered < covered:
            return None
        mask = matches[0].masks[i] & ((1 << covered) - 1)
        masks.append(mask)
        counts.extend((prior["consumers"][i][1], mask.bit_count()))
    return [prior["groups"], covered, (masks[0] & masks[1]).bit_count(), *counts]


def bounds(stats):
    out = subprocess.run(
        ["cargo", "run", "--offline", "--locked", "--quiet", "-p", "pgdatalake-core",
         "--example", "grouped_overlap", "--", "--covered", *map(str, stats)],
        cwd=ROOT / "src/backend/access/lakehouse/core", check=True, text=True, capture_output=True)
    low, high = map(int, out.stdout.split())
    return [low, high]


def exercise(cur, calls, responses):
    cur.execute("""SET LOCAL lakehouse.stats_source = dynamic;
                   SET LOCAL lakehouse.reuse_scope = statement""")
    statement = PREPARE.replace("$1 = r.x", "$1 = r.y")
    producer, sep, _ = statement.partition("SELECT l.k FROM rollup_rows")
    if not sep or not statement.endswith("l.x = $3 AND $1 = r.y"):
        raise ValueError("fixture producer changed")
    profile = producer.split(" AS ", 1)[1] + "SELECT k, x = %s, y = %s FROM rollup_rows ORDER BY k"
    cases = []
    for pin in (501, 502):
        if pin == 502:
            cur.execute("ALTER FOREIGN TABLE cte_probe.sales OPTIONS (SET snapshot_id '502')")
        for mode in ("force_generic_plan", "force_custom_plan"):
            cur.execute("SET LOCAL plan_cache_mode = %s", (mode,))
            cur.execute(statement)
            training, probes, tests = [], [], []
            for left, right in ((0, 1), (1, 0), (0, 0), (1, 1)):
                cur.execute("""SELECT current_user, f.ftrelid::text, o.option_value::bigint
                                 FROM pg_foreign_table f, pg_options_to_table(f.ftoptions) o
                                WHERE f.ftrelid = 'cte_probe.sales'::regclass
                                  AND o.option_name = 'snapshot_id'""")
                owner, relation, actual = cur.fetchone()
                if actual != pin:
                    raise ValueError("fixture pin changed")
                key = Scope(owner, mode, relation, pin, statement,
                            (IntEquality(2, left), IntEquality(3, right)))
                if len(training) < 2:
                    # Explicit extra producer pass per training pair. No join
                    # result or query labels enter either membership mask.
                    calls.clear()
                    responses.clear()
                    cur.execute(profile, (left, right))
                    training.append(collect(key, cur, 4096, limit=4096))
                    if not any(path.endswith(f"/{pin}/data/part.parquet") for _, path in calls):
                        raise ValueError("missing pinned profile read")
                    probes.append(io_counts(calls, responses))
                    continue
                forecasts = [bounds(summarize(training, key, n)) for n in (0, 2048, 4096)]
                _, result = observe(cur, calls, responses, key, False)
                if (any(not lo <= result["join_actual"] <= hi for lo, hi in forecasts)
                        or forecasts[-1][0] != forecasts[-1][1]):
                    raise ValueError("incorrect overlap")
                tests.append(dict(bounds=forecasts, **result))
            cur.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name='measured'")
            if cur.fetchone() != ((2, 0) if mode == "force_generic_plan" else (0, 2)):
                raise ValueError("unexpected plan cache use")
            cur.execute("DEALLOCATE measured")
            cases.append(dict(snapshot=pin, mode=mode, profiles=probes, holdouts=tests))
    return cases


if __name__ == "__main__":
    print("1..1")
    setup, cases = session(exercise)
    print("ok 1 - scoped cross-output overlap and separate profile requests")
    print("# " + json.dumps(dict(setup=setup, cases=cases)))
