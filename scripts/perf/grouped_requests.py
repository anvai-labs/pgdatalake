"""Untimed PG19 checks of prepared grouped queries against synthetic pin 501."""
import json

from grouped_capture import captured_plan
from grouped_cte import io_counts, walk
from grouped_guard import session
from grouped_prepared import PREPARE, QUERY


# These are the generated fixture objects. Refuse unknown paths rather
# than classifying requests on a real warehouse by filename suffix.
KINDS = {
    "/v1/local/namespaces/probe/tables/sales": "catalog",
    "/warehouse/probe/sales/current.json": "metadata",
    "/warehouse/probe/sales/501/metadata/snap-501.avro": "manifest_list",
    "/warehouse/probe/sales/501/metadata/data.avro": "manifest",
    "/warehouse/probe/sales/501/data/part.parquet": "parquet",
}


def classify(calls, responses):
    """Match every origin call and keep REST separate from object bytes."""
    io_counts(calls, responses)
    counts = {kind: [0, 0] for kind in KINDS.values()}
    for method, path, size in responses:
        if method != "GET" or path not in KINDS or type(size) is not int or size < 0:
            raise ValueError("unrecognized fixture response")
        count = counts[KINDS[path]]
        count[0] += 1
        count[1] += size
    return counts


def probe(cur, calls, responses, native, guarded, explain):
    # Start each arm with its own prepared statement. EXPLAIN can
    # change the generic/custom selection history of a prepared plan.
    statement = PREPARE + (" AND $1 OPERATOR(pg_catalog.=) $3" if guarded else "")
    calls.clear()
    responses.clear()
    cur.execute(statement)
    if calls or responses:
        raise ValueError("unexpected prepare requests")
    records = []
    for conflict in (1, 0, 1, 0, 1, 0):
        sql = "EXECUTE measured(%s, 17, 0)"
        if explain:
            sql = "EXPLAIN (FORMAT JSON) " + sql
        else:
            cur.execute("SET LOCAL auto_explain.log_min_duration = 0")
        calls.clear()
        responses.clear()
        cur.connection.notices.clear()
        cur.execute(sql, (conflict,))
        rows = cur.fetchall()
        counts = classify(calls, responses)
        if explain:
            records.append(dict(io=counts))
            continue
        notices = cur.connection.notices[:]
        cur.execute("SET LOCAL auto_explain.log_min_duration = -1")
        if sorted(rows) != native[conflict]:
            raise ValueError("result differs from native PostgreSQL")
        plan = captured_plan(notices, statement, True)
        scan, = [n for n in walk(plan) if n["Node Type"] == "Foreign Scan"]
        loops = scan["Actual Loops"]
        if guarded and conflict:
            if loops or counts["parquet"][0] or not any("One-Time Filter" in n for n in walk(plan)):
                raise ValueError("guarded conflict did not skip the data scan")
        elif loops != 1 or not counts["parquet"][0]:
            raise ValueError("expected one data scan")
        records.append(dict(io=counts, loops=loops, rows=len(rows)))
    cur.execute("DEALLOCATE measured")
    return records


def receipt(setup, cases):
    """Use one index per distinct profile while preserving execution order."""
    profiles = []
    for case in cases:
        for arm in ("explain", "execute"):
            for record in case[arm]:
                io = record.pop("io")
                if io not in profiles:
                    profiles.append(io)
                record["profile"] = profiles.index(io)
    return dict(setup=setup, profiles=profiles, cases=cases)


def exercise(cur, calls, responses):
    native = {}
    for conflict in (0, 1):
        cur.execute(QUERY.format("pg_temp.input_501").replace("r.x = 0", "r.x = %s"), (conflict,))
        native[conflict] = sorted(cur.fetchall())
    if not native[0] or native[1]:
        raise ValueError("bad conflict control")
    cases = []
    for source, reuse in (("recorded", "off"), ("recorded", "statement"),
                          ("dynamic", "off"), ("dynamic", "statement")):
        cur.execute("SET LOCAL lakehouse.stats_source = %s", (source,))
        cur.execute("SET LOCAL lakehouse.reuse_scope = %s", (reuse,))
        for mode in ("force_generic_plan", "force_custom_plan", "auto"):
            cur.execute("SET LOCAL plan_cache_mode = %s", (mode,))
            for guarded in (False, True):
                cases.append(dict(source=source, reuse=reuse, mode=mode, guard=guarded,
                                  explain=probe(cur, calls, responses, native, guarded, True),
                                  execute=probe(cur, calls, responses, native, guarded, False)))
    return cases


if __name__ == "__main__":
    setup, cases = session(exercise)
    print(json.dumps(receipt(setup, cases)))
