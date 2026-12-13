"""The re-baseline report, generated from the receipts: one row per query and
an attribution per gap.

Inputs are the output directories of ``tpcds_sweep.py`` (a pair pass's
``queries.jsonl``) and ``duckdb_tpcds.py`` (its ``queries.jsonl``). Every
number in the report is read from them; nothing is typed in.

Keep outcomes and timing coverage separate from result-matched ratios.
Plan shape, estimated rows, scan loops and request counts are diagnostic
signals. Neither equal shapes nor aggregated parallel loops identify a cause.
The separate diagnostic pass records sensitivity to disabling nested loops.
"""

import argparse
import csv
import json
import math
import statistics
from pathlib import Path

DYNAMIC, RECORDED = "dynamic", "recorded"
ESTIMATE_OFF = (0.1, 10)      # plan rows / actual rows outside this is a misestimate
REQUESTS_PER_LOOP = 400        # object requests per execution above this per scan loop is fragmentation


# -------------------------------------------------------------------- loading

def read_records(directory, expected_pass=None):
    """``{query number: {arm or note: record}}`` from one pass's
    ``queries.jsonl``; a later line for a query updates its records. When
    ``expected_pass`` is given, lines tagged with a different ``pass`` kind
    are ignored so shared output directories cannot clobber a baseline."""
    records = {}
    path = Path(directory) / "queries.jsonl"
    if not path.exists():
        raise SystemExit(f"no queries.jsonl under {directory}")
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        for number, entry in json.loads(line).items():
            if expected_pass is not None and entry.get("pass") not in (None, expected_pass):
                continue
            target = records.setdefault(int(number), {})
            for label, value in entry.items():
                if isinstance(value, dict) and "status" not in value and isinstance(target.get(label), dict):
                    target[label].update(value)
                else:
                    target[label] = value
    return records


def seconds(rec):
    return rec.get("p50") if rec and rec.get("status") == "ok" else None


def status_word(rec):
    if rec is None:
        return "absent"
    status = rec.get("status", "")
    return "ok" if status == "ok" else status.split(":")[0].split(" ")[0]


def gets(origin):
    return sum(origin.get(key, 0) for key in ("head_gets", "whole_gets", "range_gets", "stream_gets")) \
        if origin else None


def duck_gets(requests):
    """Total object-store requests from ``duckdb_tpcds.summarize_requests``."""
    return sum(requests.get(key, 0) for key in ("head", "whole_get", "range_get", "list")) \
        if requests else None


def plan_requests(rec):
    """(catalog requests, object reads) of the plan."""
    if not rec or not isinstance(rec.get("plan"), dict):
        return None, None
    catalog = rec["plan"].get("catalog", {})
    return (sum(catalog.get(key, 0) for key in ("catalog_config_gets", "catalog_load_table_gets")),
            gets(rec["plan"].get("origin")) or 0)


def per_execution(rec, origin):
    """An execution-ledger total as a per-execution mean."""
    if not rec or origin is None:
        return None
    return round(origin / max(rec.get("executions", 1), 1), 1)


def execution_requests(rec, scope="origin"):
    execution = rec.get("execution") if rec else None
    return per_execution(rec, gets(execution.get(scope))) if execution else None


def execution_bytes(rec, scope="origin"):
    execution = rec.get("execution") if rec else None
    if not execution or not execution.get(scope):
        return None
    origin = execution[scope]
    return per_execution(rec, sum(origin.get(key, 0) for key in ("whole_bytes", "range_bytes", "stream_bytes")))


def planning_ms(rec):
    analyze = rec.get("analyze") if rec else None
    return analyze.get("planning_ms") if isinstance(analyze, dict) else None


def foreign_scans(rec):
    analyze = rec.get("analyze") if rec else None
    return analyze.get("foreign_scans", []) if isinstance(analyze, dict) else []


# ---------------------------------------------------------------- attribution

def source_match(a, b):
    first, second = (r and r.get("sql_sha256") for r in (a, b))
    return first == second if first and second else None


def result_match(a, b):
    """Compare the selected arms directly, including historical records."""
    if not all(r and r.get("status") == "ok" and r.get("digest") and r.get("rows") is not None
               for r in (a, b)) or source_match(a, b) is False:
        return None
    return a["rows"] == b["rows"] and a["digest"] == b["digest"]


def same_plan(a, b):
    shapes = [rec.get("plan_shape") for rec in (a, b)]
    return bool(shapes[0]) and shapes[0] == shapes[1]


def attribution(dynamic, recorded, duck=None):
    """Why the `dynamic` arm is where it is: labels with the measurements
    they rest on, in the procedure's order."""
    labels = []
    if dynamic is None or dynamic.get("status") != "ok":
        return [("did not finish", status_word(dynamic))]
    scans = foreign_scans(dynamic)
    rescans = [s for s in scans if s.get("parallel_aware") is False and (s.get("actual_loops") or 0) > 1]
    if rescans:
        worst = max(rescans, key=lambda s: s.get("actual_loops") or 0)
        labels.append(("rescan", f"{worst.get('relation')} {worst.get('actual_loops')} loops"))
    misestimated = [s for s in scans if s.get("plan_rows") and s.get("actual_rows") is not None
                    and not ESTIMATE_OFF[0] <= s["plan_rows"] / max(s["actual_rows"], 1) <= ESTIMATE_OFF[1]]
    if misestimated:
        s = max(misestimated, key=lambda s: max(s["plan_rows"] / max(s["actual_rows"], 1),
                                                max(s["actual_rows"], 1) / s["plan_rows"]))
        labels.append(("estimate off",
                       f"{s.get('relation')} plan_rows={s.get('plan_rows')} actual_rows={s.get('actual_rows')}"))
    requests = execution_requests(dynamic, "server_origin")
    scope = "server"
    if requests is None:
        requests = execution_requests(dynamic)
        scope = "leader"
    loops = sum((s.get("actual_loops") or 0) for s in scans)
    if requests is not None and loops and requests / loops > REQUESTS_PER_LOOP:
        labels.append(("many requests", f"{requests} {scope} requests per execution over {loops} scan loops"))
    if recorded is not None and recorded.get("status") == "ok" and same_plan(dynamic, recorded):
        labels.append(("same plan shape", "timing cause unknown"))
    if result_match(dynamic, duck) and seconds(dynamic) and seconds(duck):
        labels.append(("vs DuckDB", f"{seconds(dynamic) / seconds(duck):.1f}x"))
    return labels


def ratio(numerator, denominator):
    return numerator / denominator if numerator and denominator else None


def build_rows(pair, pair_fresh=None, duck=None, diagnostic=None, duck_threads=None):
    # Pick once for the run. Missing results must not switch thread counts.
    if duck_threads is None:
        duck_threads = max((int(label[4:]) for entry in (duck or {}).values() for label in entry
                            if label.startswith("duck") and label[4:].isdigit() and int(label[4:]) > 1),
                           default=None)
    rows = []
    for number in sorted(pair):
        entry = pair[number]
        dynamic, recorded = entry.get(DYNAMIC), entry.get(RECORDED)
        arms = (duck or {}).get(number, {})
        selected = arms.get(f"duck{duck_threads}") if duck_threads else None
        one = arms.get("duck1")
        requests = (selected or {}).get("requests")
        row = {"q": number,
               "dynamic": seconds(dynamic), "recorded": seconds(recorded),
               "dynamic_status": status_word(dynamic), "recorded_status": status_word(recorded),
               "digest_match": result_match(dynamic, recorded),
               "recorded_sql_match": source_match(dynamic, recorded),
               "duck_one_thread_sql_match": source_match(dynamic, one),
               "plan_dynamic_catalog": plan_requests(dynamic)[0], "plan_dynamic_object": plan_requests(dynamic)[1],
               "plan_recorded_catalog": plan_requests(recorded)[0], "plan_recorded_object": plan_requests(recorded)[1],
               "requests_dynamic": execution_requests(dynamic), "requests_recorded": execution_requests(recorded),
               "bytes_dynamic": execution_bytes(dynamic),
               "server_requests_dynamic": execution_requests(dynamic, "server_origin"),
               "server_requests_recorded": execution_requests(recorded, "server_origin"),
               "server_bytes_dynamic": execution_bytes(dynamic, "server_origin"),
               "planning_ms_dynamic": planning_ms(dynamic), "planning_ms_recorded": planning_ms(recorded),
               "fresh_dynamic": None, "fresh_recorded": None,
               "fresh_dynamic_status": "absent", "fresh_recorded_status": "absent",
               "duck_threads": duck_threads, "duck": seconds(selected), "duck_one_thread": seconds(one),
               "duck_requests": duck_gets(requests), "duck_list": (requests or {}).get("list"),
               "duck_status": status_word(selected), "pg_duck_match": result_match(dynamic, selected),
               "duck_sql_match": source_match(dynamic, selected), "duck_one_match": result_match(dynamic, one),
               "diagnostic": None}
        if pair_fresh and number in pair_fresh:
            row["fresh_dynamic"] = seconds(pair_fresh[number].get(DYNAMIC))
            row["fresh_recorded"] = seconds(pair_fresh[number].get(RECORDED))
            row["fresh_dynamic_status"] = status_word(pair_fresh[number].get(DYNAMIC))
            row["fresh_recorded_status"] = status_word(pair_fresh[number].get(RECORDED))
        labels = attribution(dynamic, recorded, selected)
        row["attribution"] = "; ".join(f"{name} ({why})" if why else name for name, why in labels)
        if diagnostic and number in diagnostic and isinstance(diagnostic[number].get(DYNAMIC), dict):
            off = diagnostic[number][DYNAMIC]
            row["diagnostic"] = f"{status_word(off)} {as_text(seconds(off))}".strip()
        rows.append(row)
    return rows


def geomean(values):
    values = [v for v in values if v and v > 0]
    return round(math.exp(statistics.fmean(math.log(v) for v in values)), 3) if values else None


def summarize(rows):
    def done(key):
        return [r for r in rows if r[key] is not None]

    out = {"queries": len(rows),
           "dynamic_ok": len(done("dynamic")), "recorded_ok": len(done("recorded")),
           "fresh_dynamic_ok": len(done("fresh_dynamic")), "fresh_recorded_ok": len(done("fresh_recorded")),
           "duck_ok": len(done("duck"))}
    for key in ("dynamic", "recorded", "fresh_dynamic", "fresh_recorded", "duck", "duck_one_thread"):
        out[f"{key}_median_s"] = statistics.median(r[key] for r in done(key)) if done(key) else None
        out[f"{key}_total_s"] = round(sum(r[key] for r in done(key)), 1) if done(key) else None
    both = [r for r in done("dynamic") if r["recorded"] is not None and r["digest_match"]]
    out["recorded_over_dynamic_geomean"] = geomean(ratio(r["recorded"], r["dynamic"]) for r in both)
    for key, other in (("dynamic", "recorded"), ("recorded", "dynamic")):
        out[f"{key}_total_s_where_both"] = round(sum(r[key] for r in both), 1) if both else None
        out[f"{key}_only"] = sorted(r["q"] for r in done(key) if r[other] is None)
    out["neither"] = sorted(r["q"] for r in rows if r["dynamic"] is None and r["recorded"] is None)
    out["digest_mismatch"] = sorted(r["q"] for r in rows if r["digest_match"] is False)
    timed = [r for r in done("dynamic") if r["duck"] is not None]
    versus = [r for r in timed if r["pg_duck_match"]]
    out["duck_threads"] = rows[0]["duck_threads"] if rows else None
    out["duck_timed_pairs"] = len(timed)
    out["duck_matching_pairs"] = len(versus)
    for key in ("recorded", "duck", "duck_one_thread"):
        pairs = [r for r in done("dynamic") if r[key] is not None]
        for suffix, value in (("conflicts", False), ("unverified", None)):
            out[f"{key}_sql_{suffix}"] = [r["q"] for r in pairs if r[f"{key}_sql_match"] is value]
    out["dynamic_over_duck_geomean"] = geomean(ratio(r["dynamic"], r["duck"]) for r in versus)
    out["dynamic_over_duck_one_thread_geomean"] = geomean(
        ratio(r["dynamic"], r["duck_one_thread"]) for r in rows if r["duck_one_match"])
    gaps = sorted(((r["dynamic"] / r["duck"], r["q"]) for r in versus
                   if r["dynamic"] > 0 and r["duck"] > 0), reverse=True)
    out["top_gaps"] = [[round(x, 1), q] for x, q in gaps[:15]]
    out["pg_duck_digest_mismatch"] = sorted(r["q"] for r in rows if r["pg_duck_match"] is False)
    out["pg_duck_digest_compared"] = sum(1 for r in rows if r["pg_duck_match"] is not None)
    for key in ("requests_dynamic", "requests_recorded", "duck_requests", "bytes_dynamic",
                "server_requests_dynamic", "server_requests_recorded", "server_bytes_dynamic"):
        observed = done(key)
        out[f"{key}_total"] = round(sum(r[key] for r in observed), 1) if observed else None
        out[f"{key}_observed"] = len(observed)
    out["labels"] = {}
    for r in rows:
        for label in r["attribution"].split("; "):
            name = label.split(" (")[0]
            if name:
                out["labels"][name] = out["labels"].get(name, 0) + 1
    return out


def as_text(value, digits=2):
    return "—" if value is None else f"{value:.{digits}f}"


def timed(value, status):
    return as_text(value) if value is not None else status


def table(rows):
    head = ("| q | dynamic s | recorded s | rec/dyn | plan cat/obj dyn | plan cat/obj rec | leader req dyn | leader req rec "
            "| leader MiB dyn | server req dyn | server req rec | server MiB dyn | plan ms dyn/rec | fresh dyn s | fresh rec s | DuckDB s | DuckDB 1 thr s | DuckDB req | PG/Duck "
            "| nestloop off s | attribution |")
    line = "|" + "---|" * 21
    out = [head, line]
    for r in rows:
        out.append(
            f"| {r['q']} | {timed(r['dynamic'], r['dynamic_status'])} | {timed(r['recorded'], r['recorded_status'])} "
            f"| {as_text(ratio(r['recorded'], r['dynamic']) if r['digest_match'] else None)} "
            f"| {as_text(r['plan_dynamic_catalog'], 0)}/{as_text(r['plan_dynamic_object'], 0)} "
            f"| {as_text(r['plan_recorded_catalog'], 0)}/{as_text(r['plan_recorded_object'], 0)} "
            f"| {as_text(r['requests_dynamic'], 1)} | {as_text(r['requests_recorded'], 1)} "
            f"| {as_text(r['bytes_dynamic'] / 2**20 if r['bytes_dynamic'] is not None else None, 1)} "
            f"| {as_text(r['server_requests_dynamic'], 1)} | {as_text(r['server_requests_recorded'], 1)} "
            f"| {as_text(r['server_bytes_dynamic'] / 2**20 if r['server_bytes_dynamic'] is not None else None, 1)} "
            f"| {as_text(r['planning_ms_dynamic'], 1)}/{as_text(r['planning_ms_recorded'], 2)} "
            f"| {timed(r['fresh_dynamic'], r['fresh_dynamic_status'])} "
            f"| {timed(r['fresh_recorded'], r['fresh_recorded_status'])} "
            f"| {timed(r['duck'], r['duck_status'])} | {as_text(r['duck_one_thread'])} | {as_text(r['duck_requests'], 0)} "
            f"| {as_text(ratio(r['dynamic'], r['duck']) if r['pg_duck_match'] else None)} | {r['diagnostic'] or ''} | {r['attribution']} |")
    return "\n".join(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--pair", required=True, type=Path, help="the pair pass on the analyzed database")
    parser.add_argument("--pair-fresh", type=Path, help="the pair pass on the never-analyzed database")
    parser.add_argument("--duckdb", type=Path)
    parser.add_argument("--duck-threads", type=int, help="select one DuckDB width (default highest above one)")
    parser.add_argument("--diagnostic", type=Path, help="the enable_nestloop = off pass")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    if args.duck_threads is not None and args.duck_threads < 1:
        parser.error("--duck-threads must be positive")
    rows = build_rows(read_records(args.pair, expected_pass="pair"),
                      read_records(args.pair_fresh, expected_pass="pair") if args.pair_fresh else None,
                      read_records(args.duckdb) if args.duckdb else None,
                      read_records(args.diagnostic, expected_pass="diagnostic") if args.diagnostic else None,
                      duck_threads=args.duck_threads)
    summary = summarize(rows)
    args.out.write_text("\n".join([
        "# TPC-DS SF10 re-baseline", "",
        "Generated by `scripts/perf/tpcds_rebaseline_report.py`; every number is read from the receipts.", "",
        "Ratios require matching counts and digests. Missing SQL hashes are listed separately. "
        "These are diagnostic comparisons. Confirm inputs, SQL semantics, ordering and budgets before claims. "
        "Server traffic includes the leader. Missing measurements appear as dashes.", "",
        "## Summary", "", "```json", json.dumps(summary, indent=1), "```", "",
        "## Per query", "", table(rows), ""]))
    with open(args.out.with_suffix(".csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
