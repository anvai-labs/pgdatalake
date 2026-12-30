"""The catalog requests a statement makes, before and after (spec 23 §4).

An arm is one build of the extension serving one cluster. Per database the
runner opens one backend, the way an application session does, and for each
query:

- ``plan``: the catalog requests of ``EXPLAIN`` alone (the request ledger is
  reset first);
- ``samples``: up to three timed executions (RULES §10), each with the
  catalog requests of the submitted SQL, its own planning included, and the
  digest of its rows.

The backend's first statement is the only one expected to ask for the
catalog's configuration once the backend keeps it, so the order of the
queries is part of the record. ``compare`` merges the files of two arms of
one cluster into one receipt: the totals of configuration and load-table
requests per window, the request counts of each query, and the median and
min–max wall time per arm, with the result digests checked equal.

usage:
  catalog_request_budget.py measure --arm tip --build <sha> \\
      --host <host> --port <port> --database sf10=smoke10 --queries sf10=4,14,72,96 --out tip.json
  catalog_request_budget.py compare tip.json branch.json --out receipt.json
"""

import argparse
from contextlib import closing
import json
import statistics
import sys
import time
from pathlib import Path

PERF = Path(__file__).resolve().parent
QUERIES = PERF / "tpcds" / "queries99"
CATALOG_KEYS = ("catalog_config_gets", "catalog_load_table_gets", "catalog_list_gets")
MAX_SAMPLES = 3   # RULES §10


def query_sql(number, directory=QUERIES):
    path = Path(directory) / f"query{number}.sql"
    text = path.read_text().strip()
    return text[:-1] if text.endswith(";") else text


def catalog_counts(ledger):
    """The catalog request counts of one ledger reading, missing keys as 0."""
    return {key: int(ledger.get(key, 0)) for key in CATALOG_KEYS}


def summarize_samples(samples):
    """Median and min–max wall time, the request counts of every sample, and
    the one digest the samples share (None when they differ)."""
    walls = [sample["wall_s"] for sample in samples]
    # pinned_receipt.result_digest gives [rows, sha256]; JSON makes it a list
    digests = {tuple(sample["digest"]) if isinstance(sample["digest"], list) else sample["digest"]
               for sample in samples}
    return {"median_s": round(statistics.median(walls), 3) if walls else None,
            "range_s": [round(min(walls), 3), round(max(walls), 3)] if walls else None,
            "digest": digests.pop() if len(digests) == 1 else None,
            "samples": len(samples)}


def totals(record):
    """Sum of configuration and load-table requests over every query of an
    arm, for the plan window and for the statement window of every sample."""
    out = {"plan": dict.fromkeys(CATALOG_KEYS, 0), "statement": dict.fromkeys(CATALOG_KEYS, 0),
           "statements": 0}
    for database in record["databases"]:
        for query in database["queries"]:
            for key in CATALOG_KEYS:
                out["plan"][key] += query["plan"][key]
            for sample in query["samples"]:
                out["statements"] += 1
                for key in CATALOG_KEYS:
                    out["statement"][key] += sample["catalog"][key]
    return out


def compare(before, after):
    """One receipt from two arms measured with the same databases, queries
    and sample counts. Raises when they were not, or when a result differs."""
    shape = [(d["label"], [q["query"] for q in d["queries"]]) for d in before["databases"]]
    if shape != [(d["label"], [q["query"] for q in d["queries"]]) for d in after["databases"]]:
        raise ValueError("the two arms measured different databases or queries")
    rows = []
    for db_before, db_after in zip(before["databases"], after["databases"]):
        for q_before, q_after in zip(db_before["queries"], db_after["queries"]):
            s_before, s_after = summarize_samples(q_before["samples"]), summarize_samples(q_after["samples"])
            if s_before["samples"] != s_after["samples"]:
                raise ValueError(f"{db_before['label']} q{q_before['query']}: sample counts differ")
            if s_before["digest"] is None or s_before["digest"] != s_after["digest"]:
                raise ValueError(f"{db_before['label']} q{q_before['query']}: results differ")
            rows.append({"database": db_before["label"], "query": q_before["query"],
                         "before": {"plan": q_before["plan"],
                                    "statement": [s["catalog"] for s in q_before["samples"]],
                                    **{k: s_before[k] for k in ("median_s", "range_s", "samples")}},
                         "after": {"plan": q_after["plan"],
                                   "statement": [s["catalog"] for s in q_after["samples"]],
                                   **{k: s_after[k] for k in ("median_s", "range_s", "samples")}},
                         "digest": list(s_before["digest"]) if isinstance(s_before["digest"], tuple)
                         else s_before["digest"],
                         # equal digests of rows that are all NULL prove little
                         "result_check": ("vacuous" if any(x.get("null_only") for x in
                                                           q_before["samples"] + q_after["samples"])
                                          else "rows")})
    return {"before": {k: before[k] for k in ("arm", "build", "settings")},
            "after": {k: after[k] for k in ("arm", "build", "settings")},
            "totals": {"before": totals(before), "after": totals(after)},
            "queries": rows}


def table(receipt):
    """The receipt as a Markdown table: one row per query, configuration and
    load-table requests of the plan and of the first and later statements."""
    def cell(side):
        plan = side["plan"]
        stmts = side["statement"]
        first = stmts[0] if stmts else dict.fromkeys(CATALOG_KEYS, 0)
        later = stmts[1:]
        later_text = ("/".join(f"{s['catalog_config_gets']}+{s['catalog_load_table_gets']}" for s in later)
                      or "–")
        return (f"{plan['catalog_config_gets']}+{plan['catalog_load_table_gets']}",
                f"{first['catalog_config_gets']}+{first['catalog_load_table_gets']}", later_text,
                f"{side['median_s']} ({side['range_s'][0]}–{side['range_s'][1]})")
    lines = ["| db | q | plan before | plan after | 1st stmt before | 1st stmt after "
             "| later before | later after | s before | s after |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for row in receipt["queries"]:
        b, a = cell(row["before"]), cell(row["after"])
        lines.append(f"| {row['database']} | q{row['query']} | {b[0]} | {a[0]} | {b[1]} | {a[1]} "
                     f"| {b[2]} | {a[2]} | {b[3]} | {a[3]} |")
    t = receipt["totals"]
    for window in ("plan", "statement"):
        lines.append(f"| total | {window} | {t['before'][window]['catalog_config_gets']} config + "
                     f"{t['before'][window]['catalog_load_table_gets']} load | "
                     f"{t['after'][window]['catalog_config_gets']} config + "
                     f"{t['after'][window]['catalog_load_table_gets']} load |  |  |  |  |  |  |")
    return "\n".join(lines)


# ------------------------------------------------------------------ measuring

SETTINGS = ("lakehouse.stats_source", "lakehouse.reuse_scope", "lakehouse.cache_catalog_config",
            "lakehouse.catalog_config_ttl_sec", "lakehouse.catalog_table_ttl_sec",
            "lakehouse.catalog_config_max_age", "lakehouse.catalog_config_ttl",
            "lakehouse.table_max_age", "lakehouse.catalog_concurrency",
            "max_parallel_workers_per_gather", "work_mem", "statement_timeout")


def measure_database(cur, label, database, queries, samples, digest):
    cur.execute("SELECT left(lakehouse.version(), 1)")   # load the library: its hooks plan
    # Read after loading. On a non-preloaded server, pg_settings did not
    # previously include the controls that decide the requests below.
    cur.execute("SELECT name, setting FROM pg_settings WHERE name = ANY(%s) ORDER BY name",
                (list(SETTINGS),))
    record = {"label": label, "database": database, "settings": dict(cur.fetchall()), "queries": []}
    for number in queries:
        text = query_sql(number)
        cur.execute("SELECT lakehouse.request_stats_reset()")
        cur.execute("EXPLAIN " + text)
        cur.fetchall()
        cur.execute("SELECT lakehouse.request_stats()::text")
        plan = catalog_counts(json.loads(cur.fetchone()[0]))
        runs = []
        for _ in range(samples):
            cur.execute("SELECT lakehouse.request_stats_reset()")
            start = time.perf_counter()
            cur.execute(text)
            rows = cur.fetchall()
            wall = time.perf_counter() - start
            cur.execute("SELECT lakehouse.request_stats()::text")
            runs.append({"wall_s": round(wall, 3), "rows": len(rows), "digest": digest(rows),
                         "null_only": all(value is None for row in rows for value in row),
                         "catalog": catalog_counts(json.loads(cur.fetchone()[0]))})
        record["queries"].append({"query": number, "plan": plan, "samples": runs})
        print(f"{label} q{number}: plan {plan['catalog_config_gets']}+{plan['catalog_load_table_gets']}, "
              f"statements " + ", ".join(f"{r['catalog']['catalog_config_gets']}+"
                                         f"{r['catalog']['catalog_load_table_gets']} {r['wall_s']}s"
                                         for r in runs), flush=True)
    return record


def measure(args):
    import psycopg2
    from pinned_receipt import result_digest
    out = {"arm": args.arm, "build": args.build, "settings": {}, "databases": []}
    for spec in args.database:
        label, _, database = spec.partition("=")
        queries = [int(q) for q in args.queries[label].split(",")]
        with closing(psycopg2.connect(dbname=database, host=args.host, port=args.port)) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SELECT set_config('statement_timeout', %s, false)", (f"{args.timeout}s",))
                record = measure_database(cur, label, database, queries, args.samples, result_digest)
        out["settings"][label] = record.pop("settings")
        out["databases"].append(record)
    Path(args.out).write_text(json.dumps(out, indent=1) + "\n")


def parse_queries(values):
    queries = {}
    for value in values:
        label, _, numbers = value.partition("=")
        if not label or not numbers:
            raise argparse.ArgumentTypeError(f"--queries {value!r}: use <label>=<n>[,<n>...]")
        queries[label] = numbers
    return queries


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    m = sub.add_parser("measure")
    m.add_argument("--arm", required=True)
    m.add_argument("--build", required=True, help="the commit the arm's install was built from")
    m.add_argument("--host", required=True)
    m.add_argument("--port", type=int, required=True)
    m.add_argument("--database", action="append", required=True, help="<label>=<database>")
    m.add_argument("--queries", action="append", required=True, help="<label>=<n>[,<n>...]")
    m.add_argument("--samples", type=int, choices=range(1, MAX_SAMPLES + 1), default=MAX_SAMPLES,
                   help="timed executions per query and arm (RULES §10: at most three)")
    m.add_argument("--timeout", type=int, default=600)
    m.add_argument("--out", required=True)
    c = sub.add_parser("compare")
    c.add_argument("before")
    c.add_argument("after")
    c.add_argument("--out", required=True)
    args = parser.parse_args(argv)
    if args.command == "measure":
        args.queries = parse_queries(args.queries)
        missing = [spec.partition("=")[0] for spec in args.database
                   if spec.partition("=")[0] not in args.queries]
        if missing:
            parser.error(f"no --queries for {', '.join(missing)}")
        sys.path.insert(0, str(PERF))
        measure(args)
    else:
        receipt = compare(json.loads(Path(args.before).read_text()),
                          json.loads(Path(args.after).read_text()))
        Path(args.out).write_text(json.dumps(receipt, indent=1) + "\n")
        print(table(receipt))


if __name__ == "__main__":
    main()
