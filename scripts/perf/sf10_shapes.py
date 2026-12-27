"""Index the 103 statements and replay two pinned SF10 plan families offline."""
import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path
import zipfile

from grouped_cte import walk
from tpcds_sweep import query_texts

HERE = Path(__file__).resolve().parent
FIXTURES = HERE.parents[1] / "specs/lakehouse/modules/fixtures"
REPLAY = FIXTURES / "tpcds-join-cardinality/scale-plan-replay.zip"
ESTIMATES = FIXTURES / "shadow-integer-join.json"
# This receipt names the exact replay archive, including the event/node layout.
ESTIMATE_SHA = "d93bc9feaeef8575a24dffe43b95efbeba58c505e57d07e1946afddb2bfc2d7c"


def plan_features(plan):
    """Ordered tree in preorder with child counts. Omit names, literals and actuals."""
    return [dict(op="scan" if n["Node Type"] == "Foreign Scan" else n["Node Type"],
                 children=len(n.get("Plans", ())), filtered="Filter" in n,
                 role=n.get("Parent Relationship"), join=n.get("Join Type"),
                 parallel=n.get("Parallel Aware", False),
                 rows=n["Plan Rows"], width=n["Plan Width"], cost=n["Total Cost"])
            for n in walk(plan)]


def shape(plan):
    features = plan_features(plan)
    topology = [[f[k] for k in ("op", "children", "filtered", "role", "join", "parallel")]
                for f in features]
    return dict(features=features, shape=sha256(json.dumps(topology).encode()).hexdigest())


def analysis(record, entry, arm, *, planning=False):
    """Separate planning features, ANALYZE labels and timed samples."""
    if arm not in entry:
        return dict(status="missing")
    sample = entry[arm]
    if entry.get("pair") == "DIGEST_MISMATCH" or sample["status"] != "ok":
        return dict(status="excluded")
    if planning and not sample.get("document"):
        return dict(status="no_document")
    if sample["sql_sha256"] != record["sql_sha256"]:
        raise ValueError("sweep SQL mismatch")
    if planning:
        root, = sample["document"]
        return dict(status="captured", **shape(root["Plan"]))
    document = sample.get("analyze", {}).get("document")
    if not document:
        return dict(status="no_document")
    root, = document
    plan = root["Plan"]
    labels = [dict(rows_per_loop=n.get("Actual Rows"), loops=n.get("Actual Loops"))
              for n in walk(plan)]
    return dict(status="captured", labels=labels, **shape(plan))


def totals(origins):
    return dict(requests=sum(o[k + "_gets"] for o in origins
                             for k in ("head", "whole", "range", "stream")),
                body_bytes=sum(o[k + "_bytes"] for o in origins
                               for k in ("whole", "range", "stream")))


def error(estimate, actual):
    if estimate is None or estimate <= 0 or actual <= 0:
        return None
    return max(estimate / actual, actual / estimate)


def pair_errors(nodes, rows, estimates):
    """Match only the archived direct probe = hashed date key joins."""
    edges = []
    for estimate in estimates:
        fact = estimate["fact"]
        matches = []
        for i, row in rows.items():
            if row["kind"] != "hash_join":
                continue
            probe, build = nodes[row["outer_node"]], rows[row["inner_node"]]
            if probe.get("Relation Name") != fact or build["kind"] != "hash_build":
                continue
            dim = nodes[build["outer_node"]]
            cond = f'({probe["Alias"]}.{estimate["field"]} = {dim["Alias"]}.d_date_sk)'
            if dim["Relation Name"] == "date_dim" and nodes[i]["Hash Cond"] == cond:
                matches.append(row)
        row, = matches
        actual = row["actual_rows"]
        if row["actual_loops"] != 1 or actual != estimate["held_out_pairs"]:
            raise ValueError("unmatched pair label")
        host, shadow = row["estimated_rows_per_loop"], estimate["shadow_rows"]
        edges.append(dict(node=row["node"], host=host, shadow=shadow, actual=actual,
                          host_error=error(host, actual), shadow_error=error(shadow, actual)))
    return edges


def compare(run, pins, diagnostic, control):
    plan = run["plan"]["Plan"]
    nodes = list(walk(plan))
    files = {i: pins[n["Relation Name"]]["file_count"] for i, n in enumerate(nodes)
             if n["Node Type"] == "Foreign Scan"}
    out = dict(status=run["status"], **shape(plan),
               one_pass_files=sum(files.values()), origin=totals([run["origin"]]),
               edges=None, probe=None, observed=None)
    if run["status"] == "timeout":
        return out
    event = run["reader_event"]
    if event["scans_truncated"] or event["plan_rows_truncated"] or event["coverage"]["parallel_plan"]:
        raise ValueError("incomplete serial coverage")
    # Only the locked plans below use this mapping from preorder to node ID.
    rows = {r["node"]: r for r in event["plan_rows"]}
    scans = event["scans"]
    if {s["node"]: s["files"]["tasks"] for s in scans} != files:
        raise ValueError("scan inventory mismatch")
    out["observed"] = dict(
        opens=sum(s["files"]["opened"] for s in scans),
        groups=sum(s["groups"]["examined"] for s in scans),
        scan_loops=sum(rows[i]["actual_loops"] for i in files),
        buffer_loops=sum(r["actual_loops"] for r in rows.values() if r["kind"] == "material"),
        projections=[dict(node=s["node"], fields=s["projected_fields"]) for s in scans])
    if control:
        matched = [e for e in diagnostic["estimates"] if e["query"] == run["query"]]
        out["edges"] = pair_errors(nodes, rows, matched)
        out["probe"] = totals([a["origin"] for a in diagnostic["build_acquisitions"]
                               if a["query"] == run["query"]])
    return out


def inventory():
    statements = query_texts(HERE / "tpcds/queries99")
    with (FIXTURES / "sf10-gap/cohorts.csv").open() as stream:
        sweep = list(csv.DictReader(stream))
    if list(statements) != list(range(1, 104)) or [int(r["q"]) for r in sweep] != list(statements):
        raise ValueError("incomplete statement inventory")
    records = {}
    for row in sweep:
        i = int(row["q"])
        template = i - sum(i >= second for second in (15, 25, 27, 43))
        records[i] = dict(version=1, ordinal=i, template=template, holdout=i in (54, 68),
                          sql_sha256=sha256(statements[i].encode()).hexdigest(),
                          sweep_status=row["pg_status"], runs={})

    data = ESTIMATES.read_bytes()
    receipt = json.loads(data)
    if (sha256(data).hexdigest() != ESTIMATE_SHA
            or sha256(REPLAY.read_bytes()).hexdigest() != receipt["original_receipt_sha256"]):
        raise ValueError("unrecognized evidence")
    diagnostic = receipt["scales"]["sf10"]
    with zipfile.ZipFile(REPLAY) as archive:
        pins = json.loads(archive.read("manifest.json"))["scales"]["sf10"]["pins"]
        if pins != diagnostic["pins"]:
            raise ValueError("snapshot mismatch")
        runs = list(map(json.loads, archive.read("sf10/executions.jsonl").splitlines()))
        mixed = json.loads(archive.read("sf10/smoke-q28.json"))
        runs.append(dict(mixed, query=28, arm="mixed"))
    for run in runs:
        record = records[run["query"]]
        if record["sql_sha256"] != run["sql_sha256"]:
            raise ValueError("SQL mismatch")
        arm = run["arm"]
        record["runs"][arm] = compare(run, pins, diagnostic, arm == "hash_control")
    return list(records.values())


def attach(records, data, arm):
    sweep = json.loads(data)
    receipt = sweep["receipt"]
    if receipt["pass"] not in ("plan", "pair", "diagnostic") or arm not in receipt["arms"]:
        raise ValueError("expected a plan, pair or diagnostic sweep with the named arm")
    planning = receipt["pass"] == "plan"
    digest = sha256(data).hexdigest()
    for record in records:
        entry = sweep["queries"].get(str(record["ordinal"]), {})
        result = analysis(record, entry, arm, planning=planning)
        record["planning" if planning else "analysis"] = dict(
            receipt_sha256=digest, arm=arm, **result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sweep", type=Path, help="private tpcds_sweep receipt with --capture-plan")
    parser.add_argument("--arm", help="arm in that receipt")
    args = parser.parse_args()
    if (args.sweep is None) != (args.arm is None):
        parser.error("supply both --sweep and --arm")
    index = inventory()
    if args.sweep:
        attach(index, args.sweep.read_bytes(), args.arm)
    for record in index:
        print(json.dumps(record, sort_keys=True, allow_nan=False))
