"""Check one predeclared, serial SF10 q35 validation sample offline.

Only the data range stream is in scope. The caller collects the planned
demands independently of both the SQL ledger and the provider trace.
See q35_layouts.md for the evidence boundaries.
"""
import argparse
from bisect import bisect_right
import hashlib
import json
from pathlib import Path
import re

from tpcds_sweep import DELIVERY_KEYS

PROFILE = "q35-validated-ranges-v1"


def oracle():
    receipt = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures/q35-reuse-defaults-sf10.json"
    expected = json.loads(receipt.read_text())["oracle"]["queries"]["query35"]
    sql = Path(__file__).resolve().parent / "tpcds/queries99/query35.sql"
    require(hashlib.sha256(sql.read_bytes()).hexdigest() == expected["sql_sha256"])
    return expected


def require(condition):
    if not condition:
        raise ValueError("inconsistent range evidence")


def fingerprint(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value)


def integer(value):
    return type(value) is int and 0 <= value < 2**63


def exact(actual, expected):
    # JSON equality must distinguish true, 1 and 1.0.
    require(json.dumps(actual, sort_keys=True, allow_nan=False) == json.dumps(expected, sort_keys=True))


def interval(span, length):
    require(isinstance(span, list) and len(span) == 2)
    start, size = span
    require(integer(start) and integer(size) and size > 0 and start + size <= length)
    return start, start + size


def expected_attempt(index, opened, start, size):
    return dict(handle=index, method="GET", object=opened["object"], condition=opened["generation"],
                generation=opened["generation"], status=206, start=start, size=size,
                total=opened["length"], body_bytes=size)


def verify(plan, sample, provider):
    """Rebuild both ledgers from independently fixed demands and coverage."""
    try:
        return reconcile(plan, sample, provider)
    except (KeyError, TypeError, IndexError) as exc:
        raise ValueError("incomplete range evidence") from exc


def reconcile(plan, sample, provider):
    common = {"profile", "run", "owner", "configuration"}
    require(set(plan) == common | {"opens"})
    require(set(sample) == common | {"result", "tiers", "observed", "origin", "delivery_v1"})
    require(set(provider) == {"profile", "run", "attempts"})
    for record in (plan, sample, provider):
        require(record["profile"] == PROFILE and record["run"] == plan["run"])
    for name in ("run", "owner", "configuration"):
        require(fingerprint(plan[name]) and sample[name] == plan[name])
    exact(sample["result"], oracle())
    opens = plan["opens"]
    sources = sample["tiers"]
    require(isinstance(opens, list) and opens and isinstance(sources, list))
    exact(sample["observed"], [{key: opened[key] for key in ("object", "generation", "length", "spans")}
                               for opened in opens])
    delivery = dict.fromkeys(DELIVERY_KEYS, 0)
    attempts = []
    demand = 0
    inventory = {}
    for i, (opened, tiers) in enumerate(zip(opens, sources, strict=True)):
        require(set(opened) == {"length", "object", "generation", "spans", "retained"})
        length = opened["length"]
        obj = opened["object"]
        identity = (opened["generation"], length)
        require(fingerprint(obj) and fingerprint(identity[0]) and integer(length) and length > 0)
        spans, retained = opened["spans"], opened["retained"]
        require(isinstance(spans, list) and spans and isinstance(tiers, list))
        require(isinstance(retained, list))
        # Prewarm supplies sorted, maximal half-open intervals. The
        # caller cannot classify a partial overlap as a retained hit.
        extents = [interval(pair, length) for pair in retained]
        require(all(a[1] < b[0] for a, b in zip(extents, extents[1:])))
        evidence = (identity, extents)
        require(inventory.setdefault(obj, evidence) == evidence)
        if extents:
            attempts.append(expected_attempt(i, opened, 0, 1))
            delivery["validation_probes"] += 1
            delivery["validated_objects"] += 1
        for span, tier in zip(spans, tiers, strict=True):
            start, end = interval(span, length)
            size = end - start
            demand += size
            at = bisect_right(extents, (start, length)) - 1
            if at >= 0 and end <= extents[at][1]:
                require(tier in ("memory", "disk"))
                delivery[tier + "_hits"] += 1
                delivery[tier + "_bytes"] += size
            else:
                require(tier == "origin")
                attempts.append(expected_attempt(i, opened, start, size))
    served = delivery["memory_bytes"] + delivery["disk_bytes"]
    require(served > 0)
    exact(provider["attempts"], attempts)
    require(all(count < 2**64 for count in delivery.values()))
    exact(sample["delivery_v1"], delivery)
    origin = dict(range_gets=len(attempts), range_bytes=sum(event["body_bytes"] for event in attempts))
    require(all(integer(count) for count in origin.values()))
    exact(sample["origin"], origin)
    probes = delivery["validation_probes"]
    return dict(profile=PROFILE, opens=len(opens), probes=probes, misses=len(attempts)-probes,
                demand_bytes=demand, cache_served_bytes=served, **origin)


def fields(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, choices=[PROFILE])
    parser.add_argument("--plan-sha256", required=True, help="Frozen before the warm statement")
    for name in ("plan", "sample", "provider"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        raw = args.plan.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == args.plan_sha256)
        report = verify(*(json.loads(data, object_pairs_hook=fields)
                          for data in (raw, args.sample.read_bytes(), args.provider.read_bytes())))
    except (OSError, ValueError):
        parser.error("incomplete or inconsistent range evidence")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
