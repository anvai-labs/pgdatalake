"""Offline replay of the December 31 PM14 bridge receipt, including the failed setup."""

import json
from collections import Counter
from datetime import datetime
from itertools import groupby
from math import ceil
from pathlib import Path

from aws_cost import DEFAULT, MARKETS, NS, estimate, positive_int
from parquet_descriptor_summary import FILES_PER_READER, SAME_MODES
from parquet_descriptor_workloads import PINS, ROW_COUNTS, WORKLOADS

ARCHIVE = Path(__file__).with_name("parquet_descriptor_emulator_20261231")
PUT_USD_PER_1000 = 0.005
BUILD = "60afbb2f0fbd73dc9c48f6715d8c4d086b9f66e7a1c3d8da4aae9599e7a132cb"
STARTUP = ["GetCallerIdentity", "CreateBucket", "CreateDatabase"]
PHASES = ("cold", "warm", "loss", "restore", "recover-loss", "warm", "replace", "restore", "recover-replace", "warm")
FAILURES = {"loss": ("DeleteObject", 404, "LD001"), "replace": ("PutObject", 412, "58030")}


def check(actual, expected, label):
    # In particular, a JSON false must not satisfy a zero counter.
    if json.dumps(actual, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError(f"unexpected {label}")


def operations(events):
    return Counter(e["operation"] for e in events)


def payload(events, operation):
    return sum(e["bytes"] for e in events if e["operation"] == operation)


def validate_call(event):
    op = event["operation"]
    service = "s3"
    if op == "GetCallerIdentity":
        service = "sts"
    elif op in ("CreateDatabase", "CreateTable", "GetTable"):
        service = "glue"
    fields = {}
    status = 204 if op == "DeleteObject" else 200
    if op == "PutObject":
        fields["bytes"] = positive_int(event["bytes"], op)
    if op == "GetObject":
        failure = FAILURES.get(event["phase"]) if event["conditional"] else None
        status = failure[1] if failure else 206 if event["range"] else 200
        fields = {
            "conditional": bool(event["conditional"]),
            "range": status != 200,
            "bytes": 0 if failure else positive_int(event["bytes"], op),
        }
    check(
        event,
        dict(
            layout=event["layout"],
            mode=event["mode"],
            phase=event["phase"],
            service=service,
            operation=op,
            status=status,
            retry_attempts=0,
            **fields,
        ),
        op,
    )


def check_reads(phase, reads, reference):
    # Only the cold scan downloads the three metadata objects in full.
    whole = [(conditional, size) for conditional, ranged, size in reads if not ranged]
    check(whole, reference["metadata"] if phase == "cold" else [], "whole-object reads")
    unconditional = [size for conditional, ranged, size in reads if ranged and not conditional]
    if phase == "cold":
        # The archived cold scan read one trailer and seven 16 KiB tails.
        check(unconditional, [1, 1, 8] + [16384] * (FILES_PER_READER - 1), "cold ranges")
    elif phase.startswith("recover-"):
        # Reopening the restored file repeats conditional ranges from the cold scan.
        check(unconditional, [1, 1, 1, 8], "unconditional recovery reads")
        ranges = [size for conditional, _, size in reads if conditional and size > 1]
        cold = [size for conditional, _, size in reference[0] if conditional]
        if not ranges or Counter(ranges) - Counter(cold):
            raise ValueError("unexpected conditional recovery reads")
        check(ranges, reference.setdefault("recovery", ranges), "recovery parity")


def series(layout, mode, phases, scans, reference):
    """Consume exactly one group of calls per phase, even for repeated warm scans."""
    hits = 0
    count = 0
    for turn, phase in enumerate(PHASES):
        scope = {"layout": layout, "mode": mode, "phase": phase}
        key, events = next(phases)
        check(key, scope, "API sequence")
        group = list(events)
        # Arrival order of parallel ranges can differ. Their byte counts
        # and conditional flags must still agree with the off arm.
        reads = sorted((e["conditional"], e["range"], e["bytes"]) for e in group if e["operation"] == "GetObject")
        check(reads, reference.setdefault(turn, reads), "range parity")
        for event in group:
            if event["operation"] == "PutObject":
                check(event["bytes"], reference.setdefault("mutation", event["bytes"]), "restore length")
        ops = [e["operation"] for e in group]
        count += ops.count("GetObject")
        if phase == "restore":
            check(ops, ["PutObject"], phase)
        elif phase in FAILURES:
            mutation, status, state = FAILURES[phase]
            check(ops, ["GetObject", "GetObject", mutation, "GetObject"], phase)
            check(group[-1]["status"], status, phase)
            check(reads, [(False, True, 1), (False, True, 1), (True, True, 0)], phase)
            check(next(scans), dict(scope, sqlstate=state, status=status), "mandatory failure")
        else:
            lookups = [] if phase == "warm" else ["GetTable"]
            gets = group[len(lookups) :]
            check(ops, lookups + ["GetObject"] * len(gets), phase)
            check_reads(phase, reads, reference)
            probes = sum(e["conditional"] and e["range"] and e["bytes"] == 1 for e in gets)
            wanted = {"cold": 0, "warm": FILES_PER_READER}.get(phase, FILES_PER_READER - 1)
            check(probes, wanted, "validation count")
            if phase == "warm":
                check([e["bytes"] for e in gets], [1] * (FILES_PER_READER + 2), "warm reads")
            if mode in ("footer", "full") and phase != "cold":
                hits += FILES_PER_READER
            check(
                next(scans),
                dict(
                    scope,
                    rows=ROW_COUNTS[layout],
                    requests=len(gets),
                    body_bytes=payload(gets, "GetObject"),
                    probes=probes,
                    build=BUILD,
                    source=PINS[layout],
                    hits=hits,
                ),
                "scan",
            )
    return count


def validate_pass(calls, scans, blocks):
    phases = groupby(calls, key=lambda e: {k: e[k] for k in ("layout", "mode", "phase")})
    scans, blocks = iter(scans), iter(blocks)
    for layout in WORKLOADS:
        key, group = next(phases)
        check(key, {"layout": "setup", "mode": "setup", "phase": "setup"}, "setup")
        startup = STARTUP if layout == WORKLOADS[0] else []
        setup = list(group)
        uploads = ["PutObject"] * (3 + FILES_PER_READER)
        check([e["operation"] for e in setup], startup + uploads + ["CreateTable"], "setup")
        metadata = setup[len(startup) : len(startup) + 3]
        reference = {"metadata": sorted((False, e["bytes"]) for e in metadata)}
        for mode in SAME_MODES:
            gets = series(layout, mode, phases, scans, reference)
            block = next(blocks)
            check(
                block,
                {
                    "q": layout,
                    "arm": mode,
                    "phase": "series",
                    "status": "ok",
                    "basis": "proxy",
                    "elapsed_ns": positive_int(block["elapsed_ns"], "duration"),
                    "get": gets,
                    "head": 0,
                    "listing": 0,
                },
                "cost block",
            )
            block["list"] = block.pop("listing")
        if reference["mutation"] not in [e["bytes"] for e in setup[-1 - FILES_PER_READER : -1]]:
            raise ValueError("restored length absent from setup")
        check(next(scans), {"layout": layout, "glue_lookups": 3 * len(SAME_MODES)}, "Glue lookups")
    if list(phases) or list(scans) or list(blocks):
        raise ValueError("extra archive entries")


def replay(root=ARCHIVE):
    def read(path):
        return [json.loads(line) for line in (root / path).read_text().splitlines()]

    def stamp(path):
        return (root / path).read_text().strip()

    first = read("pass1/api.jsonl")
    calls = read("pass2/api.jsonl")
    failed, success = [json.loads((root / name / "launch.json").read_text()) for name in ("pass1", "pass2")]
    check(first, calls[:3], "failed setup")
    check((failed["blocks"], read("pass1/queries.jsonl")), ([], []), "failed setup")
    if len(calls) != 899:
        raise ValueError("unexpected API count")
    try:
        for event in calls:
            validate_call(event)
        validate_pass(calls, read("pass2/queries.jsonl"), success["blocks"])
    except (KeyError, TypeError, StopIteration) as error:
        raise ValueError("incomplete emulator receipt") from error

    stamps = [stamp(path) for path in ("start", "pass2/start", "end")]
    check(
        stamps, ["2026-12-31T05:56:32Z", "2026-12-31T05:56:54Z", "2026-12-31T05:57:15.310831382Z"], "reserved interval"
    )
    check(stamp("pass1/start"), stamps[0], "setup start")
    check(stamp("pass2/end"), stamps[2].split(".")[0] + "Z", "completion")
    start, retry, end = [datetime.fromisoformat(t[:-1][:26]) for t in stamps]
    # The first UTC stamp is truncated to the second. Include the failed
    # pass and repair gap, round outward and apply the minimum once.
    upper = ceil((end - start).total_seconds())
    for launch, limit in ((failed, retry - start), (success, end - retry)):
        ns = positive_int(launch["measured_ns"], "pass duration")
        check(launch, {"measured_ns": ns, "blocks": launch["blocks"]}, "launch")
        if sum(b["elapsed_ns"] for b in launch["blocks"]) > ns or ns > limit.total_seconds() * NS:
            raise ValueError("inconsistent pass duration")
    base = estimate(upper * NS, success["blocks"])
    result = price(first + calls, failed, success, upper, base)
    check(result, json.loads((root / "bill.json").read_text()), "modeled bill")
    return result


def price(events, failed, success, upper, base):
    # The first upload returned before the meter failed reading its length.
    # Charge it separately. No status or byte count was recorded.
    ops = operations(events)
    ops["PutObject"] += 1
    modes = {}
    for mode in SAME_MODES:
        arm = [e for e in events if e["mode"] == mode]
        count = operations(arm)
        charges = count["GetObject"] * DEFAULT["get_head_usd_per_1000"] + count["PutObject"] * PUT_USD_PER_1000
        modes[mode] = {
            "operations": count,
            "download_bytes": payload(arm, "GetObject"),
            "s3_request_usd": round(charges / 1000, 10),
        }
    put = ops["PutObject"] * PUT_USD_PER_1000 / 1000
    glue = sum(ops[k] for k in ("GetTable", "CreateDatabase", "CreateTable"))

    def totals(catalog):
        return {m: round(base[m]["subtotal_usd"] + put + catalog, 10) for m in MARKETS}

    return {
        "scope": "Local bridged SF10 qualification only. No AWS deployment or invoice.",
        "build": BUILD,
        "emulator": "1.0.580",
        "api_calls_logged": len(events),
        "additional_completed_upload_before_meter_failed": 1,
        "operations": ops,
        "get_http_status": Counter(str(e["status"]) for e in events if e["operation"] == "GetObject"),
        "modes_excluding_setup": modes,
        "s3_get_payload_bytes": payload(events, "GetObject"),
        "successful_pass_upload_bytes": payload(events, "PutObject"),
        "full_interval_seconds_rounded_up": upper,
        "failed_pass_ns": failed["measured_ns"],
        "complete_pass_ns": success["measured_ns"],
        "get_usd": base["s3_requests_usd"],
        "put_usd": round(put, 10),
        "s3_request_usd": round(base["s3_requests_usd"] + put, 10),
        "glue_requests": glue,
        "glue_with_monthly_allowance_usd": 0,
        "glue_if_allowance_exhausted_usd": glue / 1e6,
        "with_glue_allowance_usd": totals(0),
        "without_glue_allowance_usd": totals(glue / 1e6),
        "compute_os_and_get_reference": dict(base, shape_basis="reference_only"),
        "exclusions": [
            "Object storage duration and footprint",
            "External transfer, taxes, logging, control plane and encryption",
            "Other local checks and unmetered previous emulator runs",
        ],
    }


if __name__ == "__main__":
    print(json.dumps(replay(), indent=2))
