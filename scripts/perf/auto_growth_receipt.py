"""Export matched window-mode observations and compare three query preferences offline."""

import argparse
import hashlib
import json
import math
import re
from collections import defaultdict
from pathlib import Path
from statistics import mean, median
from uuid import UUID

from read_policy_preference import Candidate, S3_ATTEMPTS, select_policy


MODES = ("off", "on", "auto")
PREFERENCES = {"cost": -1, "balanced": 0, "latency": 1}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def wire_values(wire):
    counts = wire["counts"]
    attempts = 0
    statuses = {}
    for key, count in counts.items():
        check(type(count) is int and count >= 0, "invalid wire count")
        route, suffix = key.rsplit("/", 1)
        method = route.rsplit("/", 1)[-1]
        is_s3 = route.startswith("s3/")
        check((is_s3 and method in ("get", "HEAD", "range")) or route == "catalog/get",
              "unexpected route in read-only qualification")
        check(route != "s3/parquet/get", "whole Parquet response in range-only qualification")
        success = "206" if method == "range" else "200"
        check(suffix in ("attempts", success), "unsuccessful provider attempt")
        statuses.setdefault(route, {})[suffix] = count
        if suffix == "attempts" and is_s3:
            attempts += count
    for route, lane in statuses.items():
        success = "206" if route.endswith("/range") else "200"
        check("attempts" in lane and lane.get(success) == lane["attempts"], "unmatched wire attempts")
    for route, delivered in wire["response_body_bytes"].items():
        check(route in statuses and type(delivered) is int and delivered >= 0,
              "unattributed or invalid response bytes")
        if route.endswith("/HEAD"):
            check(delivered == 0, "body bytes on a HEAD response")
    ranges = counts.get("s3/parquet/range/attempts", 0)
    size = wire["response_body_bytes"].get("s3/parquet/range", 0)
    check(type(size) is int and size > 0 and ranges > 0, "expected positive timed Parquet reads")
    return attempts, ranges, size


def compare_arms(samples, *, pairs, row_count, digest):
    check(type(pairs) is int and pairs >= 3, "need at least three pairs")
    check(type(row_count) is int and row_count >= 0 and re.fullmatch("[0-9a-f]{64}", digest),
          "invalid independent oracle")
    by_mode = {mode: {} for mode in MODES}
    for sample in samples:
        mode, pair = sample["growth"], sample["pair"]
        check(mode in by_mode and type(pair) is int and 1 <= pair <= pairs
              and pair not in by_mode[mode], "unexpected or duplicate (mode,pair)")
        check(type(sample["row_count"]) is int and sample["row_count"] == row_count
              and sample["sha256"] == digest, "result differs from the independent oracle")
        seconds = sample["elapsed_seconds"]
        check(type(seconds) in (float, int) and math.isfinite(seconds) and seconds > 0,
              "invalid elapsed time")
        by_mode[mode][pair] = (seconds, *wire_values(sample["wire"]))

    candidates, modes = [], {}
    for mode, items in by_mode.items():
        check(len(items) == pairs, f"{mode}: incomplete matched pairs")
        seconds, attempts, ranges, sizes = zip(*(items[i] for i in range(1, pairs + 1)))
        modes[mode] = {"seconds": list(seconds), "s3_attempts": list(attempts),
                       "parquet_ranges": list(ranges), "parquet_bytes": list(sizes)}
        candidates.append(Candidate(mode, median(seconds), mean(attempts), S3_ATTEMPTS))
    return {"modes": modes, "choice": {
        key: select_policy(candidates, baseline="off", preference=p).candidate.name
        for key, p in PREFERENCES.items()
    }}


def pin(value):
    check(isinstance(value, str) and re.fullmatch(r"0|-?[1-9][0-9]{0,18}", value)
          and -(2**63) <= int(value) < 2**63, "expected a canonical snapshot ID")
    return value


def summarize(events):
    configs = [event for event in events if event["kind"] == "config"]
    check(len(configs) == 1, "expected one native qualification run")
    config = configs[0]
    for key in ("sql_sha256", "module_sha256", "build_source_file_manifest_sha256"):
        check(re.fullmatch("[0-9a-f]{64}", config[key]), f"invalid {key}")
    check(config["default_growth"] == "off" and sorted(config["modes"]) == sorted(MODES)
          and sorted(config["layouts"]) == ["compact", "uncompact"], "unexpected run settings")
    for key in ("lakehouse.read_coalescing", "lakehouse.cache_enabled", "lakehouse.transport_pool"):
        check(config["settings"].get(key) == "off", "unexpected competing read setting")
    guarded_sql = Path(__file__).with_name("compaction") / "guarded-q9.sql"
    check(config["sql_sha256"] == hashlib.sha256(guarded_sql.read_bytes()).hexdigest(),
          "qualification SQL differs from the guarded workload")
    oracle_sql = Path(__file__).with_name("tpcds") / "queries" / "query9.sql"
    oracle_sql_sha256 = hashlib.sha256(oracle_sql.read_bytes()).hexdigest()
    pins, samples = {}, defaultdict(list)
    for event in events:
        if event["kind"] == "pins":
            scale = event["scale"]
            check(scale not in pins, "duplicate scale binding")
            pins[scale] = event
        elif event["kind"] == "sample":
            check(event["backend_pid"] == config["backend_pid"], "timed sample backend changed")
            samples[event["scale"], event["layout"]].append(event)
    expected = {(scale, layout) for scale in (1, 10) for layout in ("compact", "uncompact")}
    check(set(samples) == expected and set(pins) == {1, 10}, "missing or unexpected scale/layout")
    cells = []
    for scale, layout in sorted(expected):
        observation = pins[scale]
        fact, reason, oracle = observation["fact"], observation["reason"], observation["oracle"]
        check(oracle["sql_sha256"] == oracle_sql_sha256, "qualification oracle SQL changed")
        stats = compare_arms(samples[scale, layout], pairs=config["pairs"],
                             row_count=oracle["rows"], digest=oracle["sha256"])
        cells.append({"scale": scale, "layout": layout,
                      "fact_uuid": str(UUID(fact["uuid"])), "fact_pin": pin(fact[layout]["pin"]),
                      "reason_uuid": str(UUID(reason["uuid"])), "reason_pin": pin(reason["pin"]),
                      "oracle_sql_sha256": oracle["sql_sha256"],
                      "data_files": fact[layout]["data_file_count"],
                      "file_bytes": fact[layout]["data_file_bytes"], "rows": fact[layout]["rows"],
                      "result_rows": oracle["rows"], "result_sha256": oracle["sha256"], **stats})
    return {"version": 1, "configuration": {k: config[k] for k in
            ("engine", "backend_pid", "module_sha256", "build_source_file_manifest_sha256",
             "sql_sha256", "settings", "pairs", "provider", "cpu_affinity", "fixture_tcp_nodelay",
             "provider_caches", "cold_scope")},
            "latency_metric": "median client completion seconds",
            "cost_proxy": "mean query S3 GET and HEAD attempts per execution",
            "cells": cells}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipt", type=Path, help="one guarded-q9 native qualification NDJSON")
    args = parser.parse_args()
    try:
        raw = args.receipt.read_bytes()
        result = summarize([json.loads(line) for line in raw.splitlines()])
        result["input_sha256"] = hashlib.sha256(raw).hexdigest()
    except (ValueError, OSError, KeyError, TypeError) as error:
        parser.exit(1, f"invalid qualification receipt: {error}\n")
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
