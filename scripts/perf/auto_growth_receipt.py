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
    # The read-only fixture emits a sparse attempt/status and body-byte lane
    # for each route it observed. Every GET in this workload returns data.
    routes = {"catalog/get": "200", "s3/json/range": "206", "s3/avro/get": "200",
              "s3/parquet/HEAD": "200", "s3/parquet/range": "206"}
    by_route = defaultdict(dict)
    for key, value in wire["counts"].items():
        route, counter = key.rsplit("/", 1)
        check(route in routes, "unexpected route in range-only qualification")
        check(counter in ("attempts", routes[route]), "unsuccessful provider attempt")
        check(type(value) is int and value > 0, "expected positive wire count")
        by_route[route][counter] = value

    bodies = wire["response_body_bytes"]
    check(set(by_route) == set(bodies), "unattributed or missing body counter")
    attempts = 0
    for route, lane in by_route.items():
        count = lane.get("attempts")
        check(count is not None and lane.get(routes[route]) == count, "unmatched wire attempts")
        delivered = bodies[route]
        check(type(delivered) is int, "invalid body bytes")
        if route.endswith("/HEAD"):
            check(delivered == 0, "body bytes on a HEAD response")
        else:
            check(delivered >= count, "missing data for a successful GET")
        if route.startswith("s3/"):
            attempts += count
    check("s3/parquet/range" in by_route, "expected positive timed Parquet reads")
    return attempts, by_route["s3/parquet/range"]["attempts"], bodies["s3/parquet/range"]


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
    # Banked qualifications recorded the old switch. Accept one unambiguous bypass.
    settings = config["settings"]
    cache = {k: settings[k] for k in ("lakehouse.cache_enabled", "lakehouse.cache_max_bytes_kb")
             if k in settings}
    check(cache in ({"lakehouse.cache_enabled": "off"}, {"lakehouse.cache_max_bytes_kb": "0"}),
          "unexpected competing read setting")
    for key in ("lakehouse.read_coalescing", "lakehouse.transport_pool"):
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
