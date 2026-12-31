"""Tabulate complete cold/warm workloads and their untimed descriptor checks."""
import csv
import json
import math
import re
from statistics import median
import sys

from parquet_descriptor_workloads import PINS, ROW_COUNTS, WORKLOADS

LAYOUTS = ("sorted", "overlap", "pressure")
MODES = ("baseline", "off", "shadow", "footer", "full")
FULL_PAIR = ("previous_full", "full")
SAME_LAYOUTS = ("sorted", "overlap", "constrained")
SAME_MODES = ("off", "shadow", "footer", "full")
PROJECTIONS = {
    "sales_ship_date": dict(columns=4, distinct_rows=1352, null_rows=1),
    "returns_disjunction": dict(columns=1, distinct_rows=721, null_rows=0),
}
TIMINGS = ("first_ms", "complete_ms", "wave_ms", "cpu_ms", "rss")
FILES_PER_READER = 8
OPTIONAL_HITS = {"column_hits", "offset_hits", "bloom_hits"}


def block_kb(layout):
    return 256 if layout == "constrained" else 32 * 1024


def check_counters(values, required):
    if (not isinstance(values, dict) or not required <= values.keys()
            or any(type(n) is not int or n < 0 for n in values.values())):
        raise ValueError("missing or invalid descriptor counters")


def check_wave(wave, off, timed):
    counts = wave["counts"]
    if counts["catalog"] < wave["clients"]:
        raise ValueError("missing catalog requests")
    probes, size = wave.get("probes"), wave.get("bytes")
    if (type(probes) is not int or type(size) is not int
            or not 0 <= probes <= min(counts["GET"], size)
            or (probes == counts["GET"] and size != probes)):
        raise ValueError("inconsistent GET, probe or body totals")
    # In a successful fixture run each non-probe GET has a nonempty
    # body of at least two bytes. Failed requests are separate controls.
    bodies = counts["GET"] - probes
    if size - probes < 2 * bodies:
        raise ValueError("too few bytes for non-probe GETs")
    files = FILES_PER_READER * wave["clients"]
    if wave["turn"]:
        # Off is also subject to zero TTL. Agreement alone cannot detect
        # missing validation across every arm of a comparison.
        if probes < files:
            raise ValueError("missing warm validation probes")
        if any(wave[k] != off.get(k) for k in ("counts", "probes", "bytes")):
            raise ValueError("warm request totals differ from off")
    elif bodies < files:
        raise ValueError("missing cold file reads")
    if timed and not wave["diagnostic"]:
        if (any(type(wave.get(k)) not in (int, float) or not math.isfinite(wave[k])
                or wave[k] <= 0 for k in TIMINGS)
                or not wave["first_ms"] <= wave["complete_ms"] <= wave["wave_ms"]):
            raise ValueError("invalid wave measurements")
    for work, held in zip(wave["work"], wave["memory"]):
        if not OPTIONAL_HITS <= work.keys() or "admissions" not in work:
            raise ValueError("missing index or admission counters")
        if wave["mode"] != "full" and any(work[k] for k in OPTIONAL_HITS):
            raise ValueError("optional index hits outside full mode")
        # With no live pins, even retired entries must have released their charge.
        entries = held.get("entries")
        if (held.get("resident") != held["charged"] or entries is None
                or bool(entries) != bool(held["charged"])
                or entries > 4096 or entries * 2048 > held["charged"]):
            raise ValueError("inconsistent descriptor retention")
        if wave["mode"] == "off" and (entries or work["admissions"] or work["evictions"]):
            raise ValueError("descriptor activity with reuse disabled")


def check_controls(wave, build):
    pressure = wave["layout"] == "constrained"
    mode = wave["mode"]
    if (wave.get("build") != build or not isinstance(build, str)
            or not re.fullmatch("[0-9a-f]{64}", build)
            or wave.get("ttl_sec") != 0 or wave.get("block_kb") != block_kb(wave["layout"])):
        raise ValueError("unexpected build, validation age or cache budget")
    requests = {"catalog", "HEAD", "GET", "LIST"}
    check_counters(wave.get("counts"), requests)
    if wave["counts"].keys() != requests:
        raise ValueError("unexpected request coverage")
    if wave["turn"] != 2:
        if wave.get("work") != [] or wave.get("memory") != []:
            raise ValueError("unexpected reader diagnostic")
        return
    if any(not isinstance(wave.get(key), list) or len(wave[key]) != wave["clients"]
           for key in ("work", "memory")):
        raise ValueError("missing per-client diagnostic")
    for work, held in zip(wave["work"], wave["memory"]):
        check_counters(work, {"opens", "hits", "parses", "parsed", "matches", "evictions"})
        check_counters(held, {"charged", "pinned"})
        if (work["opens"] != FILES_PER_READER or work["hits"] + work["parses"] != work["opens"]
                or work["parsed"] != work["parses"]
                or work["matches"] > work["opens"]
                or (mode != "shadow" and work["matches"] != work["hits"])
                or (not pressure and mode == "shadow" and work["matches"] != work["opens"])
                or (mode in ("off", "shadow") and work["hits"])
                or (not pressure and mode in ("footer", "full") and work["hits"] != work["opens"])):
            raise ValueError("unexpected warm footer coverage")
        if held["pinned"] or held["charged"] > wave["block_kb"] * 1024 * 13 // 100:
            raise ValueError("unexpected descriptor retention")
        if pressure and mode != "off" and not work["evictions"]:
            raise ValueError("missing descriptor pressure")


def order(modes, rnd):
    return modes[::-1] if rnd % 2 else modes


def summarize(records):
    waves = {}
    rounds = set()
    for line in records:
        item = json.loads(line)
        key = item["layout"], item["clients"], item["mode"], item["round"], item["turn"]
        rounds.add(item["round"])
        if key in waves or item["diagnostic"] != (item["turn"] == 2):
            raise ValueError("duplicate wave or diagnostic label mismatch")
        waves[key] = item
    if not rounds or len(rounds) > 3 or rounds != set(range(len(rounds))):
        raise ValueError("expected one to three consecutive rounds")
    timed = any("wave_ms" in wave for wave in waves.values())
    if not timed and len(rounds) != 1:
        raise ValueError("one round for a diagnostic run")
    # Validate the actual recorded order before reducing to medians.
    paired = any(key[0] == "dense" for key in waves)
    layouts, modes = (("dense",), FULL_PAIR) if paired else (LAYOUTS, MODES)
    broader = any(key[0] in WORKLOADS for key in waves)
    same = broader or any("build" in w or w["layout"] == "constrained" for w in waves.values())
    if same:
        layouts = WORKLOADS if broader else SAME_LAYOUTS
        modes = SAME_MODES
    if broader and timed and len(rounds) != 3:
        raise ValueError("expected three timed rounds for the SF10 projections")
    expected_keys = [(layout, clients, mode, rnd, turn)
                     for layout in layouts for clients in (1, 4)
                     for rnd in sorted(rounds) for mode in order(modes, rnd)
                     for turn in range(3)]
    if list(waves) != expected_keys:
        raise ValueError("incomplete or out-of-order comparison")
    if same:
        build = next(iter(waves.values())).get("build")
        for (layout, clients, _, rnd, turn), wave in waves.items():
            check_controls(wave, build)
            check_wave(wave, waves[layout, clients, "off", rnd, turn], timed)
            if broader:
                if (wave.get("source_sha256") != PINS[layout]
                        or any(type(wave.get(key)) is not int or wave[key] != value
                               for key, value in PROJECTIONS[layout].items())):
                    raise ValueError(f"unexpected source or projection for {layout}")
        if len({frozenset(w) for wave in waves.values() for w in wave["work"]}) != 1:
            raise ValueError("inconsistent same-build reader counters")
    for layout in layouts:
        rows = ROW_COUNTS.get(layout, 256 if layout in ("pressure", "dense") else 266)
        for clients in (1, 4):
            for mode in modes:
                key = layout, clients, mode

                def take(turn):
                    found = [waves.pop((*key, rnd, turn)) for rnd in sorted(rounds)]
                    for wave in found:
                        if any((field in wave) != (timed and turn != 2) for field in TIMINGS):
                            raise ValueError("timings missing or profiling timed")
                        if type(wave.get("rows")) is not int or wave["rows"] != rows:
                            raise ValueError("unexpected result cardinality")
                    return found

                diagnostic = take(2)
                work = [e for wave in diagnostic for e in wave["work"] if e is not None]
                memory = [e for wave in diagnostic for e in wave["memory"] if e is not None]
                for wave in diagnostic:
                    for field in ("work", "memory"):
                        values = wave[field]
                        if len(values) != clients or any(
                                (value is None) != (mode == "baseline") for value in values):
                            raise ValueError("missing or unexpected reader diagnostic")

                def counter(name):
                    return median(e[name] for e in work) if work else ""

                for turn, phase in enumerate(("cold", "warm")):
                    observed = take(turn)

                    def per_client(values):
                        return median(values) / clients

                    result = dict(layout=layout, clients=clients, mode=mode, phase=phase,
                                  rows=observed[0]["rows"], timed_samples=len(rounds) if timed else 0,
                                  catalog=per_client(w["counts"].get("catalog", 0) for w in observed),
                                  head=per_client(w["counts"].get("HEAD", 0) for w in observed),
                                  get=per_client(w["counts"].get("GET", 0) for w in observed),
                                  one_byte_get=per_client(w["probes"] for w in observed),
                                  object_bytes=per_client(w["bytes"] for w in observed),
                                  warm_parses=counter("parses"), warm_hits=counter("hits"),
                                  warm_offset_hits=counter("offset_hits"), warm_column_hits=counter("column_hits"),
                                  warm_evictions=counter("evictions"),
                                  warm_charged=median(e["charged"] for e in memory) if memory else "")
                    if same:
                        result.update(block_kb=block_kb(layout),
                                      list=per_client(w["counts"]["LIST"] for w in observed))
                    if timed:
                        for w in observed:
                            w["wave_qps"] = 1000 * clients / w["wave_ms"]
                        for field in ("first_ms", "complete_ms", "wave_ms", "wave_qps", "cpu_ms", "rss"):
                            values = [w[field] for w in observed]
                            result[field] = median(values)
                            result[field + "_min"] = min(values)
                            result[field + "_max"] = max(values)
                    yield result
    if waves:
        raise ValueError("unexpected workloads")


if __name__ == "__main__":
    output = list(summarize(sys.stdin))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(output[0]), lineterminator="\n")
    writer.writeheader()
    for row in output:
        writer.writerow({k: round(v, 3) if isinstance(v, float) else v for k, v in row.items()})
