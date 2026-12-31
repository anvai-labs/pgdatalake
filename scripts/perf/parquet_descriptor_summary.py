"""Tabulate complete cold/warm workloads and their untimed descriptor checks."""
import csv
import json
from statistics import median
import sys

LAYOUTS = ("sorted", "overlap", "pressure")
MODES = ("baseline", "off", "shadow", "footer", "full")
FULL_PAIR = ("previous_full", "full")
SAME_LAYOUTS = ("sorted", "overlap", "constrained")
SAME_MODES = ("off", "shadow", "footer", "full")


def block_kb(layout):
    return 256 if layout == "constrained" else 32 * 1024


def check_controls(wave, build):
    pressure = wave["layout"] == "constrained"
    mode = wave["mode"]
    if (wave["build"] != build or len(build) != 64 or wave["ttl_sec"] != 0
            or wave["block_kb"] != block_kb(wave["layout"])):
        raise ValueError("unexpected build, validation age or cache budget")
    if set(wave["counts"]) != {"catalog", "HEAD", "GET", "LIST"}:
        raise ValueError("unexpected request coverage")
    if wave["turn"] != 2:
        return
    if any(len(wave[key]) != wave["clients"] for key in ("work", "memory")):
        raise ValueError("missing per-client diagnostic")
    for work, held in zip(wave["work"], wave["memory"]):
        if (work["opens"] != 8 or work["hits"] + work["parses"] != 8
                or work["parsed"] != work["parses"]
                or (not pressure and mode == "shadow" and work["matches"] != 8)
                or (mode in ("off", "shadow") and work["hits"])
                or (not pressure and mode in ("footer", "full") and work["hits"] != 8)):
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
    same = any("build" in w or w["layout"] == "constrained" for w in waves.values())
    if same:
        layouts, modes = SAME_LAYOUTS, SAME_MODES
        build = next(iter(waves.values()))["build"]
    expected_keys = [(layout, clients, mode, rnd, turn)
                     for layout in layouts for clients in (1, 4)
                     for rnd in sorted(rounds) for mode in order(modes, rnd)
                     for turn in range(3)]
    if list(waves) != expected_keys:
        raise ValueError("incomplete or out-of-order comparison")
    if same:
        for wave in waves.values():
            check_controls(wave, build)
    for layout in layouts:
        for clients in (1, 4):
            for mode in modes:
                key = layout, clients, mode

                def take(turn):
                    found = [waves.pop((*key, rnd, turn)) for rnd in sorted(rounds)]
                    for wave in found:
                        if ("wave_ms" in wave) != (timed and turn != 2):
                            raise ValueError("timings missing or profiling timed")
                        if wave["rows"] != (256 if layout in ("pressure", "dense") else 266):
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
