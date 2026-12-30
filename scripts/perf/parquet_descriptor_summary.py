"""Tabulate the local Parquet descriptor comparison from complete JSON lines."""
import csv
import json
from collections import defaultdict
from math import ceil
from statistics import median
import sys


def summarize(records):
    groups = defaultdict(list)
    diagnostics = {}
    for line in records:
        item = json.loads(line)
        key = item["layout"], item["clients"], item["mode"]
        if item["diagnostic"]:
            diagnostics[key, item["round"]] = item
        else:
            groups[*key, "cold" if item["turn"] == 0 else "warm"].append(item)
    for (*key, phase), waves in groups.items():
        samples = [sample for wave in waves for sample in wave["samples"]]
        finish = sorted(s["complete_ms"] for s in samples)
        diagnostic = [diagnostics[tuple(key), rnd] for rnd in sorted({w["round"] for w in waves})]
        work = [entry for d in diagnostic for entry in d["work"] if entry is not None]
        memory = [entry for d in diagnostic for entry in d["memory"] if entry is not None]
        def per_client(values):
            return median(values) / key[1]
        def counter(name):
            return median(e[name] for e in work) if work else ""
        yield dict(layout=key[0], clients=key[1], mode=key[2], phase=phase, samples=len(samples),
                   rows=waves[0]["rows"], first_ms=median(s["first_ms"] for s in samples),
                   complete_ms=median(finish), p95_ms=finish[ceil(len(finish)*.95)-1],
                   wave_qps=median(1000*key[1]/w["wave_ms"] for w in waves),
                   cpu_ms=sum(s["cpu_ms"] for s in samples)/len(samples),
                   rss_bytes=median(s["rss"] for s in samples),
                   catalog=per_client(w["counts"].get("catalog", 0) for w in waves),
                   head=per_client(w["counts"].get("HEAD", 0) for w in waves),
                   get=per_client(w["counts"].get("GET", 0) for w in waves),
                   one_byte_get=per_client(w["probes"] for w in waves),
                   object_bytes=per_client(w["bytes"] for w in waves),
                   warm_parses=counter("parses"), warm_hits=counter("hits"),
                   warm_offset_hits=counter("offset_hits"), warm_column_hits=counter("column_hits"),
                   warm_evictions=counter("evictions"),
                   warm_charged=median(e["charged"] for e in memory) if memory else "")


if __name__ == "__main__":
    output = list(summarize(sys.stdin))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(output[0]), lineterminator="\n")
    writer.writeheader()
    for row in output:
        writer.writerow({k: round(v, 3) if isinstance(v, float) else v for k, v in row.items()})
