"""Offline check of a completed writer log and both host-local Q35 runs."""
import argparse
import json
import math
import re
import statistics
from datetime import datetime, timedelta
from pathlib import Path

import q35_emit as writer
import q35_layouts as q
from q35_layouts import require


def digest(value, length=64):
    return isinstance(value, str) and re.fullmatch(f"[a-f0-9]{{{length}}}", value)


def duration(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def check_report(report, expected):
    require(report["status"] == "PASS" and report["expected"] == expected, "unverified SF10 run")
    require(digest(report.get("source_sha"), 40) and digest(report.get("package_sha256"))
            and all(isinstance(report.get(k), str) and report[k] for k in ("lakehouse", "postgres")),
            "missing build identity")
    q.check_settings(report["settings"], archived=True)
    q.check_digests(report["wide_digests"])
    layouts = report["layouts"]
    q.check_pins([layouts[n]["pins"] for n in q.NAMES], writer.reference()["tables"])
    for name in q.NAMES:
        layout = layouts[name]
        cols = q.WIDE if name.startswith("wide") else q.NARROW
        require(layout["columns"] == [[c, q.TYPES[c]] for c in cols], "unexpected column types")
        files = layout["files"]
        require(layout.get("group_rows") == [n for f in files for n in f["row_groups"]],
                "inconsistent row group sequence")
        require(all(all(type(n) is int and n > 0 for n in f["row_group_compressed_bytes"])
                    and sum(f["row_group_compressed_bytes"]) <= f["size_bytes"] for f in files),
                "compressed groups exceed file size")
        require(all(digest(f.get("sha256")) and digest(f.get("name_sha256"))
                    and type(f["size_bytes"]) is int and f["size_bytes"] > 0 for f in files)
                and len({f["name_sha256"] for f in files}) == len(files), "invalid file evidence")
    for width in q.WIDTHS:
        sizes = []
        for arm in q.ARMS:
            files = layouts[f"{width}_{arm}"]["files"]
            sizes.append([v for f in files for v in f["row_group_compressed_bytes"]])
            require(all(len(f["row_groups"]) == len(f["row_group_compressed_bytes"]) for f in files),
                    "invalid group bytes")
        require(sizes[0] == sizes[1], "different compressed group sizes")
        q.check_projected_bytes(layouts, width)


def timestamp(record, key):
    stamp = datetime.fromisoformat(record.get(key, ""))
    require(stamp.tzinfo and stamp.utcoffset() == timedelta(0), "expected UTC timestamp")
    return stamp


def check_emission(log, layouts):
    require(len(log) >= 7 and log[0]["event"] == "requested" and log[-1]["event"] == "complete",
            "incomplete emission")
    previous = None
    for event in log:
        stamp = timestamp(event, "utc")
        require(previous is None or previous <= stamp, "invalid publication order")
        if event["event"] == "published":
            timings = [event.get(k) for k in ("stage_s", "publish_s", "local_commit_s")]
            require(all(duration(t) for t in timings)
                    and sum(timings) <= (stamp - previous).total_seconds() + 0.001,
                    "invalid publication timings")
        previous = stamp
    db = log[0]["database"]
    writer.check_database(db, db)
    source = writer.reference()["tables"]["catalog_sales"]
    require(log[1]["event"] == "source" and log[1]["policy"] == writer.POLICY
            and str(log[1]["snapshot"]) == str(source["snapshot_id"]), "writer policy or source drift")
    targets = [f"{db}.{name}" for name in q.NAMES]
    require([row["target"] for row in log[2:6] if row["event"] == "creating"] == targets,
            "unexpected creation order")
    publications = iter(log[6:-1])
    for name, target in zip(q.NAMES, targets, strict=True):
        layout = layouts[name]
        require(layout["codec"] == "ZSTD", "codec differs from emission policy")
        snapshots = set()
        schedule = writer.schedule(name.split("_")[1])
        for file, (start, stop) in zip(layout["files"], schedule, strict=True):
            event = next(publications, None)
            require(event and event["event"] == "published" and event["target"] == target,
                    "missing or reordered publication")
            pin = event.get("snapshot")
            require(type(pin) is int and 0 < pin < 2**63 and pin not in snapshots, "invalid snapshot")
            snapshots.add(pin)
            require(event["first_row"] == start + 1 and event["last_row"] == stop
                    and event["members"] == len(writer.segments(start, stop)), "staging schedule drift")
            require(event["name_sha256"] == file["name_sha256"] and event["bytes"] == file["size_bytes"]
                    and file["rows"] == stop - start and file["row_groups"] ==
                    [min(writer.GROUP, stop - i) for i in range(start, stop, writer.GROUP)],
                    "file does not match publication")
        require(str(event["snapshot"]) == str(layout["pins"]["catalog_sales"]["snapshot"]),
                "reader pin differs from final publication")
    require(next(publications, None) is None, "unexpected extra publication")


def check_attempt_order(report, published):
    pid = report.get("backend_pid")
    require(type(pid) is int and pid > 0, "missing backend identity")
    previous = timestamp(report, "started")
    finished = timestamp(report, "finished")
    require(published <= previous + timedelta(seconds=1), "reader started before publication")
    for position, width in enumerate(q.WIDTHS):
        pair = report["pairs"][width]
        require(pair.get("backend_pid") == pid, "backend changed")
        require(pair.get("settings") == report["settings"], "profile mismatch")
        q.check_plans(pair)
        # A receipt keeps the sample count it was recorded with: three since
        # RULES §10 (2026-12-17), five in earlier receipts. Both arms match.
        counts = {len(pair["arms"][arm]["samples"]) for arm in q.ARMS}
        require(len(counts) == 1 and 3 <= min(counts) <= 5, "incomplete attempts")
        for index in range(-1, counts.pop()):
            for arm in q.LayoutPair({}).order(index):
                data = pair["arms"][arm]
                sample = data["warmup"] if index < 0 else data["samples"][index]
                start = timestamp(sample, "started")
                finish = timestamp(sample, "finished")
                require(previous <= start < finish <= finished, "invalid attempt order")
                # Monotonic SQL timing fits inside the UTC attempt window.
                elapsed = sample["elapsed_seconds"]
                require(duration(elapsed) and 0 < elapsed <= (finish - start).total_seconds() + 0.001,
                        "elapsed time exceeds attempt window")
                previous = finish
        # collect_paired_samples executes both analyzed plans serially
        # after the last timed sample, before advancing to the next width.
        boundary = finished
        if position + 1 < len(q.WIDTHS):
            following = report["pairs"][q.WIDTHS[position + 1]]
            first = q.LayoutPair({}).order(-1)[0]
            boundary = timestamp(following["arms"][first]["warmup"], "started")
        times = [pair["arms"][arm]["analyzed"][key]
                 for arm in q.ARMS for key in ("planning_ms", "execution_ms")]
        require(all(duration(t) for t in times)
                and sum(times) <= (boundary - previous).total_seconds() * 1000 + 1,
                "analyzed plans exceed their serial window")


def summarize(pair, arm, expected, layout):
    require(pair["status"] == "PASS", "incomplete pair")
    data = pair["arms"][arm]
    plan = data["analyzed"]
    require(all(s["Actual Loops"] == 1 for s in plan["scans"]), "invalid analyzed plan")
    files = layout["files"]
    q.check_scans(plan, len(files), sum(len(f["row_groups"]) for f in files))
    minimum_sales_bytes = q.sales_bytes(files)
    samples = data["samples"]
    # check_attempt_order already required 3-5 samples, the same in both arms.
    for sample in [data["warmup"], *samples]:
        require(sample["status"] == "PASS" and sample["row_count"] == expected["row_count"]
                and sample["sha256"] == expected["sha256"], "unverified query result")
        require(q.valid_io(sample, len(files), minimum_sales_bytes), "missing or inconsistent cache and origin counters")
    return {"samples": len(samples), "median_s": statistics.median(s["elapsed_seconds"] for s in samples),
            **{key: [s["origin"][key] for s in samples] for key in q.COUNTERS}}


def compare(log, lan, remote):
    expected = writer.reference()["queries"]["query35"]
    require(lan["host"] == "lan" and remote["host"] == "dataserver3", "host labels differ")
    for report in (lan, remote):
        check_report(report, expected)
    for key in ("source_sha", "lakehouse", "settings", "wide_digests"):
        require(lan[key] == remote[key], f"host mismatch in {key}")
    check_emission(log, lan["layouts"])
    for report in (lan, remote):
        check_attempt_order(report, timestamp(log[-1], "utc"))
    for name in q.NAMES:
        for key in ("files", "columns", "pins", "codec"):
            require(lan["layouts"][name][key] == remote["layouts"][name][key],
                    f"host mismatch in {name} {key}")
    output = {"source_sha": lan["source_sha"], "timings": "provisional"}
    for report in (lan, remote):
        output[report["host"]] = {name: summarize(report["pairs"][width], arm, expected, report["layouts"][name])
                                  for name in q.NAMES for width, arm in [name.split("_")]}
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("emission", "lan", "dataserver3"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    log = [json.loads(line) for line in args.emission.read_text().splitlines()]
    summary = compare(log, json.loads(args.lan.read_text()), json.loads(args.dataserver3.read_text()))
    print(json.dumps(summary, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
