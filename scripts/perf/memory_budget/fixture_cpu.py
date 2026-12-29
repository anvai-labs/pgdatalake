"""Observe one disposable Linux leaf cgroup from the host, outside its scope.

    python3 fixture_cpu.py /sys/fs/cgroup/<fixture-leaf> --interval 1 --windows 5

Use the host PID and cgroup namespaces. Keep the fixture alive until the
last sample. Each JSON line reports one window. Quotas bound sustained
capacity within the visible hierarchy. Parent quotas may be shared.
memory.peak is the kernel high-water mark since creation or last reset.
Thread ticks are observations at two endpoints. They miss short-lived
threads and do not establish simultaneous execution or query attribution.
No file is reset. Paths, task identities and command names stay local.
"""
import argparse
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import sys
import time


def cpu_count(text):
    ranges = []
    for token in text.strip().split(","):
        low, separator, high = token.partition("-")
        if not low.isdecimal() or (separator and not high.isdecimal()):
            raise ValueError("invalid CPU range")
        first, last = int(low), int(high or low)
        if last < first:
            raise ValueError("invalid CPU range")
        ranges.append((first, last))
    total, end = 0, -1
    for first, last in sorted(ranges):
        if first <= end:
            raise ValueError("overlapping CPU ranges")
        total += last - first + 1
        end = last
    return total


def limits(leaf, root):
    """Find the effective cpuset and tightest visible finite quota."""
    if root not in leaf.parents:
        raise ValueError("cgroup outside mount")
    quota, cpus = None, None
    node = leaf
    while True:
        if cpus is None:
            try:
                cpus = cpu_count((node / "cpuset.cpus.effective").read_text())
            except FileNotFoundError:
                pass
        try:
            maximum, period = (node / "cpu.max").read_text().split()
        except FileNotFoundError:
            # Root has no cpu.max. A controller may also be undelegated.
            pass
        else:
            if int(period) <= 0:
                raise ValueError("invalid CPU period")
            if maximum != "max":
                value = int(maximum) / int(period)
                if value <= 0:
                    raise ValueError("invalid CPU quota")
                quota = value if quota is None else min(quota, value)
        if node == root:
            break
        node = node.parent
    return {"cpuset_cpus": cpus, "quota_cpus": quota}


def thread_ticks(proc, processes, tids):
    ticks = {}
    seen, ambiguous = set(), set()
    for pid in processes:
        # /proc/<pid>/stat counts the entire process. Always read task
        # entries, including the leader, to avoid counting workers twice.
        try:
            tasks = list((proc / str(pid) / "task").iterdir())
        except OSError:
            continue
        for task in tasks:
            try:
                tid = int(task.name)
                if tid not in tids:
                    continue
                if tid in seen:
                    ambiguous.add(tid)
                    continue
                seen.add(tid)
                # comm may contain spaces, newlines or closing parentheses.
                raw = (task / "stat").read_bytes()
                fields = raw.rsplit(b") ", 1)[1].split()  # starts at state (field 3)
                start = int(fields[19])
                total = int(fields[11]) + int(fields[12])  # utime + stime
                if start > 0 and total >= 0:
                    ticks[(pid, tid, start)] = total
            except (OSError, IndexError, ValueError):
                # A disappearing or inaccessible thread is a coverage gap.
                continue
    return {k: value for k, value in ticks.items() if k[1] not in ambiguous}


@dataclass
class Sample:
    identity: tuple
    timestamp: int
    span_ns: int
    capacity: dict
    counters: dict
    processes: int
    threads: int
    ticks: dict
    memory_current: int
    memory_peak: int


def identity(leaf):
    info = leaf.stat()
    if any(entry.is_dir() for entry in leaf.iterdir()):
        raise ValueError("expected a leaf cgroup")
    if (leaf / "cgroup.type").read_text().strip() != "domain":
        raise ValueError("expected a domain cgroup")
    return info.st_dev, info.st_ino


def members(path):
    ids = set(map(int, path.read_text().split()))
    if not ids or min(ids) <= 0:
        raise ValueError("expected populated cgroup in host PID namespace")
    return ids


def sample(leaf, root, proc):
    if root not in leaf.parents:
        raise ValueError("expected a cgroup under the mount")
    started = time.monotonic_ns()
    key = identity(leaf)
    capacity = limits(leaf, root)
    processes = members(leaf / "cgroup.procs")
    tids = members(leaf / "cgroup.threads")
    counters = {key: int(value) for key, value in
                (line.split() for line in (leaf / "cpu.stat").read_text().splitlines())}
    if any(value < 0 for value in counters.values()):
        raise ValueError("invalid CPU counters")
    now = time.monotonic_ns()
    ticks = thread_ticks(proc, processes, tids)
    remaining = members(leaf / "cgroup.threads")
    ticks = {k: value for k, value in ticks.items() if k[1] in remaining}
    current = int((leaf / "memory.current").read_text())
    peak = int((leaf / "memory.peak").read_text())
    if current < 0 or peak < current:
        raise ValueError("invalid memory counters")
    if key != identity(leaf):
        raise ValueError("cgroup replaced during sample")
    return Sample(key, now, time.monotonic_ns() - started, capacity, counters,
                  len(processes), len(tids), ticks, current, peak)


def window(first, last, hz):
    elapsed = last.timestamp - first.timestamp
    if first.identity != last.identity or elapsed <= 0 or hz <= 0:
        raise ValueError("incompatible samples")
    if first.capacity != last.capacity:
        raise ValueError("cgroup capacity changed")
    if first.memory_peak > last.memory_peak:
        raise ValueError("memory peak reset")

    def delta(name):
        left, right = first.counters.get(name), last.counters.get(name)
        if left is None and right is None and name != "usage_usec":
            return None
        if left is None or right is None or right < left:
            raise ValueError("CPU counters missing or reset")
        return right - left

    usage = delta("usage_usec")
    common = first.ticks.keys() & last.ticks.keys()
    changes = [last.ticks[k] - first.ticks[k] for k in common]
    observed = sorted(d for d in changes if d >= 0)
    return {
        "elapsed_ns": elapsed,
        "sample_spans_ns": [first.span_ns, last.span_ns],
        **first.capacity,
        "usage_usec": usage,
        "mean_busy_cpus": usage * 1000 / elapsed,
        "nr_periods": delta("nr_periods"),
        "nr_throttled": delta("nr_throttled"),
        "throttled_usec": delta("throttled_usec"),
        "memory_current_bytes": [first.memory_current, last.memory_current],
        "memory_peak_bytes": [first.memory_peak, last.memory_peak],
        "process_counts": [first.processes, last.processes],
        "thread_counts": [first.threads, last.threads],
        "unmatched_threads": [first.threads - len(observed), last.threads - len(observed)],
        "ticks_per_second": hz,
        "observed_thread_ticks": observed,
        "threads_with_cpu_ticks": sum(d > 0 for d in observed) if observed else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("leaf", type=Path)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--windows", type=int, default=1)
    args = parser.parse_args()
    if args.windows < 1 or not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("expected a positive window count and finite positive interval")
    root = Path("/sys/fs/cgroup")
    proc = Path("/proc")
    try:
        leaf = args.leaf.resolve(strict=True)
        hz = os.sysconf("SC_CLK_TCK")
        before = sample(leaf, root, proc)
        for index in range(args.windows):
            time.sleep(args.interval)
            after = sample(leaf, root, proc)
            print(json.dumps({"window": index + 1, **window(before, after, hz)}), flush=True)
            before = after
    except (OSError, ValueError, OverflowError):
        sys.exit("Incomplete observation. Check the fixture leaf, counters and host namespaces.")


if __name__ == "__main__":
    main()
