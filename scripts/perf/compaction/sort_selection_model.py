"""Model the write and read cost of ways to select files for a repeated sort.

A file is an amount of data per key bin, and 1.0 is the target file size. A
sorted table of 100 files gets 150 appends, each followed by one sort. This
counts data and overlap. It measures no time and reads no table.
"Worst" is the most files over any one key after any step.
Needs numpy. Prints the table in specs/lakehouse/modules/08-tiered-sort.md.
With the argument `long` it prints 1,000 and 3,000 appends of 0.01% instead.
"""
from multiprocessing import Pool
import sys

import numpy as np

BINS, BASE, STEPS = 2000, 100, 150


class File:
    def __init__(self, data, run):
        used = np.flatnonzero(data > 0)
        self.data, self.run = data, run
        self.low, self.high, self.size = used[0], used[-1], data.sum()


def cut(data, run):
    """Sorted output, closed near the target on a bin border."""
    total = np.cumsum(data)
    count, start, files = max(1, round(total[-1])), 0, []
    for i in range(1, count + 1):
        end = BINS if i == count else int(np.searchsorted(total, total[-1] * i / count)) + 1
        part = np.zeros(BINS)
        part[start:end] = data[start:end]
        if part.sum() > 0:
            files.append(File(part, run))
        start = end
    return files


def size(files):
    return sum(f.size for f in files)


def span(files):
    return min(f.low for f in files), max(f.high for f in files)


def whole(files, new, _):
    return files + [new]


def overlapping(files, new, _):
    taken, rest = [new], list(files)
    while True:
        hit = [f for f in rest if any(f.low <= t.high and t.low <= f.high for t in taken)]
        if not hit:
            return taken
        taken += hit
        rest = [f for f in rest if f not in hit]


def tiered(files, new, ratio):
    """Smallest run first: take its overlapped part if the taken data weighs `ratio` of it."""
    runs = {}
    for f in files:
        runs.setdefault(f.run, []).append(f)
    taken = [new]
    for run in sorted(runs.values(), key=size):
        low, high = span(taken)
        part = [f for f in run if f.low <= high and low <= f.high]
        if part and size(taken) < ratio * size(part):
            break
        taken += part
    while True:    # neighbours without overlap, as long as one file holds the result
        rest = [f for f in files if f not in taken]
        low, high = span(taken)
        below = max((f for f in rest if f.high < low), key=lambda f: f.high, default=None)
        above = min((f for f in rest if f.low > high), key=lambda f: f.low, default=None)
        for f in (below, above):
            if f is None or size(taken) + f.size > 1 or size(taken) < ratio * f.size:
                continue
            gap = (f.high, low) if f is below else (high, f.low)
            if not any(g is not f and g.low < gap[1] and gap[0] < g.high for g in rest):
                taken.append(f)
                break
        else:
            return taken


def append(pattern, step, amount, rng):
    data = np.zeros(BINS)
    if pattern == "all keys":
        data[:] = 1
    elif pattern == "random 1% of keys":
        at = rng.integers(0, BINS - 20)
        data[at:at + 20] = 1
    elif pattern == "same 5% of keys":
        data[1000:1100] = 1
    else:
        at = 1000 + step * (BINS - 1001) // STEPS
        data[at:at + 5] = 1
    return data * amount / data.sum()


def simulate(job):
    pattern, amount, (name, select, ratio), steps = job
    rng, data = np.random.default_rng(1), np.ones(BINS)
    if pattern == "rising keys":
        data[1000:] = 0
    files, written, depth, worst = cut(data * BASE / data.sum(), 0), 0, [], 0
    for step in range(steps):
        new = File(append(pattern, step, amount, rng), -step - 1)
        if select:
            taken = select(files, new, ratio)
            written += size(taken)
            files = [f for f in files if f not in taken] + cut(sum(f.data for f in taken), step + 1)
        else:
            files.append(new)
        cover = np.zeros(BINS)
        for f in files:
            cover[f.low:f.high + 1] += 1
        depth.append(cover[cover > 0].mean())
        worst = max(worst, int(cover.max()))
    return (pattern, f"{amount / BASE:.2%}", name, f"{written / (amount * steps):.1f}",
            f"{np.mean(depth):.2f}", str(worst), str(len(files)))


if __name__ == "__main__":
    policies = [("none", None, 0), ("whole table", whole, 0), ("overlapping files", overlapping, 0),
                ("tiers, 1/2", tiered, 0.5), ("tiers, 1/4", tiered, 0.25), ("tiers, 1/10", tiered, 0.1)]
    jobs = [(pattern, amount, policy, STEPS)
            for pattern in ("all keys", "random 1% of keys", "same 5% of keys", "rising keys")
            for amount in (1.0, 0.1) for policy in policies]
    if sys.argv[1:] == ["long"]:
        jobs = [("all keys", 0.01, policies[4], steps) for steps in (1000, 3000)]
    print("| New rows | Append | Sort | Written / appended | Files per key, mean | Worst | Files at end |")
    print("|---|---:|---|---:|---:|---:|---:|")
    with Pool(6) as pool:
        for row in pool.imap(simulate, jobs, 1):
            print("| " + " | ".join(row) + " |")
