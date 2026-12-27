"""Offline 08d gate 1. Compare a file sample to bounded exact row pairs.

The input is an ordered, already materialized inventory of filtered
integer key vectors and a complete filtered build vector. Include NULLs.
The caller verifies the inventory and filters and supplies identities
for both columns. No server, file access, predicate parser or planner.
"""
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from fractions import Fraction
from itertools import chain, islice
from random import Random


@dataclass(frozen=True)
class Column:
    table: str
    pin: int
    field: int
    predicate: str

    def __post_init__(self):
        if not (isinstance(self.table, str) and self.table.strip()
                and isinstance(self.predicate, str) and self.predicate.strip()
                and type(self.pin) is int and self.pin > 0
                and type(self.field) is int and self.field > 0):
            raise ValueError("missing table, snapshot, field or predicate identity")


@dataclass(frozen=True)
class Comparison:
    estimate: Fraction | None
    lower: int
    upper: int
    exact: int
    sample_rows: int
    exact_rows: int
    build_rows: int


def compare(target, probe, files, build, keys, *, per_file, seed, max_rows):
    """Sample without replacement per file. Count the reference separately."""
    results = compare_layouts(target, probe, files, build, keys,
                              per_file=per_file, seeds=[seed], max_rows=max_rows)
    return None if results is None else results[seed][0]


def compare_layouts(target, probe, files, build, keys, *, per_file, seeds, max_rows):
    """Return stratified and shuffled-file prefix results per seed.

    The prefix is a clustering control, not a replay of an FDW sampler.
    Both use the same number of probe positions, including NULLs.
    """
    if not isinstance(probe, Column) or not isinstance(build, Column):
        raise ValueError("expected column identities")
    if target != (probe, build):
        return None
    seeds = list(seeds)
    if not (type(per_file) is int and per_file > 0 and type(max_rows) is int
            and max_rows > 0 and seeds and all(type(s) is int for s in seeds)
            and len(set(seeds)) == len(seeds)):
        raise ValueError("invalid sample controls")
    if (not isinstance(files, Sequence) or not isinstance(keys, Sequence)
            or any(not isinstance(v, Sequence) for v in files)):
        raise ValueError("need replayable key vectors")
    total = sum(map(len, files))
    if total + len(keys) > max_rows:
        raise ValueError("reference exceeds row budget")
    for vector in (keys, *files):
        if isinstance(vector, (str, bytes, bytearray)) or any(
                k is not None and type(k) is not int for k in vector):
            raise ValueError("expected integer keys or NULL")

    counts = Counter(k for k in keys if k is not None)
    sampled = sum(min(per_file, len(v)) for v in files)
    unseen = (total - sampled) * max(counts.values(), default=0)
    trials = {}
    for seed in seeds:
        estimate, hits = _stratified(files, counts, per_file, seed)
        order = list(files)
        Random(seed).shuffle(order)
        matches = sum(counts[k] for k in islice(chain.from_iterable(order), sampled))
        prefix = Fraction(matches * total, sampled) if sampled else Fraction()
        trials[seed] = ((estimate, hits), (prefix, matches))

    exact = sum(counts[k] for vector in files for k in vector)

    def report(point, lower):
        upper = lower + unseen
        return Comparison(None if not lower and upper else point,
                          lower, upper, exact, sampled, total, len(keys))

    return {seed: (report(*sample), report(*prefix))
            for seed, (sample, prefix) in trials.items()}


def _stratified(files, counts, per_file, seed):
    rng = Random(seed)
    estimate = Fraction()
    lower = 0
    for vector in files:
        size = len(vector)
        if size:
            n = min(size, per_file)
            hits = sum(counts[vector[i]] for i in rng.sample(range(size), n))
            lower += hits
            estimate += Fraction(hits * size, n)
    return estimate, lower
