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
    if not isinstance(probe, Column) or not isinstance(build, Column):
        raise ValueError("expected column identities")
    if target != (probe, build):
        return None
    if not (type(per_file) is int and per_file > 0 and type(max_rows) is int
            and max_rows > 0 and type(seed) is int):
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
    rng = Random(seed)
    estimate = Fraction()
    lower = sampled = 0
    for vector in files:
        size = len(vector)
        if size:
            n = min(size, per_file)
            hits = sum(counts[vector[i]] for i in rng.sample(range(size), n))
            lower += hits
            sampled += n
            estimate += Fraction(hits * size, n)
    upper = lower + (total - sampled) * max(counts.values(), default=0)
    point = None if not lower and upper else estimate
    exact = sum(counts[k] for vector in files for k in vector)
    return Comparison(point, lower, upper, exact, sampled, total, len(keys))
