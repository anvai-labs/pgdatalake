"""Offline host control for sparse signed keys on four existing filtered passes."""
from binascii import crc32
import json
from struct import Struct

from grouped_joint import bounds
from grouped_scope import IntEquality, Scope
from grouped_selectivity import project


_SLOT = Struct("<qB")


def summarize(history, streams, scratch, *, certified=False):
    """Return covered_overlap inputs for both crossed holdouts, or decline.

    Host certifies one authorized, immutable, separable producer with unique
    non-null signed keys. Streams must be complete and bound to history in
    execution then alias order. Scratch is an exclusive zeroed bytearray.
    """
    if (certified is not True or type(scratch) is not bytearray or any(scratch)
            or type(streams) not in (tuple, list) or len(streams) != 4
            or type(history) not in (tuple, list) or len(history) != 2
            or type(history[0]) is not tuple or len(history[0]) != 3):
        return None
    first = history[0][0]
    prior = project(history, first, separable=True)
    if not prior:
        return None
    (a, b), (c, d) = (entry[0].bindings for entry in history)
    if a.output == b.output or a == c or b == d:
        return None
    groups = prior["groups"]
    totals = [passed for _, _, counts in history for passed, _ in counts]
    slots = len(scratch) // _SLOT.size
    # Linear hashing. Split the first (slots - base) buckets in two,
    # preserving every previous winner as the scratch budget increases.
    base = 1 << (slots.bit_length() - 1) if slots else 0
    try:
        for i, stream in enumerate(streams):
            count = 0
            for key in stream:
                count += 1
                if type(key) is not int or not -2**63 <= key < 2**63 or count > totals[i]:
                    return None
                if not slots:
                    continue
                code = crc32(key.to_bytes(8, "little", signed=True))
                bucket = code % base
                if bucket < slots - base:
                    bucket = code % (base * 2)
                offset = bucket * _SLOT.size
                old, flags = _SLOT.unpack_from(scratch, offset)
                # The minimum only decreases. A final winner was retained
                # from its first appearance, even across earlier streams.
                if flags and old < key:
                    continue
                if not flags or old != key:
                    flags = 0
                if flags & (0b0101 << (i % 2)):  # duplicate or conflicting value
                    return None
                _SLOT.pack_into(scratch, offset, key, flags | (1 << i))
            if count != totals[i]:
                return None

        covered = 0
        hits = [0] * 4
        common = [0, 0]
        for index in range(slots):
            _, flags = _SLOT.unpack_from(scratch, index * _SLOT.size)
            if flags:
                covered += 1
                for i in range(4):
                    hits[i] += (flags >> i) & 1
                common[0] += flags == 0b1001
                common[1] += flags == 0b0110
        for i in (0, 1):
            if totals[i] - hits[i] + totals[i + 2] - hits[i + 2] > groups - covered:
                return None
        return [[groups, covered, common[j], totals[left], hits[left], totals[right], hits[right]]
                for j, (left, right) in enumerate(((0, 3), (2, 1)))]
    finally:
        for offset in range(0, slots * _SLOT.size, _SLOT.size):
            _SLOT.pack_into(scratch, offset, 0, 0)


def replay(estimate):
    """Rekey the PG19 fixture distributions and add two selective outputs."""
    report = []
    for left_period, right_period in ((2, 64), (4, 64), (64, 64)):
        groups = 4096
        # One distinct int64 key per group. No dense positions in the observer.
        keys = [(i - groups // 2) * 1000000007 for i in range(groups)]
        left = [[k for i, k in enumerate(keys) if i % left_period == v] for v in (0, 1)]
        right = [[k for i, k in enumerate(keys) if (i // 2) % right_period == v] for v in (0, 1)]
        history = []
        for i in (0, 1):
            scope = Scope("fixture", "offline", "synthetic", 1, "two outputs",
                          (IntEquality(2, i), IntEquality(3, 1 - i)))
            counts = tuple((len(s), groups - len(s)) for s in (left[i], right[1 - i]))
            history.append((scope, groups, counts))
        arms = []
        for budget in (0, 1024, 2048, 8192, 36864):
            streams = (iter(left[0]), reversed(right[1]), reversed(left[1]), iter(right[0]))
            rows = summarize(history, streams, bytearray(budget), certified=True)
            intervals = [estimate(row) for row in rows]
            if arms and any(not a <= lo <= hi <= b for (a, b), (lo, hi)
                            in zip(arms[-1]["bounds"], intervals, strict=True)):
                raise ValueError("additional capacity widened a bound")
            arms.append(dict(bytes=budget, counts=rows, bounds=intervals))
        exact = [len(set(x) & set(y)) for x, y in zip(left, right, strict=True)]
        if any(not lo <= n <= hi for arm in arms
               for (lo, hi), n in zip(arm["bounds"], exact, strict=True)):
            raise ValueError("held-out count outside feasible interval")
        report.append(dict(periods=[left_period, right_period], actual=exact, arms=arms))
    return report


if __name__ == "__main__":
    print(json.dumps(replay(bounds), indent=2))
