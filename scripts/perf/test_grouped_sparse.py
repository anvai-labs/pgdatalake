"""Offline checks for bounded, host-private grouped membership."""
from dataclasses import replace
from itertools import product
import json
import unittest

from grouped_capture import ROOT
from grouped_scope import IntEquality, Scope
from grouped_sparse import replay, summarize


def sample(groups, streams):
    def observation(i):
        key = Scope("role", "mode", "table", 7, "template",
                    (IntEquality(2, i), IntEquality(3, 1 - i)))
        return key, groups, tuple((len(s), groups - len(s)) for s in streams[2 * i:2 * i + 2])
    return observation(0), observation(1)


class Sparse(unittest.TestCase):
    def test_collisions_preserve_exact_membership_and_erase_scratch(self):
        lo, hi = -(1 << 63), (1 << 63) - 1
        streams = ((hi, lo), (hi,), (), (lo,))
        history = sample(3, streams)
        for n in (9, 17):
            scratch = bytearray(n)
            for order in (streams, tuple(reversed(s) for s in streams)):
                self.assertEqual(summarize(history, order, scratch, certified=True),
                                 [[3, 1, 1, 2, 1, 1, 1], [3, 1, 0, 0, 0, 1, 0]])
                self.assertFalse(any(scratch))
        self.assertEqual(summarize(history, streams, bytearray(8), certified=True),
                         [[3, 0, 0, 2, 0, 1, 0], [3, 0, 0, 0, 0, 1, 0]])

    def test_every_three_key_assignment(self):
        keys = (-1000000000000, 0, 8000000001)
        # Each output is either unselected or in one of two disjoint classes.
        for states in product(range(3), repeat=6):
            streams = tuple(tuple(k for k, v in zip(keys, states[start:start + 3]) if v == term)
                            for start, term in ((0, 1), (3, 2), (0, 2), (3, 1)))
            for n in (0, 9, 36):
                rows = summarize(sample(3, streams), streams, bytearray(n), certified=True)
                for stats, (left, right) in zip(rows, ((0, 3), (2, 1)), strict=True):
                    total, size, common, a, x, b, y = stats
                    exact = len(set(streams[left]) & set(streams[right]))
                    self.assertLessEqual(common + max(0, (a - x) + (b - y) - (total - size)), exact)
                    self.assertGreaterEqual(common + min(a - x, b - y), exact)

    def test_extra_slots_only_split_existing_buckets(self):
        keys = [i * 1000000007 for i in range(-32, 32)]
        streams = (keys[::2], keys[1::4], keys[1::2], keys[::4])
        previous = None
        for slots in range(80):
            rows = summarize(sample(len(keys), streams), streams, bytearray(9 * slots), certified=True)
            if previous:
                for old, new in zip(previous, rows, strict=True):
                    self.assertTrue(all(x <= y for x, y in zip(old, new, strict=True)))
            previous = rows

    def test_refuse_bad_evidence(self):
        streams = ((1,), (2,), (2,), (1,))
        history = sample(3, streams)
        scratch = bytearray(9)
        self.assertIsNone(summarize(history, streams, scratch))
        a, (key, size, counts) = history
        for change in (dict(snapshot=9), dict(visibility="other"), dict(bindings=a[0].bindings)):
            self.assertIsNone(summarize((a, (replace(key, **change), size, counts)),
                                        streams, scratch, certified=True))
        for last in ((), (None,), (True,), (2**63,), (-2**63-1,), (1, 3)):
            self.assertIsNone(summarize(history, streams[:3] + (last,), scratch, certified=True))
            self.assertFalse(any(scratch))
        for invalid in (((1,), (), (1,), ()), ((1, 1), (), (), ())):
            self.assertIsNone(summarize(sample(3, invalid), invalid, scratch, certified=True))
        self.assertIsNone(summarize(history, streams[:3], scratch, certified=True))
        self.assertIsNone(summarize(history, streams, bytearray([1] * 9), certified=True))
        # Both left classes exhaust the population but one key passes right alone.
        impossible = ((2,), (1,), (3,), ())
        self.assertIsNone(summarize(sample(2, impossible), impossible, scratch, certified=True))

    def test_interrupted_pass(self):
        def broken():
            yield 3
            raise RuntimeError("interrupted")
        streams = ((1,), (2,), (2,), (1,))
        scratch = bytearray(36)
        with self.assertRaises(RuntimeError):
            summarize(sample(3, streams), streams[:3] + (broken(),), scratch, certified=True)
        self.assertFalse(any(scratch))

    def test_receipt(self):
        path = ROOT / "specs/lakehouse/modules/fixtures/tpcds-hotspots/grouped-sparse.json"

        def reference(row):
            total, covered, common, left, x, right, y = row
            a, b = left - x, right - y
            return [common + max(0, a + b - (total - covered)), common + min(a, b)]

        self.assertEqual(replay(reference), json.loads(path.read_text()))
