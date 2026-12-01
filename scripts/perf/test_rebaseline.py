import unittest

from rebaseline import verify_paired_results


class PairedResultsTests(unittest.TestCase):
    def test_matches_with_reordered_duplicate_rows(self):
        self.check_results([(10,), (20,), (20,)], [(20,), (10,), (20,)])

    def test_rejects_stable_disagreement_between_modes(self):
        with self.assertRaisesRegex(ValueError, "q9.*mismatch"):
            self.check_results([(10,), (20,), (20,)], [(10,), (20,), (30,)])

    def test_requires_both_modes(self):
        with self.assertRaisesRegex(ValueError, "q9.*cache modes"):
            verify_paired_results("q9", [{"mode": "off", "rows": 0, "digest": "empty"}])

    @staticmethod
    def check_results(cache_off, cache_on):
        from pinned_receipt import result_digest

        samples = []
        for mode, rows in (("off", cache_off), ("on", cache_on)):
            count, digest = result_digest(rows)
            samples.extend([{"mode": mode, "rows": count, "digest": digest}] * 2)
        verify_paired_results("q9", samples)
