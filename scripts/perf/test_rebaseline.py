import unittest

from rebaseline import collect_samples, verify_paired_results


class PairedResultsTests(unittest.TestCase):
    def test_paired_measurement_uses_one_transaction_and_records_effective_mode(self):
        class TransactionPoolCursor:
            backend = None
            capacity = None

            def execute(self, statement, args=()):
                if statement == "BEGIN":
                    self.backend = 37
                elif statement == "ROLLBACK":
                    self.backend = None
                else:
                    assert self.backend is not None, statement
                    if statement.startswith("SET LOCAL"):
                        assert statement == "SET LOCAL lakehouse.cache_max_bytes_kb = %s"
                        self.capacity, = args
                    elif statement.startswith("EXPLAIN"):
                        self.rows = [("Foreign Scan",)]
                    elif statement.startswith("SELECT pg_backend_pid()"):
                        assert "pg_settings" in statement and "lakehouse.cache_max_bytes_kb" in statement
                        self.rows = [(self.backend, self.capacity)]
                    elif statement == "SELECT measurement":
                        self.rows = [(10,), (20,), (20,)]
                    elif statement.endswith("FROM lakehouse.origin_stats()"):
                        self.rows = [(1, 2, 3, 4, 5, 0, 0)]

            def fetchone(self):
                return self.rows[0]

            def fetchall(self):
                return self.rows

        cursor = TransactionPoolCursor()
        plan, samples = collect_samples(cursor, "SELECT measurement", 2)
        self.assertEqual(plan, "Foreign Scan")
        self.assertEqual([sample["mode"] for sample in samples], ["off", "on", "on", "off"])
        self.assertEqual([s["cache_max_bytes_kb"] for s in samples], [0, 262144, 262144, 0])
        self.assertEqual({sample["backend_pid"] for sample in samples}, {37})
        self.assertTrue(all(sample["rows"] == 3 for sample in samples))
        self.assertIsNone(cursor.backend)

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
