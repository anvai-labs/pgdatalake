"""Unit tests for the pure parts of the publication load drill."""

import unittest

from publication_load_drill import (age_at_start_report, ages_at_publish_start,
                                    around_stamp, bound_seconds,
                                    delay_option,
                                    expected_policy, judge, ledger_lags, literal,
                                    parse_ledger, percentile, publish_durations, server_wide, setting_seconds,
                                    settle_seconds, sleep_seconds, summarize)


class FakeDb:
    """Answers the three questions setting_seconds asks, in order."""

    def __init__(self, source, role_settings, seconds):
        self.answers = [source, str(role_settings), str(seconds)]
        self.asked = []

    def value(self, sql):
        self.asked.append(sql)
        return self.answers[len(self.asked) - 1]


class PercentileTests(unittest.TestCase):
    def test_nearest_rank(self):
        values = list(range(1, 101))
        self.assertEqual(percentile(values, 50), 50)
        self.assertEqual(percentile(values, 95), 95)
        self.assertEqual(percentile(values, 99), 99)
        self.assertEqual(percentile(values, 100), 100)
        self.assertEqual(percentile([7], 99), 7)
        self.assertEqual(percentile([3, 1, 2], 50), 2)

    def test_refusals(self):
        with self.assertRaises(ValueError):
            percentile([], 50)
        with self.assertRaises(ValueError):
            percentile([1], 0)
        with self.assertRaises(ValueError):
            percentile([1], 101)

    def test_summary_reports_a_percentile_only_where_the_count_supports_it(self):
        self.assertEqual(summarize([]), {"count": 0})
        self.assertEqual(summarize([1.0, 2.0, 3.0, 4.0]),
                         {"count": 4, "p50_s": 2.0, "max_s": 4.0})
        twenty = [float(i) for i in range(1, 21)]
        self.assertEqual(summarize(twenty),
                         {"count": 20, "p50_s": 10.0, "p95_s": 19.0, "max_s": 20.0})
        self.assertNotIn("p95_s", summarize(twenty[:19]))
        hundred = [float(i) for i in range(1, 101)]
        self.assertEqual(summarize(hundred), {"count": 100, "p50_s": 50.0, "p95_s": 95.0,
                                              "p99_s": 99.0, "max_s": 100.0})
        self.assertNotIn("p99_s", summarize(hundred[:99]))
        self.assertEqual(summarize([1.004, 1.006])["max_s"], 1.01)
        self.assertEqual(summarize([9.0, 1.0, 2.0])["max_s"], 9.0)


class BoundTests(unittest.TestCase):
    def test_the_worker_sleeps_the_smaller_of_lag_and_delay(self):
        self.assertEqual(bound_seconds(60, 30), 90)
        self.assertEqual(bound_seconds(5, 5), 10)
        self.assertEqual(bound_seconds(5, 30), 10)
        self.assertEqual(bound_seconds(60, 300), 120)

    def test_the_sleep_never_falls_below_one_second(self):
        self.assertEqual(bound_seconds(60, 0), 61)
        self.assertEqual(bound_seconds(5, 1), 6)
        self.assertEqual(sleep_seconds(5, 0), 1)
        self.assertEqual(sleep_seconds(5, 2), 2)
        self.assertEqual(sleep_seconds(5, 30), 5)

    def test_an_instance_delay_that_is_on_shortens_the_sleep(self):
        self.assertEqual(sleep_seconds(600, 30, 3600), 30)
        self.assertEqual(sleep_seconds(600, 300, 60), 60)
        self.assertEqual(sleep_seconds(600, 300, None), 300)
        self.assertEqual(bound_seconds(3600, 30, 5), 3605)
        self.assertEqual(bound_seconds(5, 30, 3600), 10)
        self.assertEqual(bound_seconds(60, 0, 3600), 61)

    def test_the_table_delay_wins_and_an_instance_that_is_off_needs_one(self):
        self.assertEqual(expected_policy(5, 3600), (5, "table"))
        self.assertEqual(expected_policy(5, None), (5, "table"))
        self.assertEqual(expected_policy(None, 3600), (3600, "instance"))
        with self.assertRaises(SystemExit):
            expected_policy(None, None)

    def test_a_delay_under_the_earlier_sleep_waits_for_one_scan(self):
        # the worker slept by lag and instance delay before the table existed
        self.assertEqual(settle_seconds(5, 30, 3600), 32)
        self.assertEqual(settle_seconds(5, 30, 20), 22)
        self.assertEqual(settle_seconds(5, 30, None), 32)
        self.assertEqual(settle_seconds(5, 0, 3600), 0)
        self.assertEqual(settle_seconds(5, 5, 3600), 0)
        self.assertEqual(settle_seconds(60, 30, 3600), 0)
        self.assertEqual(settle_seconds(5, 30, 5), 0)
        self.assertEqual(settle_seconds(5, 6, None), 8)

    def test_the_table_option_and_its_range(self):
        self.assertEqual(delay_option(None), "")
        self.assertEqual(delay_option(5), ", publish_max_delay = '5s'")
        self.assertEqual(delay_option(2592000), ", publish_max_delay = '2592000s'")
        for bad in (4, 0, -1, 2592001):
            with self.assertRaises(SystemExit):
                delay_option(bad)


class SettingReadTests(unittest.TestCase):
    NAME = "lakehouse.publish_max_delay"

    def test_a_server_wide_value_is_read_and_minus_one_is_off(self):
        self.assertEqual(setting_seconds(FakeDb("default", 0, 3600), self.NAME), 3600)
        self.assertIsNone(setting_seconds(FakeDb("configuration file", 0, -1), self.NAME))
        self.assertEqual(setting_seconds(FakeDb("default", 0, 0), "lakehouse.publish_max_lag"), 0)

    def test_a_session_source_is_refused_before_anything_else_is_asked(self):
        db = FakeDb("session", 0, 5)
        with self.assertRaises(SystemExit) as refusal:
            setting_seconds(db, self.NAME)
        self.assertIn("source 'session'", str(refusal.exception))
        self.assertEqual(len(db.asked), 1)

    def test_a_role_or_database_setting_is_refused(self):
        db = FakeDb("default", 1, 5)
        with self.assertRaises(SystemExit) as refusal:
            setting_seconds(db, self.NAME)
        self.assertIn("a role or database setting", str(refusal.exception))
        self.assertEqual(len(db.asked), 2)

    def test_the_role_setting_question_names_the_setting_exactly(self):
        db = FakeDb("default", 0, 5)
        setting_seconds(db, self.NAME)
        self.assertIn("pg_db_role_setting", db.asked[1])
        self.assertIn(f"lower(split_part(c, '=', 1)) = '{self.NAME}'", db.asked[1])
        self.assertNotIn("LIKE", db.asked[1])


class LedgerTests(unittest.TestCase):
    def test_ledger_keeps_every_digit_of_a_snapshot_id(self):
        rows = parse_ledger("1885377268565939685|1798041563123.456000|1798041569000.5|812|1798041568000.9\n"
                            "-9223372036854775807|1000.000000||813|900")
        self.assertEqual(rows, [(1885377268565939685, 1798041563123, 1798041569000, 812,
                                 1798041568000),
                                (-9223372036854775807, 1000, None, 813, 900)])
        self.assertEqual(parse_ledger(""), [])

    def test_lags(self):
        lags, missing = ledger_lags([(7, 1000, 6000, 1, 0), (7, 3500, 6000, 1, 0),
                                     (8, 4000, 4250, 2, 0), (9, 1, None, 3, 0)])
        self.assertEqual(lags, [5.0, 2.5, 0.25])
        self.assertEqual(missing, 1)
        self.assertEqual(ledger_lags([]), ([], 0))

    def test_intervals_around_the_first_snapshot_stamp_of_a_publish(self):
        # publish 1 (xmin 10) wrote snapshots 7 and 8; publish 2 (xmin 11) wrote 9
        ledger = [(7, 1000, 9000, 10, 6000), (7, 3000, 9000, 10, 6000),
                  (8, 5000, 9000, 10, 6000), (9, 9100, 15000, 11, 14100),
                  (9, 9500, None, 12, 0), (6, 1, 2, 13, 1)]
        before, after = around_stamp(ledger, {7: 6400, 8: 7000, 9: 14200})
        self.assertEqual(before, [5.4, 5.1])
        self.assertEqual(after, [2.6, 0.8])
        self.assertEqual(around_stamp([], {}), ([], []))
        # the ledger comes in no order: the minimum counts, not the first row
        self.assertEqual(around_stamp(list(reversed(ledger)), {8: 7000, 9: 14200, 7: 6400}),
                         (before, after))
        self.assertEqual(publish_durations(ledger[:-1]), [3.0, 0.9])
        self.assertEqual(publish_durations([]), [])

    def test_age_of_each_segment_when_its_publish_started(self):
        # snapshot_id, staged_ms, commit_ms, xmin, start_ms
        ledger = [(7, 1000, 9000, 41, 6000), (7, 4000, 9000, 41, 6000),
                  (9, 8000, 15000, 43, 13500), (10, 20000, None, 44, 26000)]
        # the publish without a commit time counts too: its start is known
        self.assertEqual(ages_at_publish_start(ledger), [5.0, 2.0, 5.5, 6.0])
        # a row staged after the publishing transaction began (its clock is
        # the transaction's start) has a negative age, and is kept as it is
        self.assertEqual(ages_at_publish_start([(7, 6200, 9000, 41, 6000)]), [-0.2])
        self.assertEqual(ages_at_publish_start([]), [])

    def test_age_at_start_report(self):
        # staged_at, commit and publish start in ms; the lags (commit minus
        # staged_at) are larger than the ages, so the two cannot be confused
        ledger = [(7, 1000, 14000, 41, 6000), (7, 4000, 14000, 41, 6000),
                  (9, 8000, 30000, 43, 17900)]
        run = {"bound_s": 10, "lags": [13.0, 10.0, 22.0], "expected_samples": 600,
               "unpublished_at_end": 0}
        report = age_at_start_report(ledger, run)
        self.assertEqual(report["age_at_publish_start"],
                         {"count": 3, "p50_s": 5.0, "max_s": 9.9})
        # the smallest age is under the bound and the largest decides
        self.assertIs(report["age_at_publish_start_within_bound"], True)
        self.assertEqual(report["age_at_publish_start_segments_not_covered"], 0)
        over = age_at_start_report(ledger + [(10, 20000, 31000, 44, 30010)], run)
        self.assertEqual(over["age_at_publish_start"]["max_s"], 10.01)
        self.assertIs(over["age_at_publish_start_within_bound"], False)
        # exactly at the bound is within it
        at = age_at_start_report([(7, 1000, 14000, 41, 11000)], run)
        self.assertIs(at["age_at_publish_start_within_bound"], True)
        # the flag speaks of published segments only; the count beside it
        # says how many it does not cover
        left = age_at_start_report(ledger, dict(run, unpublished_at_end=4))
        self.assertIs(left["age_at_publish_start_within_bound"], True)
        self.assertEqual(left["age_at_publish_start_segments_not_covered"], 4)
        self.assertIn("published segments only", left["age_at_publish_start_method"])
        # nothing published: no flag, and the summary says so
        none = age_at_start_report([], dict(run, unpublished_at_end=2))
        self.assertEqual(none["age_at_publish_start"], {"count": 0})
        self.assertIsNone(none["age_at_publish_start_within_bound"])
        self.assertEqual(none["age_at_publish_start_segments_not_covered"], 2)
        self.assertEqual(sorted(report), [
            "age_at_publish_start", "age_at_publish_start_method",
            "age_at_publish_start_segments_not_covered",
            "age_at_publish_start_within_bound"])

    def test_literal(self):
        self.assertEqual(literal("a'b"), "'a''b'")
        self.assertEqual(literal("x"), "'x'")
        self.assertEqual(literal("a'b'c"), "'a''b''c'")


class SettingSourceTests(unittest.TestCase):
    def test_only_a_source_every_backend_has_is_admitted(self):
        for source in ("default", "configuration file", "command line",
                       "environment variable"):
            self.assertTrue(server_wide(source), source)
        for source in ("global", "user", "database", "database user", "client",
                       "session", "override", ""):
            self.assertFalse(server_wide(source), source)


class JudgeTests(unittest.TestCase):
    GOOD = dict(bound_s=10, ages=[0.0, 4.0, 10.0] * 40, lags=[5.2, 10.0, 0.4],
                expected_samples=120, sample_errors=0, segments_without_commit_time=0,
                inserted=600, insert_errors=0, achieved_rate=5.0, declared_rate=5.0,
                failures=0, unpublished_at_end=0, published_rows=600, read_rows=600,
                distinct_ids=600, wrong_values=0)

    def verdict(self, **change):
        return judge({**self.GOOD, **change})

    def test_pass_at_the_edges(self):
        self.assertEqual(self.verdict(), [])
        self.assertEqual(self.verdict(ages=[10.0] * 114), [])
        self.assertEqual(self.verdict(achieved_rate=4.75), [])
        self.assertEqual(self.verdict(achieved_rate=1.9, declared_rate=2.0), [])
        self.assertEqual(self.verdict(ages=[1.0] * 38, expected_samples=40), [])

    def test_each_failure_is_named(self):
        cases = {
            "was sampled at 10.01s": dict(ages=[1.0] * 119 + [10.01]),
            "was sampled at 10.02s": dict(ages=[10.02] + [1.0] * 119),
            "only 37 of about 40 samples": dict(ages=[1.0] * 37, expected_samples=40),
            "marked published 10.03s after": dict(lags=[1.0, 2.0, 10.03, 3.0]),
            "no age was sampled": dict(ages=[]),
            "never showed pending work": dict(ages=[0.0] * 120),
            "only 113 of about 120 samples": dict(ages=[1.0] * 113),
            "1 samples failed": dict(sample_errors=1),
            "marked published 10.50s after": dict(lags=[10.5] + [1.0] * 500),
            "marked published 10.01s after": dict(lags=[5.0, 10.01]),
            "ledger lag could be computed": dict(lags=[]),
            "have no commit time": dict(segments_without_commit_time=1),
            "no row was inserted": dict(inserted=0, published_rows=0, read_rows=0,
                                        distinct_ids=0),
            "1 inserts failed": dict(insert_errors=1),
            "achieved rate was 4.74": dict(achieved_rate=4.74),
            "achieved rate was 9.40": dict(achieved_rate=9.4, declared_rate=10.0),
            "consecutive failures": dict(failures=1),
            "1 segments were still unpublished": dict(unpublished_at_end=1),
            "599 rows are in published segments": dict(published_rows=599),
            "601 rows are in published segments": dict(published_rows=601),
            "the table returns 599 rows, 600": dict(read_rows=599, distinct_ids=599),
            "the table returns 601 rows, 600": dict(read_rows=601, distinct_ids=601),
            "but 599 distinct ids": dict(distinct_ids=599),
            "1 rows do not carry their value": dict(wrong_values=1),
        }
        for text, change in cases.items():
            with self.subTest(text=text):
                reasons = self.verdict(**change)
                self.assertTrue(any(text in r for r in reasons), reasons)

    def test_a_run_of_full_size_at_another_bound(self):
        ok = dict(bound_s=90, ages=[61.0] * 606, lags=[61.2] * 3000,
                  expected_samples=606, inserted=3000, published_rows=3000,
                  read_rows=3000, distinct_ids=3000)
        self.assertEqual(self.verdict(**ok), [])
        self.assertEqual(self.verdict(**{**ok, "ages": [90.0] * 606,
                                         "lags": [90.0] * 3000}), [])
        for at in (0, 3, 5, 1500, 2997, 2999):
            lags = [61.2] * 3000
            lags[at] = 90.01
            with self.subTest(lag_at=at):
                self.assertEqual(len(self.verdict(**{**ok, "lags": lags})), 1)
        for at in (0, 1, 300, 604, 605):
            ages = [61.0] * 606
            ages[at] = 90.01
            with self.subTest(age_at=at):
                self.assertEqual(len(self.verdict(**{**ok, "ages": ages})), 1)
        # under this bound, over the other test's
        self.assertEqual(self.verdict(**{**ok, "lags": [11.0] * 3000,
                                         "ages": [11.0] * 606}), [])

    def test_a_bound_under_ten_seconds(self):
        self.assertEqual(len(self.verdict(bound_s=7, ages=[1.0] * 119 + [7.5],
                                          lags=[5.0])), 1)
        self.assertEqual(len(self.verdict(bound_s=7, ages=[1.0] * 120,
                                          lags=[5.0, 7.5])), 1)

    def test_one_fault_gives_one_reason(self):
        self.assertEqual(len(self.verdict(lags=[5.0, 10.01])), 1)
        self.assertEqual(len(self.verdict(wrong_values=1)), 1)


if __name__ == "__main__":
    unittest.main()
