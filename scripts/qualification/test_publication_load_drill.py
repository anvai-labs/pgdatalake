"""Unit tests for the pure parts of the publication load drill."""

import argparse
import unittest

from publication_load_drill import (EXTENSIONS_SQL, MANAGED_SQL, WRITE_MODE_SQL,
                                    age_at_start_report, ages_at_publish_start,
                                    around_stamp, bound_seconds, build_identity,
                                    build_run, database_refusal, delay_option,
                                    drill_ddl, extension_refusal,
                                    extensions_of, finish_receipt,
                                    preflight,
                                    expected_policy, judge, ledger_lags, literal,
                                    parse_ledger, percentile, publish_durations, server_wide, setting_seconds,
                                    settle_seconds, sleep_seconds, summarize,
                                    table_ddl, timing_report, within)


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
        # the times keep the fraction of a millisecond the server gives
        self.assertEqual(rows, [(1885377268565939685, 1798041563123.456, 1798041569000.5,
                                 812, 1798041568000.9),
                                (-9223372036854775807, 1000.0, None, 813, 900.0)])
        self.assertIsInstance(rows[0][0], int)
        self.assertIsInstance(rows[0][3], int)
        self.assertEqual(parse_ledger(""), [])

    def test_a_fraction_of_a_millisecond_over_the_bound_is_over_it(self):
        # staged at ...000.100 ms, started 10 s and 0.4 ms later
        rows = parse_ledger("7|1798041563000.100000|1798041580000.000000|41"
                            "|1798041573000.500000")
        report = age_at_start_report(rows, {"bound_s": 10, "unpublished_at_end": 0})
        self.assertIs(report["age_at_publish_start_within_bound"], False)
        rows = parse_ledger("7|1798041563000.100000|1798041580000.000000|41"
                            "|1798041573000.100000")
        report = age_at_start_report(rows, {"bound_s": 10, "unpublished_at_end": 0})
        self.assertIs(report["age_at_publish_start_within_bound"], True)

    COUNTS = dict(expected_samples=120, sample_errors=0, inserted=600, insert_errors=0,
                  achieved_rate=5.0, declared_rate=5.0, failures=0, unpublished_at_end=0,
                  published_rows=600, read_rows=600, distinct_ids=600, wrong_values=0)

    def test_the_run_the_verdict_reads(self):
        # ages at start 5, 2 and 9.9 s; lags 13, 10 and 22 s; one row more
        # without a commit time, whose age at start (6 s) still counts
        ledger = [(7, 1000, 14000, 41, 6000), (7, 4000, 14000, 41, 6000),
                  (9, 8000, 30000, 43, 17900), (10, 20000, None, 44, 26000)]
        run = build_run(10, [0.0, 12.0], ledger, self.COUNTS)
        self.assertEqual(run["bound_s"], 10)
        self.assertEqual(run["ages"], [0.0, 12.0])
        self.assertEqual(run["start_ages"], [5.0, 2.0, 9.9, 6.0])
        self.assertEqual(run["lags"], [13.0, 10.0, 22.0])
        self.assertEqual(run["segments_without_commit_time"], 1)
        for name, value in self.COUNTS.items():
            self.assertEqual(run[name], value)
        # the lags are over the bound and the ages at start are not: a run
        # that took one for the other would fail here
        self.assertEqual(judge(build_run(10, [0.0, 12.0] * 60, ledger[:3], self.COUNTS)), [])
        late = judge(build_run(10, [0.0, 1.0] * 60, [(7, 1000, 12000, 41, 11500)], self.COUNTS))
        self.assertEqual(len(late), 1)
        self.assertIn("a publication started 10.5s after", late[0])

    def test_the_receipt_carries_the_timing_fields_and_names_its_measure(self):
        ledger = [(7, 1000, 14000, 41, 6000), (9, 8000, 30000, 43, 17900)]
        run = build_run(10, [0.0, 12.0] * 60, ledger, self.COUNTS)
        receipt = finish_receipt({"drill": "d", "bound_s": 10}, ledger, run,
                                 {"publishes": 2})
        self.assertEqual(list(receipt)[:2], ["drill", "bound_s"])
        self.assertEqual(list(receipt)[-4:],
                         ["publishes", "verdict_measure", "verdict", "reasons"])
        for name, value in timing_report(ledger, run).items():
            self.assertEqual(receipt[name], value)
        self.assertIn("age_at_publish_start", receipt["verdict_measure"])
        self.assertIn("since 2026-12-27", receipt["verdict_measure"])
        self.assertEqual(receipt["verdict"], "PASS")
        self.assertEqual(receipt["reasons"], [])
        late = [(7, 1000, 14000, 41, 11500)]
        failed = finish_receipt({}, late, build_run(10, [0.0, 1.0] * 60, late, self.COUNTS), {})
        self.assertEqual(failed["verdict"], "FAIL")
        self.assertEqual(failed["reasons"], judge(build_run(10, [0.0, 1.0] * 60, late, self.COUNTS)))
        self.assertEqual(len(failed["reasons"]), 1)
        # two faults: both reasons are in the receipt, in judge()'s order
        counts = dict(self.COUNTS, wrong_values=3)
        both = finish_receipt({}, late, build_run(10, [0.0, 1.0] * 60, late, counts), {})
        self.assertEqual(both["verdict"], "FAIL")
        self.assertEqual(len(both["reasons"]), 2)
        self.assertIn("a publication started 10.5s after", both["reasons"][0])
        self.assertIn("3 rows do not carry their value", both["reasons"][1])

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

    def test_within_uses_the_values_as_measured(self):
        self.assertIsNone(within([], 10))
        self.assertIs(within([1.0, 10.0], 10), True)
        # the summary would show 10.0; the answer on the bound must not
        self.assertEqual(summarize([10.004])["max_s"], 10.0)
        self.assertIs(within([10.004], 10), False)
        self.assertIs(within([-0.5], 10), True)
        # an age far below zero is within the bound; it is not an error here
        self.assertIs(within([-86400.0], 10), True)
        self.assertIs(within([-86400.0, 10.004], 10), False)
        report = age_at_start_report([(7, 1000, 14000, 41, 11004)],
                                     {"bound_s": 10, "unpublished_at_end": 0})
        self.assertEqual(report["age_at_publish_start"]["max_s"], 10.0)
        self.assertIs(report["age_at_publish_start_within_bound"], False)
        self.assertIn("as measured", report["age_at_publish_start_method"])
        self.assertIn("negative age", report["age_at_publish_start_method"])
        self.assertIn("statement of its own", report["age_at_publish_start_method"])

    def test_timing_report(self):
        # staged_at, commit, publish start in ms: ages at start 5, 2 and 9.9 s,
        # lags 13, 10 and 22 s, sampled ages up to 12 s, bound 10 s
        ledger = [(7, 1000, 14000, 41, 6000), (7, 4000, 14000, 41, 6000),
                  (9, 8000, 30000, 43, 17900)]
        run = {"bound_s": 10, "ages": [0.0, 12.0, 3.0], "lags": [13.0, 10.0, 22.0],
               "unpublished_at_end": 0}
        report = timing_report(ledger, run)
        self.assertEqual(report["sampled_oldest_age"],
                         {"count": 3, "p50_s": 3.0, "max_s": 12.0})
        self.assertIs(report["sampled_oldest_age_within_bound"], False)
        self.assertEqual(report["ledger_lag"],
                         {"count": 3, "p50_s": 13.0, "max_s": 22.0})
        self.assertIs(report["ledger_lag_within_bound"], False)
        self.assertEqual(report["age_at_publish_start"],
                         {"count": 3, "p50_s": 5.0, "max_s": 9.9})
        self.assertIs(report["age_at_publish_start_within_bound"], True)
        # two publishes: 8 s and 12.1 s from start to commit, in commit order
        self.assertEqual(report["publish_duration"],
                         {"count": 2, "p50_s": 8.0, "max_s": 12.1})
        # each earlier measure has its own answer
        mixed = timing_report(ledger, dict(run, ages=[0.0, 9.0], lags=[10.0, 10.01]))
        self.assertIs(mixed["sampled_oldest_age_within_bound"], True)
        self.assertIs(mixed["ledger_lag_within_bound"], False)
        mixed = timing_report(ledger, dict(run, ages=[10.01], lags=[10.0]))
        self.assertIs(mixed["sampled_oldest_age_within_bound"], False)
        self.assertIs(mixed["ledger_lag_within_bound"], True)
        empty = timing_report([], dict(run, ages=[], lags=[]))
        self.assertIsNone(empty["sampled_oldest_age_within_bound"])
        self.assertIsNone(empty["ledger_lag_within_bound"])
        self.assertIsNone(empty["age_at_publish_start_within_bound"])
        self.assertEqual(empty["publish_duration"], {"count": 0})
        self.assertEqual(sorted(report), [
            "age_at_publish_start", "age_at_publish_start_method",
            "age_at_publish_start_segments_not_covered",
            "age_at_publish_start_within_bound", "earlier_measures_note",
            "ledger_lag", "ledger_lag_within_bound", "publish_duration",
            "publish_duration_method", "sampled_oldest_age",
            "sampled_oldest_age_within_bound"])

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
    # start_ages: each published segment's age when its publication started,
    # the one timing measure the verdict judges
    GOOD = dict(bound_s=10, ages=[0.0, 4.0, 10.0] * 40, lags=[5.2, 10.0, 0.4],
                start_ages=[4.9, 10.0, -0.2],
                expected_samples=120, sample_errors=0, segments_without_commit_time=0,
                inserted=600, insert_errors=0, achieved_rate=5.0, declared_rate=5.0,
                failures=0, unpublished_at_end=0, published_rows=600, read_rows=600,
                distinct_ids=600, wrong_values=0)

    def verdict(self, **change):
        return judge({**self.GOOD, **change})

    def test_pass_at_the_edges(self):
        self.assertEqual(self.verdict(), [])
        self.assertEqual(self.verdict(start_ages=[10.0] * 114), [])
        self.assertEqual(self.verdict(start_ages=[-3.0]), [])
        # a negative age is under the bound however large: only an age over
        # the bound is a miss
        self.assertEqual(self.verdict(start_ages=[-11.0, 1.0]), [])
        self.assertEqual(self.verdict(achieved_rate=4.75), [])
        self.assertEqual(self.verdict(achieved_rate=1.9, declared_rate=2.0), [])
        self.assertEqual(self.verdict(ages=[1.0] * 38, expected_samples=40), [])

    def test_the_earlier_measures_decide_nothing(self):
        # a publication that starts in time and then runs long passes: the
        # sampled age and the ledger lag are far over the bound
        self.assertEqual(self.verdict(ages=[0.0, 4.0, 300.0] * 40), [])
        self.assertEqual(self.verdict(lags=[5.2, 300.0, 0.4]), [])
        self.assertEqual(self.verdict(ages=[250.0] * 120, lags=[400.0] * 3), [])
        # and they do not save a run whose publication started late
        late = self.verdict(start_ages=[4.9, 10.01], ages=[1.0] * 120, lags=[1.0])
        self.assertEqual(len(late), 1)
        self.assertIn("a publication started 10.01s after", late[0])
        # no lag at all is not a reason of its own: the segments without a
        # commit time are counted, and nothing published is named below
        self.assertEqual(self.verdict(lags=[]), [])

    def test_each_failure_is_named(self):
        cases = {
            "a publication started 10.01s after": dict(start_ages=[1.0] * 119 + [10.01]),
            "a publication started 10.02s after": dict(start_ages=[10.02] + [1.0] * 119),
            "a publication started 10.5s after": dict(start_ages=[10.5] + [1.0] * 500),
            "over the bound of 10s": dict(start_ages=[5.0, 10.004]),
            # the age is shown as measured: two decimals would print the
            # bound itself beside "over the bound"
            "a publication started 10.004s after": dict(start_ages=[5.0, 10.004]),
            "a publication started 10.0004s after": dict(start_ages=[10.0004]),
            "a publication started 10.000001s after": dict(start_ages=[10.000001]),
            "a publication started 11s after": dict(start_ages=[11.0]),
            "no segment was published": dict(start_ages=[]),
            "only 37 of about 40 samples": dict(ages=[1.0] * 37, expected_samples=40),
            "no age was sampled": dict(ages=[]),
            "never showed pending work": dict(ages=[0.0] * 120),
            "only 113 of about 120 samples": dict(ages=[1.0] * 113),
            "1 samples failed": dict(sample_errors=1),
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

    def test_a_publisher_that_never_publishes_fails(self):
        # nothing published: no start age, every segment left, no row published
        reasons = self.verdict(start_ages=[], lags=[], unpublished_at_end=600,
                               published_rows=0, ages=[0.0] + [300.0] * 119)
        self.assertTrue(any("no segment was published" in r for r in reasons), reasons)
        self.assertTrue(any("600 segments were still unpublished" in r
                            for r in reasons), reasons)
        self.assertTrue(any("0 rows are in published segments" in r
                            for r in reasons), reasons)
        # the last segments left behind fail the run though every published
        # one started in time
        reasons = self.verdict(unpublished_at_end=3, published_rows=597)
        self.assertEqual(len(reasons), 2, reasons)

    def test_a_run_of_full_size_at_another_bound(self):
        ok = dict(bound_s=90, ages=[61.0] * 606, lags=[61.2] * 3000,
                  start_ages=[60.9] * 3000,
                  expected_samples=606, inserted=3000, published_rows=3000,
                  read_rows=3000, distinct_ids=3000)
        self.assertEqual(self.verdict(**ok), [])
        self.assertEqual(self.verdict(**{**ok, "start_ages": [90.0] * 3000}), [])
        for at in (0, 3, 5, 1500, 2997, 2999):
            start_ages = [60.9] * 3000
            start_ages[at] = 90.01
            with self.subTest(start_age_at=at):
                self.assertEqual(len(self.verdict(**{**ok, "start_ages": start_ages})), 1)
        # under this bound, over the other test's
        self.assertEqual(self.verdict(**{**ok, "start_ages": [11.0] * 3000}), [])

    def test_a_bound_under_ten_seconds(self):
        self.assertEqual(len(self.verdict(bound_s=7, start_ages=[1.0] * 119 + [7.5])), 1)
        self.assertEqual(self.verdict(bound_s=7, start_ages=[7.0], lags=[5.0, 7.5],
                                      ages=[1.0] * 119 + [7.5]), [])

    def test_one_fault_gives_one_reason(self):
        self.assertEqual(len(self.verdict(start_ages=[5.0, 10.01])), 1)
        self.assertEqual(len(self.verdict(start_ages=[])), 1)
        self.assertEqual(len(self.verdict(wrong_values=1)), 1)


class TableDdlTests(unittest.TestCase):
    def test_every_setting_goes_through_the_tables_row(self):
        # The stock package has no table options, so nothing goes through
        # WITH (...). The table is attached first: a setting needs the
        # table's row, and the table is empty when its write mode is set.
        statements = table_ddl("pub_drill_load", "pubdrill.load", "pubdrill_srv", 5)
        self.assertEqual(statements.splitlines(), [
            "CREATE TABLE pub_drill_load (id bigint, val text) USING lakehouse;",
            "SELECT lakehouse.attach_table('pub_drill_load'::regclass,"
            " 'pubdrill.load', 'pubdrill_srv');",
            "SELECT lakehouse.set_table_option('pub_drill_load'::regclass,"
            " 'write_mode', 'staged');",
            "SELECT lakehouse.set_table_option('pub_drill_load'::regclass,"
            " 'auto_publish', 'on');",
            "SELECT lakehouse.set_table_option('pub_drill_load'::regclass,"
            " 'publish_max_delay', '5s');"])
        self.assertTrue(statements.endswith("\n"))

    def test_a_table_that_follows_the_instance_gets_no_delay(self):
        statements = table_ddl("t", "n.t", "s", None).splitlines()
        self.assertEqual(len(statements), 4)
        self.assertEqual(statements[-1], "SELECT lakehouse.set_table_option('t'::regclass,"
                                         " 'auto_publish', 'on');")
        self.assertNotIn("publish_max_delay", "\n".join(statements))
        # the long delay the server takes
        self.assertIn("'publish_max_delay', '2592000s'",
                      table_ddl("t", "n.t", "s", 2592000))


class ExtensionTests(unittest.TestCase):
    def test_both_extensions_are_read(self):
        self.assertEqual(extensions_of("lakehouse|0.16\nlakehouse_managed|1.0\n"),
                         {"lakehouse": "0.16", "lakehouse_managed": "1.0"})
        self.assertEqual(extensions_of("lakehouse|0.16\n"), {"lakehouse": "0.16"})
        self.assertEqual(extensions_of(""), {})

    def test_a_database_without_managed_tables_is_refused(self):
        # the fork has its managed tables in lakehouse, the stock package in
        # lakehouse_managed
        self.assertIsNone(extension_refusal({"lakehouse": "0.16"}, True))
        self.assertIsNone(extension_refusal(
            {"lakehouse": "0.1", "lakehouse_managed": "1.0"}, True))
        reader_only = extension_refusal({"lakehouse": "0.1"}, False)
        self.assertIn("no managed tables", reader_only)
        # the hint names the major whose stock package has managed tables
        self.assertIn("stock package for PostgreSQL 19 run"
                      " CREATE EXTENSION lakehouse_managed CASCADE", reader_only)
        missing = extension_refusal({}, True)
        self.assertIn("lakehouse extension is not installed", missing)
        # with neither, the reader is named first
        self.assertEqual(extension_refusal({}, False), missing)


class IdentityTests(unittest.TestCase):
    def test_the_receipt_names_both_extensions(self):
        args = argparse.Namespace(commit="c", build="stock package, CI artifact",
                                  fixture=["Lakekeeper 1.0"])
        identity = build_identity(args, {"lakehouse": "0.1", "lakehouse_managed": "1.0"}, 0)
        self.assertEqual(identity, {
            "drill": "publication load drill (module 04c, R2 gate)",
            "evidence": "local runtime against the emulator fixture stack"
                        " (RULES section 10)",
            "commit": "c",
            "build": "stock package, CI artifact",
            "fixtures": ["Lakekeeper 1.0"],
            # the reader's version, as the earlier receipts name it
            "extension_version": "0.1",
            "extensions": {"lakehouse": "0.1", "lakehouse_managed": "1.0"},
            "started_utc": "1970-01-01T00:00:00Z"})
        fork = build_identity(args, {"lakehouse": "0.16"}, 0)
        self.assertEqual(fork["extension_version"], "0.16")
        self.assertEqual(fork["extensions"], {"lakehouse": "0.16"})


class WiringTests(unittest.TestCase):
    def test_the_questions_the_drill_asks(self):
        for name in ("lakehouse", "lakehouse_managed"):
            self.assertIn(f"'{name}'", EXTENSIONS_SQL)
        self.assertIn("lakehouse.managed_tables", MANAGED_SQL)
        self.assertIn("lakehouse.set_table_option(regclass,text,text)", WRITE_MODE_SQL)
        self.assertIn("write_mode", WRITE_MODE_SQL)

    def test_the_database_from_what_psql_answers(self):
        self.assertIsNone(database_refusal("lakehouse|0.16\n", "t"))
        self.assertIsNone(database_refusal("lakehouse|0.1-fdw\nlakehouse_managed|0.16\n", "t"))
        # the second answer is yes only when it is `t`
        reader_only = database_refusal("lakehouse|0.1-fdw\n", "f")
        self.assertIn("no managed tables", reader_only)
        for answer in ("f", "", None):
            self.assertTrue(database_refusal("lakehouse|0.1-fdw\n", answer), answer)
        missing = database_refusal("", "f")
        self.assertIn("lakehouse extension is not installed", missing)
        self.assertTrue(database_refusal("", "t"))

    def test_the_drill_sends_the_statements_with_its_delay(self):
        sent = drill_ddl(5)
        self.assertIn("'publish_max_delay', '5s'", sent)
        self.assertEqual(sent.count("lakehouse.set_table_option('pub_drill_load'::regclass,"), 3)
        self.assertNotIn("WITH", sent)
        self.assertNotIn("publish_max_delay", drill_ddl(None))
        self.assertEqual(drill_ddl(None).count("lakehouse.set_table_option("), 2)
        for delay in (5, None):
            self.assertTrue(all(line.startswith(" " * 12) for line in drill_ddl(delay).splitlines()))


class Scripted:
    """Answers questions in the order given, and remembers them."""

    def __init__(self, answers):
        self.answers, self.asked = list(answers), []

    def value(self, sql):
        self.asked.append(sql)
        return self.answers[len(self.asked) - 1]


class PreflightTests(unittest.TestCase):
    # a worker; the time stamps; the reader with managed tables; the two
    # functions; write_mode; no worker of another role; the instance's
    # delay and the lag, each from the server
    OK = ["1", "on", "lakehouse|0.16", "t", "f", "f", "t", "0",
          "default", "0", "3600", "default", "0", "30"]

    def preflight(self, answers, delay=10):
        db = Scripted(answers)
        try:
            return preflight(db, delay), None, db.asked
        except SystemExit as refusal:
            return None, str(refusal), db.asked

    def test_what_is_asked_before_anything_is_created(self):
        state, refusal, asked = self.preflight(self.OK)
        self.assertIsNone(refusal)
        self.assertEqual(state, {
            "extensions": {"lakehouse": "0.16"}, "delay": 10, "delay_s": 10,
            "delay_source": "table", "instance_delay_s": 3600, "lag_s": 30, "bound_s": 20})
        self.assertEqual(asked[1:4], ["SHOW track_commit_timestamp", EXTENSIONS_SQL, MANAGED_SQL])
        self.assertIn("lakehouse publisher", asked[0])
        self.assertIn("publish_policy(regclass)", asked[4])
        self.assertIn("set_table_option(regclass,text,text)", asked[5])
        self.assertEqual(asked[6], WRITE_MODE_SQL)
        # no delay: the table follows the instance, and nothing is set on it
        state, refusal, asked = self.preflight(self.OK, None)
        self.assertEqual((state["delay"], state["delay_s"], state["delay_source"]),
                         (None, 3600, "instance"))

    def test_each_answer_is_read_as_it_comes_and_stops_the_drill_there(self):
        # the place of the answer, the wrong answer, and what it makes the drill say
        for at, answer, text in (
                (0, "0", "no lakehouse publisher worker"),
                (1, "off", "track_commit_timestamp"),
                (3, "f", "no managed tables"),
                (5, "t", "extension 0.11 or later"),
                (6, "f", "extension 0.13 or later"),
                (7, "1", "role the publisher worker runs as")):
            answers = list(self.OK)
            answers[at] = answer
            with self.subTest(answer_at=at):
                state, refusal, asked = self.preflight(answers)
                self.assertIsNone(state)
                self.assertIn(text, refusal)
                self.assertEqual(len(asked), at + 1)
        state, refusal, asked = self.preflight(["1", "on", "lakehouse|0.1-fdw", "f"], 10)
        self.assertIsNone(state)
        self.assertIn("no managed tables", refusal)
        self.assertEqual(len(asked), 4)
        self.assertIn("lakehouse extension is not installed", self.preflight(["1", "on", "", "t"])[1])
        # the two functions, one at a time
        answers = list(self.OK)
        answers[4] = "t"
        self.assertIn("lakehouse.publish_policy(regclass) (extension 0.7 or later)",
                      self.preflight(answers)[1])
        # at a worker sleep of one second the bound leaves nothing beyond
        # the worker's floor second
        answers = list(self.OK)
        answers[13] = "1"
        refusal = self.preflight(answers)[1]
        self.assertIn("publish_max_lag to 2 or more", refusal)
        self.assertIn("would fail a healthy publisher", refusal)
        self.assertNotIn("no time for a publish", refusal)
        # a delay out of range, before anything is asked
        state, refusal, asked = self.preflight(self.OK, 4)
        self.assertIsNone(state)
        self.assertIn("--delay must be from 5", refusal)
        self.assertEqual(asked, [])

    def test_the_instance_delay_shortens_the_sleep(self):
        # the server's delay of 5 s under a table delay of 10 s: the sleep
        # is 5 s and the bound 15 s; without a table delay the table follows
        # the server
        answers = list(self.OK)
        answers[10] = "5"
        state, refusal, asked = self.preflight(answers)
        self.assertIsNone(refusal)
        self.assertEqual((state["delay_s"], state["instance_delay_s"], state["bound_s"]), (10, 5, 15))
        state, refusal, asked = self.preflight(answers, None)
        self.assertEqual((state["delay_s"], state["delay_source"], state["bound_s"]),
                         (5, "instance", 10))


if __name__ == "__main__":
    unittest.main()
