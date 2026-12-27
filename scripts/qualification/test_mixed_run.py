"""Unit tests for the pure parts of the R2 mixed run. No server is needed."""

import unittest

from mixed_run import (CHECKSUM_SQL, DOES_NOT_SHOW, REWRITE_RETRYABLE, STRIDE,
                       WATCHED, checksum, expected_checks, judge_errors,
                       judge_final_rows, judge_ledger, judge_load,
                       judge_publication_age, judge_rewrite, judge_rewrites,
                       judge_row_check, judge_rows, key, ledger_ceiling,
                       memory_report, parse_writers, process_report, quarters,
                       refusals, side_of, sqlstate_of, table_of, verdicts)


def settings(**changes):
    base = {"duration_s": 3600, "tables": 2, "writers": 2, "rate": 2.5,
            "bound_s": 90, "sleep_s": 30, "rewrite_interval_s": 900,
            "sample_interval_s": 5, "check_interval_s": 300}
    return {**base, **changes}


def pairs(writer, count):
    return [(key(writer, n), f"mix-{key(writer, n)}") for n in range(count)]


def good_check(**changes):
    base = {"table": "t0", "writers": {0: (10, 10, 0, 9)},
            "bounds": {0: (9, 11)}, "wrong_values": 0}
    return {**base, **changes}


def good_rewrite(**changes):
    base = {"table": "t0", "status": "replaced", "files_in": 5, "files_out": 1,
            "new_snapshot": 77, "before": (100, 4242, 6), "after": (100, 4242, 2)}
    return {**base, **changes}


def good_final(**changes):
    side = side_of(pairs(0, 4) + pairs(2, 3))
    base = {"table": "t0", "inserted": {0: 4, 2: 3}, "table_side": side,
            "lake_side": dict(side)}
    return {**base, **changes}


class KeyTests(unittest.TestCase):
    def test_keys_of_two_writers_do_not_meet(self):
        self.assertEqual(key(0, 5), 5)
        self.assertEqual(key(3, 0), 3 * STRIDE)
        self.assertLess(key(1, STRIDE - 1), key(2, 0))

    def test_writers_are_dealt_round(self):
        self.assertEqual([table_of(w, 2) for w in range(5)], [0, 1, 0, 1, 0])

    def test_checksum_does_not_depend_on_order_and_sees_a_change(self):
        rows = pairs(0, 50)
        self.assertEqual(checksum(rows), checksum(list(reversed(rows))))
        changed = rows[:-1] + [(rows[-1][0], "other")]
        self.assertNotEqual(checksum(rows), checksum(changed))
        self.assertNotEqual(checksum(rows), checksum(rows + rows[:1]))
        self.assertEqual(checksum([]), 0)
        # the SQL form hashes the same text and takes the same 15 digits
        self.assertIn("md5(id::text || ':' || val), 1, 15", CHECKSUM_SQL)
        self.assertIn("bit(60)", CHECKSUM_SQL)

    def test_one_known_checksum(self):
        # the first 15 hex digits of md5('7:mix-7')
        import hashlib
        digest = hashlib.md5(b"7:mix-7").hexdigest()
        self.assertEqual(checksum([(7, "mix-7")]), int(digest[:15], 16))
        self.assertLess(checksum([(7, "mix-7")]), 2 ** 60)


class RefusalTests(unittest.TestCase):
    def test_the_trial_settings_pass(self):
        self.assertEqual(refusals(settings()), [])
        self.assertEqual(refusals(settings(duration_s=86400, rewrite_interval_s=1800)), [])

    def test_each_unjudgeable_setting_is_named(self):
        cases = {
            "(rows, ledger)": settings(writers=1),
            "(publication_age)": settings(sleep_s=1),
            "twice the bound": settings(duration_s=179, rewrite_interval_s=121,
                                        check_interval_s=60),
            "bound and 30 s": settings(rewrite_interval_s=120),
            "over half the run": settings(rewrite_interval_s=1801),
            "fewer than two row": settings(check_interval_s=1801),
            "(ledger)": settings(sample_interval_s=91),
            "key ranges": settings(rate=1e6),
        }
        for words, s in cases.items():
            with self.subTest(words=words):
                found = refusals(s)
                self.assertTrue(any(words in r for r in found), found)

    def test_boundaries(self):
        self.assertEqual(refusals(settings(rewrite_interval_s=121, duration_s=3600)), [])
        self.assertEqual(refusals(settings(rewrite_interval_s=1800)), [])
        self.assertEqual(refusals(settings(check_interval_s=1800)), [])
        self.assertEqual(refusals(settings(sample_interval_s=90)), [])
        self.assertEqual(refusals(settings(duration_s=180, rewrite_interval_s=121,
                                           check_interval_s=90)),
                         ["--rewrite-interval is over half the run: a table could end"
                          " without a rewrite that replaced files (rewrite)"])

    def test_nonsense_is_refused_first(self):
        self.assertEqual(len(refusals(settings(duration_s=0))), 1)
        self.assertEqual(len(refusals(settings(rate=0))), 1)


class RowCheckTests(unittest.TestCase):
    def test_a_good_check(self):
        self.assertEqual(judge_row_check(good_check()), [])
        self.assertEqual(judge_row_check(good_check(bounds={0: (10, 10)})), [])

    def test_an_empty_table_before_the_first_insert(self):
        self.assertEqual(judge_row_check(good_check(writers={}, bounds={0: (0, 1)})), [])

    def test_a_doubled_row(self):
        found = judge_row_check(good_check(writers={0: (11, 10, 0, 9)}))
        self.assertTrue(any("doubled" in r for r in found), found)

    def test_a_lost_row_in_the_middle(self):
        found = judge_row_check(good_check(writers={0: (10, 10, 0, 10)},
                                           bounds={0: (9, 11)}))
        self.assertTrue(any("lost" in r for r in found), found)

    def test_a_lost_first_row(self):
        found = judge_row_check(good_check(writers={0: (10, 10, 1, 10)}))
        self.assertTrue(any("lost" in r for r in found), found)

    def test_an_acknowledged_row_that_is_absent(self):
        found = judge_row_check(good_check(bounds={0: (11, 12)}))
        self.assertTrue(any("acknowledged" in r for r in found), found)
        found = judge_row_check(good_check(writers={}, bounds={0: (3, 4)}))
        self.assertTrue(any("acknowledged" in r for r in found), found)

    def test_a_row_nobody_inserted(self):
        found = judge_row_check(good_check(bounds={0: (5, 9)}))
        self.assertTrue(any("acknowledged" in r for r in found), found)

    def test_a_row_of_another_tables_writer(self):
        found = judge_row_check(good_check(
            writers={0: (10, 10, 0, 9), 1: (1, 1, 0, 0)}))
        self.assertTrue(any("does not write" in r for r in found), found)

    def test_a_wrong_value(self):
        found = judge_row_check(good_check(wrong_values=2))
        self.assertEqual(found, ["t0: 2 rows do not carry their value"])

    def test_parse_writers(self):
        self.assertEqual(parse_writers("0|10|10|0|9\n2|3|3|0|2"),
                         {0: (10, 10, 0, 9), 2: (3, 3, 0, 2)})
        self.assertEqual(parse_writers(""), {})


class FinalRowTests(unittest.TestCase):
    def test_a_good_final(self):
        self.assertEqual(judge_final_rows(good_final()), [])

    def test_side_of(self):
        side = side_of(pairs(0, 4) + pairs(2, 3))
        self.assertEqual(side["writers"], {0: (4, 4, 0, 3), 2: (3, 3, 0, 2)})
        self.assertEqual((side["rows"], side["wrong_values"]), (7, 0))
        self.assertEqual(side_of([(5, "x")])["wrong_values"], 1)
        self.assertEqual(side_of([])["rows"], 0)

    def test_the_lake_misses_a_row(self):
        found = judge_final_rows(good_final(lake_side=side_of(pairs(0, 4) + pairs(2, 2))))
        self.assertTrue(any(r.startswith("the lake:") for r in found), found)
        self.assertTrue(any("checksum" in r for r in found), found)
        self.assertFalse(any(r.startswith("the table:") for r in found), found)

    def test_the_lake_holds_a_row_twice(self):
        doubled = side_of(pairs(0, 4) + pairs(2, 3) + pairs(2, 1))
        found = judge_final_rows(good_final(lake_side=doubled))
        self.assertTrue(any("doubled" in r for r in found), found)
        self.assertTrue(any("8 rows, 7 were inserted" in r for r in found), found)

    def test_the_table_misses_a_row(self):
        found = judge_final_rows(good_final(table_side=side_of(pairs(0, 3) + pairs(2, 3))))
        self.assertTrue(any(r.startswith("the table:") for r in found), found)

    def test_equal_counts_with_another_value(self):
        other = side_of(pairs(0, 4) + pairs(2, 2) + [(key(2, 2), "other")])
        found = judge_final_rows(good_final(lake_side=other))
        self.assertTrue(any("do not carry" in r for r in found), found)
        self.assertTrue(any("checksum" in r for r in found), found)

    def test_the_lake_was_not_read(self):
        self.assertEqual(judge_final_rows(good_final(lake_side=None)),
                         ["t0: the lake was not read"])


class RowsVerdictTests(unittest.TestCase):
    def test_a_pass(self):
        self.assertEqual(judge_rows([good_check()] * 20, [good_final()], 20, 0), [])
        self.assertEqual(judge_rows([good_check()] * 19, [good_final()], 20, 0), [])

    def test_too_few_checks(self):
        found = judge_rows([good_check()] * 18, [good_final()], 20, 0)
        self.assertEqual(found, ["only 18 of about 20 row checks were made"])

    def test_a_failed_check_run_and_no_final(self):
        found = judge_rows([good_check()] * 20, [], 20, 3)
        self.assertIn("no final read was made", found)
        self.assertIn("3 row checks failed to run", found)

    def test_one_bad_check_among_many(self):
        bad = good_check(writers={0: (11, 10, 0, 9)})
        found = judge_rows([good_check()] * 19 + [bad], [good_final()], 20, 0)
        self.assertEqual(len(found), 1)

    def test_expected_checks(self):
        self.assertEqual(expected_checks(3600, 300, 2), 22)
        self.assertEqual(expected_checks(300, 300, 2), 0)
        self.assertEqual(expected_checks(86400, 300, 2), 574)


def age_table(**changes):
    base = {"start_ages": [10.0, 60.9], "unpublished_at_end": 0,
            "without_commit_time": 0, "published_rows": 500, "inserted": 500}
    return {**base, **changes}


class PublicationAgeTests(unittest.TestCase):
    def test_a_pass_at_the_bound(self):
        self.assertEqual(judge_publication_age({"t0": age_table()}, 90), [])
        self.assertEqual(judge_publication_age(
            {"t0": age_table(start_ages=[90.0])}, 90), [])

    def test_just_over_the_bound(self):
        found = judge_publication_age({"t0": age_table(start_ages=[90.004])}, 90)
        self.assertEqual(len(found), 1)
        self.assertIn("over the bound of 90s", found[0])

    def test_one_table_of_two_fails(self):
        found = judge_publication_age(
            {"t0": age_table(), "t1": age_table(start_ages=[])}, 90)
        self.assertEqual(found, ["t1: no segment was published"])

    def test_left_over_missing_time_and_rows(self):
        found = judge_publication_age({"t0": age_table(
            unpublished_at_end=2, without_commit_time=1, published_rows=498)}, 90)
        self.assertEqual(len(found), 3)


class RewriteTests(unittest.TestCase):
    def test_a_replacement(self):
        self.assertEqual(judge_rewrite(good_rewrite()), [])
        self.assertEqual(judge_rewrite(good_rewrite(status="replayed")), [])

    def test_a_noop(self):
        noop = good_rewrite(status="noop", files_in=0, files_out=0, new_snapshot=None,
                            after=(100, 4242, 6))
        self.assertEqual(judge_rewrite(noop), [])
        self.assertEqual(len(judge_rewrite(dict(noop, new_snapshot=5))), 1)
        self.assertEqual(len(judge_rewrite(dict(noop, after=(100, 4242, 5)))), 1)

    def test_a_lost_row(self):
        found = judge_rewrite(good_rewrite(after=(99, 4242, 2)))
        self.assertEqual(found, ["t0: 100 rows before a rewrite, 99 after"])

    def test_a_changed_row(self):
        found = judge_rewrite(good_rewrite(after=(100, 4243, 2)))
        self.assertEqual(found, ["t0: the checksum of the rows changed over a rewrite"])

    def test_more_files_after(self):
        found = judge_rewrite(good_rewrite(after=(100, 4242, 7)))
        self.assertTrue(any("6 data files before" in r for r in found), found)

    def test_the_answer_must_agree_with_the_file_counts(self):
        found = judge_rewrite(good_rewrite(after=(100, 4242, 3)))
        self.assertEqual(found, ["t0: a rewrite of 5 files into 1 left 3 of 6"])

    def test_a_replacement_that_reduces_nothing(self):
        for files_out in (0, 5, 6):
            with self.subTest(files_out=files_out):
                found = judge_rewrite(good_rewrite(files_out=files_out))
                self.assertTrue(any("replaced 5 files by" in r for r in found), found)

    def test_a_replacement_without_a_snapshot(self):
        found = judge_rewrite(good_rewrite(new_snapshot=None))
        self.assertEqual(len(found), 1)

    def test_a_dry_run_answer_is_not_a_rewrite(self):
        found = judge_rewrite(good_rewrite(status="planned"))
        self.assertEqual(found, ["t0: a rewrite answered 'planned'"])

    def test_every_table_needs_a_replacement(self):
        done = [good_rewrite(), good_rewrite(table="t1")]
        self.assertEqual(judge_rewrites(done, ["t0", "t1"], 0), [])
        self.assertEqual(judge_rewrites(done[:1], ["t0", "t1"], 0),
                         ["t1: no rewrite replaced files"])
        noop = good_rewrite(table="t1", status="noop", files_in=0, files_out=0,
                            new_snapshot=None, after=(100, 4242, 6))
        self.assertEqual(judge_rewrites([done[0], noop], ["t0", "t1"], 0),
                         ["t1: no rewrite replaced files"])
        self.assertEqual(judge_rewrites([], [], 0), [])

    def test_a_ledger_that_did_not_empty(self):
        found = judge_rewrites([good_rewrite()], ["t0"], 2)
        self.assertEqual(len(found), 1)
        self.assertIn("2 times", found[0])


def errors(**changes):
    base = {"insert_errors": {}, "rewrite_errors": {}, "rewrites_given_up": 0,
            "publish_failure_samples": 0, "publish_sqlstates": set(),
            "sample_errors": 0}
    return {**base, **changes}


class ErrorTests(unittest.TestCase):
    def test_none(self):
        self.assertEqual(judge_errors(errors()), [])

    def test_the_named_rewrite_states_pass_when_a_retry_succeeded(self):
        self.assertEqual(sorted(REWRITE_RETRYABLE), ["40001", "40003", "55000", "55P03"])
        self.assertEqual(judge_errors(errors(
            rewrite_errors={state: 3 for state in REWRITE_RETRYABLE})), [])

    def test_another_rewrite_state_fails(self):
        for state in ("0A000", "XX000", "unknown", "42501"):
            with self.subTest(state=state):
                found = judge_errors(errors(rewrite_errors={state: 1, "55P03": 2}))
                self.assertEqual(len(found), 1)
                self.assertIn(state, found[0])

    def test_a_rewrite_given_up_fails_even_on_a_named_state(self):
        found = judge_errors(errors(rewrite_errors={"55P03": 5}, rewrites_given_up=1))
        self.assertEqual(found, ["1 rewrites still failed after 5 tries"])

    def test_any_insert_error_fails(self):
        for state in ("40001", "55P03", "XX000"):
            with self.subTest(state=state):
                self.assertEqual(judge_errors(errors(insert_errors={state: 1})),
                                 [f"1 inserts failed with {state}"])

    def test_a_failed_publish_and_a_failed_sample(self):
        found = judge_errors(errors(publish_failure_samples=4,
                                    publish_sqlstates={"08006", "40001"},
                                    sample_errors=1))
        self.assertEqual(found, ["4 samples showed a failed publish (08006, 40001)",
                                 "1 samples failed to run"])
        found = judge_errors(errors(publish_failure_samples=1))
        self.assertIn("no state recorded", found[0])

    def test_sqlstate_of(self):
        self.assertEqual(sqlstate_of("psql:<stdin>:1: ERROR:  55P03\n"), "55P03")
        self.assertEqual(sqlstate_of("ERROR:  40001"), "40001")
        self.assertEqual(sqlstate_of("psql: error: connection to server failed"),
                         "unknown")
        self.assertEqual(sqlstate_of("FATAL:  57P01"), "57P01")
        self.assertEqual(sqlstate_of(""), "unknown")


class LedgerTests(unittest.TestCase):
    def test_ceiling(self):
        self.assertEqual(ledger_ceiling(2.5, 90, 5), 950)
        self.assertEqual(ledger_ceiling(5, 10, 5), 300)
        self.assertEqual(ledger_ceiling(0.1, 10, 5), 6)

    def test_a_pass_at_the_ceiling(self):
        self.assertEqual(judge_ledger({"t0": [0, 950, 3] * 40}, 950, 120), [])

    def test_over_the_ceiling(self):
        found = judge_ledger({"t0": [0, 951, 3] * 40}, 950, 120)
        self.assertEqual(found, ["t0: 951 segments were pending at a sample, over"
                                 " the ceiling of 950"])

    def test_too_few_samples_and_never_pending(self):
        found = judge_ledger({"t0": [1] * 100, "t1": [0] * 120}, 950, 120)
        self.assertEqual(len(found), 2)
        self.assertIn("only 100 of about 120", found[0])
        self.assertIn("t1: no sample showed pending work", found[1])

    def test_nothing_sampled(self):
        self.assertEqual(judge_ledger({}, 950, 120), ["no table was sampled"])
        self.assertTrue(judge_ledger({"t0": []}, 950, 120))

    def test_quarters(self):
        self.assertIsNone(quarters([1, 2, 3]))
        self.assertEqual(quarters([1, 5, 2, 2, 2, 2, 9, 3]),
                         {"first_quarter_max": 5, "last_quarter_max": 9})


class MemoryTests(unittest.TestCase):
    def test_report(self):
        samples = [{"publisher_kb": 100 + i, "backends_kb": 1000 + 2 * i}
                   for i in range(8)]
        report = memory_report(samples)
        self.assertEqual(report["publisher_kb"],
                         {"first": 100, "last": 107, "max": 107,
                          "first_quarter_max": 101, "last_quarter_max": 107})
        self.assertEqual(report["backends_kb"], {"first": 1000, "last": 1014, "max": 1014})

    def test_without_a_publisher_or_a_sample(self):
        self.assertNotIn("publisher_kb",
                         memory_report([{"publisher_kb": None, "backends_kb": 5}]))
        self.assertEqual(memory_report([])["samples"], 0)

    def test_memory_is_reported_and_not_judged(self):
        out, verdict = verdicts({"memory": None})
        self.assertEqual(out["memory"]["verdict"], "REPORTED, NOT JUDGED")
        self.assertEqual(verdict, "PASS")


class LoadAndReportTests(unittest.TestCase):
    def test_load(self):
        self.assertEqual(judge_load(950, 1000, 95, 100), [])
        self.assertEqual(len(judge_load(949, 1000, 94, 100)), 2)

    def test_processes_are_reported_as_seen_in_samples(self):
        report = process_report({"cargo": 3}, 120)
        self.assertEqual(report["seen"], {"cargo": "in 3 of 120 samples"})
        self.assertNotIn("cargo", report["not_seen"].split(" in 120")[0].split(", "))
        self.assertIn("rustc", report["not_seen"])
        self.assertTrue(report["not_seen"].endswith("in 120 samples"))
        self.assertIn("Runner.Worker", WATCHED)
        self.assertEqual(process_report({}, 0)["samples"], 0)

    def test_verdicts(self):
        out, verdict = verdicts({"rows": [], "rewrite": ["x"], "memory": None,
                                 "declared_load": []})
        self.assertEqual(verdict, "FAIL")
        self.assertEqual(out["rows"]["verdict"], "PASS")
        self.assertEqual(out["rewrite"], {"verdict": "FAIL", "reasons": ["x"],
                                          "does_not_show": DOES_NOT_SHOW["rewrite"]})
        self.assertNotIn("does_not_show", out["declared_load"])
        self.assertEqual(verdicts({"rows": [], "memory": None})[1], "PASS")

    def test_every_invariant_says_what_it_does_not_show(self):
        self.assertEqual(sorted(DOES_NOT_SHOW),
                         ["errors", "ledger", "memory", "publication_age", "rewrite",
                          "rows"])
        self.assertTrue(all(len(text) > 40 for text in DOES_NOT_SHOW.values()))


if __name__ == "__main__":
    unittest.main()
