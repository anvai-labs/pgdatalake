"""Unit tests for the pure parts of the R2 mixed run. No server is needed."""

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock

import mixed_run

from mixed_run import (CHECKSUM_SQL, DOES_NOT_SHOW, REWRITE_RETRYABLE, STRIDE,
                       WATCHED, checksum, expected_checks, judge_errors,
                       judge_final_rows, judge_ledger, judge_load,
                       judge_publication_age, judge_rewrite, judge_rewrites,
                       judge_row_check, judge_rows, key, ledger_ceiling,
                       memory_report, parse_writers, process_report, quarters,
                       refusals, side_of, sqlstate_of, table_of, verdicts)
from mixed_run import (LOCAL_PREFIX, RECORD, WRONG_SQL, Sql, judge_threads,
                       run_ddl, run_guarded, verdict_parts)
from mixed_run import (extension_refusal, extensions_of, judge_manifests,
                       lake_counts, manifest_bound, manifest_report, read_lake,
                       read_lake_patiently, rewrite_statement, store_key,
                       store_properties, table_ddl)
from mixed_run import (NOT_EXERCISED, NOT_READ, REWRITE_STEPS, ages_by_window,
                       commits_per_minute, median, metadata_facts,
                       publish_points, rewrite_step, segments_per_publish,
                       timeout_refusals, trend)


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


class ManifestTests(unittest.TestCase):
    BIN = 8 * 1024 * 1024     # commit.manifest.target-size-bytes

    def test_the_bound_is_the_one_of_module_05d(self):
        # one merge short of 100 in the newest bin, then two for each bin
        # of 8 MB and one less
        self.assertEqual([manifest_bound(n) for n in (0, 1, self.BIN, self.BIN + 1,
                                                      2 * self.BIN, 2 * self.BIN + 1)],
                         [98, 100, 100, 102, 102, 104])

    def counts(self, t0, t1=((0, 98, 0),)):
        def samples(rows):
            return [{"at_s": at, "manifests": n, "manifest_bytes": b} for at, n, b in rows]
        return {"t0": samples(t0), "t1": samples(t1)}

    def test_counts_under_the_bound_pass(self):
        self.assertEqual(judge_manifests(
            self.counts(((300, 18, 4000), (600, 100, 4000))), ["t0", "t1"], 0), [])

    def test_a_count_above_the_bound_fails_and_names_the_table(self):
        reasons = judge_manifests(self.counts(((300, 101, 4000),)), ["t0", "t1"], 0)
        self.assertEqual(reasons, ["t0: 101 manifests of 4000 bytes at 300 s,"
                                   " above the bound of 100"])

    def test_large_manifests_leave_room_for_more(self):
        self.assertEqual(judge_manifests(
            self.counts(((300, 102, 2 * self.BIN),)), ["t0", "t1"], 0), [])
        self.assertEqual(len(judge_manifests(
            self.counts(((300, 103, 2 * self.BIN),)), ["t0", "t1"], 0)), 1)

    def test_a_table_without_a_count_fails(self):
        self.assertEqual(judge_manifests({"t0": []}, ["t0", "t1"], 0),
                         ["t0: the lake's manifests were not counted",
                          "t1: the lake's manifests were not counted"])

    def test_a_count_without_an_answer_fails(self):
        reasons = judge_manifests(self.counts(((300, 5, 10),)), ["t0", "t1"], 2)
        self.assertEqual(reasons, ["2 counts of the lake's manifests gave no answer"])

    def test_the_report_gives_the_most_and_when(self):
        counts = self.counts(((300, 5, 10), (600, 99, 4000)))
        counts["t1"] = []
        report = manifest_report(counts)
        self.assertEqual(report["t0"], {"samples": 2, "max_manifests": 99, "at_s": 600,
                                        "bound_at_max": 100, "max_manifest_bytes": 4000})
        self.assertEqual(report["t1"], {"samples": 0})

    def test_the_lake_counts_come_from_the_reader_command(self):
        reader = ("import json, sys; spec = json.loads(sys.stdin.read());"
                  " assert spec == {'properties': {'type': 'rest'}, 'tables': ['t0']}, spec;"
                  " print(json.dumps({'t0': {'manifests': 3, 'manifest_bytes': 300}}))")
        self.assertEqual(lake_counts([sys.executable, "-c", reader], {"type": "rest"}, ["t0"]),
                         {"t0": {"manifests": 3, "manifest_bytes": 300}})
        # what a reader that fails says is the run's record: none of the key
        failing = [sys.executable, "-c", "raise SystemExit('no')"]
        marked = {"s3.access-key-id": "GKasked", "s3.secret-access-key": "asked-on-the-input"}
        for ask in (lake_counts, read_lake):
            with self.subTest(ask=ask.__name__), self.assertRaises(RuntimeError) as caught:
                ask(failing, marked, ["t0"])
            self.assertIn("the lake reader failed: no", str(caught.exception))
            self.assertNotIn("GKasked", str(caught.exception))
            self.assertNotIn("asked-on-the-input", str(caught.exception))


class ExtensionTests(unittest.TestCase):
    def test_the_answer_is_read_by_name(self):
        self.assertEqual(extensions_of("lakehouse|0.1-fdw\nlakehouse_managed|0.16"),
                         {"lakehouse": "0.1-fdw", "lakehouse_managed": "0.16"})
        self.assertEqual(extensions_of(""), {})

    def test_no_extension_is_refused(self):
        self.assertIn("not installed", extension_refusal({}, False))

    def test_the_reader_alone_is_refused_with_the_remedy(self):
        self.assertIn("CREATE EXTENSION lakehouse_managed",
                      extension_refusal({"lakehouse": "0.1-fdw"}, False))

    def test_managed_tables_may_come_from_either_extension(self):
        for found in ({"lakehouse": "0.16"},
                      {"lakehouse": "0.1-fdw", "lakehouse_managed": "0.16"}):
            self.assertIsNone(extension_refusal(found, True))


class LakeReaderTests(unittest.TestCase):
    def test_the_store_is_read_with_its_own_keys_and_no_signer(self):
        self.assertEqual(
            store_properties({"type": "rest", "uri": "http://c", "warehouse": "w",
                              "s3.endpoint": "http://s", "s3.access-key-id": "k",
                              "s3.secret-access-key": "s", "s3.signer": "S3V4RestSigner"}),
            {"s3.endpoint": "http://s", "s3.access-key-id": "k",
             "s3.secret-access-key": "s", "s3.region": "us-east-1",
             "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})

    def test_a_region_that_was_given_stays(self):
        self.assertEqual(store_properties({"s3.region": "eu-west-1"})["s3.region"],
                         "eu-west-1")

    def test_the_reader_is_asked_on_its_input_and_on_no_command_line(self):
        # a reader that shows how it was asked: its arguments and its input
        shown = ("import json, sys; argv, asked = sys.argv[1:], sys.stdin.read();"
                 " out = {'argv': argv, 'input': asked, 'writers': {}};"
                 " print(json.dumps({'t0': out} if argv[-1] == '--lake-keys' else out))")
        properties = {"type": "rest", "s3.access-key-id": "GKshown",
                      "s3.secret-access-key": "not-on-a-command-line"}
        command = [sys.executable, "-c", shown]
        for answer, mode in ((lake_counts(command, properties, ["t0"]), "--lake-counts"),
                             (read_lake(command, properties, ["t0"])["t0"], "--lake-keys")):
            self.assertEqual(answer["argv"], [os.path.abspath(mixed_run.__file__), mode])
            self.assertEqual(json.loads(answer["input"]),
                             {"properties": properties, "tables": ["t0"]})

    def test_the_reader_s_two_modes_are_entered_with_a_request_on_the_input(self):
        # the run enters the reader through main with one mode and its input;
        # PyIceberg is not installed here, so a table with no snapshot stands in
        properties = {"type": "rest", "s3.access-key-id": "GKasked",
                      "s3.secret-access-key": "asked-on-the-input"}
        request = json.dumps({"properties": properties, "tables": ["t0"]})
        for mode, more in (("--lake-counts", {}), ("--lake-keys", {"rows": 0})):
            # the stand-ins are made for each mode alone, so that one mode
            # cannot pass on what the other left behind
            rows = mock.Mock()
            rows.column.return_value.to_pylist.return_value = []
            table = mock.Mock(metadata=mock.Mock(location="s3://w/t0", snapshots=[]))
            table.current_snapshot.return_value = None
            table.scan.return_value.to_arrow.return_value = rows
            catalog = mock.Mock()
            catalog.load_table.return_value = table
            file_io = mock.Mock(name="file_io")
            stubs = {"pyiceberg": mock.Mock(__path__=[]),
                     "pyiceberg.catalog": mock.Mock(load_catalog=mock.Mock(return_value=catalog)),
                     "pyiceberg.io": mock.Mock(load_file_io=mock.Mock(return_value=file_io))}
            with self.subTest(mode=mode), mock.patch.dict(sys.modules, stubs), \
                    mock.patch("sys.stdin", io.StringIO(request)), \
                    contextlib.redirect_stdout(io.StringIO()) as out:
                code = mixed_run.main([mode])
                # the reader opens the catalog and the files with what it was
                # asked, loads the table once and opens its files once, and
                # the table reads through those files
                self.assertEqual(stubs["pyiceberg.catalog"].load_catalog.call_args,
                                 mock.call("mixrun", **properties))
                self.assertEqual(catalog.load_table.call_count, 1)
                self.assertEqual(stubs["pyiceberg.io"].load_file_io.call_count, 1)
                given = stubs["pyiceberg.io"].load_file_io.call_args.args[0]
                self.assertEqual(given, {"s3.access-key-id": "GKasked",
                                         "s3.secret-access-key": "asked-on-the-input",
                                         "s3.region": "us-east-1",
                                         "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"})
                self.assertIs(table.io, file_io)
            side = json.loads(out.getvalue())["t0"]
            expected = {"manifests": 0, "manifest_bytes": 0, **more}
            self.assertEqual((code, {name: side[name] for name in expected}),
                             (0, expected))

    def test_a_read_that_did_not_answer_says_nothing_of_the_key(self):
        # the message of such a read is written into the run's record
        def never(command, **options):
            # the reader's last words are made to carry the key: the message
            # must not repeat them
            raise subprocess.TimeoutExpired(command, options["timeout"],
                                            output=b"GKshown",
                                            stderr=b"not-on-a-command-line")
        properties = {"s3.access-key-id": "GKshown",
                      "s3.secret-access-key": "not-on-a-command-line"}
        said = []
        for read in (lambda: lake_counts([sys.executable], properties, ["t0"]),
                     lambda: read_lake([sys.executable], properties, ["t0"])):
            with mock.patch.object(mixed_run.subprocess, "run", never):
                found, failed = read_lake_patiently(
                    read, said.append, lambda seconds: None, "a read")
            self.assertEqual((found, failed), ({}, 3))
        self.assertEqual(len(said), 6)
        for text in said:
            self.assertIn("a read failed: Command '[", text)
            self.assertNotIn("GKshown", text)
            self.assertNotIn("not-on-a-command-line", text)

    def test_the_store_key_is_the_fixture_s_unless_the_environment_names_one(self):
        self.assertEqual(store_key({}), ("lakehouse-test", "lakehouse-test-password"))
        self.assertEqual(store_key({"MIXRUN_S3_ACCESS_KEY_ID": "GKenv",
                                    "MIXRUN_S3_SECRET_ACCESS_KEY": "s3cret"}),
                         ("GKenv", "s3cret"))
        for half in ({"MIXRUN_S3_ACCESS_KEY_ID": "GKenv"},
                     {"MIXRUN_S3_SECRET_ACCESS_KEY": "s3cret"},
                     {"MIXRUN_S3_ACCESS_KEY_ID": "", "MIXRUN_S3_SECRET_ACCESS_KEY": "s"}):
            with self.assertRaisesRegex(SystemExit, "both MIXRUN_S3_ACCESS_KEY_ID and"
                                        " MIXRUN_S3_SECRET_ACCESS_KEY"):
                store_key(half)

    def test_a_failed_read_is_made_again_and_said(self):
        answers, said, slept = [RuntimeError("one"), OSError("two"), {"t0": 1}], [], []

        def read():
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        self.assertEqual(read_lake_patiently(read, said.append, slept.append),
                         ({"t0": 1}, 2))
        self.assertEqual((len(said), len(slept)), (2, 2))

    def test_three_failures_leave_the_lake_unread(self):
        def read():
            raise RuntimeError("no")
        said, slept = [], []
        self.assertEqual(read_lake_patiently(read, said.append, slept.append), ({}, 3))
        self.assertEqual((len(said), len(slept)), (3, 2))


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
        # shown as measured, not as the 90.00 the bound allows
        self.assertIn("a publication started 90.004s after", found[0])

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
                         ["errors", "ledger", "manifests", "memory", "publication_age",
                          "rewrite", "rows"])
        self.assertTrue(all(len(text) > 40 for text in DOES_NOT_SHOW.values()))


class Timeouts(unittest.TestCase):
    def test_both_off_may_start(self):
        self.assertEqual(timeout_refusals({"lock_timeout": "0",
                                           "statement_timeout": "0"}), [])

    def test_each_set_refuses_and_names_itself(self):
        for name in ("lock_timeout", "statement_timeout"):
            values = {"lock_timeout": "0", "statement_timeout": "0", name: "5000"}
            out = timeout_refusals(values)
            self.assertEqual(len(out), 1)
            self.assertIn(name, out[0])
            self.assertIn("5000", out[0])

    def test_unread_setting_refuses(self):
        out = timeout_refusals({"lock_timeout": "0"})
        self.assertEqual(len(out), 1)
        self.assertIn("statement_timeout could not be read", out[0])


class RewriteSteps(unittest.TestCase):
    def test_each_named_state_has_its_step(self):
        self.assertEqual(rewrite_step("55P03"), "pause")
        self.assertEqual(rewrite_step("40003"), "same")
        self.assertEqual(rewrite_step("40001"), "repin")
        self.assertEqual(rewrite_step("55000"), "drain")

    def test_steps_cover_exactly_the_states_the_specs_name(self):
        self.assertEqual(set(REWRITE_STEPS), set(REWRITE_RETRYABLE))

    def test_other_states_end_the_attempt(self):
        for state in ("57014", "XX000", "unknown", "42501"):
            self.assertIsNone(rewrite_step(state))

    def test_noop_under_min_input_files_passes(self):
        r = good_rewrite(status="noop", files_in=0, files_out=0, new_snapshot=None,
                         before=(100, 4242, 2), after=(100, 4242, 2))
        r["small_files_before"] = 2
        self.assertEqual(judge_rewrite(r), [])

    def test_a_table_with_noops_only_still_fails(self):
        r = good_rewrite(status="noop", files_in=0, files_out=0, new_snapshot=None,
                         before=(100, 4242, 2), after=(100, 4242, 2))
        self.assertEqual(judge_rewrites([r], ["t0"], 0), ["t0: no rewrite replaced files"])


class Trends(unittest.TestCase):
    def test_median(self):
        self.assertEqual(median([3, 1, 2]), 2)
        self.assertEqual(median([4, 1, 3, 2]), 2.5)

    def test_too_few_values_compare_nothing(self):
        out = trend([(i, 1.0) for i in range(7)])
        self.assertEqual(out["count"], 7)
        self.assertNotIn("last_over_first", out)
        self.assertIn("note", out)

    def test_growth_shows_in_the_ratio(self):
        out = trend([(i, 1.0 + i) for i in range(16)])
        self.assertEqual(out["first_quarter_median_s"], 2.5)
        self.assertEqual(out["last_quarter_median_s"], 14.5)
        self.assertEqual(out["last_over_first"], 5.8)

    def test_points_are_taken_in_time_order(self):
        rising = [(i, float(i + 1)) for i in range(8)]
        self.assertEqual(trend(list(reversed(rising))), trend(rising))
        self.assertGreater(trend(rising)["last_over_first"], 1)

    def test_flat_series_has_ratio_one(self):
        self.assertEqual(trend([(i, 0.5) for i in range(12)])["last_over_first"], 1.0)

    def test_zero_first_quarter_gives_no_ratio(self):
        out = trend([(i, 0.0 if i < 4 else 1.0) for i in range(16)])
        self.assertIsNone(out["last_over_first"])

    def test_commits_per_minute(self):
        self.assertEqual(commits_per_minute(9000, 3600), 150.0)
        self.assertIsNone(commits_per_minute(10, 0))

    def test_publish_points_one_per_transaction_without_unknown_commits(self):
        rows = [(1, 0.0, 2500.0, 7, 2000.0), (1, 500.0, 2500.0, 7, 2000.0),
                (2, 900.0, None, 8, 3000.0), (3, 100.0, 1400.0, 6, 1000.0)]
        self.assertEqual(publish_points(rows), [(1.0, 0.4), (2.0, 0.5)])

    def test_segments_per_publish(self):
        rows = [(1, 0, 1, 7, 1), (1, 0, 1, 7, 1), (1, 0, 1, 7, 1), (2, 0, 1, 8, 1)]
        self.assertEqual(segments_per_publish(rows),
                         {"publishes": 2, "min": 1, "median": 2.0, "max": 3})
        self.assertEqual(segments_per_publish([]), {"publishes": 0})


class Metadata(unittest.TestCase):
    def test_counts_snapshots_and_bytes(self):
        raw = b'{"metadata": {"snapshots": [{}, {}, {}]}}'
        out = metadata_facts(raw)
        self.assertEqual(out["snapshots"], 3)
        self.assertEqual(out["load_table_reply_bytes"], len(raw))
        self.assertTrue(out["manifests"].startswith(NOT_READ))

    def test_a_table_without_snapshots(self):
        self.assertEqual(metadata_facts(b'{"metadata": {}}')["snapshots"], 0)

    def test_a_reply_without_metadata_is_an_error(self):
        with self.assertRaises(KeyError):
            metadata_facts(b'{"error": "x"}')
        with self.assertRaises(ValueError):
            metadata_facts(b'not json')


class Windows(unittest.TestCase):
    def test_split_and_rise(self):
        points = [(10, 30.0), (105, 80.0), (140, 70.0), (300, 40.0)]
        out = ages_by_window(points, [(100, 110)], 30)
        self.assertEqual(out["in_windows"], {"count": 2, "max_s": 80.0})
        self.assertEqual(out["outside"], {"count": 2, "max_s": 40.0})
        self.assertEqual(out["rise_s"], 40.0)
        self.assertEqual(out["windows"], 1)

    def test_tail_decides_the_edge(self):
        self.assertEqual(ages_by_window([(141, 9.0)], [(100, 110)], 30)
                         ["in_windows"]["count"], 0)
        self.assertEqual(ages_by_window([(140, 9.0)], [(100, 110)], 30)
                         ["in_windows"]["count"], 1)
        self.assertEqual(ages_by_window([(99.9, 9.0)], [(100, 110)], 30)
                         ["in_windows"]["count"], 0)

    def test_no_window_or_no_outside_gives_no_rise(self):
        self.assertIsNone(ages_by_window([(1, 5.0)], [], 30)["rise_s"])
        self.assertIsNone(ages_by_window([(1, 5.0)], [(0, 2)], 0)["rise_s"])

    def test_a_fall_is_negative(self):
        out = ages_by_window([(1, 5.0), (50, 9.0)], [(0, 2)], 0)
        self.assertEqual(out["rise_s"], -4.0)


class RunObjects(unittest.TestCase):
    def test_the_record_trigger_copies_published_rows_of_the_run_s_tables_alone(self):
        sql = run_ddl("http://c", "w", "http://s", "k", "p")
        self.assertIn(f"CREATE TRIGGER {RECORD} AFTER DELETE ON\n"
                      "                lakehouse.lakehouse_delta_segments\n"
                      "                FOR EACH ROW WHEN (OLD.published) EXECUTE FUNCTION"
                      f" public.{RECORD}();", sql)
        self.assertIn("IF OLD.relid IN (SELECT c.oid FROM pg_catalog.pg_class c\n"
                      "                                  WHERE c.relnamespace ="
                      " 'public'::regnamespace\n"
                      f"                                    AND c.relname LIKE '{LOCAL_PREFIX}%')"
                      " THEN", sql)
        self.assertIn(f"INSERT INTO public.{RECORD} VALUES (OLD.relid,\n"
                      "                        OLD.published_snapshot_id, OLD.staged_at,"
                      " OLD.row_count);", sql)
        self.assertIn("CREATE USER MAPPING FOR CURRENT_USER SERVER mixrun_srv\n"
                      "                OPTIONS (s3_access_key 'k',\n"
                      "                         s3_secret_key 'p');", sql)
        self.assertEqual(sql.count("CREATE "), 6)
        self.assertNotIn("DROP", sql)
        self.assertNotIn("ALTER", sql)

    def test_the_wrong_value_count_names_the_run_s_value(self):
        self.assertEqual(WRONG_SQL,
                         "count(*) FILTER (WHERE val IS DISTINCT FROM 'mix-' || id)")


class ThreadTests(unittest.TestCase):
    def test_nothing_ended_early_and_nothing_alive_passes(self):
        self.assertEqual(judge_threads([], []), [])

    def test_a_thread_that_ended_early_or_stayed_alive_fails(self):
        self.assertEqual(
            judge_threads(["checker: ValueError: bad"], ["sampler"]),
            ["a thread of the run ended early: checker: ValueError: bad",
             "the sampler thread was still running at the verdict"])

    def test_an_exception_is_recorded_under_the_thread_s_name(self):
        ended, lock = [], threading.Lock()

        def body():
            raise RuntimeError("boom")
        run_guarded(body, "writer 0", ended, lock)
        run_guarded(lambda: None, "writer 1", ended, lock)
        self.assertEqual(ended, ["writer 0: RuntimeError: boom"])


class InsertTimeout(unittest.TestCase):
    def test_a_statement_that_is_not_answered_in_time_raises(self):
        with tempfile.TemporaryDirectory() as d:
            slow = os.path.join(d, "slow-psql")
            with open(slow, "w", encoding="ascii") as f:
                f.write("#!/bin/sh\nexec sleep 20\n")
            os.chmod(slow, 0o755)
            old, mixed_run.INSERT_TIMEOUT_S = mixed_run.INSERT_TIMEOUT_S, 1
            try:
                with self.assertRaises(subprocess.TimeoutExpired):
                    Sql(slow, "postgres").attempt("SELECT 1")
            finally:
                mixed_run.INSERT_TIMEOUT_S = old


def good_state(**changes):
    base = {
        "names": ["t0"], "checks": [good_check()] * 20, "finals": [good_final()],
        "expected_checks": 20, "check_errors": 0, "per_table": {"t0": age_table()},
        "bound_s": 90, "rewrites": [good_rewrite()], "undrained": 0,
        "insert_errors": {}, "rewrite_errors": {}, "rewrites_given_up": 0,
        "publish_failure_samples": 0, "publish_sqlstates": set(),
        "sample_errors": 0, "pending": {"t0": [0, 1] * 50},
        "ceilings": {"t0": 950}, "expected_samples": 100,
        "manifests": {"t0": [{"at_s": 300, "manifests": 3, "manifest_bytes": 300}]},
        "lake_counts_missing": 0, "rows_inserted": 990, "rows_planned": 1000,
        "samples": 100, "ended": [], "alive": [],
    }
    return {**base, **changes}


class WiringTests(unittest.TestCase):
    def judged(self, state):
        out, verdict = verdicts(verdict_parts(state))
        return verdict, {name: v["verdict"] for name, v in out.items()}

    def test_a_run_that_did_everything_passes(self):
        verdict, judged = self.judged(good_state())
        self.assertEqual(verdict, "PASS")
        self.assertEqual(sorted(judged), ["declared_load", "errors", "ledger",
                                          "manifests", "memory", "publication_age",
                                          "rewrite", "rows", "threads"])
        self.assertEqual(judged["memory"], "REPORTED, NOT JUDGED")

    def test_each_collected_fault_fails_its_invariant(self):
        for change, invariant in (
                ({"check_errors": 1}, "rows"),
                ({"expected_checks": 22}, "rows"),
                ({"sample_errors": 1}, "errors"),
                ({"insert_errors": {"40001": 1}}, "errors"),
                ({"rewrites_given_up": 1}, "errors"),
                ({"publish_failure_samples": 1}, "errors"),
                ({"rewrite_errors": {"XX000": 1}}, "errors"),
                ({"undrained": 1}, "rewrite"),
                ({"per_table": {"t0": age_table(start_ages=[])}}, "publication_age"),
                ({"bound_s": 1}, "publication_age"),
                ({"lake_counts_missing": 1}, "manifests"),
                ({"manifests": {}}, "manifests"),
                ({"ended": ["checker: ValueError: unreadable answer"]}, "threads"),
                ({"alive": ["checker"]}, "threads"),
                ({"rows_inserted": 949}, "declared_load"),
                ({"samples": 94}, "declared_load"),
                ({"expected_samples": 106}, "ledger")):
            with self.subTest(change=change):
                verdict, judged = self.judged(good_state(**change))
                self.assertEqual((verdict, judged[invariant]), ("FAIL", "FAIL"))

    def test_the_faults_are_not_hidden_by_the_others_passing(self):
        state = good_state(check_errors=1, sample_errors=1, alive=["sampler"])
        verdict, judged = self.judged(state)
        self.assertEqual([k for k, v in judged.items() if v == "FAIL"],
                         ["rows", "errors", "threads"])

    def test_each_table_has_the_ceiling_of_its_own_rate(self):
        count = [{"at_s": 300, "manifests": 3, "manifest_bytes": 300}]
        state = good_state(names=["t0", "t1"], per_table={"t0": age_table(),
                                                          "t1": age_table()},
                           pending={"t0": [0, 1] * 50, "t1": [0, 940] * 50},
                           ceilings={"t0": 950, "t1": 900},
                           rewrites=[good_rewrite(), good_rewrite(table="t1")],
                           manifests={"t0": count, "t1": count})
        self.assertEqual(verdict_parts(state)["ledger"],
                         ["t1: 940 segments were pending at a sample, over the"
                          " ceiling of 900"])


class NotExercised(unittest.TestCase):
    def test_names_the_refused_race_and_expiry(self):
        text = " ".join(NOT_EXERCISED)
        self.assertIn("racing an append of its own table", text)
        self.assertIn("refuses", text)
        self.assertIn("expiry", text)
        self.assertIn("expiry", DOES_NOT_SHOW["rewrite"])



class TableDdl(unittest.TestCase):
    def test_settings_go_through_set_table_option_and_none_through_with(self):
        sql = table_ddl("public.mix_run_t0", "mixrun.t0", "mixrun_srv", 60)
        lines = sql.splitlines()
        self.assertEqual(lines[0], "CREATE TABLE public.mix_run_t0 (id bigint, val text)"
                                   " USING lakehouse;")
        self.assertNotIn("WITH", sql)
        self.assertIn("attach_table('public.mix_run_t0'::regclass, 'mixrun.t0',"
                      " 'mixrun_srv')", lines[1])
        self.assertEqual(lines[2:], [
            "SELECT lakehouse.set_table_option('public.mix_run_t0'::regclass,"
            " 'write_mode', 'staged');",
            "SELECT lakehouse.set_table_option('public.mix_run_t0'::regclass,"
            " 'auto_publish', 'on');",
            "SELECT lakehouse.set_table_option('public.mix_run_t0'::regclass,"
            " 'publish_max_delay', '60s');"])

    def test_no_delay_leaves_it_to_the_instance(self):
        sql = table_ddl("public.mix_run_t0", "mixrun.t0", "mixrun_srv", None)
        self.assertNotIn("publish_max_delay", sql)
        self.assertEqual(sql.count("set_table_option"), 2)


class RewriteStatement(unittest.TestCase):
    def test_the_select_list_holds_plain_columns_only(self):
        sql = rewrite_statement("mix_run_t0", 1885765201833977080)
        head, tail = sql.split(" FROM ", 1)
        self.assertEqual(head, "SELECT status, files_in, files_out, new_snapshot")
        self.assertNotIn("(", head)
        self.assertEqual(tail, "lakehouse.rewrite_data_files('mix_run_t0',"
                               " snapshot_id => 1885765201833977080, dry_run => false)")
        self.assertNotIn(";", sql)

    def test_a_pin_that_is_not_a_number_is_refused(self):
        with self.assertRaises(ValueError):
            rewrite_statement("mix_run_t0", "1); DROP TABLE x; --")


if __name__ == "__main__":
    unittest.main()
