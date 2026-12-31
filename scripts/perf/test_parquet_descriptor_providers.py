"""Untimed SF10 mutation checks with the emulator serving each signed request."""

import json
import unittest
from collections import Counter

from parquet_descriptor_emulator import (
    EmulatorCase,
    ObjectBridge,
    installed_fixture,
    start_readers,
)
from parquet_descriptor_emulator_cost import ARCHIVE
from parquet_descriptor_probes import ProbeRecorder
from parquet_descriptor_workloads import WORKLOADS


def check_ranges(off, reads):
    # Parallel ranges can arrive in a different order within a scan.
    if Counter(off) != Counter(reads):
        raise ValueError("signed requests differ from off")


class RangeParityTest(unittest.TestCase):
    def test_disconnected_relay_is_not_a_provider_error(self):
        # The HTTP server runs the relay in a separate thread. A handler
        # exception can also surface as 58030 in the PostgreSQL client.
        from unittest.mock import patch

        bridge = ObjectBridge(None)
        with patch.object(bridge, "relay", side_effect=[(412, [], b""), AssertionError()]):
            bridge("GET", "/target", {})
            bridge.check_complete()
            with self.assertRaises(AssertionError):
                bridge("GET", "/target", {})
            with self.assertRaises(ValueError):
                bridge.check_complete()

    def test_equal_bytes_can_hide_changed_demand(self):
        first = ("recover-loss", "part-0", "bytes=2-5", None, 206, 4)
        second = ("recover-loss", "part-1", "bytes=6-9", "tag", 206, 4)
        check_ranges([first, second], [second, first])
        for field, changed in enumerate(("warm", "part-0", "bytes=7-10", None)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                altered = second[:field] + (changed,) + second[field + 1 :]
                check_ranges([first, second], [first, altered])


class ProviderTest(EmulatorCase):
    def test_unread_trailer(self):
        """A trailer from the old generation cannot authorize the next range."""
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as context:
                study, _, _, table, bindir, stack = context
                bridge = TrailerBridge(table)
                recorder = ProbeRecorder(bridge, table.objects)
                connect = start_readers(study, stack, bindir, table, recorder)
                for mode in study.SAME_MODES:
                    with (
                        self.subTest(mode=mode),
                        connect() as conn,
                    ):
                        study.configure_local(conn, mode)
                        self.check_trailer(study, conn, table, bridge, recorder, mode)

    def check_trailer(self, study, conn, table, bridge, recorder, mode):
        path = table.target
        original = table.objects[path]
        bridge.failures.clear()
        bridge.reads.clear()
        bridge.phase = "trailer"
        with self.assertRaises(study.psycopg.Error) as error:
            conn.execute(table.query).fetchall()
        self.assertEqual(error.exception.sqlstate, "58030")
        bridge.check_complete()
        self.assertEqual(bridge.failures, [(path, 412)])
        reads = [(tag, status, size) for _, key, _, tag, status, size in bridge.reads if key == path]
        self.assertEqual(reads, [(None, 206, 8), (table.tags[path], 412, 0)])
        self.assertEqual(bridge.trailer, original[-8:])
        self.assertNotEqual(bridge.replacement, table.tags[path])
        self.stats(conn)
        restored = table.s3.put_object(
            Bucket=table.bucket, Key=path.split("/", 2)[2], Body=original, IfMatch=bridge.replacement
        )
        self.assertEqual(restored["ETag"], table.tags[path])
        hits = []
        for phase in ("repaired", "warm"):
            bridge.phase = phase
            recorder.clear()
            work, _ = self.scan(conn, table)
            hits.append(work["hits"])
        recorder.check(1)
        bridge.check_complete()
        self.assertEqual(hits[1] - hits[0], len(table.paths) if mode in ("footer", "full") else 0)

    def test_conditional_mutation(self):
        archive = [json.loads(line) for line in (ARCHIVE / "pass2/api.jsonl").read_text().splitlines()]
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout, observe=True) as context:
                study, _, _, table, bindir, stack = context
                bridge = ObjectBridge(table)
                recorder = ProbeRecorder(bridge, table.objects)
                connect = start_readers(study, stack, bindir, table, recorder)
                off = None
                for mode in study.SAME_MODES:
                    first = len(table.calls)
                    bridge.reads.clear()
                    with connect() as conn:
                        study.configure_local(conn, mode)
                        self.check_session(study, conn, table, bridge, recorder, mode)
                    bridge.check_complete()
                    # Compare API shapes outside setup. File sizes can vary on regeneration.
                    calls = table.calls[first:]
                    arm = [e for e in archive if e["layout"] == layout and e["mode"] == mode]
                    expected = [(e["service"], e["operation"], e["status"]) for e in arm]
                    self.assertEqual([event[:3] for event in calls], expected)
                    self.assertEqual(sum(n for *_, n in calls), sum(n for *_, n in bridge.reads))
                    # The receipt labels all three warm scans alike. Keep them
                    # separate for the exact comparison on regenerated files.
                    self.assertCountEqual(
                        [
                            (phase.split("-after-")[0], bool(span), bool(tag), status)
                            for phase, _, span, tag, status, _ in bridge.reads
                        ],
                        [
                            (e["phase"], e["range"], e["conditional"], e["status"])
                            for e in arm
                            if e["operation"] == "GetObject"
                        ],
                    )
                    if mode == "off":
                        off = bridge.reads.copy()
                    else:
                        self.assertIsNotNone(off)
                        check_ranges(off, bridge.reads)

    def check_session(self, study, conn, table, bridge, recorder, mode):
        def scan(phase):
            before, _ = self.stats(conn)
            recorder.clear()
            bridge.phase = phase
            after, _ = self.scan(conn, table)
            matched = len(table.paths) if phase != "cold" and mode != "off" else 0
            hits = matched if mode in ("footer", "full") else 0
            self.assertEqual(after["matches"] - before["matches"], matched, phase)
            self.assertEqual(after["hits"] - before["hits"], hits, phase)
            self.assertEqual(after["parsed"] - before["parsed"], len(table.paths) - hits, phase)
            if phase.startswith("warm"):
                recorder.check(1)

        original = table.objects[table.target]
        scan("cold")
        scan("warm")
        for fault, status, state in (("loss", 404, "LD001"), ("replace", 412, "58030")):
            bridge.phase = fault
            bridge.fault = fault
            try:
                with self.assertRaises(study.psycopg.Error) as error:
                    conn.execute(table.query).fetchall()
                self.assertEqual(error.exception.sqlstate, state)
                self.assertIsNone(bridge.fault)
                self.assertEqual(bridge.failures, [(table.target, status)])
                self.stats(conn)
            finally:
                bridge.failures.clear()
                self.assertEqual(table.upload(table.target, original), table.tags[table.target])
            first = len(bridge.reads)
            scan("recover-" + fault)
            self.assertCountEqual(recorder.probes, table.paths - {table.target})
            self.assertTrue(any(path == table.target and size > 1 for _phase, path, *_, size in bridge.reads[first:]))
            scan("warm-after-" + fault)


class TrailerBridge(ObjectBridge):
    """Replace an object after the SDK has headers but before it reads the trailer."""

    def read_body(self, path, reply, body):
        if self.phase != "trailer" or path != self.table.target:
            return body.read()
        original = self.table.objects[path]
        assert reply["ContentRange"] == f"bytes {len(original) - 8}-{len(original) - 1}/{len(original)}"
        assert body.tell() == 0
        self.phase = "replaced"
        self.replacement = self.table.s3.put_object(
            Bucket=self.table.bucket,
            Key=path.split("/", 2)[2],
            Body=original[:-1] + bytes([original[-1] ^ 1]),
            IfMatch=reply["ETag"],
        )["ETag"]
        self.trailer = body.read()
        return self.trailer
