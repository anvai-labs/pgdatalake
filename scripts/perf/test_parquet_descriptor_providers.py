"""Untimed SF10 mutation checks with the emulator serving each signed request."""

import json
import os
import unittest
from collections import Counter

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


@unittest.skipUnless(
    all(os.getenv(key) for key in ("AWS_EMULATOR_BIN", "PARQUET_FORK_BIN", "SF10_ROOT")),
    "needs AWS Emulator, installed PostgreSQL and pinned SF10 inputs",
)
class ProviderTest(unittest.TestCase):
    def test_unread_trailer(self):
        """A trailer from the old generation cannot authorize the next range."""
        from parquet_descriptor_emulator import installed_fixture

        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as context:
                study, _, _, table, bindir, stack = context
                bridge = TrailerBridge(table)
                recorder = ProbeRecorder(bridge, table.objects)
                endpoint = stack.enter_context(study.fixture.recorder(table.catalog))
                store = stack.enter_context(study.fixture.recorder(recorder))
                host, _ = study.start(stack, bindir, endpoint, store, table.pin, columns=table.columns)
                for mode in study.SAME_MODES:
                    with (
                        self.subTest(mode=mode),
                        study.psycopg.connect(
                            host=host, port=5432, user="postgres", dbname="postgres", autocommit=True, options=""
                        ) as conn,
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
        stats = "SELECT lakehouse.cache_memory_stats()"
        self.assertEqual(conn.execute(stats).fetchone()[0]["parquet_retention"]["pinned"], 0)
        restored = table.s3.put_object(
            Bucket=table.bucket, Key=path.split("/", 2)[2], Body=original, IfMatch=bridge.replacement
        )
        self.assertEqual(restored["ETag"], table.tags[path])
        hits = []
        for phase in ("repaired", "warm"):
            bridge.phase = phase
            recorder.clear()
            result = conn.execute(table.query)
            self.assertEqual([c.type_code for c in result.description], [study.BIGINT_OID] * len(table.expected[0]))
            self.assertEqual(Counter(result.fetchall()), Counter(table.expected))
            report = conn.execute(stats).fetchone()[0]
            self.assertEqual(report["parquet_retention"]["pinned"], 0)
            hits.append(report["parquet_metadata"]["hits"])
        recorder.check(1)
        bridge.check_complete()
        self.assertEqual(hits[1] - hits[0], len(table.paths) if mode in ("footer", "full") else 0)

    def test_conditional_mutation(self):
        from parquet_descriptor_emulator import installed_fixture

        archive = [json.loads(line) for line in (ARCHIVE / "pass2/api.jsonl").read_text().splitlines()]
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout, observe=True) as context:
                study, _, _, table, bindir, stack = context
                bridge = ObjectBridge(table)
                recorder = ProbeRecorder(bridge, table.objects)
                endpoint = stack.enter_context(study.fixture.recorder(table.catalog))
                store = stack.enter_context(study.fixture.recorder(recorder))
                host, _ = study.start(stack, bindir, endpoint, store, table.pin, columns=table.columns)
                off = None
                for mode in study.SAME_MODES:
                    first = len(table.calls)
                    bridge.reads.clear()
                    with study.psycopg.connect(
                        host=host, port=5432, user="postgres", dbname="postgres", autocommit=True, options=""
                    ) as conn:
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
        def stats():
            report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
            self.assertEqual(report["parquet_retention"]["pinned"], 0)
            return report["parquet_metadata"]

        def scan(phase):
            before = stats()
            recorder.clear()
            bridge.phase = phase
            result = conn.execute(table.query)
            self.assertEqual([c.type_code for c in result.description], [study.BIGINT_OID] * len(table.expected[0]))
            self.assertEqual(Counter(result.fetchall()), Counter(table.expected))
            after = stats()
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
                stats()
            finally:
                bridge.failures.clear()
                self.assertEqual(table.upload(table.target, original), table.tags[table.target])
            first = len(bridge.reads)
            scan("recover-" + fault)
            self.assertCountEqual(recorder.probes, table.paths - {table.target})
            self.assertTrue(any(path == table.target and size > 1 for _phase, path, *_, size in bridge.reads[first:]))
            scan("warm-after-" + fault)


class ObjectBridge:
    """Relay ranges through boto3 and optionally mutate on a warm conditional probe."""

    def __init__(self, table):
        self.table = table
        self.phase = None
        self.fault = None
        self.reads = []
        self.failures = []
        self.pending = set()

    def check_complete(self):
        if self.pending:
            raise ValueError("incomplete request at the signed relay")

    def read_body(self, path, reply, body):
        return body.read()

    def __call__(self, method, path, headers):
        # Leave a marker on exceptions. The HTTP handler and the test
        # thread see different errors when a request disconnects.
        token = object()
        self.pending.add(token)
        reply = self.relay(method, path, headers)
        self.pending.remove(token)
        return reply

    def relay(self, method, path, headers):
        from botocore.exceptions import ClientError

        table = self.table
        if method != "GET" or path not in table.objects:
            return 404, [], b""
        key = path.split("/", 2)[2]
        options = {
            option: headers[field]
            for option, field in (("Range", "Range"), ("IfMatch", "If-Match"))
            if headers.get(field)
        }
        request = (self.phase, path, options.get("Range"), options.get("IfMatch"))
        if self.fault and path == table.target and options.get("Range") == "bytes=0-0":
            assert options["IfMatch"] == table.tags[path]
            if self.fault == "loss":
                table.s3.delete_object(Bucket=table.bucket, Key=key)
            else:
                original = table.objects[path]
                changed = original[:-1] + bytes([original[-1] ^ 1])
                tag = table.upload(path, changed)
                assert tag != table.tags[path]
            self.fault = None
        try:
            reply = table.s3.get_object(Bucket=table.bucket, Key=key, **options)
        except ClientError as exc:
            status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
            self.failures.append((path, status))
            self.reads.append((*request, status, 0))
            return status, [("Content-Length", "0")], b""
        with reply["Body"] as body:
            data = self.read_body(path, reply, body)
        assert reply["ETag"] == table.tags[path]
        status = reply["ResponseMetadata"]["HTTPStatusCode"]
        self.reads.append((*request, status, len(data)))
        fields = [("ETag", reply["ETag"]), ("Content-Length", str(reply["ContentLength"]))]
        if "ContentRange" in reply:
            fields.append(("Content-Range", reply["ContentRange"]))
        return status, fields, data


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
