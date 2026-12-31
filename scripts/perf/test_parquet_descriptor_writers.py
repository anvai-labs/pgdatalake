"""Untimed emulator writes while a warm SF10 probe waits at the local relay."""

import os
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event

from parquet_descriptor_emulator import installed_fixture
from parquet_descriptor_probes import ProbeRecorder
from parquet_descriptor_workloads import WORKLOADS
from test_parquet_descriptor_providers import ObjectBridge


@unittest.skipUnless(
    all(os.getenv(key) for key in ("AWS_EMULATOR_BIN", "PARQUET_FORK_BIN", "SF10_ROOT")),
    "needs AWS Emulator, installed PostgreSQL and pinned SF10 inputs",
)
class ConditionalWriterTest(unittest.TestCase):
    def test_competing_replacements(self):
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as setup:
                study, aws, ready, table, bindir, stack = setup
                writers = [aws.client(ready, table.admin, "s3") for _ in range(2)]
                bridge = ObjectBridge(table)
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
                        self.check_session(study, conn, table, recorder, writers, mode)

    def check_session(self, study, conn, table, recorder, writers, mode):
        from botocore.exceptions import ClientError

        def stats():
            report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
            self.assertEqual(report["parquet_retention"]["pinned"], 0)
            return report["parquet_metadata"]

        def scan(warm):
            before = stats()
            recorder.clear()
            result = conn.execute(table.query)
            self.assertEqual([c.type_code for c in result.description], [study.BIGINT_OID] * len(table.expected[0]))
            self.assertEqual(Counter(result.fetchall()), Counter(table.expected))
            after = stats()
            if warm:
                recorder.check(1)
                files = len(table.paths)
                self.assertEqual(after["matches"] - before["matches"], files if mode != "off" else 0)
                self.assertEqual(after["hits"] - before["hits"], files if mode in ("footer", "full") else 0)

        bridge = recorder.origin
        target = table.target
        old = table.tags[target]
        obj = {"Bucket": table.bucket, "Key": target.split("/", 2)[2]}
        candidates = sorted(table.paths - {target})[:2]
        self.assertEqual(len({table.tags[path] for path in [target, *candidates]}), 3)
        paused, resume = Event(), Event()
        start = Barrier(2, timeout=5)

        def pause(method, path, headers):
            probe = headers.get("Range") == "bytes=0-0" and headers.get("If-Match") == old
            if method == "GET" and path == target and probe:
                paused.set()
                if not resume.wait(timeout=20):
                    return 504, [("Content-Length", "0")], b""
            return bridge(method, path, headers)

        def replace(client, path):
            start.wait()
            try:
                reply = client.put_object(**obj, IfMatch=old, Body=table.objects[path])
            except ClientError as error:
                reply = error.response
            return reply["ResponseMetadata"]["HTTPStatusCode"], path, reply.get("ETag")

        scan(warm=False)
        scan(warm=True)
        bridge.reads.clear()
        bridge.failures.clear()
        recorder.origin = pause
        with ThreadPoolExecutor(max_workers=3) as pool:
            reader = pool.submit(conn.execute, table.query)
            try:
                self.assertTrue(paused.wait(timeout=10), "missing warm conditional probe")
                writes = sorted(pool.map(replace, writers, candidates, timeout=15))
            finally:
                resume.set()
                recorder.origin = bridge
            self.assertEqual([status for status, _, _ in writes], [200, 412])
            _, winner, tag = writes[0]
            self.assertEqual(tag, table.tags[winner])
            with self.assertRaises(study.psycopg.Error) as raised:
                reader.result(timeout=30).fetchall()
        self.assertEqual(raised.exception.sqlstate, "58030")
        bridge.check_complete()
        self.assertEqual(bridge.failures, [(target, 412)])
        self.assertEqual([r[2:] for r in bridge.reads if r[1] == target], [("bytes=0-0", old, 412, 0)])
        stats()
        with table.s3.get_object(**obj, IfMatch=tag)["Body"] as body:
            self.assertEqual(body.read(), table.objects[winner])
        restored = table.s3.put_object(**obj, IfMatch=tag, Body=table.objects[target])
        self.assertEqual(restored["ETag"], old)
        bridge.reads.clear()
        scan(warm=False)
        self.assertCountEqual(recorder.probes, table.paths - {target})
        self.assertTrue(any(path == target and size > 1 for _, path, *_, size in bridge.reads))
        scan(warm=True)
        bridge.check_complete()
