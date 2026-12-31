"""Untimed emulator writes while a warm SF10 probe waits at the local relay."""

from concurrent.futures import ThreadPoolExecutor
from itertools import product
from threading import Barrier, Event

from parquet_descriptor_emulator import (
    EmulatorCase,
    ObjectBridge,
    installed_fixture,
    start_readers,
)
from parquet_descriptor_probes import ProbeRecorder
from parquet_descriptor_workloads import WORKLOADS


class ConditionalWriterTest(EmulatorCase):
    def test_competing_replacements(self):
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as setup:
                study, aws, ready, table, bindir, stack = setup
                writers = [aws.client(ready, table.admin, "s3") for _ in range(2)]
                bridge = ObjectBridge(table)
                recorder = ProbeRecorder(bridge, table.objects)
                connect = start_readers(study, stack, bindir, table, recorder)
                for mode, budget in product(study.SAME_MODES, (32768, 256)):
                    with self.subTest(mode=mode, budget=budget), connect() as conn:
                        study.configure_local(conn, mode)
                        conn.execute(f"SET lakehouse.cache_max_bytes_kb={budget}")
                        self.check_session(study, conn, table, recorder, writers, mode, budget)
                        continue
                    # A failed subtest may have left the replacement in place.
                    # Discard this layout's emulator before any more checks.
                    break

    def check_session(self, study, conn, table, recorder, writers, mode, budget):
        from botocore.exceptions import ClientError

        files = len(table.paths)
        enabled = mode != "off"

        def check_retention(memory):
            self.assertEqual(memory["resident"], memory["charged"])
            self.assertLessEqual(memory["charged"], budget * 1024 * 13 // 100)
            self.assertEqual(memory["charged"] > 0, enabled)
            self.assertEqual(memory["entries"] > 0, enabled)

        def scan(phase, matches):
            before, previous = self.stats(conn)
            recorder.clear()
            after, memory = self.scan(conn, table)
            check_retention(memory)
            work = {k: value - before[k] for k, value in after.items()}
            hits = matches if mode in ("footer", "full") else 0
            self.assertEqual(work["opens"], files, phase)
            self.assertEqual(work["matches"], matches, phase)
            self.assertEqual(work["hits"], hits, phase)
            self.assertEqual(work["parsed"], files - hits, phase)
            self.assertEqual(memory["entries"] - previous["entries"], work["admissions"] - work["evictions"], phase)
            for key in ("column_hits", "offset_hits"):
                self.assertEqual(work[key] > 0, mode == "full" and matches == files, (phase, key))
            if budget == 256 and enabled:
                self.assertLess(memory["entries"], files, phase)
                self.assertGreater(work["evictions"], 0, phase)
                if phase != "cold":
                    self.assertEqual(work["evictions"], files, phase)
            else:
                self.assertEqual(work["evictions"], 0, phase)
            if phase not in ("cold", "repair"):
                recorder.check(1)
            return memory["entries"]

        bridge = recorder.origin
        target = table.target
        old = table.tags[target]
        obj = {"Bucket": table.bucket, "Key": target.split("/", 2)[2]}
        candidates = sorted(table.paths - {target})[:2]
        self.assertEqual(len({table.tags[path] for path in [target, *candidates]}), 3)
        paused, resume, expired = Event(), Event(), Event()
        start = Barrier(2, timeout=5)

        def pause(method, path, headers):
            probe = headers.get("Range") == "bytes=0-0" and headers.get("If-Match") == old
            if method == "GET" and path == target and probe:
                paused.set()
                if not resume.wait(timeout=20):
                    expired.set()
                    return 504, [("Content-Length", "0")], b""
            return bridge(method, path, headers)

        def replace(client, path):
            start.wait()
            try:
                reply = client.put_object(**obj, IfMatch=old, Body=table.objects[path])
            except ClientError as error:
                reply = error.response
            return reply["ResponseMetadata"]["HTTPStatusCode"], path, reply.get("ETag")

        # At 256 KiB a serial pass displaces every footer before its next open.
        warm_matches = files if enabled and budget == 32768 else 0
        scan("cold", 0)
        scan("warm", warm_matches)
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
        self.assertFalse(expired.is_set(), "probe expired before the two writes completed")
        self.assertEqual(raised.exception.sqlstate, "58030")
        bridge.check_complete()
        self.assertEqual(bridge.failures, [(target, 412)])
        self.assertEqual([r[2:] for r in bridge.reads if r[1] == target], [("bytes=0-0", old, 412, 0)])
        check_retention(self.stats(conn)[1])
        with table.s3.get_object(**obj, IfMatch=tag)["Body"] as body:
            self.assertEqual(body.read(), table.objects[winner])
        restored = table.s3.put_object(**obj, IfMatch=tag, Body=table.objects[target])
        self.assertEqual(restored["ETag"], old)
        bridge.reads.clear()
        scan("repair", warm_matches)
        self.assertCountEqual(recorder.probes, table.paths - {target})
        self.assertTrue(any(path == target and size > 1 for _, path, *_, size in bridge.reads))
        retained = scan("warm after repair", warm_matches)
        if budget == 256:
            # The first pass after growth can still use surviving footers.
            budget = 32768
            conn.execute(f"SET lakehouse.cache_max_bytes_kb={budget}")
            scan("growth", retained)
            scan("warm after growth", files if enabled else 0)
        bridge.check_complete()
