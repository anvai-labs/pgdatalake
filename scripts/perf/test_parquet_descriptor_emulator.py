"""Untimed pinned FDW scans with a Glue-backed REST fixture and direct TLS S3."""

import os
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from functools import partial
from threading import Barrier


def map_reader(conn, access, secret):
    import psycopg
    from psycopg import sql

    try:
        conn.execute(
            sql.SQL(
                "ALTER USER MAPPING FOR CURRENT_USER SERVER source OPTIONS (SET s3_access_key {}, SET s3_secret_key {})"
            ).format(sql.Literal(access), sql.Literal(secret))
        )
    except psycopg.Error:
        raise AssertionError("could not configure the emulator reader") from None


@unittest.skipUnless(
    all(os.getenv(key) for key in ("AWS_EMULATOR_BIN", "PARQUET_FORK_BIN", "SF10_ROOT")),
    "needs AWS Emulator, installed PostgreSQL and pinned SF10 inputs",
)
class EmulatorReaderTest(unittest.TestCase):
    def test_direct_s3(self):
        from parquet_descriptor_emulator import installed_fixture
        from parquet_descriptor_workloads import WORKLOADS

        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as setup:
                study, aws, ready, table, bindir, stack = setup
                endpoint = stack.enter_context(study.fixture.recorder(table.catalog))
                host, _ = study.start(stack, bindir, endpoint, ready["endpoint_url"], table.pin, columns=table.columns)

                connect = partial(
                    study.psycopg.connect,
                    host=host,
                    port=5432,
                    user="postgres",
                    dbname="postgres",
                    autocommit=True,
                    options="",
                )
                for mode in study.SAME_MODES:
                    with self.subTest(mode=mode):
                        self.check_mode(connect, mode, table, aws, ready)

    def scan(self, conn, table):
        from parquet_descriptor_check import BIGINT_OID

        cursor = conn.execute(table.query)
        self.assertEqual([c.type_code for c in cursor.description], [BIGINT_OID] * len(table.expected[0]))
        self.assertEqual(Counter(cursor.fetchall()), Counter(table.expected))
        return self.stats(conn)

    def failed_scan(self, conn, table, fault, state):
        import psycopg

        with self.assertRaises(psycopg.Error, msg=fault) as raised:
            conn.execute(table.query).fetchall()
        self.assertEqual(raised.exception.sqlstate, state, fault)
        return self.stats(conn)[0]

    def stats(self, conn):
        report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
        self.assertEqual(report["parquet_retention"]["pinned"], 0)
        return report["parquet_metadata"], report["parquet_retention"]

    def check_waves(self, connect, mode, table):
        from parquet_descriptor_check import configure_local

        def scan(conn, barrier, warm):
            barrier.wait(timeout=35)
            result = self.scan(conn, table)
            # Each backend is fresh for this cold/warm pair. Direct TLS
            # exposes totals only. The signed bridge also verifies each path.
            stats = conn.execute("SELECT lakehouse.request_stats()").fetchone()[0]["delivery_v1"]
            for field in ("validation_probes", "validated_objects"):
                self.assertEqual(stats[field], len(table.paths) if warm else 0, field)
            return result

        for budget in (32768, 256):
            for clients in (1, 4):
                with self.subTest(budget=budget, clients=clients), ExitStack() as stack:
                    lookups = len(table.lookups)
                    readers = [stack.enter_context(connect()) for _ in range(clients)]
                    for conn in readers:
                        configure_local(conn, mode)
                        conn.execute(f"SET lakehouse.cache_max_bytes_kb={budget}")
                    pool = stack.enter_context(ThreadPoolExecutor(max_workers=clients))
                    for warm in (False, True):
                        barrier = Barrier(clients)
                        jobs = [pool.submit(scan, conn, barrier, warm) for conn in readers]
                        for job in jobs:
                            work, memory = job.result()
                            self.assertLessEqual(memory["charged"], budget * 1024 * 13 // 100)
                            self.assertEqual(memory["charged"] > 0, mode != "off")
                            self.assertEqual(work["opens"], 16 if warm else 8)
                            matched = warm and budget == 32768 and mode != "off"
                            self.assertEqual(work["matches"], 8 if matched else 0)
                            self.assertEqual(work["hits"], 8 if matched and mode != "shadow" else 0)
                            for key in ("offset_hits", "column_hits"):
                                self.assertEqual(work[key] > 0, matched and mode == "full")
                    self.assertGreaterEqual(len(table.lookups) - lookups, clients)

    def check_mode(self, connect, mode, table, aws, ready):
        from botocore.exceptions import BotoCoreError, ClientError
        from parquet_descriptor_check import configure_local

        reader = f"fixture-reader-{mode}"
        access, secret, set_policy = aws.reader_identity(ready, table.admin, reader)
        bucket = "arn:aws:s3:::" + table.bucket
        # List permission lets S3 distinguish a missing object from denial.
        grants = [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": bucket + "/*"},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": bucket},
        ]
        set_policy(grants)
        path = table.target
        original = table.objects[path]

        def check_reuse(before, after):
            self.assertEqual(after["matches"] - before["matches"], 8 if mode != "off" else 0)
            self.assertEqual(after["hits"] - before["hits"], 8 if mode in ("footer", "full") else 0)

        deny = {"Effect": "Deny", "Action": ["s3:GetObject"], "Resource": "arn:aws:s3:::" + path.lstrip("/")}
        with connect() as conn:
            map_reader(conn, access, secret)
            self.check_waves(connect, mode, table)
            configure_local(conn, mode)
            cold, _ = self.scan(conn, table)
            warm, _ = self.scan(conn, table)
            check_reuse(cold, warm)
            for fault, state in (("revoke", "58030"), ("loss", "LD001"), ("replace", "58030")):
                if fault == "revoke":
                    set_policy(grants + [deny])
                elif fault == "loss":
                    table.s3.delete_object(Bucket=table.bucket, Key=path.split("/", 2)[2])
                else:
                    changed = original[:-1] + bytes([original[-1] ^ 1])
                    self.assertNotEqual(table.upload(path, changed), table.tags[path])
                try:
                    failed = self.failed_scan(conn, table, fault, state)
                finally:
                    if fault == "revoke":
                        set_policy(grants)
                    else:
                        self.assertEqual(table.upload(path, original), table.tags[path])
                before, _ = self.scan(conn, table)
                warm, _ = self.scan(conn, table)
                check_reuse(failed, before)
                check_reuse(before, warm)

            iam = aws.client(ready, table.admin, "iam")
            try:
                replacement = iam.create_access_key(UserName=reader)["AccessKey"]
                # Emulator 1.0.580 still serves S3 reads for an inactive key.
                iam.delete_access_key(UserName=reader, AccessKeyId=access)
            except (BotoCoreError, ClientError):
                raise AssertionError("could not rotate the emulator reader key") from None
            # A deleted key fails without another recorded footer open.
            failed = self.failed_scan(conn, table, "rotation", "08000")
            self.assertEqual(failed["opens"], warm["opens"])
            map_reader(conn, replacement["AccessKeyId"], replacement["SecretAccessKey"])
            # The same user with new credentials needs a new authority scope.
            first, _ = self.scan(conn, table)
            for field in ("matches", "hits", "offset_hits", "column_hits"):
                self.assertEqual(first[field], failed[field], field)
            self.assertEqual(first["parsed"] - failed["parsed"], len(table.paths))
            warm, _ = self.scan(conn, table)
            check_reuse(first, warm)
            for field in ("offset_hits", "column_hits"):
                self.assertEqual(warm[field] > first[field], mode == "full", field)
