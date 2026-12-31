"""Untimed direct S3 reads under two fixed mappings for the same pinned snapshot."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial
from threading import Barrier

from parquet_descriptor_emulator import (
    EmulatorCase,
    installed_fixture,
    map_reader,
    start_readers,
)
from parquet_descriptor_workloads import WORKLOADS


class IsolationTest(EmulatorCase):
    def test_revoke_one_reader(self):
        for layout in WORKLOADS:
            with self.subTest(layout=layout), installed_fixture(layout) as setup:
                study, aws, ready, table, bindir, stack = setup
                connect = start_readers(study, stack, bindir, table, ready["endpoint_url"])
                with connect() as admin:
                    set_denied, subject_s3, peer_s3 = self.configure_roles(admin, aws, ready, table)
                for mode in study.SAME_MODES:
                    for budget in (256, 32768):
                        with self.subTest(mode=mode, budget=budget), connect() as subject, connect() as peer:
                            for conn in (subject, peer):
                                study.configure_local(conn, mode)
                                conn.execute(f"SET lakehouse.cache_max_bytes_kb={budget}")
                            subject.execute("SET ROLE subject")
                            peer.execute("SET ROLE peer")

                            wave = partial(self.wave, subject, peer, table, mode, budget)
                            wave("cold")
                            wave("warm")
                            set_denied(True)
                            try:
                                self.check_target(subject_s3, table, 403)
                                self.check_target(peer_s3, table, 206)
                                wave("denied")
                            finally:
                                set_denied(False)
                            self.check_target(subject_s3, table, 206)
                            wave("regranted")
                            wave("warm")

    def configure_roles(self, admin, aws, ready, table):
        import boto3

        admin.execute("""
            CREATE ROLE subject;
            CREATE ROLE peer;
            GRANT USAGE ON FOREIGN SERVER source TO subject, peer;
            GRANT SELECT ON events TO subject, peer;
            GRANT USAGE ON SCHEMA lakehouse TO subject, peer;
            GRANT EXECUTE ON FUNCTION lakehouse.cache_memory_stats(),
                lakehouse.request_stats() TO subject, peer;
        """)
        bucket = "arn:aws:s3:::" + table.bucket
        grants = [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": bucket + "/*"},
            {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": bucket},
        ]
        deny = {"Effect": "Deny", "Action": ["s3:GetObject"], "Resource": "arn:aws:s3:::" + table.target.lstrip("/")}

        def create_reader(role):
            access, secret, policy = aws.reader_identity(ready, table.admin, role)
            policy(grants)
            map_reader(admin, access, secret, role=role)
            session = boto3.Session(aws_access_key_id=access, aws_secret_access_key=secret, region_name=aws.REGION)
            return policy, aws.client(ready, session, "s3")

        subject_policy, subject = create_reader("subject")
        _, peer = create_reader("peer")

        def set_denied(denied):
            subject_policy(grants + [deny] if denied else grants)

        return set_denied, subject, peer

    def check_target(self, s3, table, status):
        """Check the emulator independently. Direct FDW diagnostics give backend totals only."""
        from botocore.exceptions import BotoCoreError, ClientError

        path = table.target
        try:
            reply = s3.get_object(
                Bucket=table.bucket, Key=path.split("/", 2)[2], Range="bytes=0-0", IfMatch=table.tags[path]
            )
        except ClientError as error:
            if error.response["Error"]["Code"] != "AccessDenied":
                raise AssertionError("unexpected emulator error checking the target") from None
            actual = error.response["ResponseMetadata"]["HTTPStatusCode"]
        except BotoCoreError:
            raise AssertionError("could not check emulator access") from None
        else:
            with reply["Body"] as body:
                actual = reply["ResponseMetadata"]["HTTPStatusCode"]
                self.assertEqual(reply["ETag"], table.tags[path])
                self.assertEqual(body.read(), table.objects[path][:1])
        self.assertEqual(actual, status)

    def wave(self, subject, peer, table, mode, budget, phase):
        start = Barrier(2, timeout=35)
        control = "cold" if phase == "cold" else "warm"
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(self.read, start, subject, table, mode, budget, phase)
            second = pool.submit(self.read, start, peer, table, mode, budget, control)
            first.result()
            second.result()

    def read(self, start, conn, table, mode, budget, phase):
        def requests():
            return conn.execute("SELECT lakehouse.request_stats()").fetchone()[0]

        before, _ = self.stats(conn)
        prior = requests()
        start.wait()
        denied = phase == "denied"
        if denied:
            after, memory = self.failed_scan(conn, table, phase, "58030")
        else:
            after, memory = self.scan(conn, table)
        self.assertLessEqual(memory["charged"], budget * 1024 * 13 // 100)
        self.assertEqual(memory["charged"] > 0, mode != "off")
        current = requests()
        self.assertEqual(current["auth_failures"] - prior["auth_failures"], int(denied), phase)
        files = len(table.paths)
        # Expect the serial scan to fail on the first probe. Discarding
        # one lease leaves seven probes on recovery. These are totals only.
        probes = {"cold": 0, "denied": 1, "regranted": files - 1, "warm": files}[phase]
        for key, expected in (("validation_probes", probes), ("validated_objects", probes - int(denied))):
            self.assertEqual(current["delivery_v1"][key] - prior["delivery_v1"][key], expected, (phase, key))

        opens = 0 if denied else files
        matched = phase != "cold" and budget == 32768 and mode != "off"
        hits = opens if matched and mode != "shadow" else 0
        self.assertEqual(after["opens"] - before["opens"], opens, phase)
        self.assertEqual(after["matches"] - before["matches"], opens if matched else 0, phase)
        self.assertEqual(after["hits"] - before["hits"], hits, phase)
        self.assertEqual(after["parsed"] - before["parsed"], opens - hits, phase)
        for key in ("offset_hits", "column_hits"):
            self.assertEqual(after[key] > before[key], hits > 0 and mode == "full", (phase, key))
