"""The release evidence is rejected on a missing, reordered or misattributed arm."""

import copy
import hashlib
import struct
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit

import pyarrow as pa
from pyiceberg.catalog.memory import InMemoryCatalog

import layouts
from evidence import check_scale, validate, verify_publication
from garage_fixture import check_network


class FixtureTests(unittest.TestCase):
    def test_renaming_a_profile_cannot_change_the_claimed_scale(self):
        for sf, count in [(1, 2_880_404), (10, 28_800_991)]:
            fixture = {"rows": count, "digest": "a" * 64}
            check_scale(fixture, sf)
            for damaged in [fixture | {"rows": 10}, fixture | {"digest": "z" * 64}]:
                with self.assertRaises(ValueError):
                    check_scale(damaged, sf)
            with self.assertRaises(ValueError):
                check_scale(fixture, 10 // sf)

    def test_loopback_publication_requires_disjoint_ipv4_bridge(self):
        def bridge(*subnets):
            return {"IPAM": {"Config": [{"Subnet": subnet} for subnet in subnets]}}

        check_network(bridge("172.17.0.0/16", "fd00::/64"))
        for subnets in [
            (),
            ("fd00::/64",),
            ("192.168.1.0/24",),
            ("172.20.0.0/16", "192.168.0.0/20"),
            ("192.168.1.64/26",),
        ]:
            with self.subTest(subnets=subnets), self.assertRaises(ValueError):
                check_network(bridge(*subnets))


class PublicationTests(unittest.TestCase):
    def test_generated_layouts_share_the_files_and_retain_sequence_history(self):
        with TemporaryDirectory() as temporary:
            base = Path(temporary).resolve()
            catalog = InMemoryCatalog("trial", warehouse=base.as_uri())
            catalog.create_namespace("tests")
            ids = [10, None, 21, 21, 9007199254740993, -2] * 500
            batch = pa.table({"ss_ticket_number": pa.array(ids, type=pa.int64())})
            table = catalog.create_table(
                "tests.sales",
                schema=batch.schema,
                location=(base / "sales").as_uri(),
                properties={"format-version": "2", "write.target-file-size-bytes": "5000"},
            )
            table.append(batch)
            source = Path(unquote(urlsplit(table.metadata_location).path))
            objects = {}

            def upload(name, file):
                self.assertNotIn(name, objects)
                objects[name] = file.read_bytes()

            fixture = layouts.publish(
                source, base / "staged", "published-inventory", "test", upload
            )
            self.assertGreaterEqual(len(fixture["layouts"]), 2)
            self.assertEqual(fixture["files"], sum(p.endswith(".parquet") for p in objects))
            verify_publication(base / "staged", fixture)
            self.assertEqual(fixture["rows"], len(ids))
            damaged = copy.deepcopy(fixture)
            damaged["layouts"][0]["width"] += 1
            with self.assertRaises(ValueError):
                verify_publication(base / "staged", damaged)
            child = next((base / "staged").glob("m-*.avro"))
            child.write_bytes(child.read_bytes()[:-1])
            with self.assertRaises(ValueError):
                verify_publication(base / "staged", fixture)
            with self.assertRaises(ValueError):
                layouts.publish(source, base / "ignored", "published-inventory", "../oops", upload)

    def test_digest_is_lossless_and_distinguishes_zero_and_null(self):
        import pyarrow.parquet as pq

        values = [None, 0, 2**62 + 1, -(2**63), 0, None]
        with TemporaryDirectory() as scratch:
            path = Path(scratch) / "data.parquet"
            pq.write_table(pa.table({"ss_ticket_number": pa.array(values, type=pa.int64())}), path)
            digest = hashlib.sha256()
            self.assertEqual(layouts.measure(path, digest), len(values))
            expected = b"".join(struct.pack("<Bq", v is not None, v or 0) for v in values)
            self.assertEqual(digest.digest(), hashlib.sha256(expected).digest())

    def test_all_measured_pairs_and_counters_must_agree(self):
        pins = [dict(pin=1, width=1, manifests=2, list_bytes=20, child_bytes=8000)]
        f = dict(files=2, rows=7, digest="a" * 64, metadata_bytes=50, layouts=pins)
        data = []
        for r in range(3):
            for pos in range(2):
                owner = bool((pos + r) % 2)
                hit = owner and r > 0
                data.append(
                    dict(
                        pin=1,
                        width=1,
                        files=2,
                        manifests=2,
                        round=r,
                        inventory=owner,
                        validation_concurrency=4,
                        validation_bytes=2048,
                        data_cache=True,
                        rows=7,
                        digest=f["digest"],
                        resolutions=1,
                        grants=4,
                        open_us=120,
                        total_us=160,
                        metadata_requests=4,
                        metadata_whole=0 if hit else 2,
                        metadata_ranges=4 if hit else 2,
                        metadata_bytes=70 + (4096 if hit else 8000),
                        data_requests=6 if r == 0 else 2,
                        data_bytes=5000 if r == 0 else 4096,
                        inventory_bytes=115 if owner else 0,
                        hits=r if owner else 0,
                        fills=int(owner),
                    )
                )
        validate(f, data, 3, "data-cache-prefix", 4)
        for broken in [data[1:], list(reversed(data)), data + data[-1:]]:
            with self.assertRaises(ValueError):
                validate(f, broken, 3, "data-cache-prefix", 4)
        for key, new in [
            ("rows", 6),
            ("digest", "c" * 64),
            ("metadata_requests", 3),
            ("metadata_bytes", 8000),
            ("grants", 0),
            ("resolutions", 2),
            ("inventory_bytes", 0),
            ("data_requests", 1),
            ("hits", 0),
            ("total_us", 0),
            ("validation_concurrency", 8),
            ("data_cache", False),
            ("secret", "forbidden"),
        ]:
            bad = copy.deepcopy(data)
            bad[2][key] = new
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate(f, bad, 3, "data-cache-prefix", 4)


if __name__ == "__main__":
    unittest.main()
