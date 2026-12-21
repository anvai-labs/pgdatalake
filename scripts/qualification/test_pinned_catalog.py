from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from threading import Event
from time import sleep
from unittest import TestCase

from pinned_catalog import Pin, PinnedCatalog


class CatalogTests(TestCase):
    def setUp(self):
        self.now = 0
        self.grant = True
        self.pin = Pin(
            "catalog",
            "tenant",
            "reader",
            "1",
            "table",
            "1",
            "summary",
            sha256(b"inventory").digest(),
        )

    def cache(self, **options):
        return PinnedCatalog(
            lambda p: b"inventory", lambda p: self.grant, clock=lambda: self.now, **options
        )

    def test_default_is_ten_seconds_without_sliding_or_grant_reuse(self):
        cache = self.cache()
        cache.lookup(self.pin)
        self.now = 9_999_999_999
        self.grant = False
        with self.assertRaises(PermissionError):
            cache.lookup(self.pin)
        self.grant = True
        cache.lookup(self.pin)
        self.assertEqual(cache.stats()["calls"], 1)
        self.now += 1
        cache.lookup(self.pin)
        self.assertEqual(cache.stats()["calls"], 2)

    def test_controller_uses_the_same_bypass_rule_as_lookup(self):
        from pinned_catalog import CatalogPolicy

        caller = CatalogPolicy(enabled=False, ttl_ms=30000)
        session = replace(caller, enabled=True)
        self.assertTrue(session.active)
        self.assertFalse(caller.active)
        self.assertFalse(replace(session, ttl_ms=0).active)
        with self.assertRaises(ValueError):
            replace(session, ttl_ms=2**64)

    def test_provider_calls_for_two_second_polling(self):
        for config, calls in (
            ({"enabled": False}, 11),
            ({"ttl_ms": 1000}, 11),
            ({}, 3),
            ({"ttl_ms": 60000}, 1),
        ):
            with self.subTest(config=config):
                cache = self.cache(**config)
                for second in range(0, 21, 2):
                    self.now = second * 10**9
                    cache.lookup(self.pin)
                self.assertEqual(cache.stats()["calls"], calls)

    def test_bypass_expiry_and_scope(self):
        for config in ({"enabled": False}, {"ttl_ms": 0}):
            cache = self.cache(**config)
            cache.lookup(self.pin)
            cache.lookup(self.pin)
            self.assertEqual(cache.stats()["calls"], 2)
        cache = self.cache(enabled=True, ttl_ms=1)
        cache.lookup(self.pin)
        self.now = 999999
        self.assertEqual(cache.lookup(self.pin), b"inventory")
        self.grant = False
        with self.assertRaises(PermissionError):
            cache.lookup(self.pin)
        self.grant = True
        self.now += 1
        cache.lookup(self.pin)
        for field in (
            "reader",
            "authority",
            "generation",
            "snapshot",
            "tenant",
            "table",
            "operation",
        ):
            cache.lookup(replace(self.pin, **{field: "different"}))
        self.assertEqual(cache.stats()["calls"], 9)
        self.assertEqual(cache.stats()["hits"], 1)

    def test_failed_refresh(self):
        results = iter([b"inventory", None, b"changed", b"inventory"])
        cache = PinnedCatalog(
            lambda p: next(results),
            lambda p: True,
            enabled=True,
            ttl_ms=1000,
            clock=lambda: self.now,
        )
        cache.lookup(self.pin)
        self.now += 10**9
        for _ in range(2):
            with self.assertRaises(ValueError):
                cache.lookup(self.pin)
        cache.lookup(self.pin)
        self.assertEqual(cache.stats()["calls"], 4)

    def test_invalidation_and_concurrent_miss(self):
        for invalidate in (False, True):
            entered, release = Event(), Event()

            def load(pin, entered=entered, release=release):
                entered.set()
                if not release.wait(3):
                    raise TimeoutError
                return b"inventory"

            cache = PinnedCatalog(load, lambda p: True, enabled=True, clock=lambda: 0)
            with ThreadPoolExecutor(2) as pool:
                first = pool.submit(cache.lookup, self.pin)
                self.assertTrue(entered.wait(3))
                second = pool.submit(cache.lookup, self.pin)
                for _ in range(1000):
                    if cache.stats()["waits"]:
                        break
                    sleep(0.001)
                self.assertEqual(cache.stats()["waits"], 1)
                if invalidate:
                    cache.invalidate()
                release.set()
                if invalidate:
                    with self.assertRaises(PermissionError):
                        first.result()
                else:
                    self.assertEqual(first.result(), b"inventory")
                self.assertEqual(second.result(), b"inventory")
            self.assertEqual(cache.stats()["calls"], 1 + invalidate)

    def test_revoked_during_load_and_eviction(self):
        def revoke(pin):
            self.grant = False
            return b"inventory"

        with self.assertRaises(PermissionError):
            PinnedCatalog(revoke, lambda p: self.grant, enabled=True).lookup(self.pin)
        self.grant = True
        cache = self.cache(enabled=True)
        for i in range(17):
            cache.lookup(replace(self.pin, reader=str(i)))
        cache.lookup(replace(self.pin, reader="0"))
        self.assertEqual(cache.stats()["calls"], 18)

    def test_slow_fill_and_bad_configuration(self):
        def slow(pin):
            self.now += 10**9
            return b"inventory"

        cache = PinnedCatalog(
            slow, lambda p: True, enabled=True, ttl_ms=1000, clock=lambda: self.now
        )
        cache.lookup(self.pin)
        cache.lookup(self.pin)
        self.assertEqual(cache.stats()["calls"], 2)
        for config in ({"enabled": "off"}, {"ttl_ms": -1}, {"ttl_ms": False}):
            with self.assertRaises(ValueError):
                self.cache(**config)

    def test_bound_waiters(self):
        release = Event()

        def slow(pin):
            if not release.wait(5):
                raise TimeoutError
            return b"inventory"

        cache = PinnedCatalog(slow, lambda p: True, enabled=True, clock=lambda: 0)
        with ThreadPoolExecutor(17) as pool:
            jobs = [pool.submit(cache.lookup, self.pin) for _ in range(17)]
            try:
                for _ in range(1000):
                    if cache.stats()["waits"] == 16:
                        break
                    sleep(0.001)
                self.assertEqual(cache.stats()["waits"], 16)
                with self.assertRaises(RuntimeError):
                    cache.lookup(self.pin)
            finally:
                release.set()
            self.assertTrue(all(job.result() == b"inventory" for job in jobs))

    def test_authorization_time_counts_toward_age(self):
        def grant(pin):
            self.now += 1_000_000_000 if self.now == 0 else 0
            return True

        cache = PinnedCatalog(
            lambda pin: b"inventory", grant, enabled=True, ttl_ms=1000, clock=lambda: self.now
        )
        cache.lookup(self.pin)
        cache.lookup(self.pin)
        self.assertEqual(cache.stats()["calls"], 2)
