"""Process-local immutable inventory lookup for trusted qualification hosts."""

from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
from threading import Event, Lock
from time import monotonic_ns

_DEFAULTS = json.loads(
    (Path(__file__).resolve().parents[1]
     / "pgdatalake-core/src/reuse/inventory_defaults.json").read_bytes()
)
DEFAULT_ENABLED = _DEFAULTS["enabled"]
DEFAULT_TTL_MS = _DEFAULTS["ttl_ms"]


@dataclass(frozen=True)
class CatalogPolicy:
    """Verified descriptor retention. Use dataclasses.replace for overrides."""

    enabled: bool = DEFAULT_ENABLED
    ttl_ms: int = DEFAULT_TTL_MS

    def __post_init__(self):
        if (type(self.enabled) is not bool or type(self.ttl_ms) is not int
                or not 0 <= self.ttl_ms < 2**64):
            raise ValueError("invalid catalog cache policy")

    @property
    def active(self):
        return self.enabled and self.ttl_ms > 0


@dataclass(frozen=True)
class Pin:
    authority: str
    tenant: str
    reader: str
    generation: str
    table: str
    snapshot: str
    operation: str
    digest: bytes

    def __post_init__(self):
        fields = (
            self.authority,
            self.tenant,
            self.reader,
            self.generation,
            self.table,
            self.snapshot,
            self.operation,
        )
        if (
            any(type(s) is not str or not s.strip() or len(s) > 256 for s in fields)
            or type(self.digest) is not bytes
            or len(self.digest) != 32
        ):
            raise ValueError("incomplete pin")


class PinnedCatalog:
    """One non-recursive provider. Authorization is never cached."""

    def __init__(
        self,
        fetch,
        authorize,
        *,
        enabled=DEFAULT_ENABLED,
        ttl_ms=DEFAULT_TTL_MS,
        clock=monotonic_ns,
    ):
        policy = CatalogPolicy(enabled, ttl_ms)
        self._fetch, self._authorize, self._clock = fetch, authorize, clock
        self._ttl = policy.ttl_ms * 1_000_000 if policy.active else 0
        self._lock = Lock()
        self._entries = OrderedDict()
        self._loading = {}
        self._waiters = 0
        self._epoch = 0
        self._stats = {"hits": 0, "calls": 0, "waits": 0}

    def invalidate(self):
        with self._lock:
            self._entries.clear()
            self._epoch += 1

    def stats(self):
        with self._lock:
            return self._stats.copy()

    def _check(self, pin):
        if type(pin) is not Pin or self._authorize(pin) is not True:
            raise PermissionError("pin refused")

    def lookup(self, pin):
        started = self._clock()
        while True:
            self._check(pin)
            with self._lock:
                now, epoch = self._clock(), self._epoch
                entry = self._entries.pop(pin, None)
                if entry and now < entry[0]:
                    self._entries[pin] = entry
                    self._stats["hits"] += 1
                    break
                pending = self._loading.get(pin)
                if pending is None:
                    if self._ttl:
                        if len(self._loading) >= 16:
                            raise RuntimeError("catalog fill capacity exhausted")
                        self._loading[pin] = Event()
                    self._stats["calls"] += 1
                    entry = None
                    break
                if self._waiters >= 16:
                    raise RuntimeError("catalog wait capacity exhausted")
                self._waiters += 1
                self._stats["waits"] += 1
            try:
                if not pending.wait(15):
                    raise TimeoutError("catalog fill deadline")
            finally:
                with self._lock:
                    self._waiters -= 1

        try:
            data = entry[1] if entry else self._fetch(pin)
            if (
                type(data) is not bytes
                or not 0 < len(data) <= 65536
                or sha256(data).digest() != pin.digest
            ):
                raise ValueError("invalid inventory")
            self._check(pin)
            with self._lock:
                if epoch != self._epoch:
                    raise PermissionError("catalog invalidated")
                if not entry and self._ttl and self._clock() < started + self._ttl:
                    self._entries[pin] = started + self._ttl, data
                    if len(self._entries) > 16:
                        self._entries.popitem(last=False)
            return data
        finally:
            if not entry and self._ttl:
                with self._lock:
                    self._loading.pop(pin).set()
