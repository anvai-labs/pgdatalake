"""Qualify job admission over local, isolated SQL attempts on Linux."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Lock

import published_join as join
import published_join_resources as resources


MIB = 1024 * 1024


def checked(n, minimum=0):
    if type(n) is not int or n < minimum:
        raise ValueError("invalid resource allowance")
    return n


@dataclass(frozen=True, eq=False)
class Backing:
    """One trusted host allocation. Identity, never size, permits shared charging."""
    capacity: int

    def __post_init__(self):
        checked(self.capacity, 1)


class Refused(Exception):
    """No resources acquired. No child started."""


class Budget:
    """Fail-fast reservations for one coordinator. No queues or worker placement."""

    def __init__(self, memory, drain, scratch, jobs):
        self._memory = checked(memory, 1) - checked(drain)
        if self._memory < 0:
            raise ValueError("drain exceeds host memory")
        self._scratch = checked(scratch)
        self._jobs = checked(jobs, 1)
        self._used = self._disk = self._active = 0
        self._holders = {}
        self._lock = Lock()

    def usage(self):
        with self._lock:
            return self._used, self._disk, self._active

    @contextmanager
    def retain(self, backing):
        if type(backing) is not Backing:
            raise ValueError("expected host backing")
        with self._lock:
            if backing not in self._holders:
                if self._used + backing.capacity > self._memory:
                    raise Refused
                self._used += backing.capacity
                self._holders[backing] = 0
            self._holders[backing] += 1
        try:
            yield
        finally:
            with self._lock:
                self._holders[backing] -= 1
                if not self._holders[backing]:
                    del self._holders[backing]
                    self._used -= backing.capacity

    @contextmanager
    def job(self, private, scratch):
        checked(private, 1)
        checked(scratch)
        with self._lock:
            if (self._used + private > self._memory or self._disk + scratch > self._scratch
                    or self._active >= self._jobs):
                raise Refused
            self._used += private
            self._disk += scratch
            self._active += 1
        release_disk = scratch
        drained = True
        try:
            yield
        except resources.WorkerDrainFailure:
            drained = False
            raise
        except resources.ScratchCleanupFailure:
            # Keep the full reservation charged until this measurement ends.
            release_disk = 0
            raise
        finally:
            if drained:
                with self._lock:
                    self._active -= 1
                    self._disk -= release_disk
                    self._used -= private


def pair(budget, cases, private, scratch_mib):
    """An admission barrier keeps short jobs from serializing the contention test."""
    jobs = (("maintained", True), ("files", False))
    ready = Barrier(len(jobs), timeout=30)
    checked(private, 1)
    if checked(scratch_mib) not in (0, 256):
        raise ValueError("invalid scratch allowance")

    def run(job, wave=1):
        strategy, shared = jobs[job]
        event = dict(job=strategy, wave=wave, attempts=None)
        with ExitStack() as stack:
            try:
                stack.enter_context(budget.job(private, scratch_mib * MIB))
            except Refused:
                if wave == 1:
                    ready.wait()
                return event
            if wave == 1:
                ready.wait()
            event["attempts"] = resources.cycle(cases, strategy, "weighted", shared, scratch_mib,
                                                peak_limit=private)
        return event

    with ThreadPoolExecutor(len(jobs)) as pool:
        first = list(pool.map(run, range(len(jobs))))
    return first + [run(i, 2) for i, event in enumerate(first) if event["attempts"] is None]


def measure(root, scale):
    # Each profile includes the same common allowance and drain reserve.
    common = Backing(512 * MIB)
    drain = 64 * MIB
    profiles = []
    for label, private, available, disk in (
        ("buffers_only", 128, 768, 512),
        ("two_jobs", 384, 768, 512),
        ("memory_contention", 384, 512, 512),
        ("scratch_contention", 384, 768, 256),
    ):
        total = common.capacity + drain + available * MIB
        budget = Budget(total, drain, disk * MIB, 2)
        with budget.retain(common):
            if not profiles:
                cases = join.fixture(root, "unique", scale)
            if resources.peak_rss() > common.capacity:
                raise ValueError("coordinator allowance exceeded")
            events = pair(budget, cases, private * MIB, 256)
            peak = resources.peak_rss()
            if peak > common.capacity or budget.usage() != (common.capacity, 0, 0):
                raise ValueError("coordinator overrun or outstanding job")
            profiles.append(dict(profile=label, memory=total, scratch=disk * MIB,
                                 private=private * MIB, parent_peak=peak, events=events))
    return dict(duckdb=join.duckdb.__version__, pyarrow=join.pa.__version__,
                sqlite=join.sqlite3.sqlite_version, scale=scale, inventory=join.describe(cases),
                coordinator=common.capacity, drain=drain, profiles=profiles)


def report(receipt):
    print(*(f"{k}={receipt[k]}" for k in ("duckdb", "pyarrow", "sqlite", "scale", "coordinator", "drain")))
    print("profile memory_B scratch_B private_B parent_peak_B job wave route status phases child_peak_B")
    for profile in receipt["profiles"]:
        for event in profile["events"]:
            prefix = [profile[k] for k in ("profile", "memory", "scratch", "private", "parent_peak")]
            prefix.extend([event["job"], event["wave"]])
            if event["attempts"] is None:
                print(*prefix, "-", "refused", 0, "-")
                continue
            for attempt in event["attempts"]:
                status = "overrun" if attempt["overrun"] else attempt["failed_phase"] or "ok"
                print(*prefix, attempt["strategy"], status, len(attempt["results"] or []),
                      attempt["peak_rss_bytes"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--scale", type=int, default=8192)
    args = parser.parse_args()
    if not 1 <= args.scale <= 8192:
        parser.error("use scale 1..8192")
    with TemporaryDirectory() as tmp:
        receipt = measure(Path(tmp), args.scale)
    with args.output.open("x") as output:
        json.dump(receipt, output)
    report(receipt)
