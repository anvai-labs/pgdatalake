"""Compare protected serial reads on the fork. Dry runs do not collect timing."""
import argparse
from importlib import import_module
import json
from pathlib import Path
from statistics import median
import sys
import time
from uuid import uuid4

from cgroup import Scope
from matrix import verify_limits


SETTINGS = ("server_version", "lakehouse.managed_rls", "row_security",
            "max_parallel_workers_per_gather", "jit", "lakehouse.instance_cache",
            "lakehouse.cache_max_bytes_kb", "lakehouse.reuse_metadata", "lakehouse.write_mode")


class Comparison:
    def __init__(self, measure, *, reuse=False, hints=False):
        if reuse and hints:
            raise ValueError("choose either reuse or hint comparison")
        self.hints = hints
        self.reuse = reuse
        self.scope = Scope("protected-" + uuid4().hex, [
            "CPUQuota=400%", "MemoryMax=2048M", "MemorySwapMax=0"]) if measure else None
        self.settings = None
        self.samples = []
        self.peak = None
        self.limits = None

    @property
    def arms(self):
        return ("off", "on") if self.hints else ("reference_rows", "managed")

    def schedule(self):
        arms = self.arms
        return [(pair, arm) for pair in range(4) for arm in (arms if pair % 2 else arms[::-1])]

    def prepare(self, reader):
        reader("SET jit=off")
        settings = {key: reader(f"SHOW {key}")[0] for key in SETTINGS}
        assert settings["row_security"] == settings["lakehouse.managed_rls"] == "on"
        assert settings["max_parallel_workers_per_gather"] == "0" and settings["jit"] == "off"
        if self.settings is None:
            self.settings = settings
        assert settings == self.settings
        if self.scope:
            pid, = reader("SELECT pg_backend_pid()")
            assert pid in (self.scope.dir / "cgroup.procs").read_text().split()

    def execute(self, reader, statement):
        if not self.scope:
            return reader(statement), {}
        limits = verify_limits(self.scope.dir, 4, 2048)
        if self.limits is None:
            self.limits = limits
        assert self.limits == limits
        before = self.scope.sample()
        start = time.monotonic_ns()
        result = reader(statement)
        elapsed = time.monotonic_ns() - start
        after = self.scope.sample()
        assert verify_limits(self.scope.dir, 4, 2048) == limits
        assert before["cpu_usage_usec"] >= 0
        assert before["memory_peak"] >= (self.peak or 0)
        assert after["memory_peak"] >= before["memory_peak"]
        cpu = after["cpu_usage_usec"] - before["cpu_usage_usec"]
        assert cpu >= 0 and elapsed > 0
        assert not after["events"]["oom"] and not after["events"]["oom_kill"]
        self.peak = after["memory_peak"]
        assert self.peak >= after["memory_current"]
        return result, {"client_ns": elapsed, "server_cpu_us": cpu}

    def record(self, pair, percent, query, table, metrics, responses, authorized, phase="first", *, hints=None):
        if pair:
            self.samples.append(dict(pair=pair, percent=percent, query=query, table=table,
                                     **({"phase": phase} if self.reuse else {}),
                                     **({"hints": hints} if self.hints else {}),
                                     authorized=authorized, requests=len(responses),
                                     response_bytes=sum(n for _, _, n in responses),
                                     parquet_bytes=sum(n for _, path, n in responses
                                                       if path.endswith(".parquet")), **metrics))

    def report(self):
        groups = []
        differences = []
        phases = ("first", "repeat") if self.reuse else ("first",)
        metrics = ["requests", "response_bytes", "parquet_bytes"]
        if self.scope:
            metrics += ["client_ns", "server_cpu_us"]

        def summarize(values):
            return [min(values), median(values), max(values)]

        def difference(key, before, after):
            delta = key.copy()
            for metric in metrics:
                delta[metric] = summarize([b[metric] - a[metric] for a, b in zip(before, after)])
            differences.append(delta)

        for percent in (1, 90):
            for query in ("extra", "count(*)"):
                paired = []
                for arm_name in self.arms:
                    table = "managed" if self.hints else arm_name
                    key = dict(percent=percent, query=query, table=table)
                    if self.hints:
                        key["hints"] = arm_name
                    rows = [r for r in self.samples if all(r[k] == v for k, v in key.items())]
                    assert [(r["pair"], r["phase"] if self.reuse else "first") for r in rows] == [
                        (pair, phase) for pair in (1, 2, 3) for phase in phases]
                    assert all(r["authorized"] == percent * 101 for r in rows)
                    paired.append(rows)
                    for index, phase in enumerate(phases):
                        arm = rows[index::len(phases)]
                        for r in arm:
                            assert r["response_bytes"] >= r["parquet_bytes"] >= 0
                            if table == "reference_rows":
                                assert r["requests"] == r["response_bytes"] == 0
                            else:
                                assert r["requests"] > 0 and r["response_bytes"] > 0
                                if phase == "first":
                                    assert r["parquet_bytes"] > 0
                        group = key.copy()
                        if self.reuse:
                            group["phase"] = phase
                        for metric in metrics:
                            group[metric] = summarize([r[metric] for r in arm])
                        groups.append(group)
                    if self.reuse:
                        difference(key, rows[::2], rows[1::2])
                if self.hints:
                    difference(dict(percent=percent, query=query), *paired)
        assert len(self.samples) == 24 * len(phases)
        if self.scope:
            assert self.peak is not None
            assert all(r["client_ns"] > 0 and r["server_cpu_us"] >= 0 for r in self.samples)
        return dict(mode="measured" if self.scope else "untimed", settings=self.settings,
                    cluster_peak_bytes=self.peak, observed_limits=self.limits,
                    groups=groups, samples=self.samples,
                    **({"on_minus_off": differences} if self.hints else {}),
                    **({"repeat_minus_first": differences} if self.reuse else {}))


def main():
    if not __debug__:
        raise RuntimeError("comparison requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measure", action="store_true", help="reserved Linux host only")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--hints", action="store_true",
                       help="compare managed hints off and on across ten sorted groups")
    modes.add_argument("--reuse", action="store_true",
                       help="repeat the same statement once in each restricted session")
    args = parser.parse_args()
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "src/test/lakehouse/fixtures"))
    observer = Comparison(args.measure, reuse=args.reuse, hints=args.hints)
    import_module("managed-rls-preflight").check(observer=observer)
    print(json.dumps(observer.report(), sort_keys=True))


if __name__ == "__main__":
    main()
