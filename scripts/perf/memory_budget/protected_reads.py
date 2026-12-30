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
            "lakehouse.cache_enabled", "lakehouse.reuse_metadata", "lakehouse.write_mode")


class Comparison:
    def __init__(self, measure):
        self.scope = Scope("protected-" + uuid4().hex, [
            "CPUQuota=400%", "MemoryMax=2048M", "MemorySwapMax=0"]) if measure else None
        self.settings = None
        self.samples = []
        self.peak = None
        self.limits = None

    @staticmethod
    def schedule():
        arms = ("reference_rows", "managed")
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

    def record(self, pair, percent, query, table, metrics, responses, authorized):
        if pair:
            self.samples.append(dict(pair=pair, percent=percent, query=query, table=table,
                                     authorized=authorized, requests=len(responses),
                                     response_bytes=sum(n for _, _, n in responses),
                                     parquet_bytes=sum(n for _, path, n in responses
                                                       if path.endswith(".parquet")), **metrics))

    def report(self):
        groups = []
        for percent in (1, 90):
            for query in ("extra", "count(*)"):
                for table in ("reference_rows", "managed"):
                    rows = [r for r in self.samples if (r["percent"], r["query"], r["table"])
                            == (percent, query, table)]
                    assert [r["pair"] for r in rows] == [1, 2, 3]
                    assert all(r["authorized"] == percent * 101 for r in rows)
                    assert all((r["requests"] == r["parquet_bytes"] == 0) if table == "reference_rows"
                               else (r["requests"] > 0 and r["parquet_bytes"] > 0) for r in rows)
                    group = dict(percent=percent, query=query, table=table)
                    for metric in rows[0].keys() & {"client_ns", "server_cpu_us", "requests",
                                                    "response_bytes", "parquet_bytes"}:
                        values = [r[metric] for r in rows]
                        group[metric] = [min(values), median(values), max(values)]
                    groups.append(group)
        assert len(self.samples) == 24
        if self.scope:
            assert self.peak is not None
            assert all(r["client_ns"] > 0 and r["server_cpu_us"] >= 0 for r in self.samples)
        return dict(mode="measured" if self.scope else "untimed", settings=self.settings,
                    cluster_peak_bytes=self.peak, observed_limits=self.limits,
                    groups=groups, samples=self.samples)


def main():
    if not __debug__:
        raise RuntimeError("comparison requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--measure", action="store_true", help="reserved Linux host only")
    args = parser.parse_args()
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "src/test/lakehouse/fixtures"))
    observer = Comparison(args.measure)
    import_module("managed-rls-preflight").check(observer=observer)
    print(json.dumps(observer.report(), sort_keys=True))


if __name__ == "__main__":
    main()
