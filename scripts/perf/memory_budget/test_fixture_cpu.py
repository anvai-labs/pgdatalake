"""Read only synthetic cgroup and proc files. No workloads or host sampling."""
from contextlib import redirect_stdout
from dataclasses import replace
import io
import json
from pathlib import Path
import tempfile
import unittest

from unittest.mock import patch

from fixture_cpu import cpu_count, main, sample, window


class FixtureCpuTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "cgroup"
        self.proc = Path(temp.name) / "proc"
        self.leaf = self.root / "parent" / "fixture"
        self.leaf.mkdir(parents=True)
        (self.root / "cpuset.cpus.effective").write_text("0-31")
        (self.leaf.parent / "cpu.max").write_text("150000 100000")
        self.write("cpu.max", "200000 100000")
        self.write("cpuset.cpus.effective", "2-3,7,9-11")
        self.write("cgroup.type", "domain")
        self.write("cgroup.procs", "41234")
        self.write("cgroup.threads", "41234 41235 41236")
        self.write("memory.current", "123")
        self.write("memory.peak", "789")
        self.write("cpu.stat", "usage_usec 100\nnr_periods 6\nnr_throttled 1\nthrottled_usec 15")
        self.stat(41234, 11, 20)
        self.stat(41235, 15, 11)
        self.stat(41236, 5, 10)

    def write(self, key, value):
        (self.leaf / key).write_text(value)

    def stat(self, tid, user, system, start=321, pid=41234):
        task = self.proc / str(pid) / "task" / str(tid)
        task.mkdir(parents=True, exist_ok=True)
        fields = ["R"] + ["0"] * 10 + [str(user), str(system)] + ["0"] * 6 + [str(start)]
        (task / "stat").write_bytes(f"{tid} (hidden ) name\n) ".encode() + " ".join(fields).encode())

    def capture(self, second):
        return replace(sample(self.leaf, self.root, self.proc), timestamp=second * 10**9)

    def test_window(self):
        a = self.capture(1)
        self.stat(41234, 16, 25)
        self.stat(41235, 17, 11)
        self.write("cpu.stat", "usage_usec 125100\nnr_periods 16\nnr_throttled 3\nthrottled_usec 46")
        self.write("memory.current", "124")
        self.write("memory.peak", "999")
        r = window(a, self.capture(2), 100)
        self.assertEqual(r["cpuset_cpus"], 6)
        self.assertEqual(r["quota_cpus"], 1.5)
        self.assertEqual(r["mean_busy_cpus"], 0.125)
        self.assertEqual(r["nr_periods"], 10)
        self.assertEqual(r["nr_throttled"], 2)
        self.assertEqual(r["throttled_usec"], 31)
        self.assertEqual(r["memory_peak_bytes"], [789, 999])
        self.assertEqual(r["memory_current_bytes"], [123, 124])
        self.assertEqual(r["process_counts"], [1, 1])
        self.assertEqual(r["thread_counts"], [3, 3])
        self.assertEqual(r["observed_thread_ticks"], [0, 2, 10])
        self.assertEqual(r["threads_with_cpu_ticks"], 2)
        self.assertEqual(r["unmatched_threads"], [0, 0])
        for private in ("hidden", "41234", str(self.root)):
            self.assertNotIn(private, json.dumps(r))

    def test_ignore_process_totals(self):
        self.write("cgroup.procs", "41234 51234")
        self.write("cgroup.threads", "41234 41235 41236 51234 51235")
        self.stat(51234, 3, 4, pid=51234)
        self.stat(51235, 6, 7, pid=51234)
        self.stat(41239, 1, 2)  # outside the observed thread list
        for pid in ("41234", "51234"):
            aggregate = self.proc / pid / "stat"
            aggregate.write_bytes((aggregate.parent / "task" / pid / "stat").read_bytes())
        before = self.capture(1)
        self.stat(41234, 12, 20)
        self.stat(41235, 17, 11)
        self.stat(51234, 7, 4, pid=51234)
        self.stat(51235, 14, 7, pid=51234)
        self.stat(41239, 100, 200)
        for pid in ("41234", "51234"):
            aggregate = self.proc / pid / "stat"
            fields = aggregate.read_bytes().split()
            fields[-9] = b"9999"  # inflated process utime
            aggregate.write_bytes(b" ".join(fields))
        result = window(before, self.capture(2), 100)
        self.assertEqual(result["process_counts"], [2, 2])
        self.assertEqual(result["observed_thread_ticks"], [0, 1, 2, 4, 8])
        self.assertEqual(result["unmatched_threads"], [0, 0])

    def test_tid_reused_during_enumeration(self):
        self.write("cgroup.procs", "41234 51234")
        self.write("cgroup.threads", "41234 41235 41236 51234")
        self.stat(51234, 3, 4, pid=51234)
        before = self.capture(1)
        self.stat(41235, 30, 40, pid=51234)
        r = window(before, self.capture(2), 100)
        self.assertEqual(r["unmatched_threads"], [1, 1])
        self.assertEqual(r["observed_thread_ticks"], [0, 0, 0])

    def test_turnover_and_reuse(self):
        a = self.capture(1)
        self.stat(41234, 11, 20, start=999)
        self.stat(41235, 1, 0)
        self.stat(41237, 44, 55)
        self.write("cgroup.threads", "41234 41235 41237 41238")
        r = window(a, self.capture(2), 100)
        self.assertEqual(r["unmatched_threads"], [3, 4])
        self.assertEqual(r["observed_thread_ticks"], [])
        self.assertIsNone(r["threads_with_cpu_ticks"])

    def test_partial_coverage(self):
        a = self.capture(1)
        (self.proc / "41234" / "task" / "41234" / "stat").write_text("truncated")
        (self.proc / "41234" / "task" / "41235" / "stat").unlink()
        r = window(a, self.capture(2), 100)
        self.assertEqual(r["observed_thread_ticks"], [0])
        self.assertEqual(r["unmatched_threads"], [2, 2])

    def test_undelegated_controllers(self):
        (self.leaf / "cpuset.cpus.effective").unlink()
        (self.leaf / "cpu.max").unlink()
        (self.leaf.parent / "cpu.max").write_text("max 100000")
        self.write("cpu.stat", "usage_usec 95")
        r = window(self.capture(1), self.capture(2), 100)
        self.assertEqual(r["cpuset_cpus"], 32)
        self.assertIsNone(r["quota_cpus"])
        self.assertIsNone(r["throttled_usec"])
        self.assertEqual(r["threads_with_cpu_ticks"], 0)

    def test_incompatible_windows(self):
        a, b = self.capture(1), self.capture(2)
        for change in (dict(identity=(0, 0)), dict(timestamp=0), dict(capacity={}),
                       dict(memory_peak=1), dict(counters={}), dict(counters={"usage_usec": 1})):
            with self.subTest(change=change), self.assertRaises(ValueError):
                window(a, replace(b, **change), 100)

    def test_only_populated_leaf_domains(self):
        for leaf in (self.leaf.parent, self.root, self.proc):
            with self.assertRaises(ValueError):
                sample(leaf, self.root, self.proc)
        self.write("cgroup.type", "threaded")
        with self.assertRaises(ValueError):
            self.capture(1)
        self.write("cgroup.type", "domain")
        self.write("cgroup.threads", "")
        with self.assertRaises(ValueError):
            self.capture(1)

    def test_interrupted_observation(self):
        with patch("sys.argv", ["fixture_cpu.py", str(self.leaf), "--windows", "2"]), \
                patch("fixture_cpu.time.sleep"), patch("fixture_cpu.sample", side_effect=[
                    self.capture(1), self.capture(2), FileNotFoundError(str(self.leaf))
                ]), redirect_stdout(io.StringIO()) as output, self.assertRaises(SystemExit) as exc:
            main()
        self.assertEqual(json.loads(output.getvalue())["window"], 1)
        self.assertNotIn(str(self.leaf), str(exc.exception))

    def test_invalid_counters(self):
        for key, value in (("cpu.stat", "usage_usec -1"), ("memory.peak", "0"),
                           ("cpu.max", "max 0"), ("cpu.max", "-1 1")):
            original = (self.leaf / key).read_text()
            self.write(key, value)
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                self.capture(1)
            self.write(key, original)

    def test_invalid_cpu_lists(self):
        for invalid in ("", "1-", "1,1", "3-1", "1-3,3-4"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                cpu_count(invalid)


if __name__ == "__main__":
    unittest.main()
