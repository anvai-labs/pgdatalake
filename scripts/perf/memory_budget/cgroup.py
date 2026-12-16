"""cgroup v2 accounting for a private PostgreSQL cluster (memory plan M0).

A `systemd-run --user --scope` unit places one postmaster and everything it
forks into a cgroup of its own, so the kernel reports the cluster's memory as
a unit: `memory.current`, `memory.peak`, `memory.stat` (anon, file, kernel),
`memory.events`, `cpu.stat` and `io.stat`. Summed RSS double-counts shared
mappings; the cgroup does not, and it is the number to quote. A shell in WSL
sits outside the user slice, so a process cannot be moved into a hand-made
cgroup by hand; the scope is the supported route.

    python3 cgroup.py -- sleep 1                 # a command inside a fresh scope
    from cgroup import Scope                     # the library used by run.py
"""
import json
import os
import pathlib
import subprocess
import sys
import threading
import time

APP = pathlib.Path(
    f"/sys/fs/cgroup/user.slice/user-{os.getuid()}.slice/user@{os.getuid()}.service/app.slice"
)

# The memory.stat lines a receipt quotes. A kernel that lacks one of them is
# reported, never read as zero: a silent zero would look like a small cluster.
STAT = ("anon", "file", "kernel", "shmem", "slab")


def parse_stat(text):
    """`key value` lines as a dict; a malformed line is an error, not a gap."""
    out = {}
    for line in text.splitlines():
        key, value = line.split()
        out[key] = int(value)
    return out


class Scope:
    """A command run inside its own user scope; its cgroup is read while it runs."""

    def __init__(self, name, properties=()):
        self.unit = f"lh-memory-{name}"
        if not self.unit.replace("-", "").replace("_", "").isalnum():
            raise SystemExit(f"bad scope name {self.unit!r}")
        self.dir = APP / f"{self.unit}.scope"
        self.properties = list(properties)
        self.samples = []
        self.sample_error = None

    def _read(self, file):
        return (self.dir / file).read_text()

    def run(self, command, **popen):
        """Start `command` inside the scope without waiting for it."""
        argv = ["systemd-run", "--user", "--scope", "-q", f"--unit={self.unit}"]
        for prop in self.properties:
            argv.append(f"-p {prop}")
        return subprocess.Popen([*argv, *command], **popen)

    def sample(self):
        stat = parse_stat(self._read("memory.stat"))
        missing = [key for key in STAT if key not in stat]
        if missing:
            raise RuntimeError(f"{self.dir / 'memory.stat'} lacks {', '.join(missing)}")
        return {
            "t": time.time(),
            "memory_current": int(self._read("memory.current")),
            "memory_peak": int(self._read("memory.peak")),
            **{key: stat[key] for key in STAT},
            "events": parse_stat(self._read("memory.events")),
            "cpu_usage_usec": parse_stat(self._read("cpu.stat"))["usage_usec"],
        }

    def start(self, interval=0.5):
        """Sample in a thread until `stop()`; the samples are kept in memory."""
        stop = threading.Event()

        def loop():
            while not stop.is_set():
                try:
                    self.samples.append(self.sample())
                except Exception as error:
                    self.sample_error = error
                    return
                stop.wait(interval)

        self.thread = threading.Thread(target=loop, daemon=True)
        self.thread.start()
        return stop

    def finish(self, stop):
        """Stop the periodic sampler, wait for it, then take one synchronous
        sample while the scope is still live. Joined first, the series can
        only end with its latest reading; the final sample is appended and
        returned."""
        stop.set()
        self.thread.join()
        if self.sample_error is not None:
            raise RuntimeError(f"periodic cgroup sample failed: {self.sample_error}") from self.sample_error
        final = self.sample()
        self.samples.append(final)
        return final

    def summary(self):
        """What the kernel saw: peak and the last sample's breakdown."""
        if not self.samples:
            return {}
        first, last = self.samples[0], self.samples[-1]
        return {
            "samples": len(self.samples),
            "seconds": round(last["t"] - first["t"], 2),
            "memory_peak": max(s["memory_peak"] for s in self.samples),
            "memory_current_end": last["memory_current"],
            "anon_end": last["anon"],
            "file_end": last["file"],
            "kernel_end": last["kernel"],
            "shmem_end": last["shmem"],
            "cpu_usec": last["cpu_usage_usec"] - first["cpu_usage_usec"],
            "events": last["events"],
        }


def main(argv):
    scope = Scope(f"selftest-{os.getpid()}")
    proc = scope.run(argv)
    for _ in range(50):
        if scope.dir.is_dir():
            break
        time.sleep(0.1)
    stop = scope.start(0.1)
    rc = proc.wait()
    stop.set()
    scope.thread.join()
    if scope.sample_error is not None and (
        scope.dir.is_dir() or not isinstance(scope.sample_error, FileNotFoundError)
    ):
        raise SystemExit(f"periodic cgroup sample failed: {scope.sample_error}")
    print(json.dumps(dict(rc=rc, **scope.summary())))
    raise SystemExit(rc if rc >= 0 else 128 - rc)


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] != "--":
        raise SystemExit("usage: cgroup.py -- <command> [args...]")
    main(sys.argv[2:])
