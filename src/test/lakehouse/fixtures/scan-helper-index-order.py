"""Trace two existing Rust tests with GDB on x86-64 Linux with glibc.

Pass the unoptimized pgdatalake-core unit test binary with debug symbols.
A final balance alone cannot detect a refund just before a Vec is freed.
"""
import argparse
from pathlib import Path
import platform
import re
import subprocess
import tempfile


def line(path, fragment):
    matches = [n for n, text in enumerate(path.read_text().splitlines(), 1)
               if fragment in text]
    if len(matches) != 1:
        raise RuntimeError(f"expected one {fragment!r} in {path}")
    return matches[0]


def check(binary):
    core = Path(__file__).resolve().parents[3] / "backend/access/lakehouse/core"
    src = Path("pgdatalake-core/src")
    allocation = src / "parquet.rs"
    debit = src / "memory/read.rs"
    allocated = line(core / allocation, "if live_idx.is_empty()")
    refunded = line(core / debit, ".fetch_add(self.bytes,") + 1
    # Track the original Vec across moves. The first argument to glibc
    # free is in rdi. Each case drops its last reference on this thread.
    commands = f"""
set pagination off
set print thread-events off
set $idx = 0
break {allocation}:{allocated}
commands
silent
set $idx = live_idx.buf.inner.ptr.pointer
continue
end
break {debit}:{refunded}
commands
silent
printf "index-test refund %d\\n", self.bytes
continue
end
start
set language c
break __libc_free if $idx != 0 && $rdi == $idx
commands
silent
printf "index-test free\\n"
set $idx = 0
continue
end
set language auto
continue
"""
    with tempfile.TemporaryDirectory() as tmp:
        script = Path(tmp) / "order.gdb"
        script.write_text(commands)
        run = subprocess.run([
            "gdb", "-q", "-batch", "-nx", "-iex", "set debuginfod enabled off",
            "-x", script, "--args", binary.resolve(),
            "helper_views_need_credit_for_each_occurrence_before_conversion",
            "helper_live_index_credit_follows_the_last_retained_buffer",
            "--test-threads=1",
        ], cwd=core, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    # Ignore temporary views, a competing debit and detached array bytes.
    events = re.findall(r"index-test (free|refund (?:8|512))$", run.stdout, re.M)
    expected = ["free", "refund 8"] * 2 + ["free", "refund 512"] * 5
    if run.returncode or "2 passed; 0 failed" not in run.stdout or events != expected:
        raise RuntimeError(f"{run.stdout}\nExpected {expected}, observed {events}")
    print("All seven index frees preceded their credit refunds")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    if (platform.system(), platform.machine(), platform.libc_ver()[0]) != ("Linux", "x86_64", "glibc"):
        parser.error("requires x86-64 Linux with glibc")
    check(args.binary)
