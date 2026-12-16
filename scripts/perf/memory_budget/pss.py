"""Proportional set size of a cluster's processes, by role (memory plan M0).

RSS summed over processes counts every shared mapping once per process; PSS
divides each shared page among its users, so the sum over the tree is the
memory the cluster really occupies. One snapshot reads `smaps_rollup` per
process, which is itself work: sample on a separate pass from the timing
runs, seconds apart, never at 100 Hz beside a measurement.

    python3 pss.py <postmaster pid>              # one snapshot as JSON
    from pss import snapshot                     # the library used by run.py
"""
import json
import os
import pathlib
import re
import sys
import time

PROC = pathlib.Path("/proc")
TICKS = os.sysconf("SC_CLK_TCK")


def tree(root):
    """Every process below `root`, with its start time (the generation)."""
    procs = {}
    for entry in PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            fields = stat[stat.rindex(")") + 2 :].split()
            ppid, start = int(fields[1]), int(fields[19])
            cmdline = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(
                "utf-8", "replace"
            ).strip()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        procs[int(entry.name)] = (ppid, start, cmdline)
    out = {root: procs.get(root, (0, 0, ""))}
    changed = True
    while changed:
        changed = False
        for pid, (ppid, start, cmdline) in procs.items():
            if pid not in out and ppid in out:
                out[pid] = (ppid, start, cmdline)
                changed = True
    return out


def parse_rollup(text):
    """`smaps_rollup` as bytes by counter. The kernel names the private
    counters Private_Clean and Private_Dirty; both are kept."""
    out = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[2] == "kB":
            out[parts[0].rstrip(":")] = int(parts[1]) * 1024
    return out


def rollup(pid):
    try:
        text = (PROC / str(pid) / "smaps_rollup").read_text()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return {}
    return parse_rollup(text)


# An auxiliary process's title is "postgres: <name>": its backend type's
# description (src/include/postmaster/proctypelist.h) or, for a built-in
# background worker, its registered name. An io worker adds its number; the
# logical replication workers add their kind and subscription; a parallel
# worker adds the PID it serves. A cluster name, when set, precedes the name
# ("postgres: prod: checkpointer"). A client backend's title is "user
# database host [activity]": the authenticated user name comes first and may
# begin with any of these words, so recognize the client endpoint before
# matching whole worker titles, including the activity added by busy workers.
# A walsender shows its client's user, database and host like any backend and
# is counted with the backends.
AUXILIARY = (
    "archiver",
    "autovacuum launcher",
    "autovacuum worker",
    "background worker",
    "background writer",
    "checkpointer",
    "datachecksums launcher",
    "datachecksums worker",
    "logical replication launcher",
    "slotsync worker",
    "startup",
    "syslogger",
    "walreceiver",
    "walsummarizer",
    "walwriter",
)
CLIENT_ENDPOINT = re.compile(r"(?:^| )(?:\[local\]|\S+\(\d+\))(?: |$)")
BACKGROUND_TITLES = (
    r"io worker \d+",
    r"logical replication (apply|parallel apply|sequencesync|tablesync) worker for subscription \d+( sync \d+)?",
    r"autovacuum worker .+",
    r"archiver (archiving|last was|failed on) \S+",
    r"startup (waiting for|recovering) \S+",
    r"walreceiver (idle|(restarting at|streaming) [0-9A-F]+/[0-9A-F]+)",
)


def named(title):
    """The process's registered name: the title, or what follows a cluster
    name's "name: " prefix."""
    return title.partition(": ")[2] or title


def role(pid, root, cmdline):
    if pid == root:
        return "postmaster"
    if not cmdline.startswith("postgres: "):
        # The postmaster's argv, shown by every idle client backend; the
        # postmaster may have been started by absolute path.
        executable = os.path.basename(cmdline.split(" ", 1)[0])
        return "backend" if executable == "postgres" else "other"
    title = cmdline[len("postgres: ") :]
    if CLIENT_ENDPOINT.search(title):
        return "backend"
    for candidate in (title, named(title)):
        stripped = candidate.rstrip(" ")
        if stripped == "lakehouse instance cache":
            return "owner"
        if stripped == "lakehouse publisher":
            return "publisher"
        if re.fullmatch(r"parallel worker for PID \d+", stripped):
            return "worker"
        if stripped in AUXILIARY or any(re.fullmatch(pattern, stripped) for pattern in BACKGROUND_TITLES):
            return "background"
    return "backend"


def snapshot(root):
    """PSS and private bytes per role for the whole tree of `root`."""
    procs = tree(root)
    roles = {}
    details = []
    for pid, (_, start, cmdline) in procs.items():
        r = role(pid, root, cmdline)
        # smaps_rollup lists only the sizes present for that mapping set.
        # The kernel names the clean-private counter Private_Clean.
        sizes = {"Pss": 0, "Private_Clean": 0, "Private_Dirty": 0, "Rss": 0} | rollup(pid)
        bucket = roles.setdefault(r, {"count": 0, "pss": 0, "private": 0, "rss": 0})
        bucket["count"] += 1
        bucket["pss"] += sizes["Pss"]
        bucket["private"] += sizes["Private_Clean"] + sizes["Private_Dirty"]
        bucket["rss"] += sizes["Rss"]
        details.append({"pid": pid, "role": r, "start_ticks": start, "pss": sizes["Pss"], "rss": sizes["Rss"]})
    return {
        "t": time.time(),
        "roles": roles,
        "pss_total": sum(b["pss"] for b in roles.values()),
        "processes": details,
    }


def main(pid):
    print(json.dumps(snapshot(int(pid))))


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: pss.py <postmaster pid>")
    main(sys.argv[1])
