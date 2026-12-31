"""Plan and Linux task checks for the PostgreSQL scan helper fixtures."""
import os
from pathlib import Path
import re


def helpers(plan, nth=0):
    """(requested, started, reason) of the nth managed scan of a plan."""
    found = re.findall(r"Lakehouse Helpers Requested: (\d+)\s+Lakehouse Helpers Started: (\d+)"
                       r"(?:\s+Lakehouse Helpers Declined: ([^\n]+))?", plan)
    assert len(found) > nth, plan
    requested, started, reason = found[nth]
    return int(requested), int(started), reason.strip() or None


def task_status(path):
    values = dict(line.split(":", 1) for line in (path / "status").read_text().splitlines())
    return values["Name"].strip(), int(values["SigBlk"], 16)


def describe(directory, leader, tids):
    """Keep every listed task, even if it exits before we can read its status."""
    details = {}
    for tid in sorted(tids):
        try:
            name, mask = task_status(directory / str(tid))
            details[tid] = f"Name={name!r} SigBlk={mask:#x}"
        except (OSError, KeyError, ValueError) as error:
            details[tid] = type(error).__name__
    return f"leader={leader} ({details.pop(leader, 'absent')}) others={details}"


def check_cancellation(run, query, requested, granted):
    """Check idle task membership and helper admission after each timeout."""
    pid = int(run("SELECT pg_backend_pid()")[0])
    directory = Path(f"/proc/{pid}/task")

    # Warm the same backend without letting the first cancel define idle.
    run("SET lakehouse.scan_helpers = 0")
    run(query)
    run(f"SET lakehouse.scan_helpers = {requested}")
    idle = set(map(int, os.listdir(directory)))
    assert pid in idle, (pid, idle)
    baseline = describe(directory, pid, idle)

    for iteration in (1, 2):
        run("SET statement_timeout = '300ms'")
        run("SELECT count(*) FROM events a, LATERAL (SELECT pg_sleep(0.01), a.score "
            "OFFSET 0) s", "57014")
        run("RESET statement_timeout")
        # Preserve both immediate observations on the first pass. A changed
        # task set alone cannot tell us which tasks are scan helpers.
        for sample in range(1, 3 if iteration == 1 else 2):
            observed = set(map(int, os.listdir(directory)))
            if observed != idle:
                raise AssertionError(
                    f"tasks changed after cancel iteration={iteration} sample={sample} "
                    f"baseline_count={len(idle)} observed_count={len(observed)} "
                    f"added={sorted(observed - idle)} removed={sorted(idle - observed)} "
                    f"baseline=({baseline}) observed=({describe(directory, pid, observed)})")
        plan = "\n".join(run(query))
        _, started, reason = helpers(plan)
        assert started == granted, (
            f"helper grant after cancel iteration={iteration} expected={granted} "
            f"started={started} reason={reason}")
