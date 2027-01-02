"""Plan and Linux task checks for the PostgreSQL scan helper fixtures, and the proofs
that what a check claims did happen: its read mode, and the parts a build can lack."""
import json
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


def has_helpers(run):
    """Whether this build has scan helpers: on PostgreSQL 19 it must, and below it has none.

    `run` returns the one value of a query. The setting exists once the library is loaded,
    which a server that does not preload it does in the first call of a function: a fresh
    session that only looks the setting up would find none, and a check would leave the
    helpers out without a word.
    """
    version, _, setting = str(run(
        "SELECT current_setting('server_version_num') || '|' || coalesce(current_setting('lakehouse.scan_helpers', true), '') "
        "FROM (SELECT lakehouse.version() OFFSET 0) loaded(v) WHERE v IS NOT NULL")).strip().splitlines()[-1].partition("|")
    assert (setting != "") == (int(version) >= 190000), (version, setting)
    return setting != ""


def is_fork(run):
    """Whether this is the modified server, where the extension lakehouse holds the access
    method itself. The package for unmodified servers keeps it in lakehouse_managed."""
    return int(run("SELECT count(*) FROM pg_am a JOIN pg_depend d ON d.classid = 'pg_am'::regclass AND d.objid = a.oid "
                   "JOIN pg_extension e ON e.oid = d.refobjid WHERE a.amname = 'lakehouse' AND e.extname = 'lakehouse'")) == 1


def managed_tables(run):
    """The WITH clause that makes a managed table copy on write, or None for a build without
    managed tables: on PostgreSQL 19 it must have them, and below it has none.

    An unmodified server gets them from a second extension, which this creates. To look for
    the access method alone would find none there, and leave the tables out without a word.
    It also takes no option of an access method in WITH, and copies on write by default.
    """
    if int(run("SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'")):
        run("CREATE EXTENSION lakehouse_managed")
    version, found = str(run("SELECT current_setting('server_version_num') || '|' || count(*) FROM pg_am "
                             "WHERE amname = 'lakehouse'")).strip().split("|")
    assert (found == "1") == (int(version) >= 190000), (version, found)
    return None if found == "0" else "WITH (write_mode = 'cow')" if is_fork(run) else ""


def claimed(settings):
    """The mode that settings ask for. A check that asks for a mode claims that it happens."""
    asked = re.findall(r"lakehouse\.scan_helpers = (\d+)", settings)
    if asked and int(asked[-1]) > 0:
        return "helpers"
    cost = re.findall(r"parallel_setup_cost = (\w+)", settings)
    return "workers" if cost and cost[-1] == "0" else "neither"


# Why a mode may not happen for a condition that admits no row: no file can hold one,
# or PostgreSQL knows without a scan.
NO_ROW = ("no planned files", "no scan")


def happened(plan, mode, declines=()):
    """Fail unless a statement ran in `mode`: "helpers", "workers" or "neither".

    `plan` is what EXPLAIN (ANALYZE, FORMAT JSON) gives. Equal answers prove nothing of a
    mode that did not happen. Where it rightly does not, the caller names each reason in
    `declines`: one that EXPLAIN gives for helpers, or "no scan" if PostgreSQL decides the
    statement without one. A lateral join can use workers only for its local outer
    input. Check that separately and give no credit for a parallel lakehouse scan.
    Returns whether the requested lakehouse mode happened.

    That workers were launched does not say that they read: with few files the leader can be
    first. `answer` and `answers_at_once` therefore read once more with ALONE.

    A statement that ends in an error has no such plan. Its check needs another proof, such
    as a planted fault that fails it.
    """
    root = (json.loads(plan) if isinstance(plan, str) else plan)[0]["Plan"]
    scans, left = [], [(root, 0, False)]
    workers = planned = 0
    parallel_local = False
    while left:
        node, launched, guarded = left.pop()
        kind = node["Node Type"]
        if kind in ("Gather", "Gather Merge"):
            launched = node.get("Workers Launched", 0)
            workers += launched
            planned += node.get("Workers Planned", 0)
        if ((kind == "Foreign Scan" and "Lakehouse table" in node)
                or (kind == "Custom Scan" and node.get("Custom Plan Provider") == "LakehouseManagedScan")):
            # A one-time filter can reject a parameter before the scan
            # runs. Only an empty answer may use the "no scan" decline.
            if not (guarded and node["Actual Loops"] == 0):
                scans.append((node, launched))
        if launched and kind == "Seq Scan" and node.get("Parallel Aware") and node["Actual Loops"] > 0:
            parallel_local = True
        if kind == "Result" and "One-Time Filter" in node and node["Actual Loops"] > 0 and node["Actual Rows"] == 0:
            guarded = True
        for child in node.get("Plans", []):
            # A separate subplan is no proof that the Gather's workers read it.
            separate = child.get("Parent Relationship") in ("InitPlan", "SubPlan")
            left.append((child, 0 if separate else launched, guarded and not separate))
    started = [node.get("Lakehouse Helpers Started", 0) for node, _ in scans]
    if mode == "neither":
        assert not workers and not any(started), ("workers or helpers that nobody claims", plan)
        return True
    if not scans:
        assert "no scan" in declines, ("no scan of a lakehouse table", mode, plan)
        return False
    if mode == "workers":
        assert planned, ("no worker planned. Check that PostgreSQL sees at least 3 CPUs, 4 for the full suite", plan)
        assert workers, ("no worker was launched. Check available parallel worker slots", plan)
        assert not any(started), ("helpers in a parallel plan", plan)
        if "parallel local input" in declines:
            assert parallel_local and any(node["Actual Loops"] > 0 for node, _ in scans), plan
            return False
        assert any(launched and node["Actual Loops"] > 0 and node.get("Parallel Aware")
                   for node, launched in scans), ("no worker launched above an executed lakehouse scan", plan)
        return True
    assert not workers, ("helpers have no part in a parallel plan", plan)
    assert mode == "helpers", mode
    for (node, _), number in zip(scans, started):
        why = node.get("Lakehouse Helpers Declined")
        assert number > 0 or why in declines, ("no helper started. Check that PostgreSQL sees at least 3 CPUs and has helper slots", declines, plan)
    return all(started)


ALONE = "SET parallel_leader_participation = off; "


def by_workers(query, name="alone"):
    """(setup, statement) to run `query` so that only workers read, once ALONE is set after the
    setup. The plan comes first: one worker without the leader is no cheaper than none, and would
    not be planned. An EXECUTE is taken as it is: its plan stays if it is generic."""
    if query.startswith("EXECUTE"):
        return f"EXPLAIN {query}; ", query
    return f"SET plan_cache_mode = force_generic_plan; PREPARE {name} AS {query}; EXPLAIN EXECUTE {name}; ", f"EXECUTE {name}"


def answer(run, settings, query, declines=(), empty=lambda got: got == ""):
    """What a query returns, once the mode that its settings ask for is seen in its plan. Where
    they ask for workers, it must return the same with the leader reading beside them and with
    the workers alone. `empty` tells an answer that no row went into.

    The plan is of a second execution: a mode that only the first one missed is not seen."""
    mode = claimed(settings)
    if mode == "neither":
        return run(settings + query)
    asked, together = query, ""
    if mode == "workers":
        prepared, query = by_workers(query)
        settings += prepared
        together = f"{query}; {ALONE}"
    text = run(f"{settings}SELECT 'the answer'; {together}SELECT 'the answer'; {query}; "
               f"SELECT 'the plan'; EXPLAIN (ANALYZE, FORMAT JSON) {query}")
    _, both, rest = text.split("the answer\n")
    got, plan = rest.split("the plan\n")
    assert mode != "workers" or got == both, ("read by workers alone, and with the leader", asked, got, both)
    got = got.removesuffix("\n")
    happened(plan, mode, (*declines, *(NO_ROW if empty(got) else ())))
    return got


def answers_at_once(run, settings, statements, empty=lambda got: got in ("", "none"), alone=None):
    """What each SELECT or EXECUTE returns, all in one session. If the settings ask for a mode,
    the plan of that same execution must show it: each statement fills a table once. So its
    columns need names of their own. An EXECUTE needs a generic plan.

    Where the settings ask for workers, `alone` tells whether these read without the leader.
    By default both ways run, and must agree. A statement with more than one right answer, such
    as a LIMIT without an order, is asked for each way by its caller, which checks both."""
    mode = claimed(settings)
    if mode == "neither":
        made, parts = "", statements
    elif mode == "workers" and alone is None:
        both, got = (answers_at_once(run, settings, statements, empty, way) for way in (False, True))
        assert got == both, ("read by workers alone, and with the leader", [
            (text, *pair) for text, *pair in zip(statements, got, both) if pair[0] != pair[1]][:3])
        return got
    else:
        # The first temporary table changes the search path, and with it a prepared plan is made anew.
        made, parts = "CREATE TEMP TABLE first (); ", [f"TABLE kept{n}" for n in range(len(statements))]
        if mode == "workers" and alone:
            prepared, statements = zip(*(by_workers(text, f"alone{n}") for n, text in enumerate(statements)))
            made += "".join(prepared) + ALONE
        made += "SELECT 'the plans'; " + "".join(f"EXPLAIN (ANALYZE, FORMAT JSON) CREATE TEMP TABLE kept{n} AS {text}; "
                                                 for n, text in enumerate(statements))
    plans, *answers = run(settings + made + "".join(f"SELECT 'answer'; {text}; " for text in parts)
                          + "SELECT 'answer'").split("answer\n")
    plans = plans.split("the plans\n")[-1]
    answers = [got.removesuffix("answer").removesuffix("\n") for got in answers]
    assert len(answers) == len(statements), (len(answers), len(statements))
    decoder = json.JSONDecoder()
    for got in answers if made else ():
        plan, end = decoder.raw_decode(plans.lstrip())
        plans = plans.lstrip()[end:]
        happened(plan, mode, NO_ROW if empty(got) else ())
    assert not plans.strip(), plans
    return answers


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
