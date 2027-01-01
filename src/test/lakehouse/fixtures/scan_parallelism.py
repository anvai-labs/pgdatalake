"""Shared checks of parallel scans: the participant budget and the leader's plan."""
import os
import re

from publication_fixture import sql_recorded as sql


def check_budget(db, scan, serial):
    """Return the worker count available to the full launch fixture."""
    calibrated = os.environ.get("LAKEHOUSE_TEST_VCPUS")
    cpus = int(calibrated) if calibrated else None
    assert cpus is None or cpus >= 1
    opts = ("SET parallel_setup_cost=0; SET parallel_tuple_cost=0; "
            "SET min_parallel_table_scan_size=0; SET min_parallel_index_scan_size=0; ")

    def workers(settings, analyze=False, query=scan):
        args = "ANALYZE, TIMING OFF, SUMMARY OFF, " if analyze else ""
        plan = sql(db, opts + settings + f"EXPLAIN ({args}COSTS OFF) " + query)
        planned = re.search(r"Workers Planned: (\d+)", plan)
        planned_count = int(planned[1]) if planned else 0
        launched_count = 0
        if analyze and planned:
            launched = re.search(r"Workers Launched: (\d+)", plan)
            assert launched, plan
            launched_count = int(launched[1])
            assert 0 <= launched_count <= planned_count, plan
            if calibrated and cpus <= 8:
                assert launched_count == planned_count, plan
        if analyze and calibrated and query == scan:
            print(f"vCPUs={cpus} setting={settings or 'default'} "
                  f"planned={planned_count} launched={launched_count}", flush=True)
        return planned_count

    serial_mode = "SET lakehouse.scan_parallelism=1; "
    auto = "SET lakehouse.scan_parallelism=0; "
    union = "SELECT sum(score) FROM (SELECT score FROM events UNION ALL SELECT score FROM events) x"
    assert workers("SET lakehouse.scan_parallelism=2; ", True, union) <= 1
    assert workers(serial_mode) == 0
    assert workers("SET max_parallel_workers_per_gather=2; " + serial_mode) == 0
    assert workers("SET max_parallel_workers_per_gather=0; " + auto) == 0
    assert workers(auto + "SET max_parallel_workers_per_gather=1; ") <= 1
    assert sql(db, opts + serial_mode + scan) == serial
    # Lowering the execution budget must not overwrite a shared cached plan.
    explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE probe; "
    reuse = sql(db, opts + "SET plan_cache_mode=force_generic_plan; PREPARE probe AS " + scan +
                "; EXECUTE probe; " + explain + "SELECT 'lower'; " + serial_mode + explain +
                "SELECT 'restore'; RESET lakehouse.scan_parallelism; " + explain + "EXECUTE probe;")
    assert reuse.startswith(serial + "\n") and reuse.endswith("\n" + serial), reuse
    before, limited, after = re.split(r"\n(?:lower|restore)\n", reuse)
    assert not re.search(r"Workers Launched: [1-9]", limited), limited
    planned = re.findall(r"Workers Planned: (\d+)", before)
    assert planned == re.findall(r"Workers Planned: (\d+)", after), reuse
    if calibrated and 3 <= cpus <= 8:
        assert planned == [str(min(3, cpus - 2))], reuse
        for execution in (before, after):
            assert re.findall(r"Workers Launched: (\d+)", execution) == planned, execution
    # In a fresh isolated instance pinned to a known CPU set we can also
    # assert exact launches. CI containers have variable quotas and GUCs.
    if calibrated:
        assert workers("SET max_parallel_workers_per_gather=4; ") == max(0, min(4, cpus - 1) - 1)
        assert workers("SET max_parallel_workers_per_gather=2; ") == max(0, min(3, cpus - 1) - 1)
        for setting, requested in (("", 4), (auto, cpus), ("SET lakehouse.scan_parallelism=2; ", 2)):
            expected = max(0, min(requested, cpus - 1) - 1)
            planned_count = workers(setting, analyze=True)
            assert planned_count <= expected, (cpus, setting, planned_count, expected)
            if cpus <= 8:
                assert planned_count == expected, (cpus, setting, planned_count, expected)
            assert sql(db, opts + setting + scan) == serial

    # The client may have a different affinity or cgroup from the server.
    # Probe the eligible server plan with the same explicit cap as the
    # four-worker case. Calibrated runs additionally check the CPU formula.
    capacity = workers(auto + "SET max_parallel_workers_per_gather=4; ")
    assert 0 <= capacity <= 4
    if calibrated:
        assert capacity == max(0, min(4, cpus - 2))
    if capacity < 2:
        assert workers("", True) <= capacity
        assert sql(db, opts + scan) == serial
        print(f"Scan budget passed. Multi-worker checks require two workers, server planned {capacity}.",
              flush=True)
        return 0
    return capacity


class MovableObjects(dict):
    """Objects of a fake origin. `before_reply[path]` runs once, when the
    origin first looks that path up and before it answers."""

    def __init__(self, *args):
        super().__init__(*args)
        self.before_reply = {}

    def __getitem__(self, path):
        action = self.before_reply.pop(path, None)
        if action is not None:
            action()
        return super().__getitem__(path)


def check_leader_plan_survives_a_move(db, objects, calls, route, committed, *, old, new, rows,
                                      catalog_gets, scopes):
    """Workers read the table the leader planned after the catalog moved on.

    `old` and `new` are the path prefixes of the two versions and `rows` their
    row counts. The catalog moves while the leader waits for the old manifest
    list. Only a process that has loaded the table asks for that object, and
    the leader reads it before it can launch a worker. So a worker that asked
    the catalog itself would always see the new version. The leader takes no
    part in the scan, and the analyzed run requires workers that launched.
    """
    query = "SELECT count(*), sum(score), count(DISTINCT label) FROM events"
    parallel = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; "
                "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
                "SET parallel_leader_participation = off; ")
    explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
    before = objects[route]
    # the scores of both versions count up from zero, over the same three labels
    answers = [f"{n}|{n * (n - 1) // 2}|3" for n in rows]
    listing = f"{old}/snap.avro"

    def statement(settings, text):
        """Run it alone in a new backend. Return its output and its GETs."""
        n = len(calls)
        out = sql(db, parallel + settings + text)
        return out, [path for (method, path) in calls[n:] if method == "GET"]

    def move():
        objects[route] = committed

    for settings in scopes:
        assert statement(settings, query)[0] == answers[0], settings
        for text in (query, explain + query):
            objects.before_reply[listing] = move
            try:
                out, gets = statement(settings, text)
                assert not objects.before_reply, ("the leader never read the manifest list", gets)
                if text is query:
                    assert out == answers[0], ("a worker left the leader's snapshot", settings, out)
                else:
                    launched = re.search(r"Workers Launched: (\d+)", out)
                    assert launched and int(launched[1]) >= 1, out
                    # count(DISTINCT) is not split, so the Gather passes each row
                    gathered = re.search(r"Gather(?: Merge)? \(actual rows=(\d+)", out)
                    assert gathered and int(gathered[1]) == rows[0], (settings, out)
                assert [p for p in gets if p in catalog_gets] == catalog_gets, \
                    ("a worker asked the catalog", settings, gets)
                assert any(p.startswith(f"{old}/") and p.endswith(".parquet") for p in gets), gets
                assert not any(p.startswith(f"{new}/") for p in gets), (settings, gets)
                # Control: the move was real, and the next statement sees it.
                out, gets = statement(settings, query)
                assert out == answers[1], ("the catalog did not move", settings, out)
                assert not any(p.startswith(f"{old}/") for p in gets), (settings, gets)
            finally:
                objects.before_reply.clear()
                objects[route] = before
    return len(scopes) * 2
