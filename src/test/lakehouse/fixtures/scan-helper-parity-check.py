#!/usr/bin/env python3
"""A scan of either face read by CPU helpers equals the serial one (module 06m).

`lakehouse.scan_helpers` lets one backend decode a scan's files on helper
threads. Every case first proves that helpers started, or why they did not,
and then compares with the same statement at 0:

  * rows of every column type, the text fallback included, position deletes,
    pushed predicates, rescans, LIMIT and cursors;
  * the same object requests, file skips and file-open telemetry;
  * a missing and a damaged object raise the same error, a cancelled
    statement leaves no permit behind, and a portal closed early ends its
    helpers;
  * the foreign scan's row group counts, which its helpers report;
  * EXPLAIN counts what the helpers did in every pass, ended early or not;
  * each scan that must stay in its own process names the reason in EXPLAIN.

Run with PG* and psql pointing to a disposable fork cluster that preloads the
module, on at least three CPUs. A `lakehouse.scan_helper_server_limit` of 1 or
2 also runs the case where one session holds every permit. On a cluster with
`lakehouse.memory_budget` on, check the helper refusal and the managed
staged store's retained prefix and forced overflow.
"""
from collections import Counter
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from importlib import import_module
import json
import os
from pathlib import Path
import re
import struct
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
from publication_fixture import sql  # noqa: E402

analyze = import_module("managed-analyze-check")
login = import_module("scoped-read-check").login

FILES, ROWS, GROUP = 8, 6000, 1500
HELPERS = 2
# The scan's own process and one spare CPU come first.
GRANTED = min(HELPERS, len(os.sched_getaffinity(0)) - 2)
COLUMNS = (
    ("score", "long", pa.int64(), "bigint", lambda n: n),
    ("label", "string", pa.string(), "text", lambda n: None if n % 11 == 0 else f"g{n % 3}"),
    ("day", "date", pa.date32(), "date", lambda n: date(2020, 1, 1) + timedelta(days=n % 900)),
    ("at", "timestamptz", pa.timestamp("us", "UTC"), "timestamptz",
     lambda n: datetime(2021, 5, 6, tzinfo=timezone.utc) + timedelta(microseconds=n * 7919)),
    ("price", "decimal(12, 2)", pa.decimal128(12, 2), "numeric(12,2)",
     lambda n: Decimal(n * 37 % 100000) / 100),
    # double precision in the file and real in SQL is converted from text.
    ("ratio", "double", pa.float64(), "real", lambda n: n / 7),
    ("flag", "boolean", pa.bool_(), "boolean", lambda n: n % 2 == 0),
    ("pad", "int", pa.int32(), "integer", lambda n: -n),
)
# A plan without workers. Setting max_parallel_workers_per_gather to 0 would
# also turn the helpers off.
SERIAL = "SET parallel_setup_cost = 1e12; SET lakehouse.instance_cache = off; "
ON = f"SET lakehouse.scan_helpers = {HELPERS}; SET lakehouse.scan_parallelism = 32; "
ANALYZED = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
ALL = "SELECT score, label, day, at, price, ratio, flag FROM events"    # pad narrows it


def build(directory, location):
    """Eight files of several row groups, and position deletes in two."""
    fields = [{"id": i, "name": c[0], "type": c[1], "required": False}
              for i, c in enumerate(COLUMNS, 1)]
    schema = pa.schema([pa.field(c[0], c[2], metadata={"PARQUET:field_id": str(i)})
                        for i, c in enumerate(COLUMNS, 1)])
    paths = []
    for f in range(FILES):
        values = range(f * ROWS, (f + 1) * ROWS)
        table = pa.Table.from_arrays([pa.array([c[4](n) for n in values], c[2])
                                      for c in COLUMNS], schema=schema)
        paths.append(directory / f"f{f}.parquet")
        pq.write_table(table, paths[-1], row_group_size=GROUP, store_schema=False)
    # The scores of a file are its manifest bounds, for the joins to prune by.
    analyze.write_snapshot(directory, location, uuid4(), fields, paths, ROWS, metrics={
        path.name: {side: [{"key": 1, "value": struct.pack("<q", value)}] for side, value in
                    (("lower_bounds", f * ROWS), ("upper_bounds", (f + 1) * ROWS - 1))}
        for f, path in enumerate(paths)})

    # A second manifest adds the deletes, one sequence number later.
    gone = [(f"{location}/f{f}.parquet", row) for f in (1, 6) for row in range(0, ROWS, 5)]
    positions = pa.schema([
        pa.field("file_path", pa.string(), False, {"PARQUET:field_id": "2147483546"}),
        pa.field("pos", pa.int64(), False, {"PARQUET:field_id": "2147483545"})])
    deletes = directory / "deletes.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([g[0] for g in gone]),
                                         pa.array([g[1] for g in gone])], schema=positions),
                   deletes, store_schema=False)
    metadata = json.loads((directory / "metadata.json").read_text())
    snapshot = metadata["current-snapshot-id"]
    manifest = directory / "deletes.avro"
    write_avro(manifest, MANIFEST_SCHEMA, {
        "schema": json.dumps(metadata["schemas"][0]), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "deletes",
    }, [{"status": 1, "snapshot_id": snapshot,
         "data_file": {"content": 1, "file_path": f"{location}/{deletes.name}",
                       "file_format": "PARQUET", "record_count": len(gone), "partition": {},
                       "file_size_in_bytes": deletes.stat().st_size}}])

    def entry(path, content, sequence, files, rows):
        return {"manifest_path": f"{location}/{path.name}", "manifest_length": path.stat().st_size,
                "partition_spec_id": 0, "content": content, "sequence_number": sequence,
                "min_sequence_number": sequence, "added_snapshot_id": snapshot,
                "added_files_count": files, "existing_files_count": 0, "deleted_files_count": 0,
                "added_rows_count": rows, "existing_rows_count": 0, "deleted_rows_count": 0}

    (directory / "snap.avro").unlink()
    write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": str(snapshot), "parent-snapshot-id": "null",
        "sequence-number": "2", "format-version": "2",
    }, [entry(directory / "data.avro", 0, 1, FILES, FILES * ROWS),
        entry(manifest, 1, 2, 1, len(gone))])
    metadata["last-sequence-number"] = metadata["snapshots"][0]["sequence-number"] = 2
    (directory / "metadata.json").write_text(json.dumps(metadata))
    return FILES * ROWS - len(gone)


def helpers(plan, nth=0):
    """(requested, started, reason) of the nth managed scan of a plan."""
    found = re.findall(r"Lakehouse Helpers Requested: (\d+)\s+Lakehouse Helpers Started: (\d+)"
                       r"(?:\s+Lakehouse Helpers Declined: ([^\n]+))?", plan)
    assert len(found) > nth, plan
    requested, started, reason = found[nth]
    return int(requested), int(started), reason.strip() or None


def threads(pid):
    return len(os.listdir(f"/proc/{pid}/task"))


@contextmanager
def session(db):
    with login(db, os.environ["PGUSER"]) as run:
        for setting in (SERIAL + ON).rstrip("; ").split("; "):
            run(setting)
        yield run


def wait(condition, what):
    deadline = time.monotonic() + 20
    while not condition():
        assert time.monotonic() < deadline, what
        time.sleep(0.05)


def check_parity(db, calls, foreign):
    """The same rows and requests, whoever decodes them."""
    def requests(prefix, query):
        n = len(calls)
        rows = sql(db, prefix + query).splitlines()
        return sorted(rows), Counter(calls[n:])

    cases = {
        "every type": ALL,
        "pushed predicate": "SELECT score, label FROM events WHERE score BETWEEN 7000 AND 21000",
        "deleted rows": "SELECT count(*), sum(score) FROM events WHERE score < 12000",
        "nulls": "SELECT score FROM events WHERE label IS NULL",
        "no row": "SELECT score FROM events WHERE score < 0",
        # Every file is opened, and its own statistics then hide all it holds.
        "no row group": "SELECT score FROM events WHERE pad > 0",
        "aggregate": "SELECT count(score), sum(score), sum(price), max(at) FROM events",
    }
    for name, query in cases.items():
        plan = sql(db, SERIAL + ON + ANALYZED + query)
        serial, origin = requests(SERIAL, query)
        helped, fetched = requests(SERIAL + ON, query)
        requested, started, reason = helpers(plan)
        planned = int(re.search(r"Iceberg scan tasks: (\d+)", plan)[1])
        assert requested == HELPERS and started == min(GRANTED, planned), (name, plan)
        assert reason == (None if planned else "no planned files"), (name, plan)
        assert helped == serial, (name, len(helped), len(serial))
        assert fetched == origin, (name, fetched - origin, origin - fetched)
        assert serial or name.startswith("no row"), name
        if name == "no row group" and foreign:
            assert int(re.search(r"row groups pruned: (\d+)", plan)[1]) == FILES * ROWS // GROUP, plan
        if foreign:
            counts = [re.findall(r"row groups (?:examined|pruned): \d+", text) for text in
                      (plan, sql(db, SERIAL + ANALYZED + query))]
            assert counts[0] == counts[1] and len(counts[0]) == 2, (name, counts)
    # Off is off: EXPLAIN does not change.
    assert "Lakehouse Helpers" not in sql(db, SERIAL + ANALYZED + ALL)
    return sorted(cases)


def check_caches(db, calls):
    """Helpers read through the backend's own ranges and the shared cache."""
    query = "SELECT count(score), sum(score), min(day) FROM events"

    def data(requests):
        return sum(n for (_, path), n in requests.items() if path.endswith(".parquet"))

    def repeated(asked):
        """The requests of a statement in a new session, first and again."""
        seen = []
        with session(db) as run:
            run(f"SET lakehouse.scan_helpers = {asked}")
            for _ in range(2):
                n = len(calls)
                rows = run(query)
                seen.append((rows, Counter(calls[n:])))
            plan = "\n".join(run(ANALYZED + query))
            assert not asked or helpers(plan)[1:] == (GRANTED, None), plan
        first, again = (data(requests) for _, requests in seen)
        assert again < first, ("no range was reused", first, again)
        return seen

    # One session's repeated statement finds what its helpers kept.
    kept = repeated(0)
    assert repeated(HELPERS) == kept

    # In a pool smaller than the table, files evict each other's ranges, so
    # the number of requests depends on timing. The rows do not.
    with session(db) as run:
        run("SET lakehouse.range_cache_memory_kb = '64kB'")
        run("SET lakehouse.range_cache_disk_kb = 0")
        for _ in range(2):
            n = len(calls)
            assert run(query) == kept[0][0], "rows through a small pool"
        assert data(Counter(calls[n:])) > data(kept[1][1]), "the pool held the table"
        plan = "\n".join(run(ANALYZED + query))
        assert helpers(plan)[1:] == (GRANTED, None), plan

    if sql(db, "SHOW lakehouse.instance_cache_memory_kb") in ("0", "0B"):
        return False

    def first(prefix):
        n = len(calls)
        rows = sql(db, prefix + query)
        return rows, Counter(calls[n:])

    shared = "SET lakehouse.instance_cache = on; "
    plain = first(SERIAL)
    assert first(SERIAL + ON + shared) == plain, "a cold shared cache"
    warm = first(SERIAL + shared)
    assert warm[0] == plain[0] and data(warm[1]) < data(plain[1]), (warm, plain)
    assert first(SERIAL + ON + shared) == warm, "a warm shared cache"
    plan = sql(db, SERIAL + ON + shared + ANALYZED + query)
    assert helpers(plan)[1:] == (GRANTED, None), plan
    return True


def check_telemetry(db):
    """The files and row groups the helpers opened are the scan's own."""
    events = []
    for prefix in (SERIAL, SERIAL + ON):
        sql(db, "TRUNCATE lakehouse.query_stats")
        sql(db, prefix + "SET lakehouse.telemetry = on; "
            "SELECT count(score) FROM events WHERE score < 14000")
        events.append(sql(db, "SELECT reader_event->'coverage'->'managed_published' "
                              "FROM lakehouse.query_stats"))
    assert events[0] == events[1], events
    assert json.loads(events[1])["file_opens"] == 3, events


def check_recorded_files(db, directory):
    """Telemetry records the files the helpers opened, with their sizes."""
    size = sum((directory / f"f{f}.parquet").stat().st_size for f in range(FILES))
    # The second statement gets no batch: its files count when the pass ends.
    for where in ("", " WHERE pad > 0"):
        recorded = []
        for prefix in (SERIAL, SERIAL + ON):
            sql(db, "TRUNCATE lakehouse.query_stats")
            sql(db, prefix + "SET lakehouse.telemetry = on; SELECT sum(score) FROM events" + where)
            recorded.append(json.loads(sql(db, "SELECT reader_event->'scans'->0->'files' FROM "
                                               "lakehouse.query_stats WHERE foreign_scans > 0")))
        assert recorded[0] == recorded[1], (where, recorded)
        assert recorded[1]["opened"] == FILES, (where, recorded)
        assert recorded[1]["opened_manifest_bytes"] == size, (where, recorded, size)


def work(plan):
    """What the helpers of a plan's first helped scan did."""
    batches, = re.findall(r"Lakehouse Helper Batches: ([\d, ]+)", plan)
    numbers = dict(re.findall(r"Lakehouse Helper ([\w ]+): ([\d.]+)(?: ms)?$", plan, re.M))
    return [int(n) for n in batches.split(",")], numbers


def check_work(db):
    """EXPLAIN reports each helper's batches, the queue and the waits."""
    queue = 2 * GRANTED         # HELPER_QUEUE_BATCHES for each helper
    timed = SERIAL + ON + ANALYZED.replace("TIMING OFF", "TIMING ON")
    batches, numbers = work(sql(db, timed + ALL))
    whole = sum(batches)
    assert len(batches) == GRANTED and whole >= FILES, batches
    assert 1 <= int(numbers["Queue Peak Batches"]) <= queue, numbers
    assert int(numbers["Queue Peak Bytes"]) > 0, numbers
    waits = {name: float(numbers[name + " Time"])
             for name in ("Queue Full", "Batch Wait", "Open Wait", "Stop")}
    assert waits["Open Wait"] > 0, waits

    # Each pass adds to the same counts.
    again = ("SELECT k, s.n FROM generate_series(1, 4) k CROSS JOIN LATERAL "
             "(SELECT count(*) n FROM events WHERE score % 5 <> k) s")
    once, _ = work(sql(db, SERIAL + ON + ANALYZED + "SELECT count(*) FROM events WHERE score % 5 <> 1"))
    plan = sql(db, SERIAL + ON + ANALYZED + again)
    batches, numbers = work(plan)
    assert "loops=4" in plan and sum(batches) == 4 * sum(once), (once, plan)
    assert not [name for name in numbers if name.endswith("Time")], numbers

    # A LIMIT's scan is still open when EXPLAIN prints it. Its helpers have
    # filled the queue at most, behind the one batch it took.
    batches, _ = work(sql(db, SERIAL + ON + ANALYZED + ALL + " LIMIT 1"))
    assert len(batches) == GRANTED and 1 <= sum(batches) <= queue + 1 < whole, batches
    # Passes that end early count too: three have ended, and one is open.
    early = ("SELECT k, s.score FROM generate_series(1, 4) k CROSS JOIN LATERAL "
             "(SELECT score FROM events WHERE score % 5 <> k LIMIT 3) s")
    batches, _ = work(sql(db, SERIAL + ON + ANALYZED + early))
    assert 4 <= sum(batches) <= 4 * (queue + 1), batches

    # A slow reader keeps the queue full. Each of the four passes leaves at
    # least one helper blocked for most of its 200 ms.
    slow = ("SELECT k, s.score FROM generate_series(1, 4) k CROSS JOIN LATERAL "
            "(SELECT score, pg_sleep(0.005) FROM events WHERE score % 5 <> k LIMIT 40) s")
    batches, numbers = work(sql(db, timed + slow))
    waits = {name: float(numbers[name + " Time"])
             for name in ("Queue Full", "Batch Wait", "Open Wait", "Stop")}
    assert waits["Queue Full"] > 400 > waits["Batch Wait"], waits
    assert waits["Stop"] > 0, waits     # three passes ended early
    assert int(numbers["Queue Peak Batches"]) <= queue, numbers
    # More than the open pass alone can have queued.
    assert queue + 1 < sum(batches) <= 4 * (queue + 1), batches
    return whole


def check_passes(db):
    """Rescans and early ends restart from the first file and leave nothing."""
    with session(db) as run:
        pid, = run("SELECT pg_backend_pid()")
        lateral = ("SELECT k, n, total FROM generate_series(1, 4) k CROSS JOIN LATERAL "
                   "(SELECT count(*) n, sum(score) total FROM events WHERE score % 5 <> k) s")
        helped = run(lateral)
        plan = "\n".join(run(ANALYZED + lateral))
        assert "loops=4" in plan and helpers(plan)[1] == GRANTED, plan
        # LIMIT ends each pass early. The next one needs the same permits.
        early = ("SELECT k, s.score FROM generate_series(1, 4) k CROSS JOIN LATERAL "
                 "(SELECT score FROM events WHERE score % 5 <> k LIMIT 3) s")
        assert len(run(early)) == 12
        plan = "\n".join(run(ANALYZED + early))
        assert "loops=4" in plan and helpers(plan)[1:] == (GRANTED, None), plan
        run("SET lakehouse.scan_helpers = 0")
        assert run(lateral) == helped and len(helped) == 4, helped
        idle = threads(pid)
        everything = set(run(ALL))
        assert threads(pid) == idle, "a serial scan started a thread"
        run(f"SET lakehouse.scan_helpers = {HELPERS}")

        # Any ten rows will do, as under a Gather.
        limited = run(ALL + " LIMIT 10")
        assert len(set(limited)) == 10 and set(limited) <= everything, limited
        assert threads(pid) == idle, "LIMIT left a helper"

        run("BEGIN")
        run("DECLARE c NO SCROLL CURSOR FOR " + ALL)
        assert threads(pid) == idle, "a cursor started helpers before its first row"
        rows = run("FETCH 5 FROM c")
        assert threads(pid) > idle, "no helper serves the open cursor"
        # Other scans of this backend run while the portal is suspended.
        assert run("SELECT count(score) FROM events") == [str(len(everything))]
        rows += run("FETCH ALL FROM c")
        assert len(rows) == len(everything) and set(rows) == everything
        run("CLOSE c")
        run("DECLARE c NO SCROLL CURSOR FOR " + ALL)
        run("FETCH 1 FROM c")
        run("CLOSE c")
        assert threads(pid) == idle, "CLOSE left a helper"
        run("DECLARE c NO SCROLL CURSOR FOR " + ALL)
        run("FETCH 1 FROM c")
        run("SELECT 1 / 0", "22012")
        run("ROLLBACK")
        assert threads(pid) == idle, "an aborted transaction left a helper"

        # COPY forks while helpers run.
        copied, = run("SELECT current_setting('data_directory') || '/helper-copy'")
        run(f"COPY ({ALL}) TO PROGRAM 'cat > {copied}' WITH (DELIMITER '|', NULL '')")
        assert set(Path(copied).read_text().splitlines()) == everything
        os.unlink(copied)
    return len(everything)


def check_joins(db):
    """Join bounds reach the helpers, and a rebuilt side replaces them."""
    sql(db, "CREATE TABLE keys AS SELECT g AS score, g % 2 AS arm "
            "FROM generate_series(13000, 13400) g; ANALYZE keys")
    hashed = "SET enable_nestloop = off; SET enable_mergejoin = off; "
    joined = ("SELECT count(*), sum(e.score) FROM events e JOIN keys k USING (score)",
              "SELECT a, n FROM generate_series(0, 1) a CROSS JOIN LATERAL (SELECT count(*) n "
              "FROM events e JOIN keys k ON e.score = k.score AND k.arm = a) s",
              "SELECT count(*) FROM events a JOIN (SELECT score FROM events WHERE score "
              "BETWEEN 100 AND 200) b USING (score)")
    skips = []
    # The last file holds the matches. LIMIT stops there, before the pass ends.
    early = ("SELECT a.score FROM events a JOIN (SELECT score FROM events WHERE score "
             "BETWEEN 42100 AND 42200) b USING (score) LIMIT 1")
    for query in joined + (early,):
        serial = sql(db, SERIAL + hashed + query)
        helped = sql(db, SERIAL + ON + hashed + query)
        assert helped == serial or query == early and len(helped.splitlines()) == 1, query
        counts = []
        for prefix in (SERIAL, SERIAL + ON):
            plan = sql(db, prefix + hashed + ANALYZED + query)
            counts.append(sorted(re.findall(r"files skipped by join: (\d+)", plan)))
        assert helpers(plan)[1] >= 1, plan
        assert counts[0] == counts[1], (query, counts)
        skips.append(counts[1])
    # Only a managed build side bounds its probe, and its keys lie in the first
    # file. The probe starts before the build: a pool that kept the bounds it
    # started with would skip nothing.
    assert str(FILES - 1) in skips[2] and str(FILES - 2) in skips[3], skips

    # Every file lies outside the upper join's one key, so the bound hides them
    # all. The lower join would then take the scan for an empty table and never
    # run its other side, which divides by zero. The pass begins again instead.
    owed = ("SELECT e.score, g.m FROM (events e JOIN (SELECT score, max({}) m FROM plain "
            "GROUP BY score) g ON e.score = g.score) JOIN far f ON e.score = f.score")
    ordered = hashed + "SET join_collapse_limit = 1; SET enable_hashagg = off; "
    for prefix in (SERIAL, SERIAL + ON):
        plan = sql(db, prefix + ordered + ANALYZED + owed.format("1"))
        assert "retried empty bound probe: true" in plan, plan
        with login(db, os.environ["PGUSER"]) as run:
            for setting in (prefix + ordered).rstrip("; ").split("; "):
                run(setting)
            run(owed.format("1 / (score - score)"), "22012")
    assert max(n[1] for n in (helpers(plan, i) for i in range(plan.count("Helpers Requested")))) > 0
    return skips


def check_managed_declines(db, declined, seen):
    """Rows only this transaction or this backend can see."""
    declined("BEGIN; DELETE FROM plain WHERE score = 7; ", "uncommitted changes")
    declined("BEGIN; INSERT INTO plain VALUES (-5, 'new'); ", "uncommitted changes", "insert")
    # A staged table, met by a cached plan when the session's mode decides for
    # a table that names none.
    cached = ("SET lakehouse.write_mode = cow; SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT count(score), "
              "sum(score) FROM loose; EXECUTE q; SET lakehouse.write_mode = staged; ")
    plan = sql(db, SERIAL + ON + cached + ANALYZED + "EXECUTE q")
    assert helpers(plan)[1:] == (0, "staged table"), plan
    assert sql(db, SERIAL + ON + cached + "EXECUTE q") == sql(db, SERIAL + cached + "EXECUTE q")
    seen["staged table"] = True


def check_declines(db, foreign):
    """A scan that must stay in its process says why and reads the same."""
    seen = {}

    def declined(settings, reason, name=None):
        query = "SELECT count(score), sum(score) FROM plain"
        plan = sql(db, SERIAL + ON + settings + ANALYZED + query)
        got = helpers(plan)
        assert got[1:] == (0, reason), (settings, plan)
        serial = sql(db, SERIAL + settings + query)
        assert serial and sql(db, SERIAL + ON + settings + query) == serial, (settings, serial)
        seen[name or reason] = True

    declined("SET lakehouse.scan_parallelism = 1; ", "parallelism limit")
    declined("SET max_parallel_workers_per_gather = 0; ", "parallelism limit", "no workers")
    if not foreign:
        check_managed_declines(db, declined, seen)
    # Helpers share one request limit for the backend. An open portal keeps it.
    if GRANTED > 1:
        with session(db) as run:
            run("SET lakehouse.scan_helpers = 1")
            run("BEGIN")
            run("DECLARE c NO SCROLL CURSOR FOR " + ALL)
            run("FETCH 1 FROM c")
            width = int(run("SHOW lakehouse.range_prefetch_concurrency")[0])
            run(f"SET lakehouse.range_prefetch_concurrency = {width + 1}")
            plan = "\n".join(run(ANALYZED + "SELECT count(score) FROM plain"))
            assert helpers(plan)[1:] == (0, "start failed"), plan
            assert run("SELECT count(score) FROM plain") == ["300"]
            run("ROLLBACK")
        seen["start failed"] = True
    query = "SELECT count(score), sum(score) FROM events"
    parallel = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; "
                "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; ")
    plan = sql(db, SERIAL + ON + parallel + ANALYZED + query)
    if "Gather" in plan:
        assert helpers(plan)[1:] == (0, "parallel plan"), plan
        # A scan outside the Gather belongs to the same parallel statement.
        beside = ("SELECT count(score) FROM events UNION ALL "
                  "SELECT count(score) FROM plain WHERE score <> -pg_backend_pid()")
        plan = sql(db, SERIAL + ON + parallel + ANALYZED + beside)
        assert plan.count("Gather") == 1 and plan.count("Helpers Requested") == 2, plan
        assert all(helpers(plan, n)[1:] == (0, "parallel plan") for n in (0, 1)), plan
        seen["parallel plan"] = True
    return sorted(seen)


def check_failures(db, objects, damaged):
    """An unreadable file is an error, never a short answer."""
    victim = f"/warehouse/{db}/f5.parquet"
    intact = objects[victim]
    seen = []
    for content, message in ((None, "could not open task 5 "), (damaged, "row read failed in task 5: ")):
        if content is None:
            del objects[victim]
        else:
            objects[victim] = content
        states = []
        for prefix in (SERIAL, SERIAL + ON):
            with login(db, os.environ["PGUSER"]) as run:
                for setting in (prefix + "SET lakehouse.range_cache_memory_kb = 0").split("; "):
                    run(setting)
                run("DO $$ DECLARE n bigint; BEGIN SELECT sum(score) INTO n FROM events; "
                    "RAISE EXCEPTION 'read a bad file as %', n USING ERRCODE = 'ZZ001'; "
                    "EXCEPTION WHEN OTHERS THEN PERFORM set_config('probe.state', "
                    "SQLSTATE || ' ' || SQLERRM, false); END $$")
                # The transport's own text ends with the time the request took.
                states.append(run("SELECT current_setting('probe.state')")[0].partition(" in ")[0]
                              if content is None else run("SELECT current_setting('probe.state')"))
        assert states[0] == states[1] and message in str(states[0]), states
        seen.append(str(states[0]).strip("['")[:5])
    objects[victim] = intact
    # A file the store does not have is a lost object, with helpers or without.
    assert seen[0] == "LD001", seen

    # A statement cancelled while its helpers run returns every permit.
    with session(db) as run:
        pid, = run("SELECT pg_backend_pid()")
        idle = None
        for _ in range(2):
            run("SET statement_timeout = '300ms'")
            run("SELECT count(*) FROM events a, LATERAL (SELECT pg_sleep(0.01), a.score "
                "OFFSET 0) s", "57014")
            run("RESET statement_timeout")
            idle = idle or threads(pid)
            assert threads(pid) == idle, "cancel left a helper"
        assert helpers("\n".join(run(ANALYZED + ALL)))[1] == GRANTED
    return seen


def check_server_limit(db):
    """One session holding every permit leaves the next one serial."""
    limit = int(sql(db, "SHOW lakehouse.scan_helper_server_limit"))
    if limit > GRANTED:
        assert os.environ.get("HELPER_SERVER_LIMIT") != "required", (limit, GRANTED)
        return None
    query = "SELECT count(score), sum(score) FROM events"
    expected = sql(db, SERIAL + query).splitlines()
    with session(db) as first, session(db) as second:
        first("BEGIN")
        first("DECLARE c NO SCROLL CURSOR FOR " + ALL)
        first("FETCH 1 FROM c")
        assert helpers("\n".join(second(ANALYZED + query)))[1:] == (0, "no free helper")
        assert second(query) == expected
        first("ROLLBACK")
        assert helpers("\n".join(second(ANALYZED + query)))[1:] == (min(GRANTED, limit), None)
    return limit


def damage(path):
    """The last row group's scores with a broken page, and the same length."""
    data = bytearray(path.read_bytes())
    chunk = pq.ParquetFile(path).metadata.row_group(ROWS // GROUP - 1).column(0)
    start = chunk.dictionary_page_offset or chunk.data_page_offset
    data[start:start + chunk.total_compressed_size] = b"\xff" * chunk.total_compressed_size
    return bytes(data)


def check_staged_budget(db):
    """Grow by projected batch demand, then force a real overflow."""
    sql(db, "SET lakehouse.write_mode = 'staged'; "
            "INSERT INTO loose SELECT i, repeat('x', 512) FROM generate_series(1, 300) i")
    kb = int(sql(db, "SELECT pg_size_bytes(current_setting('lakehouse.memory_total_kb')) / 1024"))
    settings = ("SET lakehouse.write_mode = 'staged'; SET max_parallel_workers_per_gather = 0; "
                f"SET work_mem = '{max(64, kb + 1)}kB'; ")
    query = "SELECT sum(score), count(label), sum(length(label)) FROM loose"
    expected = "45150|300|153600"
    # The 64 MiB fixture has room for these batches even though the
    # configured ceiling exceeds the entire tracked budget.
    held = sql(db, settings + "SET temp_file_limit = 0; BEGIN; DECLARE held NO SCROLL CURSOR FOR "
               + query + "; FETCH 1 FROM held; "
               "SELECT h->>'bytes' FROM jsonb_array_elements("
               "lakehouse.cache_memory_stats()->'owner'->'memory'->'holders') h "
               "WHERE (h->>'pid')::int = pg_backend_pid(); CLOSE held; COMMIT;")
    assert held.splitlines() == [expected, str(1 << 20)], held
    settings += "SET work_mem = '64kB'; "
    sql(db, settings + "SET temp_file_limit = 0; " + query, error="53400")
    assert sql(db, settings + "SET temp_file_limit = -1; " + query) == expected


def exercise(db, directory, foreign):
    global GRANTED
    GRANTED = min(GRANTED, int(sql(db, "SHOW lakehouse.scan_helper_server_limit")))
    assert GRANTED > 0, "helpers need three CPUs"
    location = f"s3://warehouse/{db}"
    live = build(directory, location)
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    # A second table without delete files accepts copy-on-write changes.
    (directory / "plain").mkdir()
    analyze.materialize(directory / "plain", location + "plain", uuid4(), 3, 100)
    objects |= {f"/warehouse/{db}plain/{p.name}": p.read_bytes()
                for p in (directory / "plain").iterdir()}
    objects[f"/v1/enrolled/namespaces/{db}/tables/plain"] = json.dumps({
        "metadata-location": f"{location}plain/metadata.json",
        "metadata": json.loads((directory / "plain/metadata.json").read_bytes())}).encode()
    # One row whose key no file of "events" can hold.
    (directory / "far").mkdir()
    schema = analyze.parquet_schema(analyze.FIELDS)
    pq.write_table(pa.Table.from_arrays([pa.array([10 ** 6], pa.int64()), pa.array(["far"])],
                                        schema=schema), directory / "far/f0.parquet", store_schema=False)
    analyze.write_snapshot(directory / "far", location + "far", uuid4(), analyze.FIELDS,
                           [directory / "far/f0.parquet"], 1)
    objects |= {f"/warehouse/{db}far/{p.name}": p.read_bytes()
                for p in (directory / "far").iterdir()}
    objects[f"/v1/enrolled/namespaces/{db}/tables/far"] = json.dumps({
        "metadata-location": f"{location}far/metadata.json",
        "metadata": json.loads((directory / "far/metadata.json").read_bytes())}).encode()
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
    objects[f"/v1/enrolled/namespaces/{db}/tables/events"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()
    with analyze.origins(objects, digests=True) as (endpoint, calls):
        columns = ", ".join(f"{c[0]} {c[3]}" for c in COLUMNS)
        tables = f"""
            CREATE FOREIGN TABLE events ({columns}) SERVER catalog OPTIONS (table '{db}.events');
            CREATE FOREIGN TABLE plain (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.plain');
            CREATE FOREIGN TABLE far (score bigint, label text) SERVER catalog
                OPTIONS (table '{db}.far');
        """ if foreign else f"""
            CREATE TABLE events ({columns}) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('events', '{db}.events', 'catalog');
            CREATE TABLE plain (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('plain', '{db}.plain', 'catalog');
            CREATE TABLE far (score bigint, label text) USING lakehouse WITH (write_mode='cow');
            SELECT lakehouse.attach_table('far', '{db}.far', 'catalog');
            CREATE TABLE loose (score bigint, label text) USING lakehouse;
            SELECT lakehouse.attach_table('loose', '{db}.plain', 'catalog');
        """
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {tables}
        """)
        receipt = {"case": "scan-helper-parity", "face": "foreign" if foreign else "managed",
                   "files": FILES, "rows": live}
        assert sql(db, SERIAL + "SELECT count(score) FROM events") == str(live)
        if sql(db, "SHOW lakehouse.memory_budget") == "on":
            query = "SELECT count(score), sum(score) FROM events"
            plan = sql(db, SERIAL + ON + ANALYZED + query)
            assert helpers(plan)[1:] == (0, "memory budget"), plan
            assert sql(db, SERIAL + ON + query) == sql(db, SERIAL + query)
            if not foreign:
                check_staged_budget(db)
                receipt["staged_prefix_and_spill"] = True
            print(json.dumps(receipt | {"declined": ["memory budget"]}))
            return
        receipt["equal_to_serial"] = check_parity(db, calls, foreign)
        if foreign:
            check_recorded_files(db, directory)
        else:
            check_telemetry(db)
        receipt["batches"] = check_work(db)
        receipt["shared_cache"] = check_caches(db, calls)
        assert check_passes(db) == live
        receipt["join_files_skipped"] = check_joins(db)
        receipt["declined"] = check_declines(db, foreign)
        receipt["bad_file_sqlstates"] = check_failures(
            db, objects, damage(directory / "f5.parquet"))
        receipt["server_limit_checked"] = check_server_limit(db)
    print(json.dumps(receipt))


if __name__ == "__main__":
    for foreign in (False, True):
        db = f"helper_{os.getpid()}_{'foreign' if foreign else 'managed'}"
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            with TemporaryDirectory() as directory:
                exercise(db, Path(directory), foreign)
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
