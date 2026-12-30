"""Check instance ownership, parallel worker fills, authorization and cost.

Use an isolated Linux server with at least three available worker slots.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory, mkdtemp
import time
from time import monotonic, perf_counter_ns
from uuid import uuid4

import psycopg2
import parallel_window_probe as fixture
from pinned_receipt import set_block_cache

QUERY = "SELECT count(*) AS n, sum(score), count(DISTINCT label) AS labels FROM "


def delivery(cur, server):
    cur.execute("SELECT lakehouse.cache_delivery_stats(%s)", (server,))
    return cur.fetchone()[0]


def memory(cur):
    """This backend's tracked cache memory (memory plan M0), read on the
    backend that ran the step. None where the function does not exist (the
    stock kit); any other SQL error is real and propagates."""
    try:
        cur.execute("SELECT lakehouse.cache_memory_stats()")
        return cur.fetchone()[0]
    except psycopg2.Error as error:
        if error.pgcode != "42883":
            raise
        cur.connection.rollback()
        return None


def configure(cur, shared):
    cur.execute("SELECT lakehouse.version()")
    cur.execute("SET lakehouse.stats_source=recorded; SET max_parallel_workers_per_gather=0")
    if not shared:
        cur.execute("SET lakehouse.instance_cache=off")


def one_file(directory, location, table_id, files, rows_per_file):
    """One claimed file must retain its generation as the cursor advances."""
    origin = fixture.fixture.analyze
    rows = files * rows_per_file
    path = directory / "f0.parquet"
    data = origin.pa.Table.from_arrays(
        [origin.pa.array(range(rows), type=origin.pa.int64()), origin.pa.array(["g0"]*rows)],
        schema=origin.parquet_schema(origin.FIELDS))
    origin.pq.write_table(data, path, row_group_size=rows_per_file, store_schema=False)
    origin.write_snapshot(directory, location, table_id, origin.FIELDS, [path], rows)


def cursor_control(cur, traffic, size, files, denied, objects, route, preconditions):
    configure(cur, True)

    def reads():
        return [n for p, part, n in traffic if part and p.endswith(".parquet")]

    def drain(setting):
        cur.execute("BEGIN; DECLARE stream CURSOR FOR SELECT * FROM events")
        cur.execute("FETCH 1 FROM stream")
        assert cur.fetchone() == (0, "g0")
        traffic.clear()
        cur.execute("SET LOCAL lakehouse." + setting)
        cur.execute("MOVE ALL FROM stream")
        assert cur.rowcount == size - 1
        after = reads()
        cur.execute("ROLLBACK")
        assert after and min(after) > 1, (setting, after)
        print(json.dumps(dict(cursor_bypass=setting, data_bytes=sum(after))))

    def scan():
        traffic.clear()
        cur.execute(QUERY + "events")
        assert tuple(map(int, cur.fetchone())) == (size, size*(size-1)//2, 1)
        return reads()

    if "--no-owner" in sys.argv:
        cur.execute("BEGIN; SET LOCAL lakehouse.range_cache_memory_kb=0; "
                    "DECLARE c CURSOR FOR SELECT * FROM events; "
                    "RESET lakehouse.range_cache_memory_kb; MOVE ALL FROM c; ROLLBACK")
        cur.execute("SET lakehouse.instance_cache=off")
        assert min(scan()) > 1
        return
    drain("range_cache_memory_kb=0")
    assert sum(scan()) > 1, "a disabled cursor published new data"
    assert scan() == [1]
    for setting in ("range_cache_memory_kb=0", "instance_cache=off", "range_cache_disk_kb=0"):
        drain(setting)
        assert scan() == [1], "session bypass purged owner data"


def mounts_control(cur, traffic, size, files, denied, objects, route, preconditions):
    """The cold tier on configured mounts (module 21a, 2026-12-15).

    Needs an owner with a 512 KiB resident budget so that ranges spill, and
    --server-log or --restart-fixture for the server's log. Checks the default
    directory under the automatic rule, round robin over two directories, a
    limit that empties a mount, a removal, a refused foreign directory, a
    rejected value, the reset, and warm data across a restart.
    """
    configure(cur, True)
    cur.execute("SET max_parallel_workers_per_gather=0")
    db = cur.connection.info.dbname
    sysid = str(sql_one(cur, "SELECT system_identifier FROM pg_control_system()"))
    default = Path(os.environ.get("TMPDIR") or "/tmp") / "lakehouse-cache" / sysid
    log = SERVER_LOG or (Path(RESTART_FIXTURE).parent / "server.log" if RESTART_FIXTURE else None)
    assert log, "pass --server-log or --restart-fixture"
    log = Path(log)
    root = Path(mkdtemp(prefix="lh-mounts-"))
    a, b, c = (root / name for name in "abc")
    expected = (size, size * (size-1) // 2, 3)

    def scan(cursor=None):
        cursor = cursor or cur
        traffic.clear()
        cursor.execute(QUERY + "events")
        assert tuple(map(int, cursor.fetchone())) == expected
        return [(path, n) for path, part, n in traffic if part and path.endswith(".parquet")]

    def segments(home):
        return sorted(p.name for p in home.glob("lh-*.seg")) if home.is_dir() else []

    def reload(setting):
        if setting is None:
            cur.execute("ALTER SYSTEM RESET lakehouse.instance_cache_dirs")
        else:
            cur.execute("ALTER SYSTEM SET lakehouse.instance_cache_dirs = %s", (setting,))
        cur.execute("SELECT pg_reload_conf()")
        assert cur.fetchone() == (True,)

    # The worker applies a reload within its one second maintenance interval;
    # a scan is what makes the new mounts visible.
    def until(check, what, seconds=20):
        deadline = monotonic() + seconds
        while True:
            scan()
            if check():
                return
            assert monotonic() < deadline, what

    try:
        # A previous run's setting must not leak in.
        reload(None)
        # The default directory, under the automatic rule for its volume.
        until(lambda: segments(default), "the default directory holds no segment")
        stat = os.statvfs(default)
        volume = stat.f_blocks * stat.f_frsize
        limit = volume // 10 if volume < 4 << 30 else min(32 << 30, max(4 << 30, volume // 10))
        assert f"mount {default}: limit {limit} bytes (automatic rule)" in log.read_text(), log.read_text()[-3000:]
        # The owner's counters reach a backend through its status operation
        # (memory plan M0): charged resident bytes and the cold tier's bytes.
        owner = sql_one(cur, "SELECT lakehouse.cache_memory_stats()->'owner'")
        assert isinstance(owner, dict) and owner["charged"] > 0 and owner["cold_charged"] > 0, owner
        print(json.dumps(dict(step="default", mount=str(default), limit=limit, segments=len(segments(default)),
                              owner={k: owner[k] for k in ("charged", "entries", "cold_budget", "cold_charged", "served_bytes", "served_disk_bytes")})), flush=True)

        # Two directories take whole objects in turn.
        reload(f"{a},{b}")
        until(lambda: segments(a / sysid) and segments(b / sysid), "round robin placed no segment on both mounts")
        left, right = segments(a / sysid), segments(b / sysid)
        ids = lambda names: {name[3:67] for name in names}
        assert ids(left).isdisjoint(ids(right)), "an object was split across mounts"
        until(lambda: not default.exists(), "the retired default directory kept its files")
        print(json.dumps(dict(step="round_robin", a=len(left), b=len(right))), flush=True)

        # A limit below one segment empties that mount; the other takes everything.
        reload(f"{a},{b}:64kB")
        until(lambda: not segments(b / sysid), "a 64 KiB limit kept segments")
        assert segments(a / sysid)
        print(json.dumps(dict(step="limit", a=len(segments(a / sysid)))), flush=True)

        # Removing a mount unlinks its files and its cluster directory.
        reload(f"{a}")
        until(lambda: not (b / sysid).exists(), "the removed mount kept its directory")
        print(json.dumps(dict(step="removed", a=len(segments(a / sysid)))), flush=True)

        # A directory that is not ours is refused and left alone.
        (c / sysid).mkdir(parents=True)
        (c / sysid / "keep.txt").write_text("not ours")
        reload(f"{a},{c}")
        until(lambda: "not owned by this cache" in log.read_text(), "the foreign directory was not refused")
        assert (c / sysid / "keep.txt").read_text() == "not ours" and not segments(c / sysid)
        reload(f"{a}")

        # An unreadable value never applies.
        try:
            cur.execute("ALTER SYSTEM SET lakehouse.instance_cache_dirs = 'relative'")
            raise AssertionError("a relative directory was accepted")
        except psycopg2.Error as error:
            assert "must be absolute" in str(error), error
        # The file is the source of truth; a session sees a reload only at its next command.
        assert sql_one(cur, "SELECT setting FROM pg_file_settings WHERE name = 'lakehouse.instance_cache_dirs'") == f"{a}"
        print(json.dumps(dict(step="refused", a=len(segments(a / sysid)))), flush=True)

        # The reset returns to the default directory.
        reload(None)
        until(lambda: segments(default), "the reset did not return to the default directory")
        until(lambda: not (a / sysid).exists(), "the reset kept the old mount's directory")
        print(json.dumps(dict(step="reset", segments=len(segments(default)))), flush=True)

        if RESTART_FIXTURE:
            data = Path(RESTART_FIXTURE).resolve()
            assert Path(sql_one(cur, "SHOW data_directory")).resolve() == data
            subprocess.run([os.getenv("PG_CTL", "pg_ctl"), "restart", "-D", str(data),
                            "-m", "immediate", "-w", "-l", str(log)], check=True, timeout=60)
            with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as warm:
                conn.autocommit = True
                configure(warm, True)
                warm.execute("SET max_parallel_workers_per_gather=0")
                before = delivery(warm, True)
                data = scan(warm)
                after = delivery(warm, True)
                served = after["disk_bytes"] - before["disk_bytes"]
                # The rebuilt index served the ranges; only the one-byte probes reached the origin.
                assert served > 0 and sum(n for _, n in data) == files, (served, data)
                print(json.dumps(dict(step="restart", disk_bytes=served, data_bytes=sum(n for _, n in data))), flush=True)
    finally:
        shutil.rmtree(root, ignore_errors=True)


def sql_one(cur, statement):
    cur.execute(statement)
    return cur.fetchone()[0]


def identity_control(cur, traffic, size, files, denied, objects, route, preconditions):
    """Same mapping, snapshot, schema, object names and bytes. Change only the catalog path."""
    configure(cur, True)
    db = cur.connection.info.dbname
    objects[route.removesuffix("events") + "events_other"] = objects[route]
    objects[route.replace("/" + db + "/", "/sibling/")] = objects[route]
    for local, remote in (
        ("other_name", db + ".events_other"),
        ("other_ns", "sibling.events"),
        ("same", db + ".events"),
        ("missing", db + ".absent"),
    ):
        cur.execute(f"""CREATE FOREIGN TABLE {local} (score bigint,label text)
                        SERVER catalog OPTIONS (table '{remote}')""")

    def owners():
        cur.execute("SELECT pid FROM pg_stat_activity WHERE backend_type='lakehouse instance cache'")
        return cur.fetchall()

    def read(table, warm):
        cur.execute("SHOW lakehouse.instance_cache")
        policy = cur.fetchone()[0]
        before = delivery(cur, False)
        traffic.clear()
        cur.execute(QUERY + table)
        assert tuple(map(int, cur.fetchone())) == (size, size * (size - 1) // 2, 3)
        data = [n for p, part, n in traffic if part and p.endswith(".parquet")]
        print(
            json.dumps(
                dict(
                    instance=policy,
                    table=table,
                    expected_warm=warm,
                    requests=len(data),
                    data_bytes=sum(data),
                )
            ),
            flush=True,
        )
        assert data == [1] * files if warm else data and min(data) > 1, (table, warm, data)
        after = delivery(cur, False)
        served = sum(after[k] - before[k] for k in ("memory_bytes", "disk_bytes"))
        assert (served > 0) == warm, (table, before, after)
        for field in ("validated_objects", "validation_probes"):
            assert after[field] - before[field] == (files if warm else 0), (table, before, after)
        assert len({p for p, part, _ in traffic if part and p.endswith(".parquet")}) == files

    before = owners()
    try:
        cur.execute(QUERY + "missing")
    except psycopg2.Error as error:
        assert "404" in str(error) or "not found" in str(error).lower(), error
    else:
        raise AssertionError("missing catalog object accepted")
    assert owners() == before, "missing table started a cache process"
    traffic.clear()
    cur.execute("SELECT count(*) FROM events")
    assert cur.fetchone() == (size,)
    assert not any(p.endswith(".parquet") for p, _, _ in traffic)
    assert owners() == before, "manifest count started a cache process"

    print(json.dumps(dict(started_for_missing_or_count=False)))
    for shared in (True, False):
        cur.execute("SET lakehouse.instance_cache=%s", ("on" if shared else "off",))
        for table, warm in (
            ("events", False),
            ("same", True),
            ("other_name", False),
            ("other_ns", False),
            ("events", True),
            ("other_name", True),
            ("other_ns", True),
        ):
            read(table, warm)
    # No open may inherit another open’s validator after a replacement.
    path = next(p for p, _, _ in traffic if p.endswith(".parquet"))
    previous = objects[path]
    objects[path] = previous[:-1] + bytes([previous[-1] ^ 1])
    try:
        for mode in ("on", "off"):
            cur.execute("SET lakehouse.instance_cache=%s", (mode,))
            traffic.clear()
            preconditions.clear()
            try:
                cur.execute(QUERY + "other_ns")
            except psycopg2.Error as error:
                assert preconditions == [(path, "bytes=0-0")], (mode, preconditions, error)
                assert not any(p == path for p, _, _ in traffic), mode
                assert any(t in str(error).lower() for t in ("changed", "precondition", "412")), error
                print(
                    json.dumps(
                        dict(instance=mode, replacement=412, probe=preconditions[0][1], payload_bytes=0)
                    )
                )
            else:
                raise AssertionError("same-length replacement accepted")
    finally:
        objects[path] = previous
    cur.execute("RESET lakehouse.instance_cache")
    read("events", True)
    # An HTTP error quarantines the private pool only. The server must
    # remain available to this same backend on the next execution.
    cur.execute("SET lakehouse.instance_cache=off")
    objects[path] = None
    try:
        cur.execute(QUERY + "events")
    except psycopg2.Error as error:
        assert "400" in str(error), error
        print(json.dumps(dict(private_failure=400)))
    else:
        raise AssertionError("private validation error ignored")
    finally:
        objects[path] = previous
    cur.execute("RESET lakehouse.instance_cache")
    read("events", True)


def memory_control(db, cursor, run, memory):
    """The counters belong to the session that ran the step (memory plan M0):
    a step line carries its own backend's document, never another's. A fresh
    session's first scan fills its store and serves nothing, however warm the
    owner is; the long session beside it has served on every scan, so neither
    document may show the other's figures. Where the function does not exist
    (the stock kit), there is no document to compare and nothing is asserted.
    Returns "fork" when the documents were compared, None when skipped."""
    with closing(psycopg2.connect(dbname=db)) as other:
        other.autocommit = True
        with other.cursor() as fresh:
            configure(fresh, True)
            run(fresh, "fresh_session_first_scan")
            run(cursor, "long_session_after")
            fresh_memory, mine = memory(fresh), memory(cursor)
    if fresh_memory is None and mine is None:
        return None
    assert fresh_memory and mine and fresh_memory != mine, (fresh_memory, mine)
    assert fresh_memory["block_cache"]["released_bytes"] > 0, fresh_memory
    assert fresh_memory["metadata_store"]["charged"] > 0, fresh_memory
    assert fresh_memory["metadata_store"]["copied_bytes"] == 0, fresh_memory
    assert mine["metadata_store"]["copied_bytes"] > 0, mine
    return "fork"


def sql_one(cur, statement, params=None):
    cur.execute(statement, params)
    return cur.fetchone()[0]


def parse_size(text):
    units = {"kB": 1024, "MB": 1024**2, "GB": 1024**3, "B": 1}
    for unit, factor in units.items():
        if text.endswith(unit):
            return int(float(text[: -len(unit)]) * factor)
    return int(text)


def funded_growth(db, traffic, size, files, expected, objects):
    """Observe actual Parquet requests without cross-execution reuse."""
    with closing(psycopg2.connect(dbname=db)) as conn, conn.cursor() as cur:
        conn.autocommit = True
        configure(cur, False)
        set_block_cache(cur, 0)

        def ranges(mode, short):
            cur.execute("SET lakehouse.read_window_growth=%s", (mode,))
            traffic.clear()
            if short:
                cur.execute("SELECT score, label FROM events LIMIT 1")
                score, label = cur.fetchone()
                assert 0 <= score < size and label == f"g{score // (size // files) % 3}"
            else:
                cur.execute(QUERY + "events")
                assert tuple(map(int, cur.fetchone())) == expected
            reads = {}
            for path, part, length in traffic:
                if path.endswith(".parquet"):
                    assert part and length > 0, (path, part, length)
                    reads.setdefault(path, []).append(length)
            return reads

        short = ranges("off", True)
        assert len(short) == 1 and ranges("budgeted", True) == short, short
        exact = ranges("off", False)
        cur.execute("SET lakehouse.read_coalescing=off")
        assert ranges("budgeted", False) == exact, "grew only part of the projection"
        cur.execute("SET lakehouse.read_coalescing=on")
        grown = ranges("budgeted", False)
        assert len(exact) == files and exact.keys() == grown.keys()
        first = next(iter(exact))
        for path, lengths in exact.items():
            assert sum(grown[path]) <= sum(lengths), (path, grown[path], lengths)
            if path == first:
                assert grown[path] == lengths, (path, grown[path], lengths)
            else:
                # Two exact footer reads and the entire projected run.
                assert len(grown[path]) == 3 < len(lengths), (path, grown[path], lengths)
                assert grown[path][:2] == lengths[:2]
                # Every byte once except the leading PAR1 signature.
                assert sum(grown[path]) == len(objects[path]) - 4, (path, grown[path])
        print(json.dumps(dict(step="funded_growth", exact=sum(map(len, exact.values())),
                              grown=sum(map(len, grown.values())))), flush=True)


def budget_control(cur, traffic, size, files, denied, objects, route, preconditions):
    """The tracked budget (memory plan M1) on a preloaded server started with
    lakehouse.memory_budget = on and lakehouse.memory_total_kb: the owner reports the cap, a scan's retention is
    funded from it, a backend killed mid-scan loses its grant within the
    owner's observation window, the reserve and a smaller cap apply on
    reload (a smaller cap shows debt while credit is held), a cleanly
    replaced owner carries the table's epoch forward, the pair is no
    session setting, the enable flag is a restart, and a cap of zero is a
    live state that admits nothing. Waits for the owner's 30 s observation
    twice: about a minute."""
    import threading

    configure(cur, True)
    cur.execute("SET max_parallel_workers_per_gather=0")
    db = cur.connection.info.dbname
    expected = (size, size * (size - 1) // 2, 3)

    def scan(cursor=None):
        cursor = cursor or cur
        traffic.clear()
        cursor.execute(QUERY + "events")
        assert tuple(map(int, cursor.fetchone())) == expected

    def memory():
        owner = sql_one(cur, "SELECT lakehouse.cache_memory_stats()->'owner'")
        return owner and owner.get("memory")

    def wait_for(check, what, seconds=45):
        deadline = monotonic() + seconds
        document = None
        while monotonic() < deadline:
            document = memory()
            if document and check(document):
                return document
            time.sleep(0.5)
        raise AssertionError(f"{what}: {document}")

    # Start from the configuration file's pair, whatever an earlier run left
    # in postgresql.auto.conf; the owner applies the reset on reload.
    for statement in ("ALTER SYSTEM RESET lakehouse.memory_total_kb",
                      "ALTER SYSTEM RESET lakehouse.memory_execution_reserve"):
        cur.execute(statement)
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    # This backend applies its own SIGHUP at its next interrupt check.
    cur.execute("SELECT pg_sleep(0.5)")
    assert sql_one(cur, "SHOW lakehouse.memory_budget") == "on", \
        "start the server with lakehouse.memory_budget = on in postgresql.conf"
    total = parse_size(sql_one(cur, "SHOW lakehouse.memory_total_kb"))
    assert total > 0, "start the server with lakehouse.memory_total_kb in postgresql.conf"
    # The first eligible scan starts the owner; it reports the cap.
    scan()
    document = wait_for(lambda d: d.get("total_bytes") == total, "the owner never reported the cap")
    assert document["execution_reserve_bytes"] == int(total * 0.25), document
    print(json.dumps(dict(step="budget_cap", total=total, reserve=document["execution_reserve_bytes"],
                          epoch=document["epoch"], records=document["records"],
                          held=document["retention_bytes"] + document["execution_bytes"])),
          flush=True)

    funded_growth(db, traffic, size, files, expected, objects)

    # Keep the scan open after its first row to observe its live demand
    # window before checking that cursor close returns it.
    cur.execute("BEGIN")
    cur.execute("DECLARE held CURSOR FOR SELECT * FROM events")
    cur.execute("FETCH 1 FROM held")
    assert cur.fetchone() is not None
    me = sql_one(cur, "SELECT pg_backend_pid()")
    document = wait_for(
        lambda d: d["execution_bytes"] >= 256 * 1024 and
                  any(h["pid"] == me and h["bytes"] >= 256 * 1024 for h in d["holders"]),
        "an open cursor did not hold its minimum demand window")
    funded = next(h["bytes"] for h in document["holders"] if h["pid"] == me)
    owners = [h for h in document["holders"] if h["holder"] == "owner"]
    assert all(h["pid"] is None for h in owners), document
    cur.execute("CLOSE held")
    cur.execute("ROLLBACK")
    # The cursor gives back its scan credit. Both the owner's range cache
    # and this backend's metadata cache retain their separately funded data.
    metadata_bytes = sql_one(cur,
        "SELECT (lakehouse.cache_memory_stats()->'metadata_store'->>'charged')::bigint")
    assert metadata_bytes > 0
    wait_for(lambda d: d["execution_bytes"] == 0 and
                        sum(h["bytes"] for h in d["holders"] if h["pid"] == me) == metadata_bytes,
             "cursor close did not leave exactly the metadata cache charged")
    assert sql_one(cur, "SELECT (lakehouse.cache_memory_stats()->'block_cache'->>'charged')::bigint") == 0
    cur.execute("SET lakehouse.reuse_max_bytes=0")
    wait_for(lambda d: not any(h["pid"] == me for h in d["holders"]),
             "metadata eviction never returned this backend's credit")
    print(json.dumps(dict(step="budget_handle", funded=funded,
                          metadata_bytes=metadata_bytes,
                          owner_reservations=sum(h["reservations"] for h in owners))), flush=True)

    # The pair is no session setting.
    for statement in ("SET lakehouse.memory_total_kb = '1GB'", "SET lakehouse.memory_execution_reserve = 0.5",
                      "SET LOCAL lakehouse.memory_total_kb = '1GB'"):
        try:
            cur.execute(statement)
        except psycopg2.Error as error:
            assert "cannot be changed" in str(error), error
        else:
            raise AssertionError(f"{statement} was accepted")

    # The reserve applies on reload, as a live target.
    cur.execute("ALTER SYSTEM SET lakehouse.memory_execution_reserve = 0.6")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    document = wait_for(lambda d: d["execution_reserve_bytes"] == int(total * 0.6),
                        "the reserve reload never reached the owner")
    print(json.dumps(dict(step="budget_reserve_reload", reserve=document["execution_reserve_bytes"])), flush=True)

    # A backend killed mid-scan loses its grant within the owner's window.
    # The cap must come from postgresql.conf, not the command line: a
    # command-line setting outranks ALTER SYSTEM and could never be shrunk.
    victim = psycopg2.connect(dbname=db)
    pid = None
    try:
        victim.autocommit = True
        vcur = victim.cursor()
        configure(vcur, True)
        vcur.execute("SET max_parallel_workers_per_gather=0")
        scan(vcur)
        pid = sql_one(vcur, "SELECT pg_backend_pid()")

        def long_scan():
            try:
                vcur.execute("SELECT count(*) FROM events a, events b, events c")
            except psycopg2.Error:
                pass

        worker = threading.Thread(target=long_scan, daemon=True)
        worker.start()
        held = wait_for(lambda d: any(h["pid"] == pid and h["bytes"] > 0 for h in d["holders"]),
                        "the long scan never took credit")

        # A cap below the credit held shows the debt, not a reset: the victim
        # holds only its metadata (data ranges come from the owner), so the
        # cap goes under that. The value is read back after this backend has
        # applied its own reload.
        cur.execute("ALTER SYSTEM SET lakehouse.memory_total_kb = '2kB'")
        cur.execute("SELECT pg_reload_conf()")
        assert cur.fetchone() == (True,)
        cur.execute("SELECT pg_sleep(0.5)")
        shrunk = parse_size(sql_one(cur, "SHOW lakehouse.memory_total_kb"))
        document = wait_for(lambda d: d["total_bytes"] == shrunk, "the smaller cap never reached the owner")
        assert document["debt_bytes"] > 0, document
        print(json.dumps(dict(step="budget_shrink", total=document["total_bytes"],
                              held=document["retention_bytes"] + document["execution_bytes"],
                              debt=document["debt_bytes"])), flush=True)

        assert sql_one(cur, "SELECT pg_terminate_backend(%s)", (pid,))
        worker.join(30)
        wait_for(lambda d: not any(h["pid"] == pid for h in d["holders"]),
                 "the killed backend's credit was never reclaimed")
        # The cap returns to the configuration file's value: the owner's own
        # retained credit is larger than the 2 kB cap by design.
        cur.execute("ALTER SYSTEM RESET lakehouse.memory_total_kb")
        cur.execute("SELECT pg_reload_conf()")
        assert cur.fetchone() == (True,)
        document = wait_for(lambda d: d["total_bytes"] == total and d["debt_bytes"] == 0,
                            "the reset cap or the drained debt never arrived")
        print(json.dumps(dict(step="budget_killed_backend", held=held["records"], debt_after=0)), flush=True)
    finally:
        # A query still running on the victim's thread would block close():
        # end the backend first, from a connection of its own.
        if pid is not None:
            with closing(psycopg2.connect(dbname=db)) as control, control.cursor() as c:
                c.execute("SELECT pg_terminate_backend(%s)", (pid,))
        worker.join(30)
        victim.close()

    # A paused cursor keeps its window and cached metadata across owner
    # replacement. Other sessions may scan before it makes another request.
    with closing(psycopg2.connect(dbname=db)) as paused, paused.cursor() as pcur:
        paused.autocommit = True
        configure(pcur, True)
        pcur.execute("BEGIN; DECLARE rollover CURSOR FOR SELECT * FROM events; FETCH 1 FROM rollover")
        assert pcur.fetchone() is not None
        paused_pid = sql_one(pcur, "SELECT pg_backend_pid()")
        before = wait_for(lambda d: d["execution_bytes"] >= 256 * 1024,
                          "the paused scan never took an execution window")
        old_epoch = before["epoch"]
        before_bytes = next(h["bytes"] for h in before["holders"] if h["pid"] == paused_pid)
        owner_pid = sql_one(cur, "SELECT pid FROM pg_stat_activity WHERE backend_type='lakehouse instance cache'")
        assert sql_one(cur, "SELECT pg_terminate_backend(%s, 5000)", (owner_pid,))
        scan()
        document = wait_for(lambda d: d["epoch"] == old_epoch + 1,
                            "no successor owner carried the table", seconds=30)
        assert not document["recovering"], document
        assert any(h["pid"] == paused_pid and h["bytes"] == before_bytes
                   for h in document["holders"]), document
        # CLOSE refreshes the obsolete receipt destination by itself.
        pcur.execute("CLOSE rollover; COMMIT")
        wait_for(lambda d: d["execution_bytes"] == 0,
                 "closing the paused cursor failed to release to the successor")
        pcur.execute("SET lakehouse.reuse_max_bytes=0")
        wait_for(lambda d: not any(h["pid"] == paused_pid for h in d["holders"]),
                 "evicting the paused backend's metadata left credit")

        # Close can itself start the successor when no other scan has run.
        pcur.execute("BEGIN; DECLARE owner_gap CURSOR FOR SELECT * FROM events; FETCH 1 FROM owner_gap")
        assert pcur.fetchone() is not None
        before_close = wait_for(lambda d: d["execution_bytes"] >= 256 * 1024,
                                "the second cursor never took an execution window")
        owner_pid = sql_one(cur, "SELECT pid FROM pg_stat_activity WHERE backend_type='lakehouse instance cache'")
        assert sql_one(cur, "SELECT pg_terminate_backend(%s, 5000)", (owner_pid,))
        assert memory() is None
        pcur.execute("CLOSE owner_gap; COMMIT")
        document = wait_for(lambda d: d["epoch"] == before_close["epoch"] + 1 and
                                      d["execution_bytes"] == 0,
                            "close with no published owner did not return execution credit")
        assert not any(h["pid"] == paused_pid for h in document["holders"]), document
    cur.execute("ALTER SYSTEM RESET lakehouse.memory_execution_reserve")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    wait_for(lambda d: d["execution_reserve_bytes"] == int(total * 0.25), "the reserve reset never reached the owner")
    print(json.dumps(dict(step="budget_owner_replaced", epoch=memory()["epoch"],
                          carried_bytes=before_bytes)), flush=True)

    # Enabling is a restart: PostgreSQL itself keeps the flag at its start
    # value across a reload.
    cur.execute("ALTER SYSTEM SET lakehouse.memory_budget = off")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    cur.execute("SELECT pg_sleep(0.5)")
    assert sql_one(cur, "SHOW lakehouse.memory_budget") == "on", "a reload disabled the budget"
    cur.execute("ALTER SYSTEM RESET lakehouse.memory_budget")

    # A cap of zero is a live state, not a regime change: the owner applies
    # it on reload and reclaims its own resident data rather than carrying
    # debt. Under it nothing is admitted — not even a read window — so a
    # scan fails with SQLSTATE 53400 (configuration limit exceeded) instead of
    # reading unvalidated, and the refusals are counted.
    cur.execute("ALTER SYSTEM SET lakehouse.memory_total_kb = 0")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    document = wait_for(lambda d: d["total_bytes"] == 0, "the zero cap never reached the owner")
    assert document["debt_bytes"] == 0 and document["records"] == 0, document
    with closing(psycopg2.connect(dbname=db)) as starved:
        starved.autocommit = True
        with starved.cursor() as c:
            configure(c, True)
            c.execute("SET max_parallel_workers_per_gather=0")
            try:
                c.execute(QUERY + "events")
                c.fetchone()
            except psycopg2.Error as error:
                assert error.pgcode == "53400", error
            else:
                raise AssertionError("a scan ran under a zero cap")
    assert memory()["refused"] > 0, "the refusals are counted"
    cur.execute("ALTER SYSTEM RESET lakehouse.memory_total_kb")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    wait_for(lambda d: d["total_bytes"] == total, "the cap never returned")
    print(json.dumps(dict(step="budget_zero_cap", refused=memory()["refused"])), flush=True)

    # The minimum demand window must be booked before any Parquet body
    # read, including the footer. Pin both the error and the absence of I/O.
    cur.execute("ALTER SYSTEM SET lakehouse.memory_total_kb = '128kB'")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    cur.execute("SELECT pg_sleep(0.5)")
    assert parse_size(sql_one(cur, "SHOW lakehouse.memory_total_kb")) == 128 * 1024
    wait_for(lambda d: d["total_bytes"] == 128 * 1024, "the small cap never reached the owner")
    traffic.clear()
    with closing(psycopg2.connect(dbname=db)) as starved:
        starved.autocommit = True
        with starved.cursor() as c:
            configure(c, True)
            c.execute("SET max_parallel_workers_per_gather=0")
            try:
                c.execute(QUERY + "events")
                c.fetchone()
            except psycopg2.Error as error:
                assert error.pgcode == "53400", error
                assert "memory budget exhausted" in str(error), error
            else:
                raise AssertionError("a scan ran under a cap below the minimum read window")
    assert not [path for path, _, n in traffic if n and path.endswith(".parquet")], traffic
    cur.execute("ALTER SYSTEM RESET lakehouse.memory_total_kb")
    cur.execute("SELECT pg_reload_conf()")
    assert cur.fetchone() == (True,)
    wait_for(lambda d: d["total_bytes"] == total, "the cap never returned")
    scan()
    print(json.dumps(dict(step="budget_window_minimum", sqlstate="53400")), flush=True)


def control(cur, traffic, size, files, denied, objects, route, preconditions):
    db = cur.connection.info.dbname
    expected = (size, size * (size-1) // 2, 3)
    configure(cur, True)
    cur.execute("SHOW lakehouse.instance_cache")
    assert cur.fetchone() == ("on",)
    cur.execute("SET parallel_setup_cost=0; SET parallel_tuple_cost=0; SET min_parallel_table_scan_size=0; "
                "SET parallel_leader_participation=off; SET max_parallel_workers_per_gather=2")
    if "--managed" in sys.argv:
        cur.execute(f"""CREATE TABLE managed (score bigint,label text) USING lakehouse WITH (write_mode='cow');
                        SELECT lakehouse.attach_table('managed','{db}.events','catalog')""")

    # Compare like projections and scan geometry. A post-race read has
    # no single isolated reference transfer.
    cold_bytes = {}

    def record(step, warm, parallel, delta, server=None, probe_bytes=1, cursor=None):
        data = [(path,n) for path, part, n in traffic if part and path.endswith(".parquet")]
        probes = sum(n == probe_bytes for _, n in data)
        total = sum(n for _, n in data)
        print(json.dumps(dict(step=step, ranges=len(data), probes=probes, data_bytes=total, delivery=delta,
                              memory=memory(cursor or cur))), flush=True)
        assert len(set(p for p, _ in data)) == files
        served = delta["memory_bytes"] + delta["disk_bytes"]
        # Even a cold scan can serve overlapping requests from earlier
        # reads in that same scan. Count logical delivery on both sides.
        demand = total - probes * probe_bytes + served + delta["handle_bytes"]
        assert delta["validation_probes"] == delta["validated_objects"] == probes, (step, delta)
        if server is not None:
            assert (server["range_gets"], server["range_bytes"]) == (len(data), total), server
        if warm:
            if "--pressure-no-disk" in sys.argv:
                assert total > files and delta["disk_bytes"] == 0
            else:
                assert len(data) == probes == files and total == files * probe_bytes and served > 0
            if parallel in cold_bytes:
                assert demand == cold_bytes[parallel], (step, delta, total)
        else:
            assert probes == 0 and total > files
            cold_bytes[parallel] = demand
        return data[0][0], delta

    def run(cursor, step, table="events", warm=True, parallel=False, probe_bytes=1):
        before = delivery(cursor, True)
        traffic.clear()
        if parallel:
            cursor.execute("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
                           "CREATE TEMP TABLE answer AS " + QUERY + table)
            plan = "\n".join(row[0] for row in cursor)
            assert "Workers Launched: 2" in plan, plan
            cursor.execute("SELECT * FROM answer")
        else:
            cursor.execute(QUERY + table)
        assert tuple(map(int,cursor.fetchone())) == expected
        if parallel:
            cursor.execute("DROP TABLE answer")
        after = delivery(cursor, True)
        delta = {k: after[k] - before[k] for k in after if k != "version"}
        return record(step, warm, parallel, delta, probe_bytes=probe_bytes, cursor=cursor)

    if "--no-owner" in sys.argv:
        cur.execute("SET max_parallel_workers_per_gather=0")
        run(cur, "no_owner", warm=False)
        run(cur, "no_private_fallback", warm=False)
        cur.execute("SELECT count(*) FROM pg_stat_activity WHERE backend_type='lakehouse instance cache'")
        assert cur.fetchone() == (0,)
        return
    if "--race" in sys.argv:
        # Independent connections race on a previously untouched inventory.
        # No claim of single-flight across distinct grants.
        def fill(_):
            with closing(psycopg2.connect(dbname=db)) as conn:
                conn.autocommit=True
                with conn.cursor() as client:
                    configure(client,True)
                    client.execute(QUERY+"events")
                    assert tuple(map(int,client.fetchone())) == expected
        traffic.clear()
        with ThreadPoolExecutor(max_workers=4) as group:
            list(group.map(fill,range(4)))
        data=[n for p,part,n in traffic if part and p.endswith(".parquet")]
        print(json.dumps(dict(step="cold_race", clients=4, requests=len(data),data_bytes=sum(data))))
        path, _ = run(cur, "workers_after_race", parallel=True)
    else:
        path, _ = run(cur, "workers_fill", warm=False, parallel=True)
    run(cur, "new_workers", parallel=True)
    if "--pressure-no-disk" not in sys.argv:
        # On this fixture every file exceeds 2 KiB. Forwarding the policy
        # to workers changes validation bytes only, never logical demand.
        cur.execute("SHOW lakehouse.range_validation_prefix")
        assert cur.fetchone() == ("off",)
        cur.execute("BEGIN; SET LOCAL lakehouse.range_validation_prefix=on")
        run(cur, "worker_prefix", parallel=True, probe_bytes=2048)
        cur.execute("ROLLBACK")
        run(cur, "worker_prefix_rollback", parallel=True)
    with closing(psycopg2.connect(dbname=db)) as other:
        other.autocommit = True
        with other.cursor() as second:
            configure(second, True)
            if "--managed" in sys.argv:
                second.execute("SELECT lakehouse.request_stats_reset()")
            _, serial = run(second, "second_connection")
            if "--managed" in sys.argv:
                second.execute("SELECT lakehouse.request_stats()->'delivery_v1'")
                stats = second.fetchone()[0]
                assert stats == dict(serial, version=1), (stats, serial)
                before_reset = delivery(second, False)
                second.execute("SELECT lakehouse.request_stats_reset()")
                second.execute("SELECT lakehouse.request_stats()->'delivery_v1'")
                assert all(v == 0 for k, v in second.fetchone()[0].items() if k != "version")
                assert delivery(second, False) == before_reset
                _, usual = run(second, "managed_from_fdw", "managed")
                if "--pressure-no-disk" not in sys.argv:
                    second.execute("SET lakehouse.range_validation_prefix=on")
                    _, prefix = run(second, "managed_prefix", "managed", probe_bytes=2048)
                    second.execute("RESET lakehouse.range_validation_prefix")
                    # Both serial scans transferred only validation bytes.
                    # There is no serial cold reference until session_bypass.
                    delivered = ("memory_bytes", "disk_bytes", "handle_bytes")
                    assert sum(usual[k] for k in delivered) == sum(prefix[k] for k in delivered), (usual, prefix)
                # Exercise the real sweep adapter, including a fresh connection.
                from tpcds_sweep import Arm
                enabled = "--pressure-no-disk" not in sys.argv
                arm = Arm("probe|lakehouse.stats_source=recorded|max_parallel_workers_per_gather=0"
                          + ("|lakehouse.range_validation_prefix=on" if enabled else ""))
                try:
                    arm.open(f"dbname={db}")
                    expected_setting = "on" if enabled else "off"
                    assert arm.settings["lakehouse.range_validation_prefix"][0] == expected_setting
                    arm.reset()
                    traffic.clear()
                    arm.cur.execute(QUERY + "events")
                    assert tuple(map(int, arm.cur.fetchone())) == expected
                    _, server, _, delta = arm.ledgers()
                    record("sweep", True, False, delta, server, cursor=arm.cur,
                           probe_bytes=2048 if enabled else 1)
                finally:
                    arm.close()
            denied.add(path)
            try:
                second.execute(QUERY + "events")
            except psycopg2.Error as e:
                assert "denied" in str(e).lower(), e
            else:
                raise AssertionError("warm read ignored revocation")
            finally:
                denied.clear()
            second.execute("SET lakehouse.range_cache_memory_kb=0")
            run(second, "session_bypass", warm=False)
            run(cur, "owner_survives_bypass", parallel=True)
    cur.execute("SET max_parallel_workers_per_gather=0")
    cur.execute("DROP USER MAPPING FOR CURRENT_USER SERVER catalog")
    cur.execute("CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS "
                "(s3_access_key 'fixture', s3_secret_key 'fixture-secret')")
    run(cur, "mapping_recreated", warm=False)
    run(cur, "mapping_repeat")
    memory_control(db, cur, run, memory)
    cur.execute("SELECT count(*) FROM pg_stat_activity WHERE backend_type='lakehouse instance cache'")
    assert cur.fetchone() == (1,)
    if "--cost" in sys.argv:
        benchmark(db, traffic, expected)


def benchmark(db, traffic, expected):
    def execute(conn):
        with conn.cursor() as cur:
            cur.execute(QUERY + "events")
            assert tuple(map(int,cur.fetchone())) == expected
    for clients in (1,4):
        # RULES §10: three timed repeats per arm; the first arm alternates
        # with the client count (private first at one client, shared at four).
        for shared in ((False, True) if clients == 1 else (True, False)):
            pool = [psycopg2.connect(dbname=db) for _ in range(clients)]
            try:
                for conn in pool:
                    conn.autocommit=True
                    with conn.cursor() as cur:
                        configure(cur,shared)
                with ThreadPoolExecutor(max_workers=clients) as threads:
                    for i in range(3):  # RULES §10: at most three timed repeats
                        traffic.clear()
                        start=perf_counter_ns()
                        list(threads.map(execute,pool))
                        ms=(perf_counter_ns()-start)/1e6
                        data=[n for p,part,n in traffic if part and p.endswith(".parquet")]
                        print(json.dumps(dict(clients=clients,shared=shared,repeat=i,ms=round(ms,2),
                                              requests=len(data),data_bytes=sum(data))),flush=True)
            finally:
                for conn in pool:
                    conn.close()


if __name__ == "__main__":
    if not __debug__ or not os.environ.get("PGHOST","").startswith("/"):
        raise SystemExit("Use an isolated Linux cluster on a local socket with assertions enabled.")
    global SERVER_LOG, RESTART_FIXTURE
    SERVER_LOG = sys.argv[sys.argv.index("--server-log") + 1] if "--server-log" in sys.argv else None
    RESTART_FIXTURE = sys.argv[sys.argv.index("--restart-fixture") + 1] if "--restart-fixture" in sys.argv else None
    name="reuse_"+uuid4().hex
    subprocess.run(["createdb",name],check=True)
    try:
        with TemporaryDirectory() as tmp:
            if "--identity" in sys.argv:
                fixture.probe(name,Path(tmp),False,False,control=identity_control)
            elif "--mounts" in sys.argv:
                fixture.probe(name,Path(tmp),False,False,control=mounts_control)
            elif "--cursor" in sys.argv:
                fixture.probe(name,Path(tmp),False,False,control=cursor_control,materialize=one_file)
            elif "--budget" in sys.argv:
                fixture.probe(name,Path(tmp),False,False,control=budget_control)
            else:
                fixture.probe(name,Path(tmp),"--large" in sys.argv,False,control=control)
    finally:
        subprocess.run(["dropdb",name],check=True)
