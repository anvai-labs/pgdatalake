"""Two sessions, overlapping portals and a blocked exit with real PG admission."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import os
from pathlib import Path
import signal
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep

import psycopg2


@contextmanager
def cluster(bindir, module):
    with TemporaryDirectory() as tmp:
        data = Path(tmp) / "data"
        log = Path(tmp) / "server.log"
        subprocess.run([bindir / "initdb", "-D", data, "-A", "trust", "-U", "postgres",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        with (data / "postgresql.conf").open("a") as conf:
            conf.write(f"\nlisten_addresses=''\nunix_socket_directories='{tmp}'\n"
                       f"shared_preload_libraries='{module}'\nlakehouse.scan_helper_server_limit=5\nlakehouse.file_open_server_limit=2\n")
        ctl = [bindir / "pg_ctl", "-D", data, "-w"]
        subprocess.run(ctl + ["-l", log, "start"], check=True, stdout=subprocess.DEVNULL)
        try:
            yield dict(host=tmp, port=5432, user="postgres", dbname="postgres",
                       options="-c statement_timeout=5000 -c lakehouse.scan_parallelism=3"), data / "hold_join", log
        finally:
            subprocess.run(ctl + ["-m", "fast", "stop"], check=True, stdout=subprocess.DEVNULL)


def value(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def expect(cur, n, sql="SELECT probe_helpers(10, false, false)"):
    actual = value(cur, sql)
    assert actual == n, (sql, actual, n)


def acquire(cur, name, expected, files=10):
    cur.execute(f"DECLARE {name} NO SCROLL CURSOR FOR "
                f"SELECT probe_helpers({files}, false, false) FROM generate_series(1, 2)")
    expect(cur, expected, f"FETCH 1 FROM {name}")


def wait_until(condition):
    deadline = monotonic() + 5
    while not condition():
        assert monotonic() < deadline, "timed out waiting for backend"
        sleep(0.01)


def check_more_opens(params, a, b, pid, log):
    """During an open a backend adds a free permit, but never overtakes one that waits."""
    for cur in (a, b):
        cur.connection.rollback()
        cur.execute("SET LOCAL lakehouse.scan_helpers = 1")
    expect(a, 2, "SELECT probe_opens(4)")
    expect(b, 2, "SELECT probe_opens(4)")
    expect(a, 1, "SELECT probe_opens(6)")
    expect(a, 2, "SELECT probe_opens(7)")   # lakehouse.file_open_server_limit
    with closing(psycopg2.connect(**params)) as third, third.cursor() as c, \
            closing(psycopg2.connect(**params)) as monitor, monitor.cursor() as m, \
            ThreadPoolExecutor(max_workers=3) as threads:
        monitor.autocommit = True
        c.execute("SET LOCAL lakehouse.scan_helpers = 1")
        pids = [cur.connection.get_backend_pid() for cur in (b, c)]

        def holding(who):
            return log.read_text().count(f"fixture holding 1 opens for {who}\n")

        def stopped(who):
            return Path(f"/proc/{who}/stat").read_text().rpartition(")")[2].split()[0] == "T"

        def cancel(who, pending):
            expect(m, True, f"SELECT pg_cancel_backend({who})")
            try:
                pending.result(timeout=5)
                raise AssertionError("open did not observe cancellation")
            except psycopg2.errors.QueryCanceled:
                pass

        keep_asking = log.parent / "data" / "hold_asking"
        keep_asking.touch()
        first = threads.submit(value, c, "SELECT probe_opens(2)")
        wait_until(lambda: holding(pids[1]) == 1)
        asking = threads.submit(value, a, "SELECT probe_opens(5)")
        wait_until(lambda: f"fixture asking for more opens for {pid}\n" in log.read_text())
        waiting = threads.submit(value, b, "SELECT probe_opens(2)")
        wait_until(lambda: value(m, "SELECT count(*) FROM pg_stat_activity "
                                 f"WHERE pid={pids[0]} "
                                 "AND wait_event='LakehouseFileOpen'") == 1)
        # While one waits, the first may not use a finished open's permit again.
        # Wait for that: the queue is gone as soon as a permit is free, and the
        # first may get no processor time until then.
        wait_until(lambda: f"fixture refused a permit at hand for {pid}\n" in log.read_text())
        # The freed permit goes to the queue, although the first keeps asking.
        # Stop the waiting backend, or it may take the permit before the first
        # asks again. The first asks at least once after the file is gone.
        # If this driver is killed here, its cluster is left with a stopped
        # backend: send that one SIGCONT, or a fast shutdown never ends.
        os.kill(pids[0], signal.SIGSTOP)
        try:
            wait_until(lambda: stopped(pids[0]))
            cancel(pids[1], first)
            keep_asking.unlink()
            assert asking.result(timeout=5) == 1, "a waiting backend was overtaken"
        finally:
            os.kill(pids[0], signal.SIGCONT)
        wait_until(lambda: holding(pids[0]) == 1)
        cancel(pids[0], waiting)
        third.rollback()
    b.connection.rollback()
    a.connection.rollback()


def check_opens(params, a, b, pid, log):
    for cur in (a, b):
        cur.execute("SET LOCAL lakehouse.scan_helpers = 1")
    expect(a, 1, "SELECT probe_opens(1)")
    # Three helpers open together up to the server limit of two, at the
    # default file_open_concurrency of one: that setting widens one reader.
    expect(a, "1", "SELECT current_setting('lakehouse.file_open_concurrency')")
    for cur in (a, b):
        cur.execute("SET lakehouse.scan_helpers = 3")
    a.execute("DECLARE wave CURSOR FOR SELECT probe_opens(1) FROM generate_series(1,2)")
    expect(a, 2, "FETCH 1 FROM wave")
    expect(b, 2, "SELECT probe_opens(1)")
    a.execute("CLOSE wave")
    expect(a, -2, "SELECT probe_opens(3)")
    expect(b, 2, "SELECT probe_opens(1)")

    with closing(psycopg2.connect(**params)) as monitor, monitor.cursor() as m, \
            ThreadPoolExecutor(max_workers=2) as threads:
        monitor.autocommit = True
        pending = threads.submit(value, a, "SELECT probe_opens(2)")
        wait_until(lambda: f"fixture holding 2 opens for {pid}" in log.read_text())
        serial_pid = b.connection.get_backend_pid()
        serial = threads.submit(value, b, "SELECT probe_opens(0)")
        wait_until(lambda: value(m, "SELECT count(*) FROM pg_stat_activity "
                                 f"WHERE pid={serial_pid} "
                                 "AND wait_event='LakehouseFileOpen'") == 1)
        expect(m, True, f"SELECT pg_cancel_backend({pid})")
        try:
            pending.result(timeout=5)
            raise AssertionError("open did not observe cancellation")
        except psycopg2.errors.QueryCanceled:
            a.connection.rollback()
        assert serial.result(timeout=5) == 1
        expect(b, 2, "SELECT probe_opens(1)")

        # A helped scan queues for the same permits, and counts the wait.
        held = log.read_text().count("fixture holding 2 opens for")
        a.execute("SET lakehouse.scan_helpers = 3")
        pending = threads.submit(value, a, "SELECT probe_opens(2)")
        wait_until(lambda: log.read_text().count("fixture holding 2 opens for") > held)
        helped = threads.submit(value, b, "SELECT probe_opens(1)")
        wait_until(lambda: value(m, "SELECT count(*) FROM pg_stat_activity "
                                 f"WHERE pid={serial_pid} "
                                 "AND wait_event='LakehouseFileOpen'") == 1)
        sleep(0.1)
        expect(m, True, f"SELECT pg_cancel_backend({pid})")
        try:
            pending.result(timeout=5)
            raise AssertionError("open did not observe cancellation")
        except psycopg2.errors.QueryCanceled:
            a.connection.rollback()
        assert helped.result(timeout=5) == 2

        a.execute("SET LOCAL lakehouse.scan_helpers = 1")
        pending = threads.submit(value, a, "SELECT probe_finish(true)")
        wait_until(lambda: f"fixture awaiting EOF cancellation for {pid}" in log.read_text())
        expect(m, True, f"SELECT pg_cancel_backend({pid})")
        try:
            pending.result(timeout=5)
            raise AssertionError("cancelled helper EOF returned normally")
        except psycopg2.errors.QueryCanceled:
            a.connection.rollback()


def check(bindir, module):
    with cluster(bindir, module) as (params, hold, log), \
            closing(psycopg2.connect(**params)) as first, first.cursor() as a, \
            closing(psycopg2.connect(**params)) as second, second.cursor() as b:
        a.execute("CREATE FUNCTION probe_helpers(int, boolean, boolean) RETURNS int "
                  "AS %s, 'probe_helpers' LANGUAGE C STRICT PARALLEL SAFE", (str(module),))
        a.execute("CREATE FUNCTION probe_start() RETURNS boolean "
                  "AS %s, 'probe_start' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_release() RETURNS boolean "
                  "AS %s, 'probe_release' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_workers() RETURNS int "
                  "AS %s, 'probe_workers' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_opens(int) RETURNS int "
                  "AS %s, 'probe_opens' LANGUAGE C STRICT", (str(module),))
        a.execute("CREATE FUNCTION probe_revoke() RETURNS boolean "
                  "AS %s, 'probe_revoke' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_rescan() RETURNS boolean "
                  "AS %s, 'probe_rescan' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_finish(boolean) RETURNS boolean "
                  "AS %s, 'probe_finish' LANGUAGE C STRICT", (str(module),))
        a.execute("CREATE FUNCTION probe_plan(boolean, boolean) RETURNS int "
                  "AS %s, 'probe_plan' LANGUAGE C STRICT", (str(module),))
        first.commit()
        # Helpers alone decode, so they may be as many as leader and workers.
        a.execute("SET lakehouse.scan_helpers = 10; SET lakehouse.scan_parallelism = 4")
        expect(a, 4)
        expect(a, 3, "SELECT probe_workers()")
        a.execute("RESET lakehouse.scan_helpers; RESET lakehouse.scan_parallelism")
        first.commit()
        check_more_opens(params, a, b, first.get_backend_pid(), log)
        check_opens(params, a, b, first.get_backend_pid(), log)
        expect(a, "(5,16,postmaster)", "SELECT ROW(setting, boot_val, context)::text "
               "FROM pg_settings WHERE name='lakehouse.scan_helper_server_limit'")
        expect(a, 0)
        for cur in (a, b):
            cur.execute("SET lakehouse.scan_helpers = 10")
        expect(a, 3)
        expect(a, 2, "SELECT probe_workers()")
        a.execute("SET max_parallel_workers_per_gather = 1")
        expect(a, 1, "SELECT probe_workers()")
        expect(a, 3)
        a.execute("RESET max_parallel_workers_per_gather")
        expect(a, 0, "SELECT probe_helpers(0, false, false)")
        expect(a, 0, "SELECT probe_helpers(10, true, false)")
        expect(a, 0, "SELECT probe_plan(true, false)")
        expect(a, 0, "SELECT probe_plan(false, true)")
        expect(a, 0, "SELECT probe_plan(true, true)")
        expect(a, 1, "SELECT probe_plan(false, false)")
        expect(a, True, "SELECT probe_start()")
        expect(a, True, "SELECT probe_release()")
        expect(a, True, "SELECT probe_revoke()")
        expect(b, 2, "SELECT probe_opens(1)")
        acquire(a, "independent", 2, 2)
        expect(a, True, "SELECT probe_rescan()")
        expect(a, 1)
        expect(a, True, "SELECT probe_finish(false)")
        expect(a, 1)
        a.execute("CLOSE independent")
        expect(a, 3)
        a.execute("SET lakehouse.scan_helpers = 1")
        expect(a, 1)
        a.execute("SET lakehouse.scan_helpers = 10; SET lakehouse.scan_parallelism = 1")
        expect(a, 0)
        a.execute("SET lakehouse.scan_parallelism = 0; SET max_parallel_workers_per_gather = 0")
        expect(a, 0)
        expect(a, 0, "SELECT probe_workers()")
        a.execute("RESET max_parallel_workers_per_gather")
        expect(a, 5)
        for cpus, expected in [(1, 0), (2, 0), (3, 2), (6, 5)]:
            a.execute(f"SET fixture.cpus = {cpus}")
            expect(a, expected)
            expect(a, max(0, expected - 1), "SELECT probe_workers()")
        a.execute("RESET fixture.cpus; RESET lakehouse.scan_parallelism")
        a.execute("SET debug_parallel_query = on")
        query = "SELECT probe_helpers(10, false, false)"
        plan = value(a, "EXPLAIN (ANALYZE, FORMAT JSON) " + query)[0]["Plan"]
        assert plan["Node Type"] == "Gather" and plan["Workers Launched"] == 1, plan
        expect(a, 0, query)
        a.execute("RESET debug_parallel_query")
        expect(a, 3)

        acquire(a, "a1", 2, 2)
        acquire(a, "a2", 1)
        expect(a, 0)
        acquire(b, "b1", 2)
        b.execute("SET lakehouse.scan_parallelism = 0")
        expect(b, 0)
        a.execute("CLOSE a1")
        expect(b, 2)
        a.execute("CLOSE a2")
        expect(b, 3)
        b.execute("CLOSE b1")

        # An aborted statement must not strand the portal's grant.
        acquire(a, "aborted", 3)
        a.execute("SET LOCAL statement_timeout = '50ms'")
        try:
            a.execute("SELECT pg_sleep(5)")
            raise AssertionError("timeout did not fire")
        except psycopg2.errors.QueryCanceled:
            first.rollback()
        expect(b, 5)

        # Deliberately skip normal cleanup by using TopMemoryContext.
        a.execute("SET lakehouse.scan_helpers = 10")
        expect(a, 2, "SELECT probe_helpers(2, false, true)")
        expect(a, 1, "SELECT probe_helpers(2, false, true)")
        pid = first.get_backend_pid()
        hold.touch()
        try:
            expect(b, True, f"SELECT pg_terminate_backend({pid})")
            wait_until(lambda: f"fixture joining scan helpers for {pid}" in log.read_text())
            expect(b, 2)
        finally:
            hold.unlink()
        wait_until(lambda: value(b, "SELECT probe_helpers(10, false, false)") == 5)

        # If Rust cannot confirm shutdown, the host must not reuse the permits.
        with closing(psycopg2.connect(**params)) as lost, lost.cursor() as c:
            c.execute("SET lakehouse.scan_helpers = 10; SET fixture.fail_join = on")
            lost.commit()
            expect(c, 3, "SELECT probe_helpers(10, false, true)")
            expect(b, True, f"SELECT pg_terminate_backend({lost.get_backend_pid()}, 3000)")
            expect(b, 2)
        print("scan helper admission and teardown passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    args = parser.parse_args()
    check(args.bindir.resolve(), args.module.resolve())
