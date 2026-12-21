"""Two sessions, overlapping portals and a blocked exit with real PG admission."""
import argparse
from contextlib import closing, contextmanager
from pathlib import Path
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
                       f"shared_preload_libraries='{module}'\nlakehouse.scan_helper_server_limit=5\n")
        ctl = [bindir / "pg_ctl", "-D", data, "-w"]
        subprocess.run(ctl + ["-l", log, "start"], check=True, stdout=subprocess.DEVNULL)
        try:
            yield dict(host=tmp, port=5432, user="postgres", dbname="postgres",
                       options="-c statement_timeout=5000"), data / "hold_join", log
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


def check(bindir, module):
    with cluster(bindir, module) as (params, hold, log), \
            closing(psycopg2.connect(**params)) as first, first.cursor() as a, \
            closing(psycopg2.connect(**params)) as second, second.cursor() as b:
        a.execute("CREATE FUNCTION probe_helpers(int, boolean, boolean) RETURNS int "
                  "AS %s, 'probe_helpers' LANGUAGE C STRICT PARALLEL SAFE", (str(module),))
        a.execute("CREATE FUNCTION probe_release() RETURNS boolean "
                  "AS %s, 'probe_release' LANGUAGE C", (str(module),))
        a.execute("CREATE FUNCTION probe_workers() RETURNS int "
                  "AS %s, 'probe_workers' LANGUAGE C", (str(module),))
        first.commit()
        expect(a, "(5,16,postmaster)", "SELECT ROW(setting, boot_val, context)::text "
               "FROM pg_settings WHERE name='lakehouse.scan_helper_server_limit'")
        expect(a, 0)
        for cur in (a, b):
            cur.execute("SET lakehouse.scan_helpers = 10")
        expect(a, 3)
        expect(a, 3, "SELECT probe_workers()")
        a.execute("SET max_parallel_workers_per_gather = 1")
        expect(a, 1, "SELECT probe_workers()")
        expect(a, 3)
        a.execute("RESET max_parallel_workers_per_gather")
        expect(a, 0, "SELECT probe_helpers(0, false, false)")
        expect(a, 0, "SELECT probe_helpers(10, true, false)")
        expect(a, True, "SELECT probe_release()")
        a.execute("SET lakehouse.scan_helpers = 1")
        expect(a, 1)
        a.execute("SET lakehouse.scan_helpers = 10; SET lakehouse.scan_parallelism = 1")
        expect(a, 0)
        a.execute("SET lakehouse.scan_parallelism = 0; SET max_parallel_workers_per_gather = 0")
        expect(a, 0)
        expect(a, 0, "SELECT probe_workers()")
        a.execute("RESET max_parallel_workers_per_gather")
        expect(a, 5)
        for cpus, expected in [(1, 0), (2, 0), (3, 1), (6, 4)]:
            a.execute(f"SET fixture.cpus = {cpus}")
            expect(a, expected)
            expect(a, expected, "SELECT probe_workers()")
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
