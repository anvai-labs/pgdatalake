"""Crash the server at each step of a rewrite's publication, then retry it.

Runs clusters of its own, with the PostgreSQL programs on PATH, against the
Lakekeeper/SeaweedFS smoke stack. Gateways in front of the catalog and the
store hold a reply, so each crash happens at a known request. The product has
no fault points for this. Without arguments, four clusters share the cases.
With arguments, one cluster runs the named cases.
"""
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import threading
import time

import pyarrow.fs as fs

sort = runpy.run_path(str(Path(__file__).with_name("sort-rewrite-check.py")))
sql, refuse, objects, remote, head, version, multiset, insert, table_rows = (sort[k] for k in (
    "sql", "refuse", "objects", "remote", "head", "version", "multiset", "insert", "table_rows"))
CATALOG, STORE, WAIT = 8181, 9000, 60
FILES = [[(n * 7 % 10, n, f"{f}-{n}") for n in range(f, 60, 3)] for f in range(3)]
EXPECTED = multiset(row for part in FILES for row in part)
COLUMNS = "(scope bigint, seq integer, note text)"


class Server:
    def __init__(self, root):
        self.root = root
        subprocess.run(["initdb", "-D", f"{root}/data", "-A", "trust", "-U", "postgres", "--no-locale"],
                       check=True, stdout=subprocess.DEVNULL)
        os.environ.update(PGHOST=root, PGPORT="52610", PGUSER="postgres", PGDATABASE="postgres")
        self.start()

    def control(self, *args):
        subprocess.run(["pg_ctl", "-D", f"{self.root}/data", "-w", *args], check=True, stdout=subprocess.DEVNULL)

    def start(self):
        self.control("-l", f"{self.root}/server.log", "-o",
                     f"-k {self.root} -p 52610 -c listen_addresses='' -c shared_preload_libraries=lakehouse "
                     "-c lakehouse.publisher_enabled=off", "start")

    def crash(self):
        """Every process ends at once, without a checkpoint. The start replays the WAL."""
        self.control("-m", "immediate", "stop")
        log = Path(self.root, "server.log")
        seen = log.stat().st_size
        self.start()
        assert b"was not properly shut down" in log.read_bytes()[seen:]


class Steps:
    """Counts the requests from the first upload on, and holds one of them."""

    def __init__(self, hold=None, commit_unsent=False):
        self.hold, self.commit_unsent = hold, commit_unsent
        self.lock, self.seen = threading.Lock(), []
        self.reached, self.release = threading.Event(), threading.Event()
        self.late = None

    def handle(self, what, upload, commit, forward):
        with self.lock:
            if not (self.seen or upload):
                return forward()
            self.seen.append(what)
            chosen = len(self.seen) == self.hold or (commit and self.commit_unsent)
        if not chosen:
            return forward()
        if self.commit_unsent:
            self.late = forward
            reply = None
        else:
            reply = forward()
        self.reached.set()
        self.release.wait(WAIT)
        return reply


@contextmanager
def gateway(port, steps):
    """Forwards to `port`. The Host header stays, since the store's signature covers it."""
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def serve(self):
            assert "chunked" not in self.headers.get("Transfer-Encoding", "")
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            method, path, headers = self.command, self.path, dict(self.headers)
            headers["Connection"] = "close"

            def forward():
                upstream = http.client.HTTPConnection("127.0.0.1", port, timeout=WAIT)
                try:
                    upstream.request(method, path, body or None, headers)
                    reply = upstream.getresponse()
                    return reply.status, reply.getheaders(), reply.read()
                finally:
                    upstream.close()
            commit = port == CATALOG and method == "POST" and "/tables/" in path
            upload = port == STORE and method in ("PUT", "POST")
            what = "commit" if commit else f"{'store' if port == STORE else 'catalog'} {method}"
            reply = steps.handle(what, upload, commit, forward)
            if reply is None:
                return
            status, fields, data = reply
            try:
                self.send_response_only(status)
                for name, value in fields:
                    if name.lower() not in ("connection", "transfer-encoding", "content-length"):
                        self.send_header(name, value)
                length = dict((n.lower(), v) for n, v in fields).get("content-length", len(data))
                self.send_header("Content-Length", str(length if method == "HEAD" else len(data)))
                self.end_headers()
                self.wfile.write(data)
            except OSError:
                pass    # the crashed server no longer listens

        do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = serve

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, args=(0.02,))
        worker.start()
        try:
            yield server.server_port
        finally:
            steps.release.set()
            server.shutdown()
            worker.join()


def point_at(db, catalog_port, store_port):
    sql(db, f"""ALTER SERVER fixture OPTIONS (SET endpoint 'http://127.0.0.1:{catalog_port}/catalog',
                                              SET s3_endpoint 'http://127.0.0.1:{store_port}')""")


class Table:
    def __init__(self, db, name, path, managed, strategy, s3):
        self.db, self.name, self.path, self.managed, self.s3 = db, name, path, managed, s3
        if managed:
            sql(db, f"""CREATE TABLE {name}{COLUMNS} USING lakehouse WITH (write_mode=staged);
                SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'fixture')""")
        else:
            sql(db, f"""CREATE FOREIGN TABLE {name}{COLUMNS}
                SERVER fixture OPTIONS (table '{db}.{name}', writable 'true')""")
        for part in FILES:
            sql(db, insert(name, part) + (f"SELECT lakehouse.publish_staged('{name}');" if managed else ""))
        md = head(path)
        self.pin, self.location = md["current-snapshot-id"], md["location"]
        self.start = version(path)
        self.stored = objects(s3, self.location)
        sql(db, f"""CREATE FOREIGN TABLE {name}_old{COLUMNS}
            SERVER fixture OPTIONS (table '{db}.{name}', snapshot_id '{self.pin}')""")
        self.call = (f"SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}', {self.pin}, "
                     f"strategy => '{strategy}', dry_run => false) AS r;")

    def base(self):
        return int(sql(self.db, f"""SELECT base_snapshot_id FROM lakehouse.managed_tables
                                    WHERE relid = '{self.name}'::regclass"""))

    def readable(self):
        """The rows are all there, now and at the pin, and no old file has gone."""
        assert table_rows(self.db, self.name) == EXPECTED and table_rows(self.db, self.name + "_old") == EXPECTED
        assert self.stored.items() <= objects(self.s3, self.location).items()

    def landed(self):
        return head(self.path)["current-snapshot-id"] != self.pin

    def recover(self, landed, base_moved=False):
        """The identical call ends in one child, whatever the crash left behind."""
        assert self.landed() == landed
        self.readable()
        if self.managed:
            assert (self.base() != self.pin) == base_moved
        child, installed = head(self.path)["current-snapshot-id"], version(self.path)
        assert landed or installed == self.start
        before = objects(self.s3, self.location)
        done = json.loads(sql(self.db, self.call))
        assert done["status"] == ("replayed" if landed else "replaced"), done
        md = head(self.path)
        if landed:
            assert done["new_snapshot"] == child and version(self.path) == installed
            assert objects(self.s3, self.location) == before
        assert md["current-snapshot-id"] == done["new_snapshot"]
        children = [s for s in md["snapshots"] if s.get("parent-snapshot-id") == self.pin]
        assert len(children) == 1 and children[0]["summary"]["operation"] == "replace", children
        assert not self.managed or self.base() == done["new_snapshot"]
        self.readable()
        assert json.loads(sql(self.db, self.call)) == dict(done, status="replayed")
        return done


@contextmanager
def calling(table):
    """The rewrite in a client of its own. A check that fails ends the client, whose call may never return."""
    with subprocess.Popen(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", table.db, "-c", table.call],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as client:
        try:
            yield client
        except BaseException:
            client.kill()
            raise


def crash_during(server, table, steps):
    """Start the rewrite and crash at the held request. False: it ended before that."""
    with gateway(CATALOG, steps) as catalog_port, gateway(STORE, steps) as store_port:
        point_at(table.db, catalog_port, store_port)
        with calling(table) as client:
            limit = time.monotonic() + WAIT
            while not steps.reached.wait(0.02) and client.poll() is None:
                assert time.monotonic() < limit, steps.seen
            reached = steps.reached.is_set()
            if reached:
                server.crash()
            out, err = client.communicate(timeout=WAIT)
        steps.release.set()
    point_at(table.db, CATALOG, STORE)
    assert (client.returncode != 0 and not out) if reached else client.returncode == 0, (out, err)
    return reached


def check_each_request(server, db, tables, s3, managed, strategy):
    """A crash after each request that follows the first upload."""
    log, k = [], 0
    while True:
        k += 1
        name = f"{'managed' if managed else 'foreign'}_{strategy}_{k}"
        with remote(tables, name) as path:
            table, steps = Table(db, name, path, managed, strategy, s3), Steps(hold=k)
            if not crash_during(server, table, steps):
                assert table.landed() and len(steps.seen) < k, steps.seen
                break
            what, landed = steps.seen[k - 1], table.landed()
            table.recover(landed)
            log.append((what, landed))
    requests, states = zip(*log)
    # All uploads precede the one commit, and only it moves the table.
    at = requests.index("commit")
    assert requests.count("commit") == 1 and "store PUT" in requests[:at], requests
    assert not any(w in ("store PUT", "store POST") for w in requests[at:]), requests
    assert states == (False,) * at + (True,) * (len(log) - at), log
    assert len(log) > at + 1, "no crash between the commit and the end"
    print(f"{'managed' if managed else 'foreign'} {strategy}: {len(log)} crashes, "
          f"{at} before the commit, {len(log) - at} after it", flush=True)


def check_late_commit(server, db, tables, s3, managed):
    """The commit of the crashed call arrives when the retry has already replaced the files."""
    name = f"late_{'managed' if managed else 'foreign'}"
    with remote(tables, name) as path:
        table, steps = Table(db, name, path, managed, "sort", s3), Steps(commit_unsent=True)
        assert crash_during(server, table, steps)
        done = table.recover(False)
        installed = version(path)
        status, _, _ = steps.late()
        assert status == 409, status
        assert version(path) == installed and head(path)["current-snapshot-id"] == done["new_snapshot"]
        table.readable()


class Overtaken(Steps):
    """Delivers the commit of the crashed call just before the commit of the retry."""
    def __init__(self, late):
        super().__init__()
        self.deliver, self.statuses = late, []

    def handle(self, what, upload, commit, forward):
        if not commit:
            return forward()
        self.statuses.append(self.deliver()[0])
        reply = forward()
        self.statuses.append(reply[0])
        return reply


def check_overtaken_retry(server, db, tables, s3, managed):
    """The commit of the crashed call arrives while the retry runs. The retry fails, and the next call replays."""
    name = f"overtaken_{'managed' if managed else 'foreign'}"
    with remote(tables, name) as path:
        table, steps = Table(db, name, path, managed, "sort", s3), Steps(commit_unsent=True)
        assert crash_during(server, table, steps) and not table.landed()
        retry = Overtaken(steps.late)
        with gateway(CATALOG, retry) as catalog_port, gateway(STORE, retry) as store_port:
            point_at(db, catalog_port, store_port)
            refuse(db, table.call, "40001")
        point_at(db, CATALOG, STORE)
        assert retry.statuses == [200, 409], retry.statuses
        table.recover(True)


def crash_waiting(server, table, waiting):
    """Crash when the call's backend waits for something local."""
    with calling(table) as client:
        limit = time.monotonic() + WAIT
        while sql("postgres", f"""SELECT count(*) FROM pg_stat_activity WHERE wait_event = '{waiting}'
                                  AND query LIKE '%rewrite_data_files(''{table.name}''%'
                                  AND pid <> pg_backend_pid()""") != "1":
            assert client.poll() is None and time.monotonic() < limit, client.poll()
            time.sleep(0.05)
        server.crash()
        out, _ = client.communicate(timeout=WAIT)
        assert client.returncode != 0 and not out


def check_local_pointer(server, db, tables, s3):
    """The catalog has the child. The local pointer is about to follow, or just did."""
    with remote(tables, "pointer_open") as path:
        table = Table(db, "pointer_open", path, True, "sort", s3)
        sql(db, """CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS
                     'BEGIN PERFORM pg_sleep(600); RETURN NEW; END';
                   CREATE TRIGGER hold AFTER UPDATE ON lakehouse.managed_tables
                     FOR EACH ROW EXECUTE FUNCTION hold()""")
        crash_waiting(server, table, "PgSleep")
        sql(db, "DROP TRIGGER hold ON lakehouse.managed_tables; DROP FUNCTION hold()")
        table.recover(True)
    with remote(tables, "pointer_done") as path:
        table = Table(db, "pointer_done", path, True, "sort", s3)
        # The commit record is on disk, but the client never hears of it.
        sql("postgres", "ALTER SYSTEM SET synchronous_standby_names = 'nobody'")
        sql("postgres", "SELECT pg_reload_conf()")
        try:
            crash_waiting(server, table, "SyncRep")
        finally:
            sql("postgres", "SET synchronous_commit = local; ALTER SYSTEM RESET synchronous_standby_names")
            sql("postgres", "SELECT pg_reload_conf()")
        table.recover(True, base_moved=True)


CASES = {
    "foreign-sort": lambda *a: check_each_request(*a, False, "sort"),
    "managed-sort": lambda *a: check_each_request(*a, True, "sort"),
    "foreign-binpack": lambda *a: check_each_request(*a, False, "binpack"),
    "foreign-tiered": lambda *a: check_each_request(*a, False, "sort_tiered"),
    "late-commit": lambda *a: [check(*a, managed) for check in (check_late_commit, check_overtaken_retry)
                               for managed in (False, True)],
    "local-pointer": check_local_pointer,
}


def main(cases):
    s3 = fs.S3FileSystem(endpoint_override=f"http://127.0.0.1:{STORE}", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with tempfile.TemporaryDirectory(prefix="pgdl-crash-", dir="/tmp") as root:
        server = Server(root)
        try:
            with sort["scratch"]() as (db, tables):
                sql(db, f"""
                    CREATE EXTENSION lakehouse;
                    CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                      (endpoint 'http://127.0.0.1:{CATALOG}/catalog', warehouse 'smoke',
                       s3_endpoint 'http://127.0.0.1:{STORE}');
                    CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
                      (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
                """)
                for case in cases:
                    start = time.monotonic()
                    CASES[case](server, db, tables, s3)
                    print(f"{case} holds, {time.monotonic() - start:.0f} s", flush=True)
        except BaseException:
            print(Path(root, "server.log").read_text()[-3000:], flush=True)
            raise
        finally:
            server.control("-m", "immediate", "stop")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    if sys.argv[1:]:
        main(sys.argv[1:])
    else:
        groups = [["foreign-sort"], ["foreign-binpack"], ["managed-sort"],
                  ["foreign-tiered", "late-commit", "local-pointer"]]
        assert sorted(sum(groups, [])) == sorted(CASES)
        runs = [subprocess.Popen([sys.executable, __file__, *group]) for group in groups]
        if any([run.wait() for run in runs]):
            raise SystemExit("a crash case failed")
