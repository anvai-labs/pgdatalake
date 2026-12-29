"""Managed tables on an unmodified PostgreSQL 19: the installed stock package.

Runs a disposable cluster of its own from --bindir, with the package's library
preloaded, against the fixture catalog. Pins what the two extensions divide
and what the managed files do without the fork's server:

  1. A preloaded library alone starts no worker and changes no plan setting.
     A database with the reader alone has no managed object. A publisher
     that is given such a database says once that there is nothing for it,
     survives a cancel, and does not hold up DROP DATABASE. A setting that
     the library does not know is let pass.
  2. `lakehouse_managed` refuses an older reader, and is added to a database
     that reads already, here at its first version and then updated.
  3. A direct (cow) and a staged table: write, publish, change, count, join.
     The settings come from lakehouse.set_table_option; core refuses them in
     WITH. What managed tables refuse, they refuse here too.
  4. The functions that ask which extension owns an object: the inventory,
     a rewrite, the bound count, EXISTS over count(*), both statistics.
     The two workers of a managed publication start and answer a role that
     may not do more; a worker that cannot be loaded leaves no receipt.
  5. A crash keeps the unpublished rows, and the worker publishes by itself.
     With no database named, start_publisher() serves the caller's.
     Turning auto_publish on warns where no publisher runs, and only there.
  6. A dump without the managed tables' rows restores with no error into an
     empty database, and the tables come back with their settings. Without
     the managed extension core's pg_dump script leaves an ordinary table
     behind, unless the restore stops at the first error.
  7. With --lake-python, a Python that has PyIceberg: it reads both tables
     through the catalog (stock-managed-lake.py); the rows, the live files
     and the current snapshot it sees are what the extension reads, through
     the managed tables and the foreign one, and every snapshot holds the
     rows its summary names. Without it nothing is read by another engine,
     and the answer says so.
"""

import argparse
import http.client
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import time
from uuid import uuid4

CATALOG = ("127.0.0.1", 8181)
SERVER = """
CREATE SERVER lake FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
    (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER lake OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
"""
SCHEMA = {"type": "struct", "schema-id": 0, "fields": [
    {"id": 1, "name": "id", "type": "long", "required": False},
    {"id": 2, "name": "val", "type": "string", "required": False}]}


def rest(method, path, body=None):
    link = http.client.HTTPConnection(*CATALOG, timeout=30)
    link.request(method, path, None if body is None else json.dumps(body),
                 {"Content-Type": "application/json"})
    reply = link.getresponse()
    data = reply.read()
    assert reply.status < 300, (method, path, reply.status, data[:300])
    return json.loads(data) if data else None


class Cluster:
    def __init__(self, bindir, root, port):
        self.bindir, self.data, self.log = bindir, root / "data", root / "server.log"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        self.env.update(PGHOST=str(root), PGPORT=str(port), PGUSER="postgres", PGCONNECT_TIMEOUT="5")
        self.run("initdb", "-D", self.data, "-A", "trust", "-U", "postgres", "--no-locale", "-E", "UTF8")
        with open(self.data / "postgresql.conf", "a") as conf:
            conf.write(f"port = {port}\nlisten_addresses = ''\nunix_socket_directories = '{root}'\n"
                       "shared_preload_libraries = 'anvai_lake_fdw'\n"
                       "lakehouse.publish_max_lag = 1\n"
                       "lakehouse.no_such_setting = 'kept'\n")

    def run(self, name, *args, **options):
        result = subprocess.run([Path(self.bindir) / name, *args], text=True, capture_output=True,
                                env=self.env, timeout=120, **options)
        assert result.returncode == 0, (name, args, result.stderr[-2000:])
        return result.stdout

    def start(self):
        # not captured: the server keeps the descriptors of pg_ctl's output
        subprocess.run([Path(self.bindir) / "pg_ctl", "-D", self.data, "-l", self.log, "-w", "start"],
                       check=True, env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)

    def stop(self, mode="fast"):
        self.run("pg_ctl", "-D", self.data, "-m", mode, "-w", "stop")

    def psql(self, db, sql, stop=True):
        return subprocess.run([Path(self.bindir) / "psql", "-XqAt", "-v", f"ON_ERROR_STOP={int(stop)}",
                               "-v", "VERBOSITY=verbose", "-d", db],
                              input=sql, text=True, capture_output=True, env=self.env, timeout=60)

    def q(self, db, sql):
        result = self.psql(db, sql)
        assert result.returncode == 0, (sql, result.stderr)
        return result.stdout.strip()

    def is_(self, db, sql, want):
        got = self.q(db, sql)
        assert got == want, (sql, got, want)

    def refused(self, db, sql, state, text):
        result = self.psql(db, sql)
        assert result.returncode and f"ERROR:  {state}:" in result.stderr and text in result.stderr, (sql, result)

    def logged(self, text):
        return self.log.read_text(errors="replace").count(text)


def until(what, condition, seconds=40):
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, f"not within {seconds} s: {what}"
        time.sleep(0.2)


WORKER = "SELECT coalesce(string_agg(datname || ' ' || pid, ','), 'none') FROM pg_stat_activity " \
         "WHERE backend_type = 'lakehouse publisher'"


NO_PUBLISHER = "WARNING:  01000: no publisher runs in database"


def preload_alone(pg):
    pg.is_("postgres", WORKER, "none")
    pg.q("postgres", "CREATE DATABASE copied TEMPLATE postgres")    # no session is in the way
    for setting in ("cte_stats_hook", "cte_pivot", "cte_predicate_pushdown"):
        pg.is_("postgres", f"SHOW lakehouse.{setting}", "off")
    pg.q("postgres", "CREATE DATABASE reader")
    pg.q("postgres", "ALTER SYSTEM SET lakehouse.publish_database = 'reader'")
    pg.stop()
    pg.start()


def reader_alone(pg, ns):
    until("the publisher's notice", lambda: pg.logged("nothing is published"))
    worker = pg.q("reader", WORKER)
    assert worker.startswith("reader "), worker
    pg.q("reader", f"SELECT pg_cancel_backend({worker.split()[1]})")
    pg.q("postgres", "CREATE DATABASE idle")
    pg.q("postgres", "SET statement_timeout = '20s'; DROP DATABASE idle")
    pg.q("reader", f"""CREATE EXTENSION lakehouse; {SERVER}
        CREATE FOREIGN TABLE f_cow (id bigint, val text) SERVER lake OPTIONS (table '{ns}.cow', writable 'true');
        INSERT INTO f_cow VALUES (1, 'reader')""")
    pg.is_("reader", "SELECT * FROM f_cow", "1|reader")
    pg.is_("reader", "SELECT count(*) FROM pg_class WHERE relnamespace = 'lakehouse'::regnamespace", "0")
    pg.is_("reader", "SELECT count(*) FROM pg_event_trigger", "0")
    pg.is_("reader", "SHOW lakehouse.no_such_setting", "kept")
    pg.refused("reader", "CREATE TABLE m (id bigint) USING lakehouse", "42704", 'access method "lakehouse"')
    time.sleep(3)               # cycles of one second
    pg.is_("reader", WORKER, worker)
    assert pg.logged("nothing is published") == 1 and pg.logged("discovery failed") == 0


def add_managed(pg, ns):
    pg.refused("reader", "UPDATE pg_extension SET extversion = '0.0' WHERE extname = 'lakehouse'; "
               "CREATE EXTENSION lakehouse_managed", "55000", "needs version")
    pg.q("reader", f"""
        UPDATE pg_extension SET extversion = (SELECT default_version FROM pg_available_extensions
                                              WHERE name = 'lakehouse') WHERE extname = 'lakehouse';
        CREATE EXTENSION lakehouse_managed VERSION '0.15';
        ALTER EXTENSION lakehouse_managed UPDATE;
        CREATE TABLE cow (id bigint, val text) USING lakehouse;
        CREATE TABLE staged (id bigint, val text) USING lakehouse;
        CREATE FOREIGN TABLE f_staged (id bigint, val text) SERVER lake OPTIONS (table '{ns}.staged');
        SELECT lakehouse.attach_table('cow'::regclass, '{ns}.cow', 'lake'),
               lakehouse.attach_table('staged'::regclass, '{ns}.staged', 'lake');
        SELECT lakehouse.set_table_option('staged', 'write_mode', 'staged')""")
    pg.is_("reader", "SELECT * FROM cow", "1|reader")
    pg.refused("reader", "DROP EXTENSION lakehouse", "2BP01", "lakehouse_managed depends on")


def use(pg):
    pg.is_("reader", "INSERT INTO cow SELECT g, 'v' FROM generate_series(2, 1000) g; "
           "UPDATE cow SET val = 'x' WHERE id <= 10; DELETE FROM cow WHERE id > 990; "
           "SELECT count(*), sum(id), count(*) FILTER (WHERE val = 'x') FROM cow", "990|490545|10")
    pg.is_("reader", "INSERT INTO staged SELECT g, 'v' FROM generate_series(1, 500) g; "
           "SELECT (SELECT count(*) FROM staged), (SELECT count(*) FROM f_staged)", "500|0")
    pg.q("reader", "SELECT lakehouse.publish_table('staged')")
    pg.is_("reader", "SELECT count(*) FROM f_staged", "500")
    pg.is_("reader", "UPDATE staged SET val = 'y' WHERE id = 1; DELETE FROM staged WHERE id = 2; "
           "SELECT count(*), min(val) FILTER (WHERE id = 1) FROM staged", "499|y")
    pg.is_("reader", "SET debug_parallel_query = on; "
           "SELECT count(*), sum(c.id) FROM cow c JOIN staged s USING (id)", "499|125248")
    for sql, state, text in (
            ("CREATE TABLE w (id bigint) USING lakehouse WITH (write_mode = 'staged')", "22023", "write_mode"),
            ("SELECT * FROM cow FOR UPDATE", "0A000", "row locking"),
            ("DELETE FROM cow WHERE ctid = '(0,1)'", "0A000", "cannot use its ctid"),
            ("CREATE INDEX ON cow (id)", "0A000", "not supported on managed tables"),
            ("CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'; "
             "CREATE TRIGGER t AFTER INSERT ON cow FOR EACH ROW EXECUTE FUNCTION f()", "0A000", "triggers")):
        pg.refused("reader", sql, state, text)


def owned_objects(pg):
    """Every caller that asks which extension owns a managed object."""
    for row in (991, 992, 993):
        pg.q("reader", f"INSERT INTO cow VALUES ({row}, 'v')")
    snapshot, files = pg.q("reader", "SELECT snapshot_id_resolved, file_count "
                           "FROM lakehouse.table_health('cow')").split("|")
    assert int(files) > 1, files
    pg.is_("reader", "SELECT count(*) FROM lakehouse.data_files('cow')", files)
    pg.is_("reader", "SELECT files_in, files_out, status FROM lakehouse.rewrite_data_files("
           f"'cow', {snapshot}, dry_run => false)", f"{files}|1|replaced")
    pg.is_("reader", "SELECT count(*), sum(id) FROM cow", "993|493521")
    # a correlated count(*) > 0 is planned as EXISTS (count_exists.c): a semi join
    exists = "SELECT count(*) FROM cow o WHERE (SELECT count(*) FROM cow i WHERE i.id = o.id) > 0"
    plan = pg.q("reader", "EXPLAIN (COSTS OFF) " + exists)
    assert "SubPlan" not in plan and ("Semi" in plan or "HashAggregate" in plan), plan
    pg.is_("reader", exists, "993")
    pg.q("reader", "SET lakehouse.telemetry = on; SET lakehouse.scan_stats_sample_rate = 1; "
         "SELECT count(val) FROM f_cow")
    for table in ("query_stats", "table_stats", "column_stats"):
        assert int(pg.q("reader", f"SELECT count(*) FROM lakehouse.{table}")) > 0, f"nothing in {table}"
    # the bound count is told by its plan, a Result that calls the extension's
    # function: WHERE false keeps the plan and spares the call, which needs a
    # bound table
    seen = pg.q("reader", "SELECT count(*) FROM lakehouse.query_stats")
    pg.q("reader", "SET lakehouse.telemetry = on; SET lakehouse.telemetry_storage_attempts = on; "
         "SELECT lakehouse.managed_count_cut('cow'::regclass) WHERE false")
    pg.is_("reader", "SELECT count(*) FROM lakehouse.query_stats", str(int(seen) + 1))


def publication_workers(pg):
    pg.q("reader", "CREATE ROLE sender LOGIN; GRANT USAGE ON SCHEMA lakehouse TO sender;"
         "GRANT EXECUTE ON FUNCTION lakehouse.preflight_managed_publication_lookup(uuid, bigint),"
         " lakehouse.prepare_managed_publication_send(uuid, bigint) TO sender")
    # the worker's own answers; one that the server cannot load leaves "without a receipt"
    for call, text in (("preflight_managed_publication_lookup", "worker refused the retained proposal"),
                       ("prepare_managed_publication_send", "function load_native_send_preparation")):
        pg.refused("reader", f"SET ROLE sender;\nSELECT lakehouse.{call}('{uuid4()}', 1);", "42501", text)


def crash_and_worker(pg):
    pg.q("reader", "INSERT INTO staged VALUES (9001, 'crash')")
    pg.stop("immediate")
    pg.start()
    pg.is_("reader", "SELECT count(*), max(id) FROM staged", "500|9001")
    pg.q("reader", "SELECT lakehouse.set_table_option('staged', 'publish_max_delay', '5s'); "
         "SELECT lakehouse.set_table_option('staged', 'auto_publish', 'on')")
    until("the worker's publish", lambda: pg.q("reader", "SELECT count(*) FROM f_staged") == "500")
    # an owner who may not see the worker in pg_stat_activity is not warned either
    pg.q("reader", "CREATE ROLE clerk; GRANT USAGE ON SCHEMA lakehouse TO clerk;"
         "GRANT SELECT, UPDATE ON lakehouse.managed_tables TO clerk; ALTER TABLE staged OWNER TO clerk")
    off_on = "SET ROLE clerk; SELECT lakehouse.set_table_option('staged', 'auto_publish', v) FROM unnest('{off,on}'::text[]) v"
    turned = pg.psql("reader", off_on)
    assert turned.returncode == 0 and NO_PUBLISHER not in turned.stderr, turned
    # a name without a worker: no publisher is said to run, and the name is shown
    pg.q("postgres", "ALTER SYSTEM SET lakehouse.publish_database = 'missing'")
    pg.stop()
    pg.start()
    turned = pg.psql("reader", off_on)
    assert "No publisher runs on this server." in turned.stderr and "= 'reader' (now 'missing')" in turned.stderr, turned
    pg.q("postgres", "ALTER SYSTEM RESET lakehouse.publish_database")
    pg.stop()
    pg.start()
    pg.is_("reader", WORKER, "none")
    turned = pg.psql("reader", off_on)
    assert turned.returncode == 0 and turned.stderr.count(NO_PUBLISHER) == 1, turned
    assert "No publisher runs on this server." in turned.stderr and \
        "lakehouse.publish_database = 'reader' and a restart" in turned.stderr, turned
    pg.is_("reader", "SELECT lakehouse.start_publisher()", "t")
    pg.q("reader", "INSERT INTO staged VALUES (9002, 'started')")
    until("the started worker's publish", lambda: pg.q("reader", "SELECT max(id) FROM f_staged") == "9002")


def lake_reads(pg, ns, python):
    """PyIceberg reads the two tables: its rows and live files are the
    extension's. Returns what it counted, without the rows."""
    done = subprocess.run(
        [*shlex.split(python), str(Path(__file__).with_name("stock-managed-lake.py")), ns, "cow", "staged"],
        text=True, capture_output=True, timeout=300)
    assert done.returncode == 0, done.stderr[-2000:]
    lake = json.loads(done.stdout)
    for table, reads in (("cow", ("cow",)), ("staged", ("staged", "f_staged"))):
        for through in reads:
            lines = pg.q("reader", f"SELECT id, val FROM {through} ORDER BY id").splitlines()
            ours = [[int(line.split("|")[0]), line.split("|")[1]] for line in lines]
            assert lake[table]["rows"] == ours, (table, through, lake[table]["rows"][:6], ours[:6])
        # the live files, by name and rows, and the snapshot both sides call current
        files = pg.q("reader", f"SELECT file_path, record_count FROM lakehouse.data_files('{table}')").splitlines()
        named = sorted("|".join((path.rsplit('/', 1)[-1], rows)) for path, rows in
                        (line.rsplit("|", 1) for line in files))
        assert (len(files), named) == (lake[table]["files"], lake[table]["named"]), (table, named, lake[table]["named"])
        pg.is_("reader", f"SELECT snapshot_id_resolved FROM lakehouse.data_files('{table}') LIMIT 1",
               str(lake[table]["current"]))
        # Every snapshot was read, and each holds what its summary says it
        # holds. That holds with no delete file, as here, where every UPDATE
        # and DELETE overwrites: `total-records` counts before position and
        # equality deletes, and the rows read come after them. The current
        # snapshot holds the table's rows.
        read, records = lake[table]["read"], lake[table]["records"]
        assert lake[table]["snapshots"] > 1 and len(read) == lake[table]["snapshots"], (table, lake[table])
        assert all(records[snapshot] is not None for snapshot in read), (table, records)
        wrong = {snapshot: (rows, records[snapshot]) for snapshot, rows in read.items() if rows != records[snapshot]}
        assert not wrong, (table, wrong)
        assert read[str(lake[table]["current"])] == len(ours), (table, lake[table])
    return {table: {key: value for key, value in lake[table].items() if key != "rows"}
            for table in lake}


def dump_and_restore(pg):
    # the rows of a managed table are in the lake: with them in the dump, its
    # COPY fails until the table is attached
    dump = pg.run("pg_dump", "-d", "reader", "--exclude-table-data=public.cow", "--exclude-table-data=public.staged")
    pg.q("postgres", "CREATE DATABASE restored; CREATE DATABASE bare")
    pg.q("restored", dump)      # stops at the first error
    until("the reader's worker", lambda: pg.q("reader", WORKER).startswith("reader "))
    attached = pg.psql("restored", "SELECT lakehouse.reattach_dumped_tables()")
    # the one publisher is another database's: say what moving it would end
    assert attached.stdout.strip() == "2" and attached.stderr.count(NO_PUBLISHER) == 1 and \
        'ends publication in "reader"' in attached.stderr, attached
    pg.is_("restored", "SELECT write_mode, publish_max_delay, auto_publish FROM lakehouse.managed_tables "
           "WHERE relid = 'staged'::regclass", "staged|5s|t")
    pg.q("restored", "SELECT lakehouse.adopt_base('staged')")
    pg.is_("restored", "SELECT (SELECT count(*) FROM cow), (SELECT count(*) FROM staged)", "993|501")
    errors = [e for e in pg.psql("restored", pg.run("pg_dump", "-d", "reader", "-a", "-t", "cow"),
                                 stop=False).stderr.splitlines() if "ERROR" in e]
    assert errors == [], errors     # attached, the same COPY is an ordinary write
    # Where the managed extension is missing, as in a dump of the managed
    # distribution, pg_dump's script fails to set the access method in a
    # statement of its own, and creates the table with the default one.
    bare = "\n".join(line for line in dump.splitlines() if "EXTENSION lakehouse_managed" not in line
                     and "EXTENSION IF NOT EXISTS lakehouse_managed" not in line)
    assert pg.psql("bare", bare).returncode != 0
    pg.is_("bare", "SELECT to_regclass('public.cow') IS NULL", "t")
    left = pg.psql("bare", bare, stop=False).stderr
    assert 'default_table_access_method": "lakehouse"' in left, left
    pg.is_("bare", "SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.relname = 'cow'", "heap")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bindir", required=True, help="bin directory of a stock PostgreSQL 19 with the package")
    parser.add_argument("--port", type=int, default=54319)
    parser.add_argument("--lake-python", help="a Python that has PyIceberg, which then"
                        " reads what the package wrote (item 7)")
    args = parser.parse_args()
    ns = "stock_managed_" + uuid4().hex[:8]
    base = f"/catalog/v1/{rest('GET', '/catalog/v1/config?warehouse=smoke')['defaults']['prefix']}/namespaces"
    created = []
    with tempfile.TemporaryDirectory(prefix="stock-managed-") as root:
        pg = Cluster(args.bindir, Path(root), args.port)
        rest("POST", base, {"namespace": [ns], "properties": {}})
        try:
            for table in ("cow", "staged"):
                rest("POST", f"{base}/{ns}/tables",
                     {"name": table, "schema": SCHEMA, "properties": {"format-version": "2"}})
                created.append(table)
            pg.start()
            try:
                preload_alone(pg)
                reader_alone(pg, ns)
                add_managed(pg, ns)
                use(pg)
                owned_objects(pg)
                publication_workers(pg)
                crash_and_worker(pg)
                lake = lake_reads(pg, ns, args.lake_python) if args.lake_python else None
                dump_and_restore(pg)
            finally:
                pg.stop()
            for bad in ("PANIC", "TRAP:", "terminated by signal", "discovery failed"):
                assert pg.logged(bad) == 0, (bad, pg.log.read_text(errors="replace")[-3000:])
        finally:
            for table in created:
                rest("DELETE", f"{base}/{ns}/tables/{table}?purgeRequested=true")
            rest("DELETE", f"{base}/{ns}")
    print(json.dumps({"case": "stock-managed", "all_checks_passed": True, "lake": lake}))


if __name__ == "__main__":
    main()
