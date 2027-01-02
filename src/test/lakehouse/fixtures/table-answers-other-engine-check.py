#!/usr/bin/env python3
"""What a kept table answer may not do (spec 23 §4, "Table answers across
statements"), with Trino as the other engine and one long-lived backend at
the default age.

A kept answer may delay when a read sees another engine's commit. It may not:

- fail a read the catalog's answer would serve. A snapshot, a column or the
  files the kept pointer lacks drop the answer, and the table is loaded once
  more in the same statement;
- decide a write, or give one statement two snapshots. A kept answer serves
  a SELECT the client sent that can run nothing inside it. A statement that
  writes, any other command, a SELECT with a function or a type that is not
  built in or with a volatile function, one that reads a table through the
  code of another extension, and whatever runs inside any of them, ask the
  catalog as they did before.

Each table-answer case first proves that the kept answer is in play: a plain read after
Trino's commit still shows the old count. `--stock` runs the cases the stock
reader package has: no FOR VERSION AS OF, and no request ledger. The cases that
it leaves out are named in the output. Those of managed tables, which the second
extension for PostgreSQL 19 has as well, run on the fork only.
Give it a server that has not seen a commit of unknown outcome in the last ten
minutes, as fdw-direct-write-check.py makes them: until then no backend keeps an
answer. The run then stops at once and says so.
On stock PostgreSQL 17 and 18, which keep no answer, one case checks just that.
The separate parquet_commit case uses a PostgreSQL writer on every version
and asks the catalog for the current snapshot on new scans.
"""

import argparse
import importlib
import json
import os
import socket
import struct
import sys
import time
from contextlib import contextmanager
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

trino = importlib.import_module("bound-publication-restart").trino
provider = importlib.import_module("scoped-read-check")

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")
LOADS = ("SELECT (s->>'catalog_load_table_gets')::int, (s->>'table_answers_used')::int "
         "FROM lakehouse.request_stats() s")


@contextmanager
def portals(db):
    """A connection that sends protocol messages one by one: psql cannot run a
    command between a portal's Bind and its Execute. Yields `send`, which takes
    (type, body) messages, syncs, and returns the rows."""
    host, port = os.environ["PGHOST"], os.environ.get("PGPORT", "5432")
    user = os.environ.get("PGUSER", "postgres")
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(35)
        sock.connect(f"{host}/.s.PGSQL.{port}")
        stream = sock.makefile("rb")

        def replies():
            rows, error = [], None
            while True:
                kind, size = struct.unpack("!ci", stream.read(5))
                body = stream.read(size - 4)
                if kind == b"R":
                    assert body == struct.pack("!i", 0), "the fixture's cluster trusts local users"
                elif kind == b"D":
                    values, at = [], 2
                    for _ in range(struct.unpack_from("!h", body)[0]):
                        width, = struct.unpack_from("!i", body, at)
                        at += 4 + max(width, 0)
                        values.append("" if width < 0 else body[at - width:at].decode())
                    rows.append("|".join(values))
                elif kind == b"E":
                    error = body
                elif kind == b"Z":
                    assert error is None, error
                    return rows

        def send(*messages):
            sock.sendall(b"".join(kind + struct.pack("!i", len(body) + 4) + body
                                  for kind, body in (*messages, (b"S", b""))))
            return replies()

        start = struct.pack("!i", 196608) + f"user\0{user}\0database\0{db}\0\0".encode()
        sock.sendall(struct.pack("!i", len(start) + 4) + start)
        replies()
        yield send


def bind(portal):
    return b"B", f"{portal}\0\0".encode() + struct.pack("!hhh", 0, 0, 0)


def execute(portal):
    return b"E", f"{portal}\0".encode() + struct.pack("!i", 0)


def parse(text):
    return b"P", f"\0{text}\0".encode() + struct.pack("!h", 0)


def command(text):
    return parse(text), bind(""), execute("")


class Case:
    def __init__(self, ns, run, name, stock):
        self.run, self.name, self.stock = run, name, stock
        self.kept = None
        self.remote = f"iceberg.{ns}.{name}"
        self.ns = ns
        trino(f"CREATE TABLE {self.remote} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {self.remote} VALUES 1, 2, 3")

    def foreign(self):
        self.run(f"CREATE FOREIGN TABLE {self.name} (k bigint) SERVER s "
                 f"OPTIONS (table '{self.ns}.{self.name}', writable 'true')")
        return self

    def managed(self):
        self.run(f"CREATE TABLE {self.name} (k bigint) USING lakehouse WITH (write_mode='cow')")
        self.run(f"SELECT lakehouse.attach_table('{self.name}'::regclass, '{self.ns}.{self.name}', 's')")
        return self

    def loads(self, query):
        """The rows of one statement, its load-table requests, and the kept answers it used."""
        self.run("SELECT lakehouse.request_stats_reset()")
        rows = self.run(query)
        loads, used = (int(v) for v in self.run(LOADS)[0].split("|"))
        return rows, loads, used

    def keep(self):
        """Read the table until this backend holds its answer."""
        count = f"SELECT count(k) FROM {self.name}"
        self.kept = self.run(count)
        self.served(count, self.kept)

    def served(self, query, rows):
        """`query` returns `rows` from a kept answer, without a load-table request."""
        if self.stock:
            assert self.run(query) == rows
            return
        got, loads, used = self.loads(query)
        assert got == rows and loads == 0 and used > 0, ("a kept answer", query, got, loads, used)

    def asks(self, query, rows):
        """`query` returns `rows`, what the catalog's answer gives, whatever is
        kept. (The planner may have sized it from a kept answer.)"""
        if self.stock:
            got = self.run(query)
            assert got == rows, ("asks", query, got)
            return
        got, loads, used = self.loads(query)
        assert got == rows and loads > 0, ("asks", query, got, loads, used)

    def commit(self, values):
        """Another engine's commit, which a kept answer does not show."""
        trino(f"INSERT INTO {self.remote} VALUES {values}")
        if self.kept is not None:
            assert self.run(f"SELECT count(k) FROM {self.name}") == self.kept, "the kept answer is in play"

    def expire(self):
        """Another engine rewrites the files and deletes every older one."""
        trino(f"ALTER TABLE {self.remote} EXECUTE optimize; "
              "SET SESSION iceberg.expire_snapshots_min_retention = '0s'; "
              f"ALTER TABLE {self.remote} EXECUTE expire_snapshots(retention_threshold => '0s'); "
              # expire_snapshots may leave the data files: a read of them would
              # then succeed by files that a complete expiry deletes
              "SET SESSION iceberg.remove_orphan_files_min_retention = '0s'; "
              f"ALTER TABLE {self.remote} EXECUTE remove_orphan_files(retention_threshold => '0s')")

    def catalog_rows(self):
        out = trino(f"SELECT k FROM {self.remote} ORDER BY k")
        return [int(v) for v in out.split()]


def loop_top(t, table=None, volatility="STABLE"):
    """A function that reads max(k) in a FOR loop. The loop's query has a
    portal of its own, tagged SELECT: the command it runs in is not seen from
    there, as it is from a query the function assigns."""
    name = f"{t.name}_top"
    t.run(f"CREATE FUNCTION {name}() RETURNS bigint LANGUAGE plpgsql {volatility} AS $$ "
          f"DECLARE r record; v bigint; BEGIN FOR r IN SELECT max(k) AS m FROM {table or t.name} LOOP "
          "v := r.m; END LOOP; RETURN v; END $$")
    return name


def new_snapshot(t):
    t.foreign().keep()
    t.commit("4")
    snapshot = trino(f'SELECT snapshot_id FROM "iceberg"."{t.ns}"."{t.name}$snapshots" '
                     "ORDER BY committed_at DESC LIMIT 1")
    query = f"SELECT count(k) FROM {t.name} FOR VERSION AS OF {snapshot}"
    assert t.run(query) == ["4"], "a snapshot the kept pointer lacks"
    # the retry kept the new answer
    t.served(query, ["4"])


def new_column(t):
    t.foreign().keep()
    trino(f"ALTER TABLE {t.remote} ADD COLUMN extra bigint")
    t.commit("(4, 40)")
    t.run(f"ALTER FOREIGN TABLE {t.name} ADD COLUMN extra bigint")
    # a definition change alone does not end the answer: the scan does
    query = f"SELECT k, extra FROM {t.name} ORDER BY k"
    assert t.run(query) == ["1|", "2|", "3|", "4|40"], "a column the kept pointer lacks"
    t.served(query, ["1|", "2|", "3|", "4|40"])


def expired_files(t):
    t.foreign()
    t.commit("4")
    t.keep()
    t.expire()
    query = f"SELECT count(k), sum(k) FROM {t.name}"
    assert t.run(query) == ["4|10"], "files the kept pointer names were expired"
    t.served(query, ["4|10"])


def expired_after_planning(t):
    """A portal is planned at its Bind, and another engine expires the files
    the plan's pointer names before the first row: the scan loads again."""
    t.managed()
    t.commit("4")
    with portals(t.run("SELECT current_database()")[0]) as send:
        send(*command("SET max_parallel_workers_per_gather = 0"))
        send(*command("BEGIN"))
        send(parse(f"SELECT k FROM {t.name}"), bind("p"))
        t.expire()
        assert sorted(send(execute("p"))) == ["1", "2", "3", "4"], "files expired after the Bind"
        send(*command("COMMIT"))


def expired_after_planning_two(t):
    """The same over two tables, whose manifest lists the statement's start
    checked together: a scan that opens later asks for itself."""
    t.managed()
    other = Case(t.ns, t.run, f"{t.name}_other", t.stock)
    checks = "SELECT (s->>'validate_gets')::int FROM lakehouse.request_stats() s"
    try:
        other.managed()
        # a second file each: a lone one is not rewritten, and then stays
        t.commit("4")
        other.commit("4")
        with portals(t.run("SELECT current_database()")[0]) as send:
            send(*command("SET max_parallel_workers_per_gather = 0"))
            send(*command("BEGIN"))
            send(parse(f"SELECT a.k FROM {t.name} a JOIN {other.name} b ON a.k = b.k"), bind("p"))
            assert send(*command(checks)) == ["2"], "both lists were checked at the Bind"
            t.expire()
            other.expire()
            time.sleep(2)  # the early check stands for two seconds
            assert sorted(send(execute("p"))) == ["1", "2", "3", "4"], "files of both expired after the Bind"
            send(*command("COMMIT"))
    finally:
        trino(f"DROP TABLE IF EXISTS {other.remote}")


def delete_unseen_row(t):
    t.managed().keep()
    t.commit("4")
    rows = t.run(f"DELETE FROM {t.name} WHERE k = 4 RETURNING k")
    assert rows[:1] == ["4"], ("DELETE of a row the kept answer lacks", rows)
    assert t.catalog_rows() == [1, 2, 3]


def update_unseen_row(t):
    t.managed().keep()
    t.commit("4")
    rows = t.run(f"UPDATE {t.name} SET k = 40 WHERE k = 4 RETURNING k")
    assert rows[:1] == ["40"], ("UPDATE of a row the kept answer lacks", rows)
    assert t.catalog_rows() == [1, 2, 3, 40]


def foreign_twin(t):
    """The same table through the foreign face: a scan that is not the
    target's, and whose answer the backend also keeps."""
    twin = f"{t.name}_twin"
    t.run(f"CREATE FOREIGN TABLE {twin} (k bigint) SERVER s OPTIONS (table '{t.ns}.{t.name}')")
    t.run(f"SELECT count(k) FROM {twin}")
    return twin


def delete_through_subquery(t):
    """A table the writing statement only reads."""
    twin = foreign_twin(t.managed())
    t.keep()
    t.commit("4")
    rows = t.run(f"DELETE FROM {t.name} WHERE k = (SELECT max(k) FROM {twin}) RETURNING k")
    assert rows[:1] == ["4"], ("DELETE by a subquery", rows)
    assert t.catalog_rows() == [1, 2, 3]


def delete_through_function(t):
    """A function the writing statement calls runs statements of its own."""
    twin = foreign_twin(t.managed())
    t.run(f"CREATE FUNCTION {t.name}_top() RETURNS bigint LANGUAGE plpgsql STABLE AS "
          f"$$ BEGIN RETURN (SELECT max(k) FROM {twin}); END $$")
    t.keep()
    t.commit("4")
    rows = t.run(f"DELETE FROM {t.name} WHERE k = {t.name}_top() RETURNING k")
    assert rows[:1] == ["4"], ("DELETE by a function", rows)
    assert t.catalog_rows() == [1, 2, 3]


def prepared_delete(t, cte=False):
    """A cached plan plans nothing: the executor's scans carry the rule."""
    t.managed().keep()
    delete = f"DELETE FROM {t.name} WHERE k = $1 RETURNING k"
    t.run("SET plan_cache_mode = force_generic_plan")
    t.run(f"PREPARE {t.name}_del(bigint) AS "
          + (f"WITH d AS ({delete}) SELECT k FROM d" if cte else delete))
    t.run(f"EXECUTE {t.name}_del(100)")
    t.keep()
    t.commit("4")
    rows = t.run(f"EXECUTE {t.name}_del(4)")
    t.run("RESET plan_cache_mode")
    assert rows[:1] == ["4"], ("a prepared DELETE", rows)


def prepared_modifying_cte(t):
    """The same with the write in a CTE: the plan's command is SELECT."""
    prepared_delete(t, cte=True)


def insert_missing_rows(t):
    """An anti-join insert would write a second copy of a row it cannot see."""
    t.foreign().keep()
    t.commit("4")
    t.run(f"INSERT INTO {t.name} SELECT x FROM generate_series(3, 5) x "
          f"WHERE NOT EXISTS (SELECT 1 FROM {t.name} e WHERE e.k = x)")
    assert t.catalog_rows() == [1, 2, 3, 4, 5], ("INSERT ... WHERE NOT EXISTS", t.catalog_rows())


def modifying_cte(t):
    """The write may be in a CTE of a SELECT."""
    t.managed().keep()
    t.commit("4")
    rows = t.run(f"WITH d AS (DELETE FROM {t.name} WHERE k = 4 RETURNING k) SELECT k FROM d")
    assert rows == ["4"], ("DELETE in a CTE", rows)


def unread_cte(t):
    """A modifying CTE the query does not read runs as the executor ends."""
    prepared = f"{t.name}_unread"
    t.managed().keep()
    t.run("SET plan_cache_mode = force_generic_plan")
    t.run(f"PREPARE {prepared}(bigint) AS WITH d AS (DELETE FROM {t.name} WHERE k = $1) SELECT 1")
    t.run(f"EXECUTE {prepared}(100)")
    t.keep()
    t.commit("4")
    assert t.run(f"EXECUTE {prepared}(4)") == ["1"]
    t.run("RESET plan_cache_mode")
    assert t.catalog_rows() == [1, 2, 3], ("an unread DELETE", t.catalog_rows())


def triggers(t):
    """What a trigger reads decides what it writes, whenever it fires: before
    or after a row, for COPY, and deferred to the commit."""
    t.foreign()
    top = f"(SELECT max(k) FROM {t.name})"
    t.run(f"CREATE TEMP TABLE {t.name}_seen (fired text, top bigint)")
    t.run(f"CREATE FUNCTION {t.name}_note() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE v bigint; BEGIN "
          # a statement that only reads, then one that writes what it read
          f"v := {top}; INSERT INTO {t.name}_seen VALUES (TG_ARGV[0], v); RETURN NEW; END $$")
    t.run(f"CREATE FUNCTION {t.name}_read() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE v bigint; BEGIN "
          f"v := {top}; NEW.top := v; RETURN NEW; END $$")
    value = 4
    for fired, clause, act in (
            ("before", "BEFORE INSERT", "INSERT INTO {0} VALUES (0, 0)"),
            ("after", "AFTER INSERT", "INSERT INTO {0} VALUES (0, 0)"),
            ("copy", "BEFORE INSERT", "COPY {0} FROM PROGRAM 'echo 0,0' WITH (FORMAT csv)"),
            ("deferred", "deferred", "INSERT INTO {0} VALUES (0, 0)")):
        table = f"{t.name}_{fired}"
        t.run(f"CREATE TEMP TABLE {table} (k bigint, top bigint)")
        if fired == "deferred":
            t.run(f"CREATE CONSTRAINT TRIGGER g AFTER INSERT ON {table} INITIALLY DEFERRED "
                  f"FOR EACH ROW EXECUTE FUNCTION {t.name}_note('{fired}')")
        elif clause.startswith("BEFORE"):
            t.run(f"CREATE TRIGGER g {clause} ON {table} FOR EACH ROW EXECUTE FUNCTION {t.name}_read()")
        else:
            t.run(f"CREATE TRIGGER g {clause} ON {table} FOR EACH ROW "
                  f"EXECUTE FUNCTION {t.name}_note('{fired}')")
        t.keep()
        t.commit(str(value))
        t.run(act.format(table))
        source = table if clause.startswith("BEFORE") else f"{t.name}_seen WHERE fired = '{fired}'"
        got = t.run(f"SELECT max(top) FROM {source}")
        assert got == [str(value)], (fired, got, value)
        value += 1


def analyze(t):
    """ANALYZE stores what it reads, past the age."""
    t.foreign().keep()
    t.commit("4, 5, 6, 7")
    t.run(f"ANALYZE {t.name}")
    got = t.run(f"SELECT reltuples FROM pg_class WHERE oid = '{t.name}'::regclass")
    assert got == ["7"], ("ANALYZE", got)


def replaced_column(t):
    """A column replaced under its old name: only the rows show it, so one
    statement fails, and the next one reads the table."""
    t.foreign()
    trino(f"ALTER TABLE {t.remote} ADD COLUMN v varchar")
    trino(f"INSERT INTO {t.remote} VALUES (4, 'x')")
    t.run(f"ALTER FOREIGN TABLE {t.name} ADD COLUMN v text")
    t.run(f"SELECT v FROM {t.name}")
    t.keep()
    trino(f"ALTER TABLE {t.remote} DROP COLUMN v")
    trino(f"ALTER TABLE {t.remote} ADD COLUMN v bigint")
    t.commit("(5, 50)")
    t.run(f"ALTER FOREIGN TABLE {t.name} ALTER COLUMN v TYPE bigint")
    query = f"SELECT k, v FROM {t.name} WHERE k > 3 ORDER BY k"
    # the failed statement is undone by a ROLLBACK TO, and its retry works
    t.run("BEGIN")
    t.run("SAVEPOINT s")
    t.run(query, "22P02")
    t.run("ROLLBACK TO SAVEPOINT s")
    assert t.run(query) == ["4|", "5|50"], "the statement after the failed one"
    t.run("COMMIT")
    assert t.run(query) == ["4|", "5|50"]


def rollback_keeps(t):
    """A transaction that ends with ROLLBACK failed no statement: what it
    read is still kept."""
    t.foreign().keep()
    t.commit("20")
    t.run("BEGIN")
    assert t.run(f"SELECT count(k) FROM {t.name}") == ["3"]
    t.run("ROLLBACK")
    t.served(f"SELECT count(k) FROM {t.name}", ["3"])
    t.run("BEGIN")
    t.run("SAVEPOINT s")
    t.run(f"SELECT count(k) FROM {t.name}")
    t.run("ROLLBACK TO SAVEPOINT s")
    t.run("COMMIT")
    t.served(f"SELECT count(k) FROM {t.name}", ["3"])


def execute_select_asks(t):
    """EXECUTE asks: its parameters are read before its statement starts, and
    its plan may be one with workers. All see one snapshot."""
    t.foreign().keep()
    top = loop_top(t)
    t.run(f"PREPARE {t.name}_sel(bigint) AS SELECT count(*) FROM {t.name} WHERE k >= $1")
    t.commit("20")
    t.asks(f"EXECUTE {t.name}_sel({top}())", ["1"])
    t.keep()
    t.commit("30")
    t.asks(f"EXECUTE {t.name}_sel(1)", ["5"])


def explain_keeps(t):
    """EXPLAIN ANALYZE of a plain SELECT is served."""
    t.foreign().keep()
    _, loads, used = t.loads(f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT count(k) FROM {t.name}")
    assert loads == 0 and used > 0, ("EXPLAIN", loads, used)


def execute_params(t, cte=False, explain=False):
    """EXECUTE evaluates its parameters before the prepared statement
    starts: for an INSERT, for the same in a CTE, and under EXPLAIN ANALYZE."""
    t.foreign().keep()
    top = loop_top(t)
    write = f"INSERT INTO {t.name} VALUES ($1 + 1)"
    t.run(f"PREPARE {t.name}_ins(bigint) AS "
          + (f"WITH d AS ({write}) SELECT 1" if cte else write))
    t.commit("20")
    t.run(("EXPLAIN (ANALYZE) " if explain else "") + f"EXECUTE {t.name}_ins({top}())")
    assert t.catalog_rows() == [1, 2, 3, 20, 21], ("a parameter of EXECUTE", t.catalog_rows())


def execute_params_cte(t):
    """The prepared statement's command is a SELECT: its CTE writes."""
    execute_params(t, cte=True)


def explain_execute_params(t):
    """EXPLAIN ANALYZE of the same."""
    execute_params(t, explain=True)


def cursor_asks(t):
    """A cursor asks: its rows and what a FETCH evaluates see one snapshot."""
    t.foreign().keep()
    top = loop_top(t)
    t.commit("20")
    t.run("BEGIN")
    t.run(f"DECLARE {t.name}_c CURSOR FOR SELECT count(k), {top}() FROM {t.name}")
    assert t.run(f"FETCH ALL IN {t.name}_c") == ["4|20"], "a cursor"
    t.run(f"CLOSE {t.name}_c")
    t.run("COMMIT")


def cancel_drops(t):
    """A statement that is cancelled drops what is kept, as one that fails
    does: the run ended without saying it succeeded."""
    t.foreign().keep()
    t.run("SET statement_timeout = 300")
    t.run(f"SELECT count(k) FROM {t.name}, pg_sleep(2)", "57014")
    t.run("RESET statement_timeout")
    rows, loads, used = t.loads(f"SELECT count(k) FROM {t.name}")
    assert rows == ["3"] and loads == 1 and used == 0, ("after a cancel", loads, used)


def routine_asks(t):
    """A routine reads in one statement and writes in the next."""
    t.foreign().keep()
    copy = (f"DECLARE r record; BEGIN FOR r IN SELECT max(k) AS m FROM {t.name} LOOP "
            f"INSERT INTO {t.name} VALUES (r.m + 1); END LOOP; END")
    t.commit("20")
    t.run(f"DO $$ {copy} $$")
    assert t.catalog_rows()[-2:] == [20, 21], ("a DO block", t.catalog_rows())
    t.keep()
    t.commit("30")
    t.run(f"CREATE PROCEDURE {t.name}_p() LANGUAGE plpgsql AS $$ {copy} $$")
    t.keep()
    t.commit("40")
    t.run(f"CALL {t.name}_p()")
    assert t.catalog_rows()[-2:] == [40, 41], ("a procedure", t.catalog_rows())


def deferred_trigger_loop(t):
    """A deferred trigger fires at the commit, when no command is running."""
    t.foreign()
    top = loop_top(t)
    t.run(f"CREATE TABLE {t.name}_log (k bigint)")
    t.run(f"CREATE TABLE {t.name}_seen (v bigint)")
    t.run(f"CREATE FUNCTION {t.name}_note() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE v bigint; "
          f"BEGIN v := {top}(); INSERT INTO {t.name}_seen VALUES (v); RETURN NULL; END $$")
    t.run(f"CREATE CONSTRAINT TRIGGER g AFTER INSERT ON {t.name}_log INITIALLY DEFERRED "
          f"FOR EACH ROW EXECUTE FUNCTION {t.name}_note()")
    for value, block in ((20, False), (30, True)):
        t.keep()
        t.commit(str(value))
        if block:
            t.run("BEGIN")
        t.run(f"INSERT INTO {t.name}_log VALUES (0)")
        if block:
            t.run("COMMIT")
        got = t.run(f"SELECT max(v) FROM {t.name}_seen")
        assert got == [str(value)], ("a deferred trigger", block, got)


def rule_through_utility(t):
    """A rule makes a SELECT of an INSERT that EXPLAIN or EXECUTE runs."""
    t.foreign().keep()
    top = loop_top(t)
    t.run(f"CREATE TABLE {t.name}_seen (v bigint)")
    t.run(f"CREATE FUNCTION {t.name}_note(p bigint) RETURNS bigint LANGUAGE plpgsql AS $$ DECLARE v bigint; "
          f"BEGIN v := {top}(); INSERT INTO {t.name}_seen VALUES (least(v, p)); RETURN v; END $$")
    t.run(f"CREATE VIEW {t.name}_v AS SELECT 1::bigint AS k")
    t.run(f"CREATE RULE r AS ON INSERT TO {t.name}_v DO INSTEAD SELECT {t.name}_note(NEW.k)")
    t.commit("20")
    t.run(f"EXPLAIN (ANALYZE) INSERT INTO {t.name}_v VALUES (1000)")
    got = t.run(f"SELECT max(v) FROM {t.name}_seen")
    assert got == ["20"], ("EXPLAIN ANALYZE of a rewritten INSERT", got)
    t.run(f"PREPARE {t.name}_ins(bigint) AS INSERT INTO {t.name}_v VALUES ($1)")
    t.keep()
    t.commit("30")
    t.run(f"EXECUTE {t.name}_ins({top}())")
    got = t.run(f"SELECT max(v) FROM {t.name}_seen")
    assert got == ["30"], ("a parameter of a rewritten INSERT", got)


def execute_delete(t):
    """The same with a prepared DELETE of a managed table: the parameter
    reads the table's foreign twin."""
    twin = foreign_twin(t.managed())
    t.run(f"CREATE FUNCTION {t.name}_top() RETURNS bigint LANGUAGE plpgsql STABLE AS "
          f"$$ BEGIN RETURN (SELECT max(k) FROM {twin}); END $$")
    t.keep()
    t.run(f"PREPARE {t.name}_del(bigint) AS DELETE FROM {t.name} WHERE k = $1 RETURNING k")
    t.run(f"EXECUTE {t.name}_del(100)")
    t.keep()
    t.commit("20")
    rows = t.run(f"EXECUTE {t.name}_del({t.name}_top())")
    assert rows[:1] == ["20"], ("DELETE by EXECUTE", rows)
    assert t.catalog_rows() == [1, 2, 3]


def event_trigger(t):
    """An event trigger fires at the end of CREATE TABLE AS and of REFRESH
    MATERIALIZED VIEW, after the query's own statement has ended. The queries
    read no lake table: one that did would leave a fresh answer behind."""
    t.foreign()
    fn = f"{t.name}_ddl"
    top = loop_top(t)
    t.run(f"CREATE FUNCTION {fn}() RETURNS event_trigger LANGUAGE plpgsql AS $$ DECLARE v bigint; BEGIN "
          f"v := {top}(); INSERT INTO {t.name} VALUES (v + 1); END $$")
    t.run(f"CREATE EVENT TRIGGER {fn} ON ddl_command_end EXECUTE FUNCTION {fn}()")
    try:
        # creating the view fires the trigger as well, so the rows are not counted here
        t.run(f"CREATE MATERIALIZED VIEW {t.name}_mv AS SELECT 1 AS k")
        t.keep()
        t.commit("20")
        t.run(f"CREATE TEMP TABLE {t.name}_copy AS SELECT 1 AS k")
        assert t.catalog_rows()[-2:] == [20, 21], ("an event trigger of CREATE TABLE AS", t.catalog_rows())
        t.keep()
        t.commit("30")
        t.run(f"REFRESH MATERIALIZED VIEW {t.name}_mv")
        assert t.catalog_rows()[-2:] == [30, 31], ("an event trigger of REFRESH", t.catalog_rows())
    finally:
        # or it would write at every later DDL, and so end what later cases keep
        t.run(f"DROP EVENT TRIGGER {fn}")


def rule_actions(t):
    """The user typed an INSERT: a rule made of it a SELECT, or added one."""
    t.foreign().keep()
    fn = f"{t.name}_next"
    t.run(f"CREATE FUNCTION {fn}() RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$ DECLARE v bigint; BEGIN "
          f"v := (SELECT max(k) FROM {t.name}); INSERT INTO {t.name} VALUES (v + 1); RETURN v; END $$")
    view = f"{t.name}_v"
    t.run(f"CREATE VIEW {view} AS SELECT k FROM {t.name}")
    t.run(f"CREATE RULE {t.name}_instead AS ON INSERT TO {view} DO INSTEAD SELECT {fn}()")
    t.keep()
    t.commit("20")
    t.run(f"INSERT INTO {view} VALUES (0)")
    assert t.catalog_rows()[-2:] == [20, 21], ("a rule's INSTEAD action", t.catalog_rows())
    log = f"{t.name}_log"
    t.run(f"CREATE TABLE {log} (k bigint)")
    t.run(f"CREATE RULE {t.name}_also AS ON INSERT TO {log} DO ALSO SELECT {fn}()")
    t.keep()
    t.commit("30")
    t.run(f"INSERT INTO {log} VALUES (0)")
    assert t.catalog_rows()[-2:] == [30, 31], ("a rule's ALSO action", t.catalog_rows())


def rule_in_function(t):
    """A rule's action, where a function runs the INSERT and the user typed a
    SELECT; and one whose function is folded while it is planned."""
    t.foreign().keep()
    folded = loop_top(t, volatility="IMMUTABLE")
    t.run(f"CREATE TABLE {t.name}_seen (v bigint)")
    t.run(f"CREATE FUNCTION {t.name}_note(v bigint) RETURNS bigint LANGUAGE sql AS "
          f"'INSERT INTO {t.name}_seen VALUES (v) RETURNING v'")
    for view, value in (("a", f"(SELECT max(k) FROM {t.name})"), ("b", f"{folded}()")):
        t.run(f"CREATE VIEW {t.name}_{view} AS SELECT 1 AS k")
        t.run(f"CREATE RULE r AS ON INSERT TO {t.name}_{view} DO INSTEAD SELECT {t.name}_note({value})")
    t.run(f"CREATE FUNCTION {t.name}_go() RETURNS void LANGUAGE plpgsql AS "
          f"$$ BEGIN INSERT INTO {t.name}_a VALUES (0); END $$")
    t.commit("20")
    t.run(f"SELECT {t.name}_go()")
    got = t.run(f"SELECT max(v) FROM {t.name}_seen")
    assert got == ["20"], ("a rule's action in a function", got)
    t.run("SET lakehouse.stats_source = recorded")
    t.keep()
    t.commit("30")
    t.run(f"INSERT INTO {t.name}_b VALUES (0)")
    t.run("RESET lakehouse.stats_source")
    got = t.run(f"SELECT max(v) FROM {t.name}_seen")
    assert got == ["30"], ("planning a rule's action", got)


def failed_revalidation(t):
    """A prepared write whose last analysis failed keeps no query to judge."""
    t.foreign()
    top = loop_top(t)
    log = f"CREATE TABLE {t.name}_log (v bigint)"
    t.run(log)
    t.run(f"PREPARE {t.name}_p(bigint) AS WITH d AS (INSERT INTO {t.name}_log VALUES ($1)) SELECT 1")
    t.run(f"DROP TABLE {t.name}_log")
    t.run(f"EXECUTE {t.name}_p(0)", "42P01")
    t.run(log)
    t.keep()
    t.commit("20")
    t.run(f"EXECUTE {t.name}_p({top}())")
    got = t.run(f"SELECT v FROM {t.name}_log")
    assert got == ["20"], ("a prepared write after a failed analysis", got)


def cursor_in_a_write(t):
    """A cursor opened before a write, and read by it: what the FETCH
    evaluates is read for the write."""
    t.foreign().keep()
    top = loop_top(t)
    t.run(f"CREATE TABLE {t.name}_log (v bigint)")
    t.run(f"CREATE FUNCTION {t.name}_next(c refcursor) RETURNS bigint LANGUAGE plpgsql AS "
          "$$ DECLARE v bigint; BEGIN FETCH c INTO v; RETURN v; END $$")
    t.run("BEGIN")
    t.run(f"DECLARE c CURSOR FOR SELECT {top}()")
    t.commit("20")
    t.run(f"INSERT INTO {t.name}_log SELECT {t.name}_next('c')")
    t.run("COMMIT")
    got = t.run(f"SELECT v FROM {t.name}_log")
    assert got == ["20"], ("a cursor a write reads", got)


def parallel_functions(t):
    """A parallel SELECT whose function reads the table asks, in the leader
    and in the workers; one with built-in functions alone is served, and
    keeps its workers."""
    t.foreign().keep()
    fn, dom = f"{t.name}_slow", f"{t.name}_d"
    t.run(f"CREATE FUNCTION {fn}(x int) RETURNS bigint LANGUAGE plpgsql STABLE PARALLEL SAFE AS $$ BEGIN "
          f"PERFORM pg_sleep(0.02); RETURN (SELECT max(k) FROM {t.name}); END $$")
    t.run(f"CREATE DOMAIN {dom} AS bigint CHECK (VALUE <= {fn}(1))")
    t.run(f"CREATE TABLE {t.name}_h WITH (parallel_workers = 2) AS "
          "SELECT x, repeat('f', 1500) AS filler FROM generate_series(1, 60) x")
    for setting in ("parallel_setup_cost = 0", "parallel_tuple_cost = 0", "min_parallel_table_scan_size = 0"):
        t.run(f"SET {setting}")
    outer = f"(SELECT max(k) FROM {t.name})"
    for value, call, want in ((20, f"{fn}(x) = {outer}", "60"),
                              (30, f"pg_input_is_valid((30 - x % 1)::text, '{dom}') AND {outer} = 30", "60"),
                              (40, f"('{{' || (40 - x % 1) || '}}')::{dom}[] IS NOT NULL AND {outer} = 40", "60")):
        query = f"SELECT count(*) FROM {t.name}_h WHERE {call}"
        assert "Workers Planned: 2" in "\n".join(t.run(f"EXPLAIN {query}")), "the plan is parallel"
        t.keep()
        t.commit(str(value))
        t.asks(query, [want])
    t.keep()
    query = f"SELECT count(*), {outer} FROM {t.name}_h"
    assert "Workers Launched: 2" in "\n".join(t.run(f"EXPLAIN (ANALYZE) {query}")), "the workers stay"
    t.commit("50")
    t.served(query, ["60|40"])


def domain_check(t):
    """A domain's CHECK of a literal or a bound value runs while the
    statement is parsed or bound, before any plan or executor."""
    t.foreign().keep()
    top = loop_top(t)
    t.run(f"CREATE FUNCTION {t.name}_plain() RETURNS bigint LANGUAGE plpgsql STABLE AS "
          f"$$ BEGIN RETURN (SELECT max(k) FROM {t.name}); END $$")
    value = 20
    for kind, check in (("loop", top), ("plain", f"{t.name}_plain")):
        t.run(f"CREATE DOMAIN {t.name}_{kind} AS bigint CHECK (VALUE > {check}())")
        table = f"{t.name}_{kind}_log"
        t.run(f"CREATE TABLE {table} (v {t.name}_{kind}[])")
        t.keep()
        t.commit(str(value))
        t.run(f"INSERT INTO {table} VALUES ('{{{value - 1}}}')", "23514")
        t.run(f"CREATE TABLE {table}_scalar (v {t.name}_{kind})")
        t.keep()
        t.commit(str(value + 1))
        t.run(f"INSERT INTO {table}_scalar VALUES ($1) \\bind {value}\n", "23514")
        value += 10


def no_error_of_its_own(t):
    """What the planner folds, or EXECUTE evaluates, raises no error for what
    a kept answer lacks."""
    t.foreign().keep()
    fn = f"{t.name}_need"
    t.run(f"CREATE FUNCTION {fn}(n bigint) RETURNS bigint LANGUAGE plpgsql STABLE AS $$ BEGIN "
          f"IF (SELECT max(k) FROM {t.name}) < n THEN RAISE 'not yet'; END IF; RETURN n; END $$")
    t.run(f"CREATE TABLE {t.name}_h AS SELECT x FROM generate_series(1, 100) x")
    t.run(f"ANALYZE {t.name}_h")
    t.run(f"PREPARE {t.name}_p(bigint) AS SELECT $1")
    # neither uses a kept answer, so neither fails
    for value, query, want in ((20, f"SELECT count(*) FROM {t.name}_h WHERE x < {fn}(20)", "19"),
                               (30, f"EXECUTE {t.name}_p({fn}(30))", "30")):
        t.keep()
        t.commit(str(value))
        assert t.run(query) == [want], ("an error a kept answer would cause", query)


def planned_function(t):
    """A function the planner folds (an IMMUTABLE one) while planning a
    statement that writes, whatever the statistics source."""
    t.foreign().keep()
    fn = loop_top(t, volatility="IMMUTABLE")
    t.run(f"CREATE TABLE {t.name}_log (v bigint)")
    t.run("SET lakehouse.stats_source = recorded")
    t.keep()
    t.commit("20")
    t.run(f"INSERT INTO {t.name}_log VALUES ({fn}())")
    t.run("RESET lakehouse.stats_source")
    assert t.run(f"SELECT v FROM {t.name}_log") == ["20"], "a function folded while planning"


def create_as_asks(t):
    """CREATE TABLE AS reads, and asks: its command is not a SELECT."""
    t.foreign().keep()
    t.commit("20")
    t.run(f"CREATE TEMP TABLE {t.name}_copy AS SELECT * FROM {t.name}")
    assert t.run(f"SELECT count(*) FROM {t.name}_copy") == ["4"], ("CREATE TABLE AS",)
    t.keep()
    t.commit("30")
    t.run(f"EXPLAIN (ANALYZE) CREATE TEMP TABLE {t.name}_copy2 AS SELECT * FROM {t.name}")
    assert t.run(f"SELECT count(*) FROM {t.name}_copy2") == ["5"], ("EXPLAIN ANALYZE CREATE TABLE AS",)


def one_statement_one_snapshot(t):
    """A tag and a time name another snapshot once the table has moved. The
    second scan of a statement needs a column the first one's snapshot lacks:
    it does not follow, so the statement fails, and works when run again."""
    t.foreign()
    t.run("SET lakehouse.stats_source = recorded")
    for n, kind in enumerate(("tag", "time")):
        extra = f"extra{n}"
        t.keep()
        trino(f"ALTER TABLE {t.remote} ADD COLUMN {extra} bigint")
        trino(f"INSERT INTO {t.remote} (k, {extra}) VALUES ({n + 4}, 40)")
        t.run(f"ALTER FOREIGN TABLE {t.name} ADD COLUMN {extra} bigint")
        now = trino("SELECT to_iso8601(current_timestamp(6))")
        selector = "FOR TAG AS OF 'main'" if kind == "tag" else f"FOR TIMESTAMP AS OF '{now}'"
        query = (f"SELECT count(*) FILTER (WHERE a.k IS NULL OR b.k IS NULL), max(b.{extra}) "
                 f"FROM (SELECT k FROM {t.name} {selector}) a "
                 f"FULL JOIN (SELECT k, {extra} FROM {t.name} {selector}) b USING (k)")
        try:
            got = t.run(query)
        except AssertionError as error:
            assert "not in parquet schema" in str(error) or "XX000" in str(error), (kind, error)
        else:
            assert got == ["0|40"], ("one statement, one snapshot", kind, got)
        got = t.run(query)
        assert got == ["0|40"], ("the statement run again", kind, got)
    t.run("RESET lakehouse.stats_source")


def managed_new_column(t):
    """A managed table attached after another engine added a column, while
    the backend keeps an answer the foreign table left."""
    t.foreign().keep()
    trino(f"ALTER TABLE {t.remote} ADD COLUMN extra bigint")
    t.commit("(4, 40)")
    managed = f"{t.name}_managed"
    t.run(f"CREATE TABLE {managed} (k bigint, extra bigint) USING lakehouse WITH (write_mode='cow')")
    t.run("SET lakehouse.stats_source = recorded")
    t.run(f"SELECT lakehouse.attach_table('{managed}'::regclass, '{t.ns}.{t.name}', 's')")
    assert t.run(f"SELECT max(extra) FROM {managed}") == ["40"]
    t.run("RESET lakehouse.stats_source")


def reads_still_keep(t):
    """The rule ends with the writing statement: a read after it is served."""
    t.foreign().keep()
    t.run(f"CREATE TEMP TABLE {t.name}_copy AS SELECT k FROM {t.name}")
    rows, loads, used = t.loads(f"INSERT INTO {t.name}_copy SELECT k FROM {t.name}")
    assert loads == 1 and used == 0, ("a write loads its source once", loads, used)
    assert t.loads(f"SELECT count(k) FROM {t.name}")[1:] == (0, 1), "the next read uses the kept answer"


def one_answer_a_statement(t):
    """A SELECT whose function reads the table it reads sees one snapshot,
    whatever the function does before that: it fails and recovers, it writes,
    or the kept answer ends in the middle."""
    t.foreign()
    t.run(f"CREATE TABLE {t.name}_log (v bigint PRIMARY KEY)")
    value = 3
    for n, before in enumerate((
            "NULL",
            "BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN NULL; END",
            f"BEGIN INSERT INTO {t.name}_log VALUES (-1), (-1); EXCEPTION WHEN unique_violation THEN NULL; END",
            f"BEGIN DROP TABLE {t.name}_none; EXCEPTION WHEN undefined_table THEN NULL; END",
            f"INSERT INTO {t.name}_log SELECT max(k) FROM {t.name}",
            "PERFORM set_config('lakehouse.catalog_table_ttl_sec', '0', true)")):
        t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
        t.run(f"CREATE FUNCTION {t.name}_f{n}() RETURNS bigint LANGUAGE plpgsql STABLE AS "
              f"$$ DECLARE v bigint; BEGIN {before}; SELECT max(k) INTO v FROM {t.name}; RETURN v; END $$"
              .replace("STABLE", "VOLATILE" if "INSERT" in before or "DROP" in before else "STABLE"))
        # under `recorded` the plan loads nothing for the statement to start from
        for source in ("dynamic", "recorded"):
            t.run(f"SET lakehouse.stats_source = {source}")
            t.run(f"DELETE FROM {t.name}_log")
            t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
            t.keep()
            value += 1
            t.commit(str(value))
            got = t.run(f"SELECT count(*), max(k) FROM {t.name} WHERE k = (SELECT {t.name}_f{n}())")
            assert got == [f"1|{value}"], ("one snapshot", before, source, got)


def two_readers(t):
    """A table and a view of it whose owner has another user mapping are read
    under two keys, and one of them may have no kept answer. A partitioned
    table reads its partitions as itself, and one user's views are served."""
    t.foreign()
    name, role = t.name, f"{t.ns}_{t.name}"
    reader = "OPTIONS (s3_access_key 'lakehouse-reader', s3_secret_key 'lakehouse-reader-password')"
    t.run(f"CREATE ROLE {role}")
    try:
        t.run(f"GRANT CREATE ON SCHEMA public TO {role}")
        t.run(f"CREATE USER MAPPING FOR {role} SERVER s {reader}")
        t.run(f"CREATE TABLE {name}_parts (k bigint) PARTITION BY RANGE (k)")
        t.run(f"CREATE FOREIGN TABLE {name}_part PARTITION OF {name}_parts FOR VALUES FROM (0) TO (1000) "
              f"SERVER s OPTIONS (table '{t.ns}.{name}')")
        for source in (name, f"{name}_parts"):
            t.run(f"GRANT SELECT ON {source} TO {role}")
            t.run(f"CREATE VIEW {source}_v AS SELECT k FROM {source}")
            t.run(f"ALTER VIEW {source}_v OWNER TO {role}")
            t.run(f"CREATE VIEW {source}_own AS SELECT k FROM {source}")
        value = 3
        for left, right in ((name, f"{name}_v"), (f"{name}_v", name), (name, f"{name}_parts_v"),
                            (f"{name}_parts", f"{name}_v")):
            for source in ("dynamic", "recorded"):
                t.run(f"SET lakehouse.stats_source = {source}")
                # only `left` has a kept answer: a new setting drops the others
                t.run("SET lakehouse.catalog_table_ttl_sec = 0")
                t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
                kept = t.run(f"SELECT max(k) FROM {left}")
                value += 1
                trino(f"INSERT INTO {t.remote} VALUES {value}")
                assert t.run(f"SELECT max(k) FROM {left}") == kept, "the kept answer is in play"
                got = t.run(f"SELECT (SELECT max(k) FROM {left}), (SELECT max(k) FROM {right})")
                assert got == [f"{value}|{value}"], ("one snapshot", left, right, source, got)
        t.keep()
        t.commit(str(value + 1))
        t.served(f"SELECT max(a.k) FROM {name} a JOIN {name}_own b USING (k) JOIN {name}_parts_own c USING (k)",
                 [str(value)])
    finally:
        t.run(f"DROP OWNED BY {role} CASCADE")
        t.run(f"DROP USER MAPPING IF EXISTS FOR {role} SERVER s")
        t.run(f"DROP ROLE {role}")


def another_user_runs_the_plan(t):
    """A plan made for one user and run for another: its readers were one
    user's when it was made, and are two."""
    t.foreign()
    name, role = t.name, f"{t.ns}_{t.name}"
    t.run(f"CREATE ROLE {role}")
    try:
        t.run(f"CREATE USER MAPPING FOR {role} SERVER s OPTIONS "
              "(s3_access_key 'lakehouse-reader', s3_secret_key 'lakehouse-reader-password')")
        t.run(f"CREATE VIEW {name}_own AS SELECT k FROM {name}")
        t.run(f"GRANT SELECT ON {name}, {name}_own TO {role}")
        t.run("SET plan_cache_mode = force_generic_plan")
        query = f"SELECT (SELECT max(k) FROM {name}_own), (SELECT max(k) FROM {name})"
        t.run(f"{query} \\parse two\n")
        run = "\\bind_named two \\g\n"
        assert t.run(run) == ["3|3"]
        trino(f"INSERT INTO {t.remote} VALUES 4")
        assert t.run(run) == ["3|3"], "the plan is served"
        t.run(f"SET ROLE {role}")
        assert t.run(run) == ["4|4"], "the plan run for another user"
    finally:
        t.run("RESET ROLE")
        t.run(f"DROP OWNED BY {role} CASCADE")
        t.run(f"DROP USER MAPPING IF EXISTS FOR {role} SERVER s")
        t.run(f"DROP ROLE {role}")


def role_changes_in_a_portal(t):
    """SET ROLE between a portal's Bind and its first row. Its scans have
    their user from the Bind; the count alone, which opens at its first row,
    must have the same, or it reads by another user's token what the catalog
    has now, beside a kept answer. A row to lock that was updated meanwhile
    starts the sub plans again, as the user of that moment: such a SELECT
    asks."""
    t.foreign()
    name, role = t.name, f"{t.ns}_{t.name}"
    count = f"SELECT (SELECT max(k) FROM {name}), (SELECT count(*) FROM {name})"
    lock = (f"SELECT (SELECT max(k) FROM {name}), (SELECT count(k) FROM {name} WHERE k > h.z) "
            f"FROM {name}_h h FOR UPDATE")
    t.run(f"CREATE TABLE {name}_h AS SELECT 0::bigint AS z")

    t.run(f"CREATE ROLE {role} SUPERUSER")
    try:
        t.run(f"CREATE USER MAPPING FOR {role} SERVER s OPTIONS "
              f"(s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}', token 'another')")
        with portals(t.run("SELECT current_database()")[0]) as send:
            if t.stock:
                send(*command("LOAD 'anvai_lake_fdw'"))
            for query, age, last in ((count, "5min", 4), (count, "0", 5), (lock, "5min", 6), (lock, "0", 7)):
                send(*command(f"SET lakehouse.catalog_table_ttl_sec = '{age}'"))
                assert send(*command(count)) == [f"{last - 1}|{last - 1}"]
                trino(f"INSERT INTO {t.remote} VALUES {last}")
                send(*command("BEGIN"))
                send(parse(query), bind("c"))
                send(*command(f"SET ROLE {role}"))
                t.run(f"UPDATE {name}_h SET z = 0")
                rows = send(execute("c"))
                want = last - 1 if query == count and age != "0" else last
                assert rows == [f"{want}|{want}"], ("one snapshot in a portal", query, age, rows)
                send(*command("COMMIT"))
                send(*command("RESET ROLE"))
    finally:
        t.run(f"DROP USER MAPPING IF EXISTS FOR {role} SERVER s")
        t.run(f"DROP ROLE {role}")


def own_writes_of_a_managed_table(t):
    """A write notes the rows it replaces by their place in the files it read.
    An answer kept under another token may name the files another engine has
    rewritten since: read by it, the transaction would see such a row again,
    beside the new one. So it asks until it ends."""
    t.managed()
    name, role = t.name, f"{t.ns}_{t.name}"
    view = f"SELECT k FROM {name}_v ORDER BY k"
    t.run(f"CREATE ROLE {role}")
    try:
        t.run(f"CREATE USER MAPPING FOR {role} SERVER s OPTIONS "
              f"(s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}', token 'another')")
        t.run(f"CREATE VIEW {name}_v AS SELECT k FROM {name}")
        t.run(f"GRANT SELECT ON {name} TO {role}")
        t.run(f"ALTER VIEW {name}_v OWNER TO {role}")

        def rewritten(value, run, query=view):
            """The query's answer is kept; then its files are rewritten."""
            old = run(query)
            t.commit(str(value))
            trino(f"ALTER TABLE {t.remote} EXECUTE optimize")
            assert run(query) == old, "the kept answer is in play"

        rewritten(4, t.run)
        t.run("BEGIN")
        t.run(f"UPDATE {name} SET k = 20 WHERE k = 2")
        assert t.run(view) == ["1", "3", "4", "20"], "an UPDATE of its own"
        t.run("ROLLBACK")
        # what the transaction read ended the old answer; the next one is kept
        assert t.run(view) == ["1", "2", "3", "4"]
        t.served(view, ["1", "2", "3", "4"])
        rewritten(5, t.run)
        t.run("BEGIN")
        t.run(f"DELETE FROM {name} WHERE k = 1")
        assert t.run(view) == ["2", "3", "4", "5"], "a DELETE of its own"
        t.run("COMMIT")
        with portals(t.run("SELECT current_database()")[0]) as send:
            # the second one's plan starts from the kept answer, and hands it
            # to the portal: one user and one token are enough
            for value, query in ((6, view), (7, f"SELECT k FROM {name} ORDER BY k")):
                rewritten(value, lambda text: send(*command(text)), query)
                send(*command("BEGIN"))
                send(parse(query), bind("c"))
                send(*command(f"UPDATE {name} SET k = 20 WHERE k = 2"))
                rows = send(execute("c"))
                assert not {"2", "20"} <= set(rows), ("a portal bound before the write", query, rows)
                send(*command("ROLLBACK"))
    finally:
        t.run("ROLLBACK")
        t.run(f"DROP OWNED BY {role} CASCADE")
        t.run(f"DROP USER MAPPING IF EXISTS FOR {role} SERVER s")
        t.run(f"DROP ROLE {role}")


def runs_nothing_inside(t):
    """What may be served, and what may not, by the parts of the SELECT."""
    t.foreign()
    name = t.name
    sees = f"(SELECT max(k) FROM {name})"
    t.run(f"CREATE FUNCTION {name}_id(v bigint) RETURNS bigint LANGUAGE sql IMMUTABLE AS 'SELECT v'")
    t.run(f"CREATE DOMAIN {name}_dom AS bigint")
    t.run(f"CREATE TYPE {name}_row AS (v bigint)")
    t.run(f"CREATE VIEW {name}_plain AS SELECT k FROM {name}")
    t.run(f"CREATE VIEW {name}_calls AS SELECT {name}_id(k) AS k FROM {name}")
    t.run(f"CREATE TABLE {name}_local AS SELECT 1::{name}_dom AS d, 1 AS n")
    t.run(f"CREATE SEQUENCE {name}_seq")
    t.run(f"CREATE TABLE {name}_ruled (v int)")
    t.run(f"CREATE RULE r AS ON INSERT TO {name}_ruled DO ALSO SELECT max(k) FROM {name}")
    t.run(f"CREATE FUNCTION {name}_lt(a bigint, b bigint) RETURNS boolean LANGUAGE sql IMMUTABLE AS 'SELECT a < b'")
    t.run(f"CREATE OPERATOR <<< (LEFTARG = bigint, RIGHTARG = bigint, FUNCTION = {name}_lt)")
    t.run(f"CREATE OPERATOR CLASS {name}_ops FOR TYPE bigint USING btree AS OPERATOR 1 <<<, OPERATOR 3 =, "
          "FUNCTION 1 btint8cmp(bigint, bigint)")
    served = [
        f"SELECT max(k) FROM {name}",
        f"SELECT max(k) FROM {name}_plain",
        f"WITH c AS (SELECT k FROM {name}) SELECT max(a.k) FROM c a JOIN c b USING (k)",
        f"SELECT max(k) FROM (SELECT k, rank() OVER (ORDER BY k) FROM {name} ORDER BY k LIMIT 9) x WHERE now() > '2020-01-01'",
        f"SELECT max(k) FROM {name} WHERE k::text::numeric > 0 AND k <> ALL (ARRAY[-1, -2]::bigint[])",
        f"SELECT {sees} FROM {name}_local",
        f"SELECT max(v) FROM {name}, jsonb_to_record(jsonb_build_object('v', k)) AS r(v bigint)",
        f"SELECT max(k) FROM {name} \\bind\n",
        f"/* a comment */ SELECT max(k) FROM {name};",
    ]
    asks = [
        f"INSERT INTO {name}_ruled VALUES (1)",
        f"SELECT max({name}_id(k)) FROM {name}",
        f"SELECT max(k) FROM {name}_calls",
        f"SELECT max(k) FROM {name} WHERE {name}_id(1) = 1",
        f"SELECT max(k) FROM {name} WHERE random() >= 0",
        f"SELECT setval('{name}_seq', {sees})",
        f"SELECT max(k::{name}_dom) FROM {name}",
        f"SELECT {sees} FROM {name}_local WHERE d = 1",
        f"SELECT {sees} FROM {name}_local FOR UPDATE",
        f"SELECT {sees} FROM (SELECT n FROM {name}_local FOR SHARE) x",
        f"SELECT max((ROW(k)::{name}_row).v) FROM {name}",
        f"SELECT max(k) FROM {name}, jsonb_to_record(jsonb_build_object('v', k)) AS r(v {name}_dom)",
        f"SELECT max(k) FROM {name}, XMLTABLE('/r' PASSING ('<r>1</r>'::xml) COLUMNS d {name}_dom PATH '.')",
        f"SELECT max(k) FROM (SELECT k FROM {name} ORDER BY k USING <<< LIMIT 99) x",
        f"SELECT max(k) FROM {name}, JSON_TABLE('[1]', '$[*]' COLUMNS (d {name}_dom PATH '$'))",
        f"SELECT max(k) FROM {name} WHERE JSON_VALUE('1', '$' RETURNING {name}_dom) = 1",
        f"SELECT max(k) FROM {name} WHERE pg_input_is_valid('1', '{name}_dom')",
        f"SELECT max(k) FROM {name} WHERE fmgr_sql_validator('{name}_id(bigint)'::regprocedure) IS NOT NULL",
        f"SELECT max(k) FROM {name} WHERE xpath_exists('//v', query_to_xml('SELECT 1 AS v', false, false, ''))",
        f"SELECT max(k) FROM {name} WHERE table_to_xml('{name}_local'::regclass, false, false, '') IS NOT NULL",
    ]
    t.run(f"CREATE FUNCTION {name}_cmp(a json, b json) RETURNS int LANGUAGE sql IMMUTABLE AS "
          "'SELECT bttextcmp(a::text, b::text)'")
    for n, op in enumerate(("<", "<=", "=", ">=", ">")):
        t.run(f"CREATE FUNCTION {name}_j{n}(a json, b json) RETURNS boolean LANGUAGE sql IMMUTABLE AS "
              f"'SELECT a::text {op} b::text'")
        t.run(f"CREATE OPERATOR {'<<|,<=|,==|,>=|,>>|'.split(',')[n]} (LEFTARG = json, RIGHTARG = json, FUNCTION = {name}_j{n})")
    t.run(f"CREATE OPERATOR CLASS {name}_jops DEFAULT FOR TYPE json USING btree AS OPERATOR 1 <<|, "
          f"OPERATOR 2 <=|, OPERATOR 3 ==|, OPERATOR 4 >=|, OPERATOR 5 >>|, FUNCTION 1 {name}_cmp(json, json)")
    # a column the query does not name is converted all the same
    t.run(f"CREATE FOREIGN TABLE {name}_typed (k {name}_dom) SERVER s OPTIONS (table '{t.ns}.{name}')")
    t.run("CREATE SERVER other FOREIGN DATA WRAPPER "
          f"{'lakehouse_fdw' if t.stock else 'lh'} OPTIONS (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}/')")
    t.run(f"CREATE USER MAPPING FOR CURRENT_USER SERVER other OPTIONS (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}')")
    t.run(f"CREATE FOREIGN TABLE {name}_other (k bigint) SERVER other OPTIONS (table '{t.ns}.{name}')")
    asks += [
        f"SELECT max(k::text::bigint) FROM (SELECT to_json(k) AS k FROM {name} UNION SELECT '1'::json) x",
        f"SELECT {sees} FROM {name}_typed, generate_series(1, 1) LIMIT 1",
        f"SELECT max(a.k) FROM {name} a FULL JOIN {name}_other b ON a.k = b.k WHERE b.k IS NOT NULL",
    ] + [f"SELECT max(k) FROM {name} WHERE {call} IS NOT NULL" for call in (
        f"array_in('{{4}}', '{name}_dom'::regtype, -1)", f"domain_in('4', '{name}_dom'::regtype, -1)",
        f"record_in('(4)', '{name}_row'::regtype, -1)", "range_in('[1,4)', 'int8range'::regtype, -1)",
        "multirange_in('{[1,4)}', 'int8multirange'::regtype, -1)")]
    try:
        t.run("SELECT '<v/>'::xml")
    except AssertionError:  # a server built without libxml
        asks = [query for query in asks if "xml" not in query.lower()]
    value = 3
    for queries, serve in ((served, True), (asks, False)):
        for query in queries:
            t.keep()
            old = value
            value += 1
            t.commit(str(value))
            if serve:
                if not t.stock:
                    t.served(query, [str(old)])
                else:
                    got = t.run(query)
                    assert got == [str(old)], ("served", query, got)
            else:
                t.asks(query, [str(value)])
            t.run("SET lakehouse.catalog_table_ttl_sec = 0")
            t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")


def clients_text_in_a_function(t):
    """A function that runs the client's own text while a literal of that text
    is parsed, or a parameter bound: its statement asks, as the client's does."""
    t.foreign()
    schema = f"{t.name}_shadow"
    t.run(f"CREATE SCHEMA {schema}")
    t.run(f"""CREATE FUNCTION {t.name}_again(v text) RETURNS boolean LANGUAGE plpgsql STABLE
        SET search_path = pg_catalog, public AS $$
        DECLARE r record;
        BEGIN
            IF current_setting('probe.inside', true) = '1' THEN RETURN true; END IF;
            PERFORM set_config('probe.inside', '1', false);
            EXECUTE current_query() INTO r USING 'x'::text;
            PERFORM set_config('probe.seen', r.m::text, false);
            PERFORM set_config('probe.inside', '0', false);
            RETURN true;
        END $$""")
    t.run(f"CREATE DOMAIN {schema}.text AS pg_catalog.text CHECK (public.{t.name}_again(VALUE))")
    value = 3
    for part, bind in (("'{a}'::text[]", ""), ("$1::text", " \\bind a\n")):
        t.keep()
        value += 1
        t.commit(str(value))
        t.run("SET probe.seen = 'nothing'")
        t.run(f"SET search_path = {schema}, pg_catalog, public")
        # the outer value first: the function has run before it is read
        got = t.run(f"SELECT (SELECT max(k) FROM public.{t.name}) AS m, current_setting('probe.seen') "
                    f"AS seen, {part} IS NULL AS n{bind}")
        t.run("RESET search_path")
        assert got == [f"{value}|{value}|f"], ("the client's text in a function", part, value, got)


def explain_in_a_functions_cursor(t):
    """EXPLAIN is planned from the text of the portal it runs in, which is a
    function's own in a loop over it: that one asks too, while a parameter is
    bound and at the commit, where nothing that asks is around the function."""
    t.foreign()
    # the loop is in the outermost function: a statement around it would ask
    loop = f"""DECLARE r record; seen bigint;
        BEGIN
            FOR r IN EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT k FROM {t.name} LOOP
                seen := coalesce(seen, substring(r."QUERY PLAN" FROM 'rows=([0-9]+)')::bigint);
            END LOOP;"""
    t.run(f"""CREATE FUNCTION {t.name}_seen(v text) RETURNS boolean LANGUAGE plpgsql AS $$ {loop}
            PERFORM set_config('probe.seen', seen::text, false);
            RETURN true;
        END $$""")
    t.run(f"CREATE DOMAIN {t.name}_checked AS text CHECK ({t.name}_seen(VALUE))")
    t.run(f"CREATE TABLE {t.name}_local (v int); CREATE TABLE {t.name}_stored (n bigint)")
    t.run(f"""CREATE FUNCTION {t.name}_store() RETURNS trigger LANGUAGE plpgsql AS $$ {loop}
            INSERT INTO {t.name}_stored VALUES (seen);
            RETURN NULL;
        END $$""")
    t.run(f"CREATE CONSTRAINT TRIGGER c AFTER INSERT ON {t.name}_local DEFERRABLE INITIALLY DEFERRED "
          f"FOR EACH ROW EXECUTE FUNCTION {t.name}_store()")
    t.keep()
    t.commit("4")
    bound = t.run(f"SELECT (SELECT count(k) FROM {t.name}), current_setting('probe.seen'), "
                  f"$1::{t.name}_checked IS NULL \\bind a\n")
    t.keep()
    t.commit("5")
    t.run(f"INSERT INTO {t.name}_local VALUES (1)")
    stored = t.run(f"SELECT n FROM {t.name}_stored")
    assert (bound, stored) == (["4|4|f"], ["5"]), ("EXPLAIN in a function's cursor, at a bind and at a commit",
                                                   bound, stored)


def explain_through_the_protocol(t):
    """EXPLAIN is planned from its portal's text, not from the message's."""
    t.foreign()
    t.keep()
    _, loads, used = t.loads(f"EXPLAIN SELECT max(k) FROM {t.name} \\bind\n")
    assert loads == 0 and used > 0, ("EXPLAIN", loads, used)


def managed_unread_column(t):
    """A managed scan converts columns the query does not name too. The count
    of a managed table alone is run by a statement of a function, and asks."""
    t.managed()
    t.run(f"CREATE DOMAIN {t.name}_dom AS bigint")
    t.run(f"CREATE TABLE {t.name}_typed (k {t.name}_dom) USING lakehouse WITH (write_mode='cow')")
    t.run(f"SELECT lakehouse.attach_table('{t.name}_typed'::regclass, '{t.ns}.{t.name}', 's')")
    t.keep()
    t.commit("4")
    t.served(f"SELECT max(a.k) FROM {t.name} a, (SELECT 1 FROM {t.name} LIMIT 1) x", ["3"])
    t.asks(f"SELECT max(a.k) FROM {t.name} a, (SELECT 1 FROM {t.name}_typed LIMIT 1) x", ["4"])
    t.run("SET lakehouse.catalog_table_ttl_sec = 0")
    t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
    t.keep()
    t.commit("5")
    t.served(f"SELECT count(*), max(k) FROM {t.name}", ["4|4"])
    t.asks(f"SELECT count(*) FROM {t.name}", ["5"])
    t.run("SET lakehouse.catalog_table_ttl_sec = 0")
    t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
    t.keep()
    t.commit("6")
    # the client's text is the very one the function's statement has
    t.asks(f"SELECT count(*) FROM public.{t.name}\\g\n", ["6"])


def catalog_column_hides_a_type(t):
    """A column of a system catalog may be an array of any type, and to_json
    runs the cast function of the type it finds."""
    t.foreign()
    name = t.name
    t.run(f"CREATE TYPE {name}_enum AS ENUM ('a')")
    t.run(f"CREATE FUNCTION {name}_json({name}_enum) RETURNS json LANGUAGE plpgsql STABLE AS "
          f"$$ BEGIN RETURN (SELECT to_json(max(k)) FROM {name}); END $$")
    t.run(f"CREATE CAST ({name}_enum AS json) WITH FUNCTION {name}_json({name}_enum)")
    t.run(f"CREATE TABLE {name}_rows AS SELECT 1 AS n")
    t.run(f"ALTER TABLE {name}_rows ADD COLUMN c {name}_enum DEFAULT 'a'")
    t.run(f"CREATE TABLE {name}_many AS SELECT 'a'::{name}_enum AS c FROM generate_series(1, 100)")
    t.run(f"ANALYZE {name}_many")
    sees = f"SELECT (SELECT max(k) FROM {name})"
    missing = f"FROM pg_attribute a WHERE attrelid = '{name}_rows'::regclass AND attname = 'c'"
    for value, query, theirs in (
            (4, f"{sees}, to_json(attmissingval) {missing}", "[4]"),
            (5, f"{sees}, to_json(a)->>'attmissingval' {missing}", "[5]"),
            (6, f"{sees}, to_jsonb(most_common_vals) FROM pg_stats WHERE tablename = '{name}_many'", "[6]")):
        t.keep()
        t.commit(str(value))
        t.asks(query, [f"{value}|{theirs}"])
        t.run("SET lakehouse.catalog_table_ttl_sec = 0")
        t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")


def many_tables(t):
    """A statement remembers what it observed of 256 tables: one over more
    asks, for a table it reads again might be asked for again. (The catalog
    takes a name in any case: each spelling is another key.)"""
    t.foreign()
    other = f"iceberg.{t.ns}.otherwise"
    trino(f"CREATE TABLE {other} (k bigint)")
    try:
        names = ["".join(c.upper() if n >> i & 1 else c for i, c in enumerate("otherwise")) for n in range(260)]
        t.run("; ".join(f"CREATE FOREIGN TABLE {t.name}_{n} (k bigint) SERVER s OPTIONS (table '{t.ns}.{name}')"
                        for n, name in enumerate(names)))
        value = 3
        for tables, serve in ((20, True), (260, False)):
            t.keep()
            value += 1
            t.commit(str(value))
            rest = " UNION ALL ".join(f"SELECT k FROM {t.name}_{n}" for n in range(tables))
            query = (f"SELECT max(c), count(DISTINCT c) FROM (SELECT count(k) c FROM ({rest}) x UNION ALL "
                     f"SELECT max(k) FROM {t.name} UNION ALL SELECT max(k) FROM {t.name}) z WHERE c > 0")
            got = t.run(query)
            assert got == [f"{value - 1 if serve else value}|1"], ("one snapshot", tables, got)
            t.run("SET lakehouse.catalog_table_ttl_sec = 0")
            t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")
    finally:
        trino(f"DROP TABLE IF EXISTS {other}")


def other_code_reads(t):
    """A table that code of another wrapper or access method reads may run a
    query, so its statement asks. One the planner drops is not opened, and a
    wrapper without a handler fails nothing."""
    t.foreign()
    name = t.name
    library, = t.run("SELECT probin FROM pg_proc WHERE proname = 'lakehouse_fdw_handler'")
    t.run(f"CREATE FUNCTION {name}_handler() RETURNS fdw_handler LANGUAGE c STRICT AS "
          f"'{library}', 'lakehouse_fdw_handler'")
    t.run(f"CREATE FOREIGN DATA WRAPPER {name}_wrapper HANDLER {name}_handler")
    t.run(f"CREATE SERVER {name}_server FOREIGN DATA WRAPPER {name}_wrapper OPTIONS "
          f"(endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}')")
    t.run(f"CREATE USER MAPPING FOR CURRENT_USER SERVER {name}_server OPTIONS "
          f"(s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}')")
    t.run(f"CREATE FOREIGN TABLE {name}_theirs (k bigint) SERVER {name}_server OPTIONS (table '{t.ns}.{name}')")
    t.run(f"CREATE ACCESS METHOD {name}_am TYPE TABLE HANDLER heap_tableam_handler")
    t.run(f"CREATE TABLE {name}_method USING {name}_am AS SELECT 1 AS n")
    t.run(f"CREATE TABLE {name}_heap AS SELECT 1 AS n")
    t.run(f"CREATE FOREIGN DATA WRAPPER {name}_bare")
    t.run(f"CREATE SERVER {name}_none FOREIGN DATA WRAPPER {name}_bare")
    t.run(f"CREATE FOREIGN TABLE {name}_unread (k bigint) SERVER {name}_none")
    assert t.run(f"SELECT * FROM (SELECT k FROM {name}_unread OFFSET 0) x WHERE false") == []
    for value, query in ((4, f"SELECT max(k) FROM {name}, {name}_method"),
                         (5, f"SELECT max(k) FROM {name}_theirs"),
                         (6, f"SELECT max(k) FROM {name} WHERE k > 0 OR k IN (SELECT k FROM {name}_theirs)")):
        t.keep()
        t.commit(str(value))
        t.served(f"SELECT max(k) FROM {name}, {name}_heap", [str(value - 1)])
        t.asks(query, [str(value)])
        t.run("SET lakehouse.catalog_table_ttl_sec = 0")
        t.run("SET lakehouse.catalog_table_ttl_sec = '5min'")


def parquet_commit(t):
    """A direct FDW append advances the catalog between fetches of two
    serial scans. The cursors keep their pin. New scans rebind even the
    files that both snapshots reference (module 21b)."""
    t.foreign()
    db, = t.run("SELECT current_database()")
    user = os.environ.get("PGUSER", "postgres")
    diagnostic = int(t.run("SHOW server_version_num")[0]) >= 190000
    module = "anvai_lake_fdw" if t.stock else "lakehouse"
    query = f"SELECT coalesce(k::text, 'NULL') FROM {t.name}"
    # Add a second file so FETCH 1 leaves an unopened file. No ORDER BY
    # or aggregate can drain the scan before the concurrent commit.
    t.run(f"INSERT INTO {t.name} VALUES (4), (NULL)")
    old = ["1", "2", "3", "4", "NULL"]
    new = sorted(old + ["5", "5", "NULL"])

    def head():
        _, _, table = provider.catalog_identity(t.ns, t.name)
        md = table["metadata"]
        pin = md["current-snapshot-id"]
        snap, = [s for s in md["snapshots"] if s["snapshot-id"] == pin]
        files = t.run("SELECT file_path, record_count, file_size_in_bytes "
                      f"FROM lakehouse.data_files('{t.name}') WHERE snapshot_id_resolved = {pin}")
        assert len(files) == len(set(files)) >= 2, (pin, files)
        return md["table-uuid"], snap, set(files)

    def check_work(run, mode, opens, repeated):
        # Totals in a fresh backend. A file counts as repeated only on
        # the same snapshot, even when the append preserved its bytes.
        if diagnostic:
            hits = repeated if mode == "full" else 0
            work = json.loads(run("SELECT pg_temp.reader_memory()->'parquet_metadata'")[0])
            got = work["opens"], work["hits"], work["parsed"]
            assert got == (opens, hits, opens - hits), (mode, opens, hits, work)

    table, parent, before = head()
    n = len(before)
    with provider.login(db, user) as off, provider.login(db, user) as full:
        readers = (("off", off), ("full", full))
        prefix = {}
        for mode, run in readers:
            run(f"LOAD '{module}'")
            if diagnostic:
                run("SET lakehouse.catalog_table_ttl_sec = 0")
                run("CREATE FUNCTION pg_temp.reader_memory() RETURNS jsonb "
                    f"AS '{module}', 'pg_lakehouse_cache_memory_stats' LANGUAGE C")
                run("SET lakehouse.read_profile = on")
            run("SET max_parallel_workers_per_gather = 0")
            run("SET lakehouse.file_open_concurrency = 1")
            run("SET lakehouse.parquet_validation_ttl_sec = 0")
            run(f"SET lakehouse.parquet_metadata_cache = {mode}")
            assert run("SHOW lakehouse.parquet_metadata_cache") == [mode]
            assert sorted(run(query)) == old, (mode, "warm-up")
            check_work(run, mode, n, 0)
            run("BEGIN")
            run(f"DECLARE c NO SCROLL CURSOR FOR {query}")
            prefix[mode] = run("FETCH 1 FROM c")
            assert len(prefix[mode]) == 1
            check_work(run, mode, n + 1, 1)

        t.run(f"INSERT INTO {t.name} VALUES (5), (5), (NULL)")
        same, child, after = head()
        assert same == table and child["parent-snapshot-id"] == parent["snapshot-id"]
        assert child["snapshot-id"] != parent["snapshot-id"] and child["summary"]["operation"] == "append"
        assert before < after and len(after) == n + 1, (before, after)

        for mode, run in readers:
            rows = sorted(prefix[mode] + run("FETCH ALL FROM c"))
            assert rows == old, (mode, "cursor", rows)
            run("COMMIT")
            check_work(run, mode, 2 * n, n)
            for scan in (1, 2):
                rows = sorted(run(query))
                assert rows == new, (mode, scan, rows)
                check_work(run, mode, 2 * n + scan * len(after), n + (scan - 1) * len(after))


def nothing_is_kept(t):
    """PostgreSQL 17 and 18 have no place for the mark in a plan (module 06n): the
    setting does not exist, and the next statement sees another engine's
    commit, also where the setting's name was given a value."""
    t.foreign()
    try:
        sql(t.run("SELECT current_database()")[0], "LOAD 'anvai_lake_fdw'; SHOW lakehouse.catalog_table_ttl_sec")
    except RuntimeError as error:
        assert 'unrecognized configuration parameter "lakehouse.catalog_table_ttl_sec"' in str(error), error
    else:
        raise AssertionError("lakehouse.catalog_table_ttl_sec exists before PostgreSQL 19")
    names = t.run("SELECT name FROM pg_settings WHERE name LIKE 'lakehouse.%' AND "
                  "short_desc || extra_desc ~ 'catalog_table_ttl_sec|answer the backend kept'")
    assert names == [], ("a description names what is not there", names)
    for value in (3, 4, 5):
        if value > 3:
            t.commit(str(value))
        assert t.run(f"SELECT max(k) FROM {t.name}") == [str(value)], ("a fresh answer", value)


def answers_are_kept(t):
    """One line in place of thirty failed cases, on a server that keeps no answer now."""
    count = f"SELECT count(k) FROM {t.foreign().name}"
    before = t.run(count)
    trino(f"INSERT INTO {t.remote} VALUES 4")
    if t.run(count) != before:
        raise SystemExit("this server keeps no answer: has it seen a commit of unknown outcome in the last ten "
                         "minutes (spec 23 section 4), as fdw-direct-write-check.py makes them? Restart it, or run this first")


STOCK = [parquet_commit, new_column, expired_files, insert_missing_rows, triggers, analyze, replaced_column,
         rollback_keeps, execute_select_asks, execute_params, execute_params_cte,
         explain_execute_params, cursor_asks, routine_asks, deferred_trigger_loop, rule_through_utility,
         event_trigger, rule_actions, rule_in_function, failed_revalidation, cursor_in_a_write, planned_function,
         parallel_functions, domain_check, no_error_of_its_own, create_as_asks,
         one_answer_a_statement, runs_nothing_inside, two_readers, another_user_runs_the_plan,
         role_changes_in_a_portal,
         other_code_reads, many_tables, catalog_column_hides_a_type,
         clients_text_in_a_function, explain_in_a_functions_cursor]
FORK = [expired_after_planning, expired_after_planning_two, reads_still_keep, explain_keeps, explain_through_the_protocol, cancel_drops, new_snapshot, delete_unseen_row, update_unseen_row, delete_through_subquery,
        delete_through_function, prepared_delete, modifying_cte, prepared_modifying_cte, unread_cte,
        execute_delete, one_statement_one_snapshot, managed_new_column,
        managed_unread_column, own_writes_of_a_managed_table]


def main():
    if not __debug__:
        raise RuntimeError("the table answers fixture requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--stock", action="store_true")
    stock = parser.parse_args().stock
    ns = "taoe_" + uuid4().hex[:12]
    name = "taoe_" + uuid4().hex[:8]
    cases = STOCK if stock else STOCK + FORK
    can_keep = int(sql("postgres", "SHOW server_version_num")) >= 190000
    if not can_keep:
        cases = [nothing_is_kept, parquet_commit]
    # a run that breaks one rule may name the cases that pin it (CASES=a,b)
    picked = [case for case in cases if case.__name__ in os.getenv("CASES", "").split(",")]
    cases = picked or cases
    start = time.monotonic()
    failed = {}
    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            wrapper = "" if stock else (
                "CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;")
            sql(name, f"""
                CREATE EXTENSION lakehouse;
                {wrapper}
                CREATE SERVER s FOREIGN DATA WRAPPER {'lakehouse_fdw' if stock else 'lh'} OPTIONS
                    (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
            """)
            # Selecting only parquet_commit needs no answer kept across statements.
            if can_keep and any(case is not parquet_commit for case in cases):
                with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                    if stock:
                        run("LOAD 'anvai_lake_fdw'")
                    run("SET lakehouse.catalog_table_ttl_sec = '5min'")
                    answers_are_kept(Case(ns, run, "first", stock))
            for n, case in enumerate(cases):
                with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                    if stock:
                        run("LOAD 'anvai_lake_fdw'")
                    run("SET lakehouse.catalog_table_ttl_sec = '5min'")
                    try:
                        case(Case(ns, run, f"t{n}", stock))
                    except AssertionError as error:
                        failed[case.__name__] = str(error)[:300]
                        print(f"failed: {case.__name__}: {failed[case.__name__]}", file=sys.stderr, flush=True)
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    finally:
        for table in ("first", *(f"t{n}" for n in range(len(cases)))):
            trino(f"DROP TABLE IF EXISTS iceberg.{ns}.{table}")
        trino(f"DROP SCHEMA IF EXISTS iceberg.{ns}")
    print(json.dumps({"case": "table-answers-other-engine", "stock": stock,
                      "elapsed_seconds": round(time.monotonic() - start, 3),
                      "ran": [case.__name__ for case in cases],
                      "left_out": [case.__name__ for case in STOCK + FORK if case not in cases], "failed": failed}), flush=True)
    assert not failed, failed


if __name__ == "__main__":
    main()
