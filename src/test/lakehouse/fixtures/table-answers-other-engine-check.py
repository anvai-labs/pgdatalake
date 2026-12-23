#!/usr/bin/env python3
"""What a kept table answer may not do (spec 23 §4, "Table answers across
statements"), with Trino as the other engine and one long-lived backend at
the default age.

A kept answer may delay when a read sees another engine's commit. It may not:

- fail a read the catalog's answer would serve. A snapshot, a column or the
  files the kept pointer lacks drop the answer, and the table is loaded once
  more in the same statement;
- decide a write. A statement that writes uses no kept answer, for its target
  or for any other table it reads, in a subquery or in a function it calls.

Each case first proves that the kept answer is in play: a plain read after
Trino's commit still shows the old count. `--stock` runs the cases the stock
package has: no managed table, no FOR VERSION AS OF and no request ledger.
"""

import argparse
import importlib
import json
import os
import sys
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
        assert got == rows and loads == 0 and used > 0, ("a kept answer", got, loads, used)

    def commit(self, values):
        """Another engine's commit, which a kept answer does not show."""
        trino(f"INSERT INTO {self.remote} VALUES {values}")
        if self.kept is not None:
            assert self.run(f"SELECT count(k) FROM {self.name}") == self.kept, "the kept answer is in play"

    def catalog_rows(self):
        out = trino(f"SELECT k FROM {self.remote} ORDER BY k")
        return [int(v) for v in out.split()]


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
    trino(f"ALTER TABLE {t.remote} EXECUTE optimize; "
          "SET SESSION iceberg.expire_snapshots_min_retention = '0s'; "
          f"ALTER TABLE {t.remote} EXECUTE expire_snapshots(retention_threshold => '0s')")
    query = f"SELECT count(k), sum(k) FROM {t.name}"
    assert t.run(query) == ["4|10"], "files the kept pointer names were expired"
    t.served(query, ["4|10"])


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
    t.run(f"CREATE FUNCTION {t.name}_note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
          f"INSERT INTO {t.name}_seen SELECT TG_ARGV[0], x FROM {top} m(x); RETURN NEW; END $$")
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
    t.run(query, "22P02")
    assert t.run(query) == ["4|", "5|50"], "the statement after the failed one"


def one_statement_one_snapshot(t):
    """A tag and a time name another snapshot once the table has moved: a
    second scan of one statement does not follow."""
    t.foreign().keep()
    trino(f"ALTER TABLE {t.remote} ADD COLUMN extra bigint")
    t.commit("(4, 40)")
    t.run(f"ALTER FOREIGN TABLE {t.name} ADD COLUMN extra bigint")
    for selector in ("FOR VERSION AS OF 'main'", f"FOR TIMESTAMP AS OF '{trino('SELECT current_timestamp(6)')}'"):
        # each round starts from the kept answer of the first commit
        t.run("SET lakehouse.stats_source = recorded")
        query = (f"SELECT count(*) FROM (SELECT k FROM {t.name} {selector}) a "
                 f"FULL JOIN (SELECT k, extra FROM {t.name} {selector}) b USING (k) "
                 "WHERE a.k IS NULL OR b.k IS NULL")
        try:
            got = t.run(query)
        except AssertionError:
            continue  # refused: the statement can be run again
        assert got == ["0"], (selector, got)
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


STOCK = [new_column, expired_files, insert_missing_rows, triggers, analyze, replaced_column]
FORK = [reads_still_keep, new_snapshot, delete_unseen_row, update_unseen_row, delete_through_subquery,
        delete_through_function, prepared_delete, modifying_cte, prepared_modifying_cte, unread_cte,
        one_statement_one_snapshot, managed_new_column]


def main():
    if not __debug__:
        raise RuntimeError("the table answers fixture requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--stock", action="store_true")
    stock = parser.parse_args().stock
    ns = "taoe_" + uuid4().hex[:12]
    name = "taoe_" + uuid4().hex[:8]
    cases = STOCK if stock else STOCK + FORK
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
            for n, case in enumerate(cases):
                with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                    if stock:
                        run("LOAD 'anvai_lake_fdw'")
                    run("SET lakehouse.table_max_age = '5min'")
                    try:
                        case(Case(ns, run, f"t{n}", stock))
                    except AssertionError as error:
                        failed[case.__name__] = str(error)[:300]
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    finally:
        for n in range(len(cases)):
            trino(f"DROP TABLE IF EXISTS iceberg.{ns}.t{n}")
        trino(f"DROP SCHEMA IF EXISTS iceberg.{ns}")
    print(json.dumps({"case": "table-answers-other-engine", "stock": stock,
                      "ran": [case.__name__ for case in cases], "failed": failed}), flush=True)
    assert not failed, failed


if __name__ == "__main__":
    main()
