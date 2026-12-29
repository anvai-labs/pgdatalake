#!/usr/bin/env python3
"""A managed table shows a transaction its own writes as a heap table does.

A statement sees what earlier commands of its transaction wrote and deleted,
and nothing of its own; an open cursor stays as it was when it was declared.
Each case runs in one transaction on a managed table and on a heap table with
the same rows, and the output and the rows at its end must be the same. The
TWO_PARTS statements run on the managed table only, which refuses them.
"""

from importlib import import_module
import json

from publication_fixture import sql

writes = import_module("fdw-direct-write-check")

ROWS = "INSERT INTO {0} SELECT g, 'l' || g / 2 FROM generate_series(1, 300) g; "
OWN = "INSERT INTO {0} VALUES (100, 'own'); "
CURSOR = "DECLARE c CURSOR FOR SELECT score FROM {0}; "
# Rows of this transaction, in either write mode.
INSERTS = {
    "a statement that reads what it writes": OWN + "INSERT INTO {0} SELECT score + 1000, label FROM {0}",
    "twice": OWN + "INSERT INTO {0} SELECT score + 1000, label FROM {0}; INSERT INTO {0} SELECT score + 5000, label FROM {0}",
    "a rescan": OWN + "INSERT INTO {0} SELECT a.score + b.score, 'x' FROM {0} a, {0} b WHERE a.score < 3",
    "a function of the statement": OWN + "INSERT INTO {0} SELECT rows_{0}(), 'f' FROM generate_series(1, 3)",
    "a CTE that writes": OWN + "WITH w AS (INSERT INTO {0} VALUES (200, 'w') RETURNING 0 AS x) SELECT (SELECT count(*) FROM {0} WHERE score > w.x) FROM w",
    "a cursor": OWN + CURSOR + "INSERT INTO {0} VALUES (101, 'later'); FETCH ALL c",
    "a cursor and a COPY": OWN + CURSOR + "COPY {0} FROM STDIN;\n102\tcopied\n\\.\nFETCH ALL c",
    "a cursor among many rows": "INSERT INTO {0} SELECT g, 'before' FROM generate_series(1001, 1200) g; " + CURSOR
                                + "INSERT INTO {0} SELECT g, 'after' FROM generate_series(2001, 2200) g; FETCH ALL c",
    "a savepoint": OWN + "SAVEPOINT s; INSERT INTO {0} VALUES (101, 'undone'); ROLLBACK TO s; "
                   "INSERT INTO {0} VALUES (102, 'kept'); INSERT INTO {0} SELECT score + 1000, label FROM {0}",
}
# Rows of the files; a row that is not published yet cannot be changed.
CHANGES = {
    "a cursor and a DELETE": OWN + CURSOR + "DELETE FROM {0} WHERE score = 2; FETCH ALL c",
    "a cursor and an UPDATE": OWN + CURSOR + "UPDATE {0} SET score = score + 50 WHERE score < 4; FETCH ALL c",
    # Deletions are kept in row order, so the later one goes in front.
    "a cursor between two DELETEs": "DELETE FROM {0} WHERE score = 3; " + CURSOR + "DELETE FROM {0} WHERE score = 1; FETCH ALL c",
    "a cursor and a DELETE undone": "DELETE FROM {0} WHERE score = 3; " + CURSOR
                                    + "SAVEPOINT s; DELETE FROM {0} WHERE score = 1; ROLLBACK TO s; FETCH ALL c",
    "a cursor among many DELETEs": "DELETE FROM {0} WHERE score % 2 = 0; " + CURSOR + "DELETE FROM {0} WHERE score > 9; FETCH ALL c",
    "an UPDATE after an INSERT": OWN + "UPDATE {0} SET label = 'x' WHERE score < 4",
    "an UPDATE after an UPDATE": "UPDATE {0} SET label = 'x' WHERE score < 4; UPDATE {0} SET label = 'y' WHERE score = 5",
    "an UPDATE that meets a row twice": "UPDATE {0} a SET score = 700 + v.x FROM (VALUES (2, 1), (2, 1), (3, 2)) v(k, x) WHERE a.score = v.k",
    "a DELETE that meets a row twice": "DELETE FROM {0} a USING (VALUES (2), (2), (3)) v(k) WHERE a.score = v.k",
}
# The trigger deletes row 2 ahead of the statement that fired it (see check).
TRIGGER = "SET LOCAL own.trigger = 'on'; "
# A row that the statement changed already, where SQL wants an error.
ERRORS = {
    "a DELETE of a row that its trigger deleted": TRIGGER + "DELETE FROM {0} WHERE score < 4",
    "an UPDATE of a row that its trigger deleted": TRIGGER + "UPDATE {0} SET label = 'x' WHERE score < 4",
    "a MERGE on a row that its trigger deleted": TRIGGER + "MERGE INTO {0} a USING (VALUES (2)) v(k) ON a.score = v.k "
                                                 "WHEN MATCHED THEN UPDATE SET score = 9",
    "MERGE": "MERGE INTO {0} a USING (VALUES (2), (2)) v(k) ON a.score = v.k WHEN MATCHED THEN UPDATE SET score = 9",
    "MERGE that deletes": "MERGE INTO {0} a USING (VALUES (2), (2)) v(k) ON a.score = v.k WHEN MATCHED THEN DELETE",
}
# Two parts of one statement that change the same table: two scans of the table
# are open, and the table cannot tell which one found the row. Refused.
TWO_PARTS = [
    "WITH d AS (DELETE FROM {0} WHERE score < 4 RETURNING *) DELETE FROM {0} WHERE score < 4",
    "WITH d AS (DELETE FROM {0} WHERE score < 4 RETURNING *), e AS (UPDATE {0} SET label = 'x' WHERE score < 4 RETURNING *) "
    "SELECT (SELECT count(*) FROM d), (SELECT count(*) FROM e)",
]


def outcome(db, table, body, end):
    try:
        rows = sql(db, "SET statement_timeout = '20s'; SET enable_hashjoin = off; SET enable_mergejoin = off; "
                       "SET enable_material = off; SET enable_memoize = off; BEGIN; "
                       + body.format(table) + f"; SELECT 'after', score, label FROM {table}; {end}")
    except RuntimeError as error:
        return str(error).splitlines()[0]
    return sorted(rows.splitlines())


def compare(db, table, cases, failing=False):
    for name, body in cases.items():
        heap, managed = (outcome(db, name_, body, "ROLLBACK") for name_ in ("heap", table))
        assert failing == isinstance(heap, str), (name, heap)
        assert managed == heap, (table, name, managed, heap)


def check(c):
    c.sql("CREATE TABLE heap (score bigint, label text); " + ROWS.format("heap"))
    for table, mode in (("direct", "cow"), ("staged", "staged")):
        c.sql(f"CREATE TABLE {table} (score bigint, label text) USING lakehouse WITH (write_mode = '{mode}'); "
              f"SELECT lakehouse.attach_table('{table}', '{c.db}.{'eventsb' if mode == 'cow' else 'events_part'}', 'fdwcat')")
        c.sql(ROWS.format(table))
    for table in ("heap", "direct", "staged"):
        c.sql(f"CREATE FUNCTION rows_{table}() RETURNS bigint LANGUAGE plpgsql STABLE AS "
              f"'BEGIN RETURN (SELECT count(*) FROM {table} WHERE score > 0); END'")
        compare(c.db, table, INSERTS)
    c.sql("CREATE FUNCTION delete_row_2() RETURNS trigger LANGUAGE plpgsql AS "
          "$$BEGIN EXECUTE format('DELETE FROM %I WHERE score = 2', TG_TABLE_NAME); RETURN NULL; END$$")
    c.sql("SELECT lakehouse.publish_staged('staged')")
    for table in ("heap", "direct", "staged"):
        c.sql(f"CREATE TRIGGER first BEFORE UPDATE OR DELETE ON {table} FOR EACH STATEMENT "
              "WHEN (current_setting('own.trigger', true) = 'on' AND pg_trigger_depth() = 0) EXECUTE FUNCTION delete_row_2()")
    # One full-path index for the transaction. Aborting every deletion
    # removes the abandoned file before another command targets it again.
    result = c.sql("BEGIN; INSERT INTO direct VALUES (999, 'parent'); "
                   "SAVEPOINT gone; DELETE FROM direct WHERE score = 2; "
                   "SELECT count(*) FROM pg_backend_memory_contexts "
                   "WHERE name = 'lakehouse tombstone files'; "
                   "ROLLBACK TO gone; SELECT count(*) FROM direct WHERE score = 2; "
                   "DELETE FROM direct WHERE score = 2; SELECT count(*) FROM direct WHERE score = 2; "
                   "ROLLBACK")
    assert result.splitlines() == ["1", "1", "0"], result
    for table in ("direct", "staged"):
        compare(c.db, table, CHANGES)
        compare(c.db, table, ERRORS, failing=True)
        for body in TWO_PARTS:
            writes.expect_error(c.db, body.format(table), "55000", "cannot determine which managed scan produced the row")

    # What is committed is what the transaction saw.
    for body in (INSERTS["twice"], CHANGES["an UPDATE that meets a row twice"]):
        heap, *managed = (outcome(c.db, table, body, "COMMIT") for table in ("heap", "direct", "staged"))
        assert managed == [heap, heap], (body, managed, heap)
        c.sql("SELECT lakehouse.publish_staged('staged')")
        heap, *managed = (c.sql(f"SELECT score, label FROM {table} ORDER BY 1, 2") for table in ("heap", "direct", "staged"))
        assert managed == [heap, heap], (body, managed, heap)
    print(json.dumps({"case": "managed-own-writes", "own rows": list(INSERTS), "changes": list(CHANGES),
                      "errors": list(ERRORS), "refused": TWO_PARTS}))


if __name__ == "__main__":
    writes.run_database(False, "UTF8", check)
