#!/usr/bin/env python3
"""A managed table shows a transaction its own writes as a heap table does.

A statement sees what earlier commands of its transaction wrote and deleted,
and nothing of its own; an open cursor stays as it was when it was declared.
Each case runs in one transaction on a managed table and on a heap table with
the same rows, and the output and the rows at its end must be the same. The
TWO_PARTS statements run on the managed table only, which refuses them.

CURSORS read on after a rollback to a savepoint, which can free all that the
transaction knew of its writes to the table. A server with assertions overwrites
freed memory. Other work after the rollback does so in any server.

Runs on a fork build, or with --stock where lakehouse_managed is installed.
"""

from importlib import import_module
import json
import subprocess
import sys

from publication_fixture import PSQL, sql
from scan_helper_checks import helpers

writes = import_module("fdw-direct-write-check")
STOCK = "--stock" in sys.argv[1:]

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
# Cursors over an undone change. {1} is a row of one file, {2} one of the other.
# The change comes before the scan of the table starts, as the table refuses one
# under a scan that has started. The scan starts when a FETCH first reads the
# table, which is below the savepoint.
OTHER = "DELETE FROM {0} WHERE score = {2}; "
SAVED = "SAVEPOINT s; DELETE FROM {0} WHERE score = {1}; "
UNDO = ("ROLLBACK TO s; SELECT count(*) FROM (SELECT repeat(md5(g::text), 20) FROM generate_series(1, 5000) g ORDER BY 1) x; "
        "SELECT count(DISTINCT md5(g::text)) FROM generate_series(1, 5000) g; ")
COUNT = "SELECT 'rows', count(*), sum(score) FROM {0}; "
PARALLEL = ("SET LOCAL max_parallel_workers_per_gather = 4; SET LOCAL parallel_setup_cost = 0; "
            "SET LOCAL parallel_tuple_cost = 0; SET LOCAL min_parallel_table_scan_size = 0; ")
HELPERS = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 1e12; SET lakehouse.scan_helpers = 2; "
           "SET lakehouse.scan_parallelism = 32; SET lakehouse.instance_cache = off; ")
SECOND = CURSOR.replace(" c ", " d ")
# The rows of cursor c as a setting, with the row x that came before.
BLOCK = "DO $$DECLARE c refcursor := 'c'; x bigint; rows bigint := 1; seen numeric; BEGIN "
REST = ("seen := x; LOOP FETCH c INTO x; EXIT WHEN NOT FOUND; rows := rows + 1; seen := seen + x; END LOOP; "
        "PERFORM set_config('own.seen', rows || ' rows, sum ' || seen, true), set_config('statement_timeout', '20s', true); "
        "END$$; SELECT current_setting('own.seen')")
CURSORS = {
    **{f"{name} undone": CURSOR + "SAVEPOINT s; " + change + "; FETCH 5 FROM c; " + UNDO + "FETCH 5 FROM c; FETCH ALL c"
       for name, change in {
           "a DELETE": "DELETE FROM {0} WHERE score = {1}",
           "many DELETEs": "DELETE FROM {0} WHERE score > {1} AND score < {1} + 200",
           "a DELETE of every row": "DELETE FROM {0}",
           "an UPDATE": "UPDATE {0} SET score = -score WHERE score BETWEEN {1} AND {1} + 20",
           "an INSERT": "INSERT INTO {0} SELECT 5000 + g, 'undone' FROM generate_series(1, 400) g",
           "a MERGE": "MERGE INTO {0} a USING (VALUES ({1})) v(k) ON a.score = v.k WHEN MATCHED THEN DELETE",
           "a DELETE and an INSERT": "DELETE FROM {0} WHERE score = {1}; INSERT INTO {0} VALUES ({1}, 'undone')",
           "a DELETE of a released savepoint": "SAVEPOINT r; DELETE FROM {0} WHERE score = {1}; RELEASE r",
       }.items()},
    "a DELETE undone before any FETCH": CURSOR + SAVED + UNDO + "FETCH ALL c",
    "a FETCH before the release": CURSOR + "SAVEPOINT s; SAVEPOINT r; DELETE FROM {0} WHERE score = {1}; FETCH 5 FROM c; "
                                  "RELEASE r; FETCH 5 FROM c; " + UNDO + "FETCH ALL c",
    "nested savepoints": CURSOR + "SAVEPOINT s; DELETE FROM {0} WHERE score = {1} + 9; SAVEPOINT r; "
                         "DELETE FROM {0} WHERE score = {1}; FETCH 5 FROM c; ROLLBACK TO r; FETCH 5 FROM c; " + UNDO + "FETCH ALL c",
    "an INSERT after the rollback": CURSOR + SAVED + "FETCH 5 FROM c; " + UNDO
                                    + "INSERT INTO {0} SELECT 5000 + g, 'kept' FROM generate_series(1, 400) g; FETCH ALL c",
    "the cursor between two DELETEs": CURSOR + SAVED + "FETCH 5 FROM c; " + UNDO
                                      + "FETCH ALL c; CLOSE c; DELETE FROM {0} WHERE score = {1} + 1",
    "two cursors": CURSOR + SECOND + SAVED + "FETCH 5 FROM c; FETCH 7 FROM d; " + UNDO + "FETCH 9 FROM c; FETCH ALL d; FETCH ALL c",
    "a second cursor declared under the savepoint": CURSOR + SAVED + SECOND + "FETCH 5 FROM c; FETCH ALL d; " + UNDO + "FETCH ALL c",
    # The state of one table goes, and that of the other may stay.
    "writes to two tables undone": CURSOR + "SAVEPOINT s; INSERT INTO direct VALUES (-1, 'undone'); INSERT INTO staged VALUES (-1, 'undone'); "
                                   "FETCH 5 FROM c; " + UNDO + "FETCH ALL c",
    "writes to two tables undone, one made again": CURSOR + "SAVEPOINT s; DELETE FROM direct WHERE score = {1}; DELETE FROM staged WHERE score = {1}; "
                                                   "FETCH 5 FROM c; " + UNDO + "INSERT INTO {0} VALUES (-1, 'undone'); "
                                                   "FETCH 5 FROM c; ROLLBACK TO s; FETCH ALL c",
    "a cursor that reads the table again and again":
        "SET LOCAL enable_seqscan = on; DECLARE c CURSOR FOR SELECT k, score FROM generate_series(1, 3) k, "
        "LATERAL (SELECT score FROM {0} WHERE score % 3 = k - 1 OFFSET 0) a; " + SAVED + "FETCH 5 FROM c; " + UNDO + "FETCH ALL c",
    # The queries beside the cursor have workers. A cursor never has (see cursor_plans).
    "a cursor beside parallel plans": PARALLEL + COUNT + CURSOR + COUNT + SAVED + "FETCH 5 FROM c; " + COUNT + UNDO + COUNT + "FETCH ALL c",
    "a cursor that has given rows of something else": "DECLARE c CURSOR FOR SELECT -g FROM generate_series(1, 100) g UNION ALL "
                                                      "SELECT score FROM {0}; FETCH 1 FROM c; " + SAVED + "FETCH 105 FROM c; "
                                                      + UNDO + "FETCH ALL c",
    "an exception handler": BLOCK + "OPEN c FOR SELECT score FROM {0}; BEGIN DELETE FROM {0} WHERE score = {1}; "
                            "FETCH c INTO x; PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; " + REST,
    # The table refuses this DELETE, and a heap undoes it. No write state is made,
    # so nothing is freed under the scan: this is for a scan that goes on across
    # blocks that were undone. Each round asks the catalog, so the loop takes
    # only some rows of each file.
    "an exception handler in a loop": "DO $$DECLARE x bigint; rows bigint := 0; BEGIN FOR x IN SELECT score FROM {0} WHERE score % 20 = 0 LOOP "
                                      "BEGIN DELETE FROM {0} WHERE score = {1}; RAISE EXCEPTION 'undone'; "
                                      "EXCEPTION WHEN OTHERS THEN rows := rows + 1; END; END LOOP; "
                                      "PERFORM set_config('own.seen', rows || ' rows', true); END$$; SELECT current_setting('own.seen')",
    "a cancel in the middle of a scan": CURSOR + "SET LOCAL statement_timeout = '1500ms'; " + BLOCK
                                        + "BEGIN DELETE FROM {0} WHERE score = {1}; FETCH c INTO x; "
                                        "PERFORM pg_sleep(0.05) FROM {0}; RAISE 'not cancelled'; "
                                        "EXCEPTION WHEN query_canceled THEN NULL; END; " + REST,
}
# The state is older than the savepoint. The rollback cuts from it the rows and
# the deletions made since, and new rows take their places. The cursor stands
# after {3} rows: in a file, in the transaction's own rows, or in the segments
# of a staged table, for which it has passed all its own rows.
OLDER = (OTHER + "INSERT INTO {0} SELECT 3000 + g, 'own' FROM generate_series(1, 50) g; " + CURSOR + "SAVEPOINT s; "
         "DELETE FROM {0} WHERE score = {1}; INSERT INTO {0} SELECT 4000 + g, 'undone' FROM generate_series(1, 400) g; ")
NEW = "INSERT INTO {0} SELECT 5000 + g, 'new' FROM generate_series(1, 700) g; "
CUT = {
    "rows cut": OLDER + "FETCH {3} FROM c; " + UNDO + "FETCH ALL c",
    "rows cut, and new ones in their places": OLDER + "FETCH {3} FROM c; " + UNDO + NEW + "FETCH ALL c",
    "rows cut twice": OLDER + "SAVEPOINT r; DELETE FROM {0} WHERE score = {1} + 2; "
                      "INSERT INTO {0} SELECT 4500 + g, 'undone' FROM generate_series(1, 400) g; FETCH {3} FROM c; ROLLBACK TO r; "
                      "INSERT INTO {0} SELECT 4500 + g, 'undone' FROM generate_series(1, 90) g; FETCH 3 FROM c; " + UNDO + NEW + "FETCH ALL c",
    "the first deletions of the transaction cut": "INSERT INTO {0} VALUES (3001, 'own'); " + CURSOR + "SAVEPOINT s; DELETE FROM {0} "
                                                  "WHERE score < 1300; FETCH {3} FROM c; " + UNDO + NEW + "FETCH ALL c",
}
# A commit reads a cursor that is held from its start once more.
HELD = ("DECLARE c CURSOR WITH HOLD FOR SELECT score FROM {0}; " + SAVED + "FETCH 5 FROM c; " + UNDO
        + "FETCH 3 FROM c; COMMIT; FETCH ALL c; CLOSE c")
# A change under a scan that has started, which a heap allows.
STARTED = [CURSOR + "FETCH 5 FROM c; DELETE FROM {0} WHERE score = 20",
           CURSOR + SAVED + "FETCH 5 FROM c; ROLLBACK TO s; DELETE FROM {0} WHERE score = 20",
           CURSOR + "FETCH 5 FROM c; UPDATE {0} SET score = 0 WHERE score = 20"]
# PostgreSQL refuses these under any open cursor of the table.
IN_USE = ["TRUNCATE {0}", "DROP TABLE {0}", "ALTER TABLE {0} ENABLE ROW LEVEL SECURITY"]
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


def cursor_plans(db):
    """What the scans of a cursor run with.

    DECLARE asks for no parallel plan, so a cursor has no workers. A scan has no
    helpers while it holds write state with changes. After a rollback has freed
    that, the next pass of the scan may have them, also beside a later change,
    which the cursor does not see.
    """
    query = "SELECT score FROM direct WHERE score > 2"
    assert "Workers Launched: 0" not in (plan := sql(db, PARALLEL.replace("LOCAL ", "") + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + query)), plan
    assert "Workers Launched: " in plan, plan
    plan = sql(db, PARALLEL.replace("LOCAL ", "") + "EXPLAIN (COSTS OFF) DECLARE c CURSOR FOR " + query)
    assert "Gather" not in plan and "Parallel" not in plan, plan
    if STOCK:
        return
    # auto_explain sends the plan of the cursor to the client as it closes.
    passes = ("LOAD 'auto_explain'; SET auto_explain.log_min_duration = 0; SET auto_explain.log_analyze = on; "
              "SET auto_explain.log_level = 'notice'; " + HELPERS + "BEGIN; "
              "DECLARE c CURSOR FOR SELECT k, score FROM generate_series(1, 3) k, LATERAL (SELECT score FROM direct WHERE k > 0 OFFSET 0) a; "
              "SAVEPOINT s; DELETE FROM direct WHERE score = 20; FETCH 5 FROM c; {} FETCH ALL c; CLOSE c; ROLLBACK")
    wanted = sql(db, "SELECT k, score FROM generate_series(1, 3) k, direct").splitlines()
    for end, started in (("ROLLBACK TO s;", True), ("", False),
                         ("ROLLBACK TO s; INSERT INTO direct VALUES (-1, 'later');", True)):
        result = subprocess.run(PSQL + ["-d", db], input=passes.format(end), capture_output=True, text=True, timeout=35)
        assert result.returncode == 0 and sorted(result.stdout.splitlines()) == sorted(wanted), (end, result)
        plan = result.stderr[result.stderr.index("DECLARE c CURSOR"):]
        assert (helpers(plan)[1] > 0) == started, (end, helpers(plan), plan)


def check(c):
    if STOCK:
        c.sql("CREATE EXTENSION lakehouse_managed")
    c.sql("CREATE TABLE heap (score bigint, label text); " + ROWS.format("heap"))
    for table, mode in (("direct", "cow"), ("staged", "staged")):
        c.sql(f"CREATE TABLE {table} (score bigint, label text) USING lakehouse; "
              f"SELECT lakehouse.attach_table('{table}', '{c.db}.{'eventsb' if mode == 'cow' else 'events_part'}', 'fdwcat'); "
              f"SELECT lakehouse.set_table_option('{table}', 'write_mode', '{mode}')")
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

    # A second file. The cursor stands in either of the two, and the first
    # write of the transaction comes before the savepoint or after it.
    for table in ("heap", "direct", "staged"):
        c.sql(f"INSERT INTO {table} SELECT 1000 + g, 'second' FROM generate_series(1, 300) g")
    c.sql("SELECT lakehouse.publish_staged('staged')")
    cursors = {f"{name}, near {row}, {first or 'no write before'}": (first + body).format("{0}", row, other)
               for name, body in {**CURSORS, "held": HELD}.items()
               for row, other in ((20, 1003), (1020, 3)) for first in ("", OTHER)}
    held = {name: body for name, body in cursors.items() if name.startswith("held")}
    for table in ("direct", "staged"):
        assert c.sql(f"SELECT count(*) FROM lakehouse.data_files('{table}')") == "2", table
        compare(c.db, table, {name: body for name, body in cursors.items() if name not in held})
        for body in STARTED:
            writes.expect_error(c.db, "BEGIN; " + body.format(table, 20), "55000", "cannot determine which managed scan produced the row")
        for body in IN_USE:
            writes.expect_error(c.db, f"BEGIN; {CURSOR.format(table)}SAVEPOINT s; {body.format(table)}", "55006", "being used by active queries")
    cursor_plans(c.db)
    # Rows of committed, unpublished segments, which a scan of a staged table
    # reads last. The direct table reads them from a file.
    for table in ("heap", "direct", "staged"):
        c.sql(f"INSERT INTO {table} SELECT 2000 + g, 'segment' FROM generate_series(1, 300) g")
    for table in ("direct", "staged"):
        compare(c.db, table, {f"{name}, near {row}, after {n}": body.format("{0}", row, other, n) for name, body in CUT.items()
                              for row, other in ((20, 1003), (1020, 3)) for n in (5, 620, 700, 920)})
    for name, body in held.items():
        heap, *managed = (outcome(c.db, table, body, "") for table in ("heap", "direct", "staged"))
        assert isinstance(heap, list) and managed == [heap, heap], (name, managed, heap)
        c.sql("SELECT lakehouse.publish_staged('staged')")

    # What is committed is what the transaction saw.
    for body in (INSERTS["twice"], CHANGES["an UPDATE that meets a row twice"]):
        heap, *managed = (outcome(c.db, table, body, "COMMIT") for table in ("heap", "direct", "staged"))
        assert managed == [heap, heap], (body, managed, heap)
        c.sql("SELECT lakehouse.publish_staged('staged')")
        heap, *managed = (c.sql(f"SELECT score, label FROM {table} ORDER BY 1, 2") for table in ("heap", "direct", "staged"))
        assert managed == [heap, heap], (body, managed, heap)
    print(json.dumps({"case": "managed-own-writes", "own rows": list(INSERTS), "changes": list(CHANGES),
                      "cursors": [*CURSORS, *CUT, "held over a commit"], "errors": list(ERRORS), "refused": TWO_PARTS}))


if __name__ == "__main__":
    writes.run_database(STOCK, "UTF8", check)
