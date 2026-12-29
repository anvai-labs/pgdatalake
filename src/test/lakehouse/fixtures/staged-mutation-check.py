#!/usr/bin/env python3
"""UPDATE, DELETE and MERGE on a managed table in staged mode (spec 15 §3.6).

Every transaction runs on the managed table and on a heap table with the same
rows. The managed table must then hold what the heap table holds, and so must
the lake but for the rows not yet published. The lake is read without the
extension: manifests with avro, data files with Arrow.
"""

from importlib import import_module
import json
from threading import Thread
import time

writes = import_module("fdw-direct-write-check")

START = "INSERT INTO {0} SELECT g, 'l' || g FROM generate_series(1, 40) g"
NEWER = "newer snapshot than this table reads"
# Each is one transaction, on rows that are all published.
CHANGES = {
    "a DELETE": "DELETE FROM {0} WHERE score = 1 RETURNING *",
    "a DELETE of nothing": "DELETE FROM {0} WHERE score = -1 RETURNING *",
    "an UPDATE": "UPDATE {0} SET label = 'u' WHERE score IN (2, 3) RETURNING *",
    "an UPDATE of the key": "UPDATE {0} SET score = score + 1000 WHERE score = 4",
    "the same row again": "UPDATE {0} SET label = 'v' WHERE score = 2",
    "INSERT, then DELETE": "INSERT INTO {0} VALUES (101, 'i'); DELETE FROM {0} WHERE score = 5",
    "DELETE, then INSERT": "DELETE FROM {0} WHERE score = 6; INSERT INTO {0} VALUES (102, 'i')",
    "INSERT, then UPDATE": "INSERT INTO {0} VALUES (103, 'i'); UPDATE {0} SET label = 'w' WHERE score = 7",
    "UPDATE, then INSERT, then DELETE": "UPDATE {0} SET label = 'w' WHERE score = 8; INSERT INTO {0} VALUES (104, 'i'); "
                                        "DELETE FROM {0} WHERE score = 9",
    "a MERGE": "MERGE INTO {0} a USING (VALUES (10, 'd'), (11, 'm'), (105, 'n')) v(k, l) ON a.score = v.k "
               "WHEN MATCHED AND l = 'd' THEN DELETE WHEN MATCHED THEN UPDATE SET label = l "
               "WHEN NOT MATCHED THEN INSERT VALUES (k, l)",
    "a statement with two parts": "WITH d AS (DELETE FROM {0} WHERE score = 12 RETURNING *) INSERT INTO {0} SELECT score + 2000, label FROM d",
    "the DELETE undone": "INSERT INTO {0} VALUES (106, 'i'); SAVEPOINT s; DELETE FROM {0} WHERE score = 13; ROLLBACK TO s",
    "the INSERT undone": "SAVEPOINT s; INSERT INTO {0} VALUES (107, 'i'); ROLLBACK TO s; DELETE FROM {0} WHERE score = 14",
    "one of two UPDATEs undone": "UPDATE {0} SET label = 'x' WHERE score = 15; SAVEPOINT s; UPDATE {0} SET label = 'y' "
                                 "WHERE score = 16; ROLLBACK TO s; DELETE FROM {0} WHERE score = 17",
    "a cursor": "DECLARE c CURSOR FOR SELECT score FROM {0} WHERE score IN (18, 19); DELETE FROM {0} WHERE score = 18; FETCH ALL c",
    "every row": "UPDATE {0} SET score = score + 1",
    "all undone": "DELETE FROM {0}; ROLLBACK; BEGIN",
    "all rows": "DELETE FROM {0}",
    "rows after that": START,
}


def lake(c, table="events"):
    """Every row of the table's current snapshot."""
    objects, md = c.origin["objects"], json.loads(c.origin["state"][table]["metadata"])
    if md["current-snapshot-id"] is None:
        return []
    def read(uri):
        return objects["/" + uri.split("://", 1)[1]]
    snap = next(s for s in md["snapshots"] if s["snapshot-id"] == md["current-snapshot-id"])
    return sorted(row for manifest in writes.avro_records(read(snap["manifest-list"]))
                  for entry in writes.avro_records(read(manifest["manifest_path"])) if entry["status"] != 2
                  for row in writes.rows_of(read(entry["data_file"]["file_path"])))


def rows(c, table):
    text = c.sql(f"SELECT coalesce(json_agg(json_build_array(score, label) ORDER BY score, label), '[]') FROM {table}")
    return [tuple(row) for row in json.loads(text)]


def pending(c, table="st"):
    text = c.sql("SELECT coalesce(json_agg(r), '[]') FROM lakehouse.lakehouse_delta_segments, "
                 f"json_array_elements(convert_from(payload, 'UTF8')::json) r WHERE relid = '{table}'::regclass AND NOT published")
    return [(int(score), label) for score, label in json.loads(text)]


def base(c, table="st"):
    return int(c.sql(f"SELECT coalesce(base_snapshot_id, 0) FROM lakehouse.managed_tables WHERE relid = '{table}'::regclass"))


def head(c, table="events"):
    return writes.current_snapshot(c.origin, table) or 0


def same(c, name, table="st", heap="heap", remote="events"):
    want = rows(c, heap)
    assert rows(c, table) == want, (name, rows(c, table), want)
    waiting = pending(c, table)
    assert sorted(lake(c, remote) + waiting) == want, (name, "lake", lake(c, remote), waiting, want)
    assert c.sql(f"SELECT count(*) FROM {table}") == str(len(want)), name
    parallel = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
                "SET min_parallel_table_scan_size = 0; ")
    total = "SELECT count(label), sum(score) FROM "
    assert c.sql(parallel + total + table) == c.sql(total + heap), name


def publish(c, table="st"):
    return c.sql(f"SELECT lakehouse.publish_staged('{table}')")


def both(c, name, body, table="st", heap="heap"):
    """One transaction on each table: the same output."""
    got, want = (sorted(c.sql(f"BEGIN; {body.format(t)}; SELECT 'after', * FROM {t}; COMMIT").splitlines()) for t in (table, heap))
    assert got == want, (name, got, want)


def refused(c, body, sqlstate, *words, **where):
    """Nothing changes, here or in the lake."""
    before = lake(c), rows(c, "st"), base(c)
    text = writes.expect_error(c.db, body, sqlstate, *words)
    assert (lake(c), rows(c, "st"), base(c)) == before, body
    return text


def changes(c):
    for name, body in CHANGES.items():
        c.resets()
        both(c, name, body)
        same(c, name)
        assert len(c.snapshot_posts("events")) <= 1, name
        assert base(c) == head(c) or not pending(c) and not head(c), name
        publish(c)
        same(c, name + ", published")
        assert pending(c) == [] and base(c) == head(c), name
    c.sql("ANALYZE st")
    assert c.sql("SELECT reltuples = (SELECT count(*) FROM heap) FROM pg_class WHERE relname = 'st'") == "t"


def rows_not_published(c):
    """Published rows change; the others stay as they are, or refuse the statement."""
    both(c, "pending", "INSERT INTO {0} VALUES (501, 'p'), (502, 'p')")
    waiting = pending(c)
    assert len(waiting) == 2
    both(c, "beside pending rows", "UPDATE {0} SET label = 'q' WHERE score < 5; INSERT INTO {0} VALUES (503, 'now')")
    assert pending(c) == waiting				# the new row went with the change
    same(c, "beside pending rows")
    for body in ("DELETE FROM st WHERE score = 501", "UPDATE st SET label = 'z' WHERE score IN (3, 501)", "DELETE FROM st",
                 "BEGIN; INSERT INTO st VALUES (504, 'own'); DELETE FROM st WHERE score = 504; COMMIT"):
        refused(c, body, "55000", "cannot modify a row that is not published yet", "run lakehouse.publish_staged on the table, then retry")
    publish(c)
    both(c, "published now", "DELETE FROM {0} WHERE score = 501")
    same(c, "published now")


def modes(c):
    """The base moves with every commit of the table, whatever the session's mode."""
    c.sql("CREATE TABLE auto (score bigint, label text) USING lakehouse; CREATE TABLE auto_heap (score bigint, label text); "
          f"SELECT lakehouse.attach_table('auto', '{c.db}.eventsb', 'fdwcat')")
    staged, cow = "SET lakehouse.write_mode = 'staged'; ", "SET lakehouse.write_mode = 'cow'; "
    c.sql(cow + "INSERT INTO auto VALUES (1, 'a'); INSERT INTO auto_heap VALUES (1, 'a')")
    assert base(c, "auto") == 0					# never read through a base
    c.sql(staged + "SELECT lakehouse.adopt_base('auto')")
    for mode, body in ((cow, "INSERT INTO {0} VALUES (2, 'b')"), (staged, "INSERT INTO {0} VALUES (3, 'c')"),
                       (cow, "INSERT INTO {0} VALUES (4, 'd')"), (cow, "UPDATE {0} SET label = 'x' WHERE score = 1"),
                       (staged, "DELETE FROM {0} WHERE score = 2")):
        for table in ("auto", "auto_heap"):
            c.sql(mode + body.format(table))
        assert base(c, "auto") == head(c, "eventsb"), body
        got, want = (c.sql(staged + f"SELECT * FROM {table} ORDER BY 1") for table in ("auto", "auto_heap"))
        assert got == want, (body, got, want)
    # A change made in `cow` mode, then a staged read.
    outputs = [c.sql(cow + f"BEGIN; DELETE FROM {table} WHERE score = 4; {staged}SELECT count(*) FROM {table}; ROLLBACK") for table in ("auto", "auto_heap")]
    assert outputs[0] == outputs[1] != "", outputs
    # The reply to a publish is lost, so the lake is ahead of the base. A commit
    # on top of it leaves the base alone: the published rows would show twice.
    def add(mode, score):
        for table in ("auto", "auto_heap"):
            c.sql(mode + f"INSERT INTO {table} VALUES ({score}, 'x')")
    add(staged, 5)
    c.origin["hooks"]["drop_reply"] = {"eventsb"}
    writes.expect_error(c.db, staged + "SELECT lakehouse.publish_staged('auto')", "40003")
    c.origin["hooks"]["drop_reply"] = set()
    before = base(c, "auto")
    assert before != head(c, "eventsb")
    add(cow, 6)
    for table in ("auto", "auto_heap"):			# and so does a change of rows read from the head
        c.sql(cow + f"UPDATE {table} SET label = 'y' WHERE score = 6")
    assert base(c, "auto") == before
    # No retry helps, though the write session is of an earlier statement.
    writes.expect_error(c.db, cow + "BEGIN; INSERT INTO auto VALUES (99, 'x'); " + staged + "DELETE FROM auto WHERE score = 1; COMMIT",
                        "55000", NEWER)
    assert c.sql(staged + "SELECT score FROM auto ORDER BY 1").split() == ["1", "3", "4", "5"]
    # A publish finds its rows in the lake and stops there; row 6 is above.
    c.sql(staged + "SELECT lakehouse.publish_staged('auto')")
    assert pending(c, "auto") == [] and base(c, "auto") != head(c, "eventsb")
    assert c.sql(staged + "SELECT score FROM auto ORDER BY 1").split() == ["1", "3", "4", "5"]
    c.sql(staged + "SELECT lakehouse.adopt_base('auto')")
    assert c.sql(staged + "SELECT * FROM auto ORDER BY 1") == c.sql("SELECT * FROM auto_heap ORDER BY 1")
    # Another engine's commit comes after the base was moved here, before the
    # lake's commit: refused, and a retry goes on top of it and leaves the base.
    before = base(c, "auto")
    assert before == head(c, "eventsb")
    c.origin["hooks"]["move_main_before"] = {"eventsb": 8_000_001}
    writes.expect_error(c.db, cow + "INSERT INTO auto VALUES (7, 'x')", "40001", "main was moved by another writer")
    assert not c.origin["hooks"].pop("move_main_before") and base(c, "auto") == before
    add(cow, 7)
    assert base(c, "auto") == before
    add(staged, 8)
    c.sql(staged + "SELECT lakehouse.publish_staged('auto')")
    assert base(c, "auto") == head(c, "eventsb") and lake(c, "eventsb") == rows(c, "auto_heap")
    # A write waits for a publish that is under way, and moves the base it leaves.
    add(staged, 9)
    writer = Thread(target=add, args=(cow, 10))
    def start(_state):
        writer.start()
        time.sleep(1)
    c.origin["hooks"]["before_success"] = start
    c.sql(staged + "SELECT lakehouse.publish_staged('auto')")
    writer.join()
    assert base(c, "auto") == head(c, "eventsb") and lake(c, "eventsb") == rows(c, "auto_heap")


def late_cancel(c):
    """A cancel that arrives while the lake takes the commit comes too late."""
    def cancel(_state):
        assert c.sql("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'cancelled'") == "t"
    update, insert = "UPDATE {0} SET label = 'k' WHERE score = 32", "INSERT INTO {0} VALUES (11, 'k')"
    temporary = "; CREATE TEMP TABLE t (a int PRIMARY KEY) ON COMMIT DELETE ROWS; INSERT INTO t VALUES (1)"
    for table, heap, remote, body in (("st", "heap", "events", update), ("auto", "auto_heap", "eventsb", insert),
                                      ("st", "heap", "events", "SET LOCAL lakehouse.telemetry = on; " + update),
                                      ("st", "heap", "events", update + temporary),
                                      ("auto", "auto_heap", "eventsb", insert + temporary.replace("DELETE ROWS", "DROP"))):
        c.origin["hooks"]["before_success"] = cancel
        # the session goes on, and takes a cancel again
        text = c.sql(f"SET lakehouse.write_mode = 'cow'; SET application_name = 'cancelled'; BEGIN; {body.format(table)}; COMMIT;\n"
                     "SELECT 'next';\nSET statement_timeout = 100;\nDO $$ BEGIN PERFORM pg_sleep(1); RAISE 'not cancelled'; EXCEPTION WHEN query_canceled THEN NULL; END $$;\n"
                     "SELECT 'after'")
        assert text.split() == ["next", "after"], text
        c.sql(f"BEGIN; {body.format(heap)}; COMMIT")
        assert base(c, table) == head(c, remote) and lake(c, remote) + pending(c, table) == rows(c, heap), table
    # also if the statistics that are written after it fail, which is only a warning
    c.sql("CREATE FOREIGN TABLE other (score bigint, label text) SERVER fdwcat "
          f"OPTIONS (table '{c.db}.eventsb'); "
          "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'no statistics'; END $$")
    for destination, setting, label in (("query_stats", "telemetry = on", "k1"), ("table_stats", "scan_stats_sample_rate = 1", "k2")):
        c.sql(f"CREATE TRIGGER refuse BEFORE INSERT ON lakehouse.{destination} FOR EACH ROW EXECUTE FUNCTION refuse()")
        c.origin["hooks"]["before_success"] = cancel
        c.sql(f"SET application_name = 'cancelled'; BEGIN; SET LOCAL lakehouse.{setting}; SELECT max(label) FROM other; "
              f"UPDATE st SET label = '{label}' WHERE score = 32; COMMIT")
        c.sql(f"DROP TRIGGER refuse ON lakehouse.{destination}; UPDATE heap SET label = '{label}' WHERE score = 32")
        assert base(c) == head(c) and lake(c) + pending(c) == rows(c, "heap"), destination
    c.sql("DROP FUNCTION refuse(); DROP FOREIGN TABLE other")


def first_base(c):
    """A direct append and the first publish of a table, each while the other commits."""
    staged, cow = "SET lakehouse.write_mode = 'staged'; ", "SET lakehouse.write_mode = 'cow'; "
    append, publication = cow + "INSERT INTO {0} VALUES (2, 'b')", "SELECT lakehouse.publish_staged('{0}')"
    for name, columns, first, second in (("restored", "score bigint, label text", publication, append),
                                         ("events_wide", "score bigint, label text, f double precision", append, publication)):
        c.sql(f"CREATE TABLE {name} ({columns}) USING lakehouse; "
              f"SELECT lakehouse.attach_table('{name}', '{c.db}.{name}', 'fdwcat')")
        c.sql(staged + f"INSERT INTO {name} VALUES (1, 'a')")
        # two appends that wait for the first publish do not wait for each other
        waiting = [second, second.replace("(2,", "(3,")] if second == append else [second]
        errors = []
        def run(body):
            try:
                c.sql(staged + body.format(name))
            except RuntimeError as error:
                errors.append(str(error))
        workers = [Thread(target=run, args=(body,)) for body in waiting]
        def start(_state):
            for worker in workers:
                worker.start()
            time.sleep(1)
        c.origin["hooks"]["before_success"] = start
        c.sql(staged + first.format(name))
        for worker in workers:
            worker.join()
        assert not errors, errors
        assert base(c, name) == head(c, name) and pending(c, name) == [], name
        assert c.sql(staged + f"SELECT score FROM {name} ORDER BY 1").split() == ["1", "2", "3"][:1 + len(waiting)], name


def tables_together(c):
    """Pending rows, a change and a direct table in one transaction; the last commit fails."""
    c.sql(f"CREATE TABLE direct (score bigint, label text) USING lakehouse WITH (write_mode = 'cow'); "
          f"SELECT lakehouse.attach_table('direct', '{c.db}.events_part', 'fdwcat')")
    body = "INSERT INTO direct VALUES (1, 'a'); DELETE FROM {0} WHERE score = 20"
    c.sql(f"BEGIN; {body.format('st')}; COMMIT; DELETE FROM heap WHERE score = 20")
    same(c, "two tables")
    assert lake(c, "events_part") == [(1, "a")]
    # Nothing reaches the lake before every table is ready: not the rows of a
    # third table that only the ledger takes, and not the files of the direct one.
    c.sql(f"CREATE TABLE waits (score bigint, label text) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('waits', '{c.db}.eventsb', 'fdwcat'); "
          "ALTER TABLE lakehouse.lakehouse_delta_segments ADD CONSTRAINT not_three CHECK (row_count <> 3) NOT VALID")
    refused(c, "BEGIN; DELETE FROM st WHERE score = 21; INSERT INTO waits VALUES (1, 'a'), (2, 'b'), (3, 'c'); COMMIT", "23514", "not_three")
    c.sql("ALTER TABLE lakehouse.lakehouse_delta_segments DROP CONSTRAINT not_three")
    c.origin["hooks"]["fail_prefix"] = "/" + c.locations["events_part"].split("://", 1)[1]
    refused(c, "BEGIN; DELETE FROM st WHERE score = 21; INSERT INTO direct SELECT g, repeat('x', 100) FROM generate_series(1, 100) g; COMMIT",
            "08000")
    del c.origin["hooks"]["fail_prefix"]
    # A TRUNCATE that is refused comes before the first commit as well.
    c.sql("SET lakehouse.write_mode = 'cow'; CREATE TABLE behind (score bigint, label text) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('behind', '{c.db}.eventsb', 'fdwcat'); SELECT lakehouse.adopt_base('behind'); "
          "INSERT INTO direct VALUES (3, 'c')")
    c.origin["hooks"]["drop_reply"] = {"eventsb"}
    writes.expect_error(c.db, "DELETE FROM behind WHERE score = 1", "40003")
    c.origin["hooks"]["drop_reply"] = set()
    refused(c, "BEGIN; DELETE FROM st WHERE score = 21; TRUNCATE behind; COMMIT", "55000", "published base is behind")
    c.sql("DROP TABLE behind")
    # The order of the commits is that of the tables' OIDs, so st is first.
    c.origin["hooks"]["fail_status"] = {"events_part": 500}
    before = rows(c, "st")
    text = writes.expect_error(c.db, "BEGIN; INSERT INTO direct VALUES (2, 'b'); DELETE FROM st WHERE score = 21; COMMIT", "40003", "table(s) st were already committed")
    c.origin["hooks"]["fail_status"] = {}
    # The lake is ahead now: the table says so, and how to go on.
    assert rows(c, "st") == before and len(lake(c)) == len(before) - 1, text
    refused(c, "DELETE FROM st WHERE score = 22", "55000", NEWER, "adopt_base", "publish_staged")
    c.sql("INSERT INTO st VALUES (600, 'p')")
    refused(c, "DELETE FROM st WHERE score = 22", "55000", NEWER)
    publish(c)
    c.sql("DELETE FROM heap WHERE score = 21; INSERT INTO heap VALUES (600, 'p')")
    same(c, "after the repair by a publish")


def failures(c):
    change = "UPDATE st SET label = 'f' WHERE score = 23"
    hooks = c.origin["hooks"]
    hooks["conflict_always"] = {"events"}
    refused(c, change, "40001")
    hooks["conflict_always"] = set()
    hooks["fail_status"] = {"events": 503}
    refused(c, "BEGIN; INSERT INTO st VALUES (9, 'lost'); " + change + "; COMMIT", "40003")
    hooks["fail_status"] = {}
    refused(c, "BEGIN; " + change + "; PREPARE TRANSACTION 'st'", "0A000", "two-phase commit")
    refused(c, "BEGIN; " + change + "; TRUNCATE st; COMMIT", "55000", "pending INSERT/UPDATE/DELETE")
    refused(c, "BEGIN; " + change + "; SELECT lakehouse.publish_staged('st'); COMMIT", "55000", "has changed its published rows")
    refused(c, "BEGIN; " + change + "; SELECT lakehouse.adopt_base('st'); COMMIT", "55000", "has changed its published rows")
    # The answer to the commit is lost: the lake has the change, the table not yet.
    before = lake(c)
    hooks["drop_reply"] = {"events"}
    writes.expect_error(c.db, change, "40003", "check the Iceberg table's history before retrying")
    hooks["drop_reply"] = set()
    assert rows(c, "st") == before != lake(c)
    refused(c, change, "55000", NEWER)
    c.sql("SELECT lakehouse.adopt_base('st'); UPDATE heap SET label = 'f' WHERE score = 23")
    same(c, "after the repair by adopt_base")


def others(c):
    """Another transaction publishes or changes the table between the read and the commit."""
    def during(first, second, isolation="READ COMMITTED", then=""):
        """`second` runs while the transaction waits between `first` and `then`."""
        result = []
        def run():
            try:
                c.sql(f"BEGIN ISOLATION LEVEL {isolation}; {first}; SELECT pg_sleep(1.5); {then}; COMMIT")
                result.append("done")
            except RuntimeError as error:
                result.append(str(error))
        worker = Thread(target=run)
        worker.start()
        until = time.monotonic() + 10
        while c.sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND datname = current_database()") == "0":
            assert time.monotonic() < until and not result, result
            time.sleep(0.02)
        second()
        worker.join()
        return result[0]

    for isolation in ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"):
        c.sql("INSERT INTO st VALUES (700, 'p'); INSERT INTO heap VALUES (700, 'p')")
        text = during("DELETE FROM st WHERE score = 24", lambda: publish(c), isolation)
        assert "ERROR:  40001:" in text and "changed between scan and write" in text and "Retry the transaction" in text, text
        same(c, "a publish between")
        text = during("DELETE FROM st WHERE score = 24", lambda: c.sql("UPDATE st SET label = 'o' WHERE score = 25; "
                                                                        "UPDATE heap SET label = 'o' WHERE score = 25"), isolation)
        assert "ERROR:  40001:" in text and "changed between scan and write" in text, text
        same(c, "a change between")
    c.sql("INSERT INTO st VALUES (702, 'p'); INSERT INTO heap VALUES (702, 'p')")
    text = during("SELECT count(*) FROM st", lambda: publish(c), "REPEATABLE READ", "DELETE FROM st WHERE score = 24")
    assert "ERROR:  40001:" in text and "changed between scan and write" in text, text
    same(c, "a publish before the change")
    # A publish that comes while the lake takes the commit waits for its end.
    c.sql("INSERT INTO st VALUES (703, 'p'); INSERT INTO heap VALUES (703, 'p')")
    publisher = Thread(target=publish, args=(c,))
    def start(_state):
        publisher.start()
        time.sleep(1)
    c.origin["hooks"]["before_success"] = start
    both(c, "a publish during the commit", "UPDATE {0} SET label = 'late' WHERE score = 31")
    publisher.join()
    assert pending(c) == [] and base(c) == head(c)
    same(c, "a publish during the commit")
    # Rows that others add in the meantime are no conflict.
    assert during("DELETE FROM st WHERE score = 24", lambda: c.sql("INSERT INTO st VALUES (701, 'p')")) == "done"
    c.sql("DELETE FROM heap WHERE score = 24; INSERT INTO heap VALUES (701, 'p')")
    same(c, "an INSERT between")
    # An open snapshot goes on reading the rows as they were.
    want = c.sql("SELECT count(*) FROM heap")
    seen = []
    def reader():
        seen.extend(c.sql("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM st; SELECT pg_sleep(1.5); "
                          "SELECT count(*) FROM st; COMMIT").split())
    worker = Thread(target=reader)
    worker.start()
    time.sleep(0.7)
    both(c, "a DELETE beside a reader", "DELETE FROM {0} WHERE score = 26")
    worker.join()
    assert seen == [want, want], (seen, want)
    same(c, "a DELETE beside a reader")
    statements_between(c, during)


def statements_between(c, during):
    """Which error the second statement of a transaction gives, and that a retry works."""
    def both_publish():
        c.sql("INSERT INTO st VALUES (704, 'p'); INSERT INTO heap VALUES (704, 'p')")
        publish(c)
    for first in ("DELETE FROM st WHERE score = 33", "INSERT INTO st VALUES (9, 'x'); SAVEPOINT s; DELETE FROM st WHERE score = 33; ROLLBACK TO s"):
        text = during(first, both_publish, then="DELETE FROM st WHERE score = 34")
        assert "ERROR:  40001:" in text and "changed between scan and write" in text, text
        same(c, "a publish between two statements")
    # The rows this transaction changed are in files the new base has no more:
    # a read would return both versions of one, and divide by zero here.
    def change():
        for table in ("st", "heap"):
            c.sql(f"UPDATE {table} SET label = label || '+' WHERE score = 33")
    text = during("UPDATE st SET label = 'A' WHERE score = 34", change, then="SELECT 1 / (2 - count(*)) FROM st WHERE score = 34")
    assert "ERROR:  40001:" in text and "changed between scan and write" in text, text
    same(c, "a change between two statements")
    # Another transaction's publish is in the lake and not yet committed here.
    c.sql("INSERT INTO st VALUES (705, 'p'); INSERT INTO heap VALUES (705, 'p')")
    c.origin["hooks"]["before_success"] = lambda _state: writes.expect_error(c.db, "DELETE FROM st WHERE score = 33", "40001", "Retry the transaction")
    publish(c)
    both(c, "the retry", "DELETE FROM {0} WHERE score = 33")
    same(c, "the retry")
    # A foreign table of the transaction commits first: no retry then.
    text = during("DELETE FROM st WHERE score = 34; INSERT INTO ev_b VALUES (9, 'f')", both_publish)
    assert "ERROR:  40003:" in text and "were already committed" in text and "Retry" not in text, text
    same(c, "a foreign table with it")
    # Another commit lands in the lake only: no retry helps.
    def ahead():
        c.origin["hooks"]["drop_reply"] = {"events"}
        writes.expect_error(c.db, "DELETE FROM st WHERE score = 30", "40003")
        c.origin["hooks"]["drop_reply"] = set()
    text = during("DELETE FROM st WHERE score = 34", ahead)
    assert "ERROR:  55000:" in text and NEWER in text, text
    c.sql("SELECT lakehouse.adopt_base('st'); DELETE FROM heap WHERE score = 30")
    same(c, "a commit in the lake only")
    # The pointer is changed by a transaction that has not committed yet.
    old = base(c)
    holder = Thread(target=c.sql, args=("BEGIN; UPDATE lakehouse.managed_tables SET base_snapshot_id = 1 WHERE relid = 'st'::regclass; "
                                        "SELECT pg_sleep(2); COMMIT",))
    holder.start()
    time.sleep(0.7)
    writes.expect_error(c.db, "DELETE FROM st WHERE score = 34", "40001", "changed between scan and write")
    holder.join()
    c.sql(f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {old} WHERE relid = 'st'::regclass")
    same(c, "a change of the pointer")


def adoption_waits(c):
    """Rows staged while adopt_base waits for the table's lock are not passed over."""
    publish(c)
    holder = Thread(target=c.sql, args=("BEGIN; SELECT pg_advisory_xact_lock('st'::regclass::oid::bigint); SELECT pg_sleep(2); COMMIT",))
    holder.start()
    time.sleep(0.5)
    late = Thread(target=c.sql, args=("SELECT pg_sleep(0.7); INSERT INTO st VALUES (706, 'p'); INSERT INTO heap VALUES (706, 'p')",))
    late.start()
    writes.expect_error(c.db, "SELECT lakehouse.adopt_base('st')", "0A000", "unpublished staged rows (1)")
    holder.join()
    late.join()
    same(c, "adopt_base beside an INSERT")


def write_skew(c):
    """The check of a serializable transaction comes before the lake's commit."""
    c.sql("CREATE TABLE k1 (a int); CREATE TABLE k2 (a int)")
    partner = []
    def other(_state):
        partner.append(writes.expect_error(c.db, "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM k2; INSERT INTO k1 VALUES (1); COMMIT",
                                           "40001", "could not serialize access"))
    for change in ("UPDATE {0} SET label = 's' WHERE score = 34", "TRUNCATE {0}"):
        partner.clear()
        c.origin["hooks"]["before_success"] = other
        for table in ("st", "heap"):
            c.sql(f"BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM k1; {change.format(table)}; INSERT INTO k2 VALUES (1); COMMIT")
        assert partner, change
        same(c, change)
    # An empty table is truncated without a commit, and its base stays.
    c.resets()
    before = base(c)
    c.sql("TRUNCATE st")
    assert base(c) == before == head(c) and not c.snapshot_posts("events")
    same(c, "TRUNCATE twice")
    both(c, "rows again", START)
    publish(c)
    same(c, "rows again")


def dropped(c):
    """The transaction drops the table after its change, or after a TRUNCATE."""
    for change in ("DELETE FROM gone WHERE score = 1", "TRUNCATE gone", "INSERT INTO gone VALUES (1, 'x')"):
        c.sql("CREATE TABLE gone (score bigint, label text) USING lakehouse WITH (write_mode = 'staged'); "
              f"SELECT lakehouse.attach_table('gone', '{c.db}.eventsb', 'fdwcat'); SELECT lakehouse.adopt_base('gone'); "
              "INSERT INTO gone VALUES (1, 'x')")
        publish(c, "gone")
        c.sql(f"BEGIN; {change}; DROP TABLE gone; COMMIT")
        assert c.sql("SELECT to_regclass('gone') IS NULL") == "t", change
        assert (1, "x") not in lake(c, "eventsb") or change.startswith("INSERT"), change


def pinned(c):
    """A table pinned to a snapshot takes a change only while that is the newest."""
    c.sql(f"UPDATE lakehouse.managed_tables SET snapshot_id = {base(c)} WHERE relid = 'st'::regclass")
    for table in ("st", "heap"):
        c.sql(f"DELETE FROM {table} WHERE score = 35")
    assert base(c) == head(c)
    writes.expect_error(c.db, "DELETE FROM st WHERE score = 36", "55000", "pinned to a snapshot that is not the newest", "Clear the pin")
    # The lake is ahead of the base, and the table is pinned to its head: the
    # pin is what the change was read from, not the base.
    c.sql("UPDATE lakehouse.managed_tables SET snapshot_id = NULL WHERE relid = 'st'::regclass")
    c.origin["hooks"]["drop_reply"] = {"events"}
    writes.expect_error(c.db, "DELETE FROM st WHERE score = 36", "40003")
    c.origin["hooks"]["drop_reply"] = set()
    before = base(c)
    c.sql(f"UPDATE lakehouse.managed_tables SET snapshot_id = {head(c)} WHERE relid = 'st'::regclass")
    c.sql("DELETE FROM st WHERE score = 37")
    assert base(c) == before != head(c)
    c.sql("UPDATE lakehouse.managed_tables SET snapshot_id = NULL WHERE relid = 'st'::regclass; SELECT lakehouse.adopt_base('st'); "
          "DELETE FROM heap WHERE score IN (36, 37)")
    same(c, "after the pin")


def base_in_the_ledger(c):
    """A table published before the pointer existed: its published rows record the base."""
    c.sql("SELECT lakehouse.publish_staged('st'); SELECT lakehouse.adopt_base('st'); "
          "UPDATE lakehouse.managed_tables SET base_snapshot_id = NULL WHERE relid = 'st'::regclass")
    both(c, "no pointer", "INSERT INTO {0} VALUES (801, 'n'); DELETE FROM {0} WHERE score = 27")
    same(c, "no pointer")
    assert base(c) == 0
    assert c.sql("SELECT max(published_snapshot_id) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'st'::regclass") == str(head(c))
    c.sql("SELECT lakehouse.adopt_base('st')")
    same(c, "a pointer again")


def partitions(c):
    """An UPDATE that moves rows between a heap partition and the table."""
    for parent, first in (("parts", "st"), ("parts_heap", "heap")):
        c.sql(f"CREATE TABLE {parent} (score bigint, label text) PARTITION BY RANGE (score); "
              f"CREATE TABLE {parent}_2 PARTITION OF {parent} FOR VALUES FROM (5000) TO (9000); "
              f"ALTER TABLE {parent} ATTACH PARTITION {first} FOR VALUES FROM (0) TO (5000); "
              f"INSERT INTO {parent}_2 VALUES (5001, 'two'), (5002, 'two')")
    for body in ("UPDATE {0} SET score = score + 5000 WHERE score IN (28, 29)", "UPDATE {0} SET score = score - 4000 WHERE score = 5001",
                 "DELETE FROM {0} WHERE score IN (29, 5002)"):
        both(c, body, body, "parts", "parts_heap")
        same(c, body)
        publish(c)
        same(c, body)


def replay_publish(c):
    """Lose local flips twice. The second attempt reconciles and emits a new claim."""
    checkpoint = "BEGIN; SET LOCAL enable_seqscan = off; SELECT lakehouse.publish_staged('st'); "
    reads = ("SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables "
             "WHERE relid = 'lakehouse.lakehouse_delta_segments'::regclass; ROLLBACK")
    # Independent SQL oracle for the original network-order marker.
    triples = ("SELECT encode(sha256(string_agg(t, ''::bytea ORDER BY g)), 'hex'), "
               "string_agg(left(encode(sha256(t), 'hex'), 16), ',' ORDER BY g) "
               "FROM (SELECT g, string_agg(t, ''::bytea ORDER BY seg_id) AS t FROM "
               "(SELECT seg_id, int8send(seg_id) || int8send(octet_length(payload)::bigint) "
               "|| sha256(payload) AS t, (row_number() OVER (ORDER BY seg_id) - 1 - {skip}) / {size} AS g "
               "FROM lakehouse.lakehouse_delta_segments WHERE relid = 'st'::regclass AND NOT published "
               "ORDER BY seg_id OFFSET {skip}) raw GROUP BY g) groups_of_ids")

    def check_marker(size, skip, key):
        digest, groups = c.sql(triples.format(size=size, skip=skip)).split("|")
        metadata = json.loads(c.origin["state"]["events"]["metadata"])
        note = next(s["summary"] for s in metadata["snapshots"] if s["snapshot-id"] == head(c))
        assert note["pgdatalake.input-sha256"] == digest, note
        assert note[key] == groups, note

    for value in (40001, 40002):
        both(c, "extra claim", f"INSERT INTO {{0}} VALUES ({value}, 'extra')")
    count, fetched = c.sql(checkpoint + reads).splitlines()
    assert count == "3", count
    check_marker(1, 0, "pgdatalake.segment-digests")
    # Cross the compact-note threshold and leave a short final group.
    c.sql("SET synchronous_commit = off;\n" + "\n".join(
        f"INSERT INTO st VALUES ({v}, 'extra');" for v in range(40003, 40260)))
    c.sql("INSERT INTO heap SELECT g, 'extra' FROM generate_series(40003, 40259) g")
    assert c.sql(checkpoint + "ROLLBACK") == "260"
    check_marker(16, 3, "pgdatalake.segment-group-digests")
    landed = head(c)
    assert publish(c) == "260"
    assert head(c) == landed and base(c) == landed
    same(c, "two lost flips")
    both(c, "cleanup", "DELETE FROM {0} WHERE score >= 40001")
    # Lock, emit, flip and remove. A separate marker scan adds three reads.
    assert int(fetched) <= 12, fetched


def check(c):
    c.sql("CREATE TABLE heap (score bigint, label text); "
          "CREATE TABLE st (score bigint, label text) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('st', '{c.db}.events', 'fdwcat'); SELECT lakehouse.adopt_base('st'); "
          "INSERT INTO heap SELECT * FROM ev")
    same(c, "adopted")
    both(c, "start", "DELETE FROM {0}")
    both(c, "start", START)
    replay_publish(c)
    same(c, "start")
    changes(c)
    publish(c)
    rows_not_published(c)
    modes(c)
    late_cancel(c)
    first_base(c)
    tables_together(c)
    failures(c)
    others(c)
    adoption_waits(c)
    write_skew(c)
    pinned(c)
    dropped(c)
    base_in_the_ledger(c)
    partitions(c)
    c.report(case="staged-mutation", changes=list(CHANGES), rows=len(rows(c, "st")))


if __name__ == "__main__":
    writes.run_database(False, "UTF8", check)
