"""A staged managed table reads only the columns and files a query needs.

Its rows come from three places: files published to Iceberg, committed rows not
yet published, and rows of the running transaction. Every answer is compared
with a heap table that got the same rows. Runs against the loopback catalog and
store of fdw-direct-write-check.py.
"""
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time

from publication_fixture import PSQL, sql

writes = import_module("fdw-direct-write-check")
SERIAL = "SET max_parallel_workers_per_gather = 0; "
PARALLEL = ("SET max_parallel_workers_per_gather = 4; SET parallel_setup_cost = 0; "
            "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; ")
# Every row that such a statement returns was read by a worker.
WORKERS = PARALLEL + "SET parallel_leader_participation = off; "
ANALYZE = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
MANAGED = "Custom Scan (LakehouseManagedScan)"

# {0} is the table. The published files hold scores 1-1000, 1001-2000 and
# 2001-3000; rows not yet published have scores of the first and above.
QUERIES = {
    "one file and other rows": "SELECT score, label FROM {0} WHERE score BETWEEN 400 AND 510",
    "no file, only other rows": "SELECT score FROM {0} WHERE score > 3000",
    "nothing": "SELECT score FROM {0} WHERE score < 0",
    "one column": "SELECT sum(f), count(f) FROM {0}",
    "a filter on a column not returned": "SELECT f FROM {0} WHERE label = 'late' OR score = 7",
    "nulls": "SELECT score FROM {0} WHERE label IS NULL AND score < 1500",
    "not null": "SELECT count(*) FROM {0} WHERE label IS NOT NULL AND score >= 2500",
    "a filter that is not pushed": "SELECT score FROM {0} WHERE length(label) = 4 AND score % 2 = 0",
    "a join": "SELECT a.score, b.label FROM {0} a JOIN {0} b USING (score) WHERE a.score IN (5, 500, 3005)",
    "a correlated read": "SELECT o.score, (SELECT count(*) FROM {0} i WHERE i.score = o.score) FROM {0} o WHERE o.score IN (500, 3001)",
    "a repeated read": "SELECT g, count(score), sum(score) FROM generate_series(1, 3) g LEFT JOIN {0} ON true GROUP BY g",
    "every column": "SELECT * FROM {0}",
    # A scan without a condition builds the row the plan asks for, in its order.
    "columns in another order": "SELECT f, label, score FROM {0}",
    "the last columns": "SELECT f, label FROM {0}",
    "a column twice": "SELECT f, score, f FROM {0}",
    "a column and a constant": "SELECT label, 7 FROM {0}",
    # In a join the scans themselves get the repeated column and the expression.
    "arms of a union": "SELECT f, g, score, x FROM (SELECT f, score, f AS g FROM {0} UNION ALL SELECT f, score, f + 1 FROM {0}) u "
                       "JOIN generate_series(1, 5000, 7) x ON x = u.score",
    "expressions below an outer join": "SELECT h.score, s.k, s.g FROM {0} h "
                                       "LEFT JOIN (SELECT score, 7 AS k, f + 1 AS g FROM {0}) s USING (score)",
    "no column": "SELECT count(*) FROM {0} CROSS JOIN generate_series(1, 2)",
    "a join on the second column": "SELECT a.f, b.label, a.score FROM {0} a JOIN (SELECT label, score FROM {0}) b USING (score)",
}


def insert(low, high, label):
    return (f"INSERT INTO {{0}} SELECT g, CASE WHEN g % 10 = 0 THEN NULL ELSE '{label}' END, g / 4.0 "
            f"FROM generate_series({low}, {high}) g; ")


def answers(db, setup, table, rollback):
    """Every query's rows in one session, after `setup`."""
    parts = [setup, "SET enable_material = off;"] + [f"\\echo == {name}\n" + q.format(table) + ";" for name, q in QUERIES.items()]
    out = sql(db, "\n".join(parts) + ("\nROLLBACK;" if rollback else ""))
    found = {}
    for part in out.split("== ")[1:]:
        name, *rows = part.splitlines()
        found[name] = sorted(rows)
    assert list(found) == list(QUERIES), list(found)
    return found


def wait(c, query):
    deadline = time.monotonic() + 30
    while int(c.sql(query)) == 0:
        assert time.monotonic() < deadline, query
        time.sleep(0.05)


# Waits until the table "released" exists, or for 30 s.
UNTIL_RELEASED = """DO $$ BEGIN
                        FOR i IN 1..600 LOOP
                            EXIT WHEN EXISTS (SELECT FROM pg_class WHERE relname = 'released');
                            PERFORM pg_sleep(0.05);
                        END LOOP;
                    END $$; """


def hold(c):
    """Hold the lock that held() waits for, until the table "released" exists or for 30 s."""
    # to_regclass() may keep its first answer for the rest of the block; a query looks again
    c.sql("""SELECT pg_advisory_lock(4711);
             DO $$ BEGIN
                 FOR i IN 1..600 LOOP
                     EXIT WHEN EXISTS (SELECT FROM pg_class WHERE relname = 'released');
                     PERFORM pg_sleep(0.05);
                 END LOOP;
             END $$""")


def publish_during_read(c, publish):
    """The workers of a read start; before they read, another session publishes the table's segments."""
    # Opening a table after the wait makes the worker take in what changed meanwhile.
    c.sql("""CREATE TABLE other();
             CREATE FUNCTION held() RETURNS boolean LANGUAGE plpgsql STABLE PARALLEL SAFE AS $$
             BEGIN PERFORM pg_advisory_xact_lock_shared(4711); PERFORM FROM other; RETURN true; END $$""")
    count = "SELECT count(*), sum(score) FROM {0}"
    read = WORKERS + count.format("st") + " WHERE held()"
    # held() is a one-time filter: a worker meets it after its start, and before its scan.
    assert "One-Time Filter: held()" in c.sql(WORKERS + "EXPLAIN " + count.format("st") + " WHERE held()")
    waiting = ("SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory' "
               "AND l.objid = 4711 AND NOT l.granted AND a.backend_type = 'parallel worker' AND a.datname = current_database()")
    for table in ("st", "plain"):
        c.sql("".join(f"INSERT INTO {table} VALUES ({low}, 'held', 0.5);\n" for low in range(5001, 5010)))
    with ThreadPoolExecutor(3) as pool:
        lock = pool.submit(hold, c)
        wait(c, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 4711 AND granted")
        got = pool.submit(c.sql, read)
        wait(c, waiting)
        published = int(c.sql(publish).splitlines()[0])
        # A change of the mode waits for the read.
        change = pool.submit(c.sql, "ALTER TABLE st SET (write_mode = 'cow')")
        try:
            wait(c, "SELECT count(*) FROM pg_locks WHERE relation = 'st'::regclass AND mode = 'AccessExclusiveLock' AND NOT granted")
        finally:
            c.sql("CREATE TABLE released()")
        assert published > 0
        lock.result()
        assert got.result() == c.sql(count.format("plain")), got.result()
        change.result()
    c.sql("DROP TABLE released; ALTER TABLE st SET (write_mode = 'staged')")


def membership_between_scans(c):
    """Pending rows reach the lake while a self-join runs, before its one catalog
    answer or once it has opened a file. Grouped membership leaves two of its three
    scans. No row is lost or read twice."""
    member = import_module("managed-membership-check")
    c.sql(f"CREATE TABLE pairs_st(k bigint, v bigint) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('pairs_st', '{c.db}.events_keys', 'fdwcat')")
    have = []

    def add(*pairs):
        have.extend((k, v, None) for k, v in pairs)
        return "INSERT INTO pairs_st VALUES " + ", ".join(f"({k}, {v})" for k, v in pairs)

    publish = "SELECT lakehouse.publish_staged('pairs_st')"
    c.sql(add(*((k, v) for k in range(1, 9) for v in ((1, 2) if k < 3 else (5, 5)))))
    assert int(c.sql(publish)) == 1
    query, hooks = member.ask("pairs_st"), c.origin["hooks"]
    rounds = [(when, mode) for when in ("before_load", "before_data") for mode in ("off", "force")]
    for key, (when, mode) in enumerate(rounds, 3):
        setup = SERIAL + f"SET lakehouse.grouped_membership = {mode}; "
        assert (member.GROUPED in c.sql(setup + "EXPLAIN (VERBOSE, COSTS OFF) " + query)) == (mode == "force")
        c.sql(add((key, 6), (key + 10, 1), (key + 10, 2)))
        c.origin["loads"].clear()
        published = []
        hooks[when] = lambda: published.append((list(c.origin["loads"]), int(c.sql(publish))))
        got = c.sql(setup + query)
        # The statement asked once, and its rows were published before it ended.
        assert published == [(["events_keys"], 1)], (when, mode, published)
        assert got == c.sql(setup + query) == member.count(have), (when, mode, got, member.count(have))


def membership_costs(c):
    """A staged table keeps the statistics of its last ANALYZE, so those decide
    about grouped membership. Rows staged later change the plan only after the
    next one. An old estimate gives a worse plan, never another answer."""
    member = import_module("managed-membership-check")
    dense, unique = ([(n % 40 * 2, n // 40 % 5, None) for n in range(4000)],
                     [(n * 2 + 1, n % 3, None) for n in range(4000)])
    query = member.ask("costs_st")
    for source in ("dynamic", "recorded"):
        for first, grouped, later, after in ((unique, False, dense, None), (dense, True, unique, None)):
            c.sql("CREATE TABLE costs_st(k bigint, v bigint) USING lakehouse WITH (write_mode = 'staged'); "
                  f"SELECT lakehouse.attach_table('costs_st', '{c.db}.events_keys', 'fdwcat')")
            rows = []
            for more, analyzed, expected in ((first, False, False), ([], True, grouped), (later, False, grouped),
                                             ([], True, after)):
                if more:
                    rows += more
                    c.sql("INSERT INTO costs_st VALUES " + ", ".join(f"({k}, {v})" for k, v, _ in more))
                if analyzed:
                    c.sql("ANALYZE costs_st")
                setup = SERIAL + f"SET lakehouse.stats_source = {source}; "
                chosen = member.GROUPED in c.sql(setup + "EXPLAIN (VERBOSE, COSTS OFF) " + query)
                assert expected is None or chosen == expected, (source, len(rows), analyzed, chosen)
                assert c.sql(setup + query) == member.count(rows), (source, len(rows), analyzed)
            c.sql("DROP TABLE costs_st")


def few_of_many(c, publish):
    """Two columns of a table with 200, from files and from rows not yet published."""
    names = [f"c{i}" for i in range(1, 201)]
    for table, how in (("many", " USING lakehouse WITH (write_mode = 'staged')"), ("many_plain", "")):
        c.sql(f"CREATE TABLE {table}({', '.join(n + ' bigint' for n in names)}){how}")
    c.sql(f"SELECT lakehouse.attach_table('many', '{c.db}.events_many', 'fdwcat')")
    for low in (0, 100):
        rows = f" SELECT {', '.join(f'nullif(g % 7, 3) * {i}' for i in range(1, 201))} FROM generate_series({low}, {low + 99}) g"
        c.sql("INSERT INTO many" + rows + "; INSERT INTO many_plain" + rows)
        if low == 0:
            assert int(c.sql(publish.replace("'st'", "'many'"))) == 1
    for query in ("SELECT c200, c7 FROM {0} ORDER BY 1, 2", "SELECT sum(c3), count(c150) FROM {0}",
                  "SELECT a.c200, b.c1 FROM {0} a JOIN {0} b ON a.c2 = b.c2 ORDER BY 1, 2"):
        assert c.sql(query.format("many")) == c.sql(query.format("many_plain")), query


def current_of(c):
    """A change through a cursor is refused, whatever columns the cursor reads."""
    for columns in ("*", "label, score", "score", "score + 1", "ctid, score"):
        for move in ("FETCH 3 FROM c", "MOVE 3 FROM c"):
            for change in ("DELETE FROM st", "UPDATE st SET f = 77"):
                writes.expect_error(c.db, f"BEGIN; DECLARE c CURSOR FOR SELECT {columns} FROM st; {move}; "
                                    f"{change} WHERE CURRENT OF c", "0A000", "cannot be looked up by its ctid")
    # Also on a row that is not published yet. Its ctid is one that PostgreSQL takes for valid.
    for columns in ("*", "score", "ctid, score"):
        for change in ("DELETE FROM st", "UPDATE st SET f = 77"):
            writes.expect_error(c.db, "BEGIN; INSERT INTO st (score) VALUES (-1); DECLARE c CURSOR FOR "
                                f"SELECT {columns} FROM st WHERE score = -1; FETCH 1 FROM c; {change} WHERE CURRENT OF c",
                                "0A000", "cannot be looked up by its ctid")
    assert c.sql("BEGIN; INSERT INTO st (score) VALUES (-1); SELECT ctid FROM st WHERE score = -1; ROLLBACK") == "(4294967295,2)"
    # Core also wants a valid ctid for a row trigger, here of a committed row
    c.sql("CREATE TABLE unpublished(a int) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('unpublished', '{c.db}.unpublished', 'fdwcat'); "
          "INSERT INTO unpublished SELECT generate_series(1, 20000); "
          "CREATE FUNCTION keep() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN OLD; END'; "
          "CREATE TRIGGER keep BEFORE DELETE ON unpublished FOR EACH ROW EXECUTE FUNCTION keep()")
    writes.expect_error(c.db, "DELETE FROM unpublished WHERE a = 1", "0A000", "row locking")
    # ANALYZE keeps the order of such rows, also in a sample
    c.sql("SET default_statistics_target = 10; ANALYZE unpublished")
    assert float(c.sql("SELECT correlation FROM pg_stats WHERE tablename = 'unpublished'")) > 0.99
    c.sql("DROP TABLE unpublished; DROP FUNCTION keep()")
    # A new row has no ctid, and does not show that of the row it was read from.
    c.sql("CREATE TABLE parts(score bigint, label text) PARTITION BY RANGE (score); "
          "CREATE TABLE part PARTITION OF parts FOR VALUES FROM (0) TO (10000) USING lakehouse WITH (write_mode = 'staged'); "
          "CREATE TABLE part_heap PARTITION OF parts DEFAULT; "
          f"SELECT lakehouse.attach_table('part', '{c.db}.events_part', 'fdwcat')")
    got = c.sql("BEGIN; INSERT INTO parts SELECT score, label FROM st RETURNING ctid; ROLLBACK")
    assert set(got.splitlines()) == {"(4294967295,0)"}, sorted(set(got.splitlines()))[:5]
    # A managed scan that has ended is on no row: the cursor is on one of the next partition.
    c.sql("INSERT INTO parts VALUES (1, 'managed'), (2, 'managed'), (20000, 'heap'), (20001, 'heap')")
    # Both scans of the table: one for some columns, a plain one for all.
    for columns, scan in (("label", MANAGED), ("label, score", "Seq Scan")):
        cursor = f"SELECT {columns} FROM parts"
        assert re.search(re.escape(scan) + r".* on part\b", c.sql("EXPLAIN (COSTS OFF) " + cursor)), columns
        got = c.sql(f"BEGIN; DECLARE c CURSOR FOR {cursor}; MOVE 3 FROM c; "
                    "DELETE FROM parts WHERE CURRENT OF c RETURNING score; ROLLBACK")
        assert got == "20000", (columns, got)


def backwards(c):
    """A SCROLL cursor over a plain scan moves as over heap; one without SCROLL is refused."""
    # copies in the order the managed tables are read; after current_of() and few_of_many()
    c.sql("CREATE TABLE st_copy AS SELECT * FROM st; CREATE TABLE parts_copy AS SELECT * FROM parts")
    moves = ("FETCH 2 FROM c; FETCH BACKWARD 1 FROM c; FETCH PRIOR FROM c; FETCH FIRST FROM c; FETCH ABSOLUTE 3 FROM c; "
             "FETCH RELATIVE -2 FROM c; FETCH LAST FROM c; FETCH PRIOR FROM c; MOVE FORWARD ALL FROM c; "
             "FETCH BACKWARD 3 FROM c; FETCH NEXT FROM c; FETCH ABSOLUTE -2 FROM c; FETCH BACKWARD ALL FROM c; FETCH NEXT FROM c; ")
    queries = {"SELECT * FROM {st}": 1, "SELECT *, score + 1 FROM {st}": 1, "SELECT * FROM {parts}": 1,
               "SELECT * FROM {st} UNION ALL SELECT * FROM {st}": 2,
               "SELECT * FROM (SELECT * FROM {st} OFFSET 1) s LIMIT 9": 1,
               "SELECT a.*, b.* FROM {st} a JOIN {st} b USING (score) ORDER BY a.score, a.label, b.label": 0,
               "SELECT * FROM {st} ORDER BY score, label": 1}
    names = {"st": "st", "parts": "parts"}
    copies = {name: name + "_copy" for name in names}
    for query, nodes in queries.items():
        plan = c.sql("EXPLAIN (COSTS OFF) DECLARE c SCROLL CURSOR FOR " + query.format(**names))
        assert len(re.findall(r"Materialize\n\s+->  Seq Scan on (?:st|part)\b", plan)) == nodes, plan
        for hold in ("", " WITH HOLD"):
            got, want = (c.sql(f"BEGIN; DECLARE c SCROLL CURSOR{hold} FOR {query.format(**t)}; {moves}"
                               f"{'COMMIT; FETCH FIRST FROM c; FETCH LAST FROM c; FETCH PRIOR FROM c' if hold else 'ROLLBACK'}")
                         for t in (names, copies))
            assert got == want and got, (query, hold)
    # The scan below the node keeps its price, and one of some columns stays what it is.
    def plan(what, costs="on"):
        return c.sql(f"EXPLAIN (COSTS {costs}) {what}")
    scan = re.search(r"Seq Scan on st +(\(cost=\S+)", plan("SELECT * FROM st"))[1]
    assert f"Seq Scan on st  {scan} " in plan("DECLARE c SCROLL CURSOR FOR SELECT * FROM st")
    assert re.match(r"Materialize\n +->  " + re.escape(MANAGED), plan("DECLARE c SCROLL CURSOR FOR SELECT label FROM st", "off"))
    # Heap tables and heap partitions get no node.
    assert plan("DECLARE c SCROLL CURSOR FOR SELECT * FROM plain", "off") == "Seq Scan on plain"
    text = plan("DECLARE c SCROLL CURSOR FOR SELECT * FROM parts", "off")
    assert text.count("Materialize") == 1 and re.search(r"Append\n.*Materialize\n.*Seq Scan on part\b.*\n +->  Seq Scan on part_heap", text), text
    # Core does not look below the node for the row of a cursor, and does find one of a heap partition.
    for table in ("st", "parts"):
        writes.expect_error(c.db, f"BEGIN; DECLARE c SCROLL CURSOR FOR SELECT * FROM {table}; MOVE 3 FROM c; "
                            f"DELETE FROM {table} WHERE CURRENT OF c", "24000", "not a simply updatable scan")
    assert c.sql("BEGIN; DECLARE c SCROLL CURSOR FOR SELECT * FROM parts; MOVE 3 FROM c; "
                 "DELETE FROM part_heap WHERE CURRENT OF c RETURNING score; ROLLBACK") == "20000"
    # Going back is refused for the managed scan only: a sort keeps its rows.
    back = "BEGIN; DECLARE c CURSOR FOR SELECT {0}; FETCH 2 FROM c; FETCH PRIOR FROM c; ROLLBACK"
    rows = c.sql(back.format("* FROM st ORDER BY score, label")).splitlines()
    assert len(rows) == 3 and rows[2] == rows[0], rows
    # No copy of the rows for a cursor that did not ask for one, and no wrong row.
    plain = "SELECT * FROM st"
    assert "Materialize" not in c.sql("EXPLAIN (COSTS OFF) DECLARE c CURSOR FOR " + plain)
    for back in ("BACKWARD 1", "PRIOR", "BACKWARD ALL", "BACKWARD 0"):
        for before in ("FETCH 2 FROM c", "MOVE ALL FROM c"):
            if back == "BACKWARD 0" and before == "MOVE ALL FROM c":
                continue			# after the end there is no row to fetch again
            writes.expect_error(c.db, f"BEGIN; DECLARE c CURSOR FOR {plain}; {before}; FETCH {back} FROM c",
                                "55000", "cursor can only scan forward", "SCROLL")
    # From the start again is not backwards.
    assert c.sql(f"BEGIN; DECLARE c CURSOR FOR {plain}; MOVE 2 FROM c; FETCH FIRST FROM c; ROLLBACK") == c.sql("SELECT * FROM st LIMIT 1")
    writes.expect_error(c.db, "BEGIN; DECLARE c CURSOR FOR SELECT score FROM st; FETCH 2 FROM c; FETCH FIRST FROM c",
                        "55000", "cursor can only scan forward")
    # PL/pgSQL has cursors of its own.
    loop = ("DO $$ DECLARE c {0} CURSOR FOR SELECT * FROM st; a record; b record; BEGIN OPEN c; FETCH c INTO a; "
            "FETCH c INTO b; FETCH PRIOR FROM c INTO b; ASSERT a = b; END $$")
    c.sql(loop.format("SCROLL"))
    for option in ("", "NO SCROLL"):
        writes.expect_error(c.db, loop.format(option), "55000", "cursor can only scan forward")


def not_preloaded():
    """Planning a session's first statement on a partitioned table loads the library.

    That is too late for its SCROLL, but not to refuse a write by ctid.
    """
    bindir = Path(shutil.which(PSQL[0])).parent
    with TemporaryDirectory() as tmp:
        data = Path(tmp) / "data"
        subprocess.run([bindir / "initdb", "-D", data, "-A", "trust", "-U", "postgres", "--no-locale", "-E", "UTF8"],
                       check=True, stdout=subprocess.DEVNULL)
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"\nport=5432\nlisten_addresses=''\nunix_socket_directories='{tmp}'\nshared_preload_libraries=''\n"
                         "lakehouse.instance_cache=off\n")
        ctl = [bindir / "pg_ctl", "-D", data, "-w"]
        try:
            subprocess.run(ctl + ["-l", Path(tmp) / "pg.log", "start"], check=True, stdout=subprocess.DEVNULL)

            def run(statement):
                result = subprocess.run(PSQL + ["-h", tmp, "-p", "5432", "-U", "postgres", "-d", "postgres"], input=statement,
                                        capture_output=True, text=True, timeout=35)
                return result.stdout.strip() or result.stderr
            run("CREATE EXTENSION lakehouse; CREATE TABLE p(a int) PARTITION BY RANGE (a); "
                "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (1) TO (100) USING lakehouse WITH (write_mode = 'staged'); "
                "CREATE SERVER s FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (endpoint 'http://127.0.0.1:1', warehouse 'w', s3_endpoint 'http://127.0.0.1:1'); "
                "CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS (s3_access_key 'fixture', s3_secret_key 'fixture-secret'); "
                "SELECT lakehouse.attach_table('p1', 'ns.t', 's')")
            run("INSERT INTO p VALUES (1), (2), (3)")
            # core's own work on a managed table loads the library: the options are checked in a session's first statement
            assert "ERROR:  0A000: lakehouse: SET or RESET (write_mode)" in run("ALTER TABLE p1 SET (write_mode = cow)")
            assert "ERROR:  0A000: lakehouse: SET or RESET (table)" in run("ALTER TABLE p1 SET (table = 'ns.other')")
            # and wait there for a reader, before they look for rows
            with ThreadPoolExecutor(1) as pool:
                reader = pool.submit(run, "BEGIN; LOCK TABLE p1 IN ACCESS SHARE MODE; SELECT pg_sleep(4)")
                for _ in range(100):
                    if run("SELECT count(*) FROM pg_locks WHERE relation = 'p1'::regclass AND granted") == "1":
                        break
                    time.sleep(0.02)
                for change in ("write_mode = cow", "table = 'ns.other'"):
                    late = run(f"SET lock_timeout = '300ms'; ALTER TABLE p1 SET ({change})")
                    assert "ERROR:  55P03" in late, (change, late)
                reader.result()
            run("CREATE TABLE kept(a int) USING lakehouse")
            assert run("BEGIN; ALTER TABLE kept SET (write_mode = staged); SELECT count(*) FROM pg_locks "
                       "WHERE relation = 'kept'::regclass AND mode = 'AccessExclusiveLock'; COMMIT") == "1"
            # each in a session of its own: the second cursor of a session works
            cursor = "BEGIN; DECLARE c SCROLL CURSOR FOR SELECT * FROM p; MOVE 3 FROM c; FETCH PRIOR FROM c; ROLLBACK; "
            text = run(cursor)
            assert "ERROR:  55000: cursor can only scan forward" in text, text
            assert run("SELECT * FROM p LIMIT 0; " + cursor) == "2"
            assert run("SELECT * FROM p").splitlines() == ["1", "2", "3"]
            run("CREATE TABLE saved AS SELECT '(0,1)' AS t, 1 AS k, '(0,1)'::tid AS row_id; "
                "CREATE TABLE gen(k int, row_id tid, g int GENERATED ALWAYS AS (k + 1) VIRTUAL)")
            for change in ("DELETE FROM p WHERE ctid = '(0,1)'", "UPDATE p SET a = 4 WHERE a = 1 AND ctid IN ('(0,1)', '(0,2)')",
                           "DELETE FROM p WHERE EXISTS (SELECT FROM (VALUES ('(0,1)'::tid)) v(t) WHERE t = p.ctid)",
                           "DELETE FROM p USING (VALUES ('(0,1)'::tid)) v(t) WHERE t = p.ctid",
                           "DELETE FROM p WHERE (SELECT count(*) FROM (VALUES ('(0,1)'::tid)) v(t) WHERE t = p.ctid) > 0",
                           "UPDATE p SET a = (p.ctid = '(0,1)')::int + a",
                           "MERGE INTO p USING (VALUES ('(0,1)'::tid)) v(t) ON p.ctid = v.t WHEN MATCHED THEN DELETE",
                           "MERGE INTO p USING (VALUES ('(0,1)'::tid)) v(t) ON p.ctid = v.t WHEN NOT MATCHED BY SOURCE THEN DELETE",
                           # the ctid is an argument of a sub plan, or of one two levels down
                           "DELETE FROM p WHERE (SELECT count(*) FROM saved WHERE t = p.ctid::text AND p.ctid = '(0,1)') > 0",
                           "DELETE FROM p WHERE a = (SELECT max(1) FROM saved WHERE (SELECT count(*) FROM saved WHERE p.ctid = '(0,1)') > 0)",
                           "DELETE FROM p WHERE (SELECT count(*) FROM (SELECT p.ctid AS i OFFSET 0) q WHERE i = '(0,1)') > 0",
                           "DELETE FROM p WHERE a = 1 OR ctid IN (SELECT row_id FROM saved)",
                           "DELETE FROM p WHERE (SELECT count(*) FROM saved s LEFT JOIN (SELECT k, p.ctid AS i FROM saved) q ON q.k = s.k + 1 "
                           "WHERE (SELECT count(*) FROM saved z WHERE z.k = s.k AND coalesce(q.i, '(0,1)') = '(0,1)') > 0) > 0",
                           "WITH e AS MATERIALIZED (SELECT row_id FROM saved) DELETE FROM p WHERE (SELECT count(*) FROM e WHERE e.row_id = p.ctid) > 0",
                           # in a later arm of a UNION ALL, of a sub plan and pulled up
                           "DELETE FROM p WHERE '(0,1)'::tid IN (SELECT NULL::tid UNION ALL SELECT p.ctid)",
                           "DELETE FROM p WHERE '(0,1)'::tid IN (SELECT NULL::tid UNION (SELECT NULL::tid UNION ALL SELECT p.ctid LIMIT 5))",
                           # the planner expands a generated column in a copy of the query
                           "DELETE FROM p WHERE 1 IN (SELECT 5 UNION SELECT k FROM gen WHERE row_id = p.ctid)",
                           "DELETE FROM p WHERE a IN (SELECT k + 5 FROM saved UNION ALL SELECT CASE WHEN p.ctid = '(0,1)' THEN p.a END)",
                           "WITH d AS (DELETE FROM p WHERE ctid = '(0,1)' RETURNING a) SELECT * FROM d"):
                text = run(change)
                assert "ERROR:  0A000: lakehouse: an UPDATE, DELETE or MERGE of \"p1\" cannot use its ctid" in text, (change, text)
            # the ctid of the result, and as text, are let through: these rows are only not published yet
            for change in ("DELETE FROM p WHERE a = 1 RETURNING ctid", "DELETE FROM p WHERE ctid::text <> ''", "UPDATE p SET a = 2 WHERE a = 1",
                           "DELETE FROM p WHERE (SELECT count(*) FROM saved WHERE t <> p.ctid::text) > 0",
                           "DELETE FROM p WHERE '(0,2)' IN (SELECT ''::text UNION ALL SELECT CASE WHEN p.ctid::text <> '' THEN '(0,2)' END)",
                           "DELETE FROM p WHERE EXISTS (SELECT FROM saved WHERE t <> p.ctid::text OFFSET 0)",
                           "DELETE FROM p WHERE (SELECT count(*) FROM (SELECT p.ctid::text AS i OFFSET 0) q WHERE i <> '') > 0",
                           "DELETE FROM p WHERE 1 = (SELECT max(1) FROM saved WHERE (SELECT count(*) FROM saved WHERE t <> p.ctid::text) > 0)",
                           # the ctid of another table, which has the target's number in its query
                           "DELETE FROM p WHERE (SELECT count(*) FROM saved s WHERE s.ctid = '(0,1)' AND s.t <> p.ctid::text) > 0",
                           "DELETE FROM p WHERE (SELECT count(*) FROM saved s, LATERAL (SELECT i FROM (SELECT s.ctid AS i OFFSET 0) z OFFSET 0) l "
                           "WHERE i = '(0,1)' AND s.t <> p.ctid::text) > 0",
                           "DELETE FROM p WHERE a = 1 RETURNING (SELECT count(*) FROM (SELECT p.ctid AS i OFFSET 0) q WHERE i = '(0,1)')"):
                text = run(change)
                assert "ERROR:  55000: lakehouse: cannot modify a row that is not published yet" in text, (change, text)
            # a heap table above a managed one
            run("CREATE TABLE h(a int); CREATE TABLE h1 () INHERITS (h) USING lakehouse WITH (write_mode = 'staged'); "
                "SELECT lakehouse.attach_table('h1', 'ns.u', 's'); INSERT INTO h VALUES (1), (2)")
            text = run("DELETE FROM h WHERE ctid = '(0,1)'")
            assert "ERROR:  0A000: lakehouse: an UPDATE, DELETE or MERGE of \"h1\" cannot use its ctid" in text, text
            assert run("DELETE FROM h WHERE a = 1 RETURNING a") == "1" and run("SELECT * FROM h") == "2"
        finally:
            subprocess.run(ctl + ["-m", "fast", "stop"], stdout=subprocess.DEVNULL)


def mode_in_row(c):
    """The mode in the table's row (extension 0.13). st2 has no option, a published base and one row not yet published."""
    query = "SELECT count(*), sum(score) FROM st2 WHERE score BETWEEN 391 AND 410"
    whole = "SELECT count(*) FROM st2"
    cow, staged = "20|8010", "21|8410"
    total = c.sql("SET lakehouse.write_mode = 'staged'; " + whole)
    mode = "SELECT lakehouse.set_table_option('st2', 'write_mode', {0}); "
    assert c.sql("SHOW lakehouse.write_mode; " + query).splitlines() == ["cow", cow]
    # A prepared statement follows the row when it runs, and so does the session that set it.
    got = c.sql("SET plan_cache_mode = force_generic_plan; " + f"PREPARE q AS {query}; EXECUTE q; " +
                mode.format("'staged'") + "EXECUTE q").splitlines()
    assert [line for line in got if line] == [cow, staged], got
    # Staged by its row alone: a session in cow mode reads the row that waits, in the leader and in workers.
    for settings in (SERIAL, PARALLEL, WORKERS):
        assert c.sql(settings + query) == staged, settings
        assert c.sql(settings + "SELECT count(score) FROM st2") == total, settings
    assert c.sql(whole) == total
    c.sql("ANALYZE st2")
    assert c.sql("SELECT reltuples::bigint FROM pg_class WHERE oid = 'st2'::regclass") == total
    # While a row waits, the row's mode goes to staged and nowhere else.
    for value in ("'cow'", "NULL"):
        writes.expect_error(c.db, mode.format(value), "0A000", "unpublished staged rows")
    c.sql(mode.format("'staged'"))
    # A cow session now writes staged too, and reads what it wrote.
    c.sql("INSERT INTO st2 VALUES (401, 'row', 1)")
    assert c.sql(query) == "22|8811"
    # An insert open in another session: the change waits for it, and then finds its row.
    c.sql(f"CREATE TABLE st3(score bigint) USING lakehouse; SELECT lakehouse.attach_table('st3', '{c.db}.events_wide', 'fdwcat')")
    insert_open = "SET lakehouse.write_mode = 'staged'; BEGIN; INSERT INTO st3 VALUES (1); " + UNTIL_RELEASED + "COMMIT"
    locks = "SELECT count(*) FROM pg_locks WHERE locktype = 'relation' AND relation = 'st3'::regclass AND "
    with ThreadPoolExecutor(2) as pool:
        writer = pool.submit(c.sql, insert_open)
        wait(c, locks + "mode = 'RowExclusiveLock' AND granted")
        change = pool.submit(writes.expect_error, c.db, mode.replace("st2", "st3").format("'cow'"),
                             "0A000", "unpublished staged rows")
        wait(c, locks + "mode = 'AccessExclusiveLock' AND NOT granted")
        c.sql("CREATE TABLE released()")
        writer.result()
        change.result()
    c.sql("DROP TABLE released")
    assert c.sql("SET lakehouse.write_mode = 'staged'; SELECT count(*) FROM st3") == "1"
    assert c.sql("SELECT write_mode IS NULL FROM lakehouse.managed_tables WHERE relid = 'st3'::regclass") == "t"
    # The table gets another owner while the change waits for its lock: the change is refused.
    role = f"owner_{c.db}"
    c.sql(f"CREATE ROLE {role}; GRANT USAGE ON SCHEMA lakehouse TO {role}; ALTER TABLE st3 OWNER TO {role}")
    give_away = "BEGIN; ALTER TABLE st3 OWNER TO CURRENT_USER; " + UNTIL_RELEASED + "COMMIT"
    try:
        with ThreadPoolExecutor(2) as pool:
            owner = pool.submit(c.sql, give_away)
            wait(c, locks + "mode = 'AccessExclusiveLock' AND granted")
            change = pool.submit(writes.expect_error, c.db, f"SET ROLE {role}; " + mode.replace("st2", "st3").format("'staged'"),
                                 "42501", "must be owner of table st3")
            wait(c, locks + "mode = 'AccessExclusiveLock' AND NOT granted")
            c.sql("CREATE TABLE released()")
            owner.result()
            change.result()
    finally:
        c.sql(f"DROP TABLE IF EXISTS released; ALTER TABLE st3 OWNER TO CURRENT_USER; "
              f"REVOKE USAGE ON SCHEMA lakehouse FROM {role}; DROP ROLE {role}")
    # Another setting waits for the table before it locks the row, as the mode does:
    # the two cannot wait for each other.
    mode_held = ("BEGIN; " + mode.replace("st2", "st3").format("'staged'") + UNTIL_RELEASED + "ROLLBACK")
    with ThreadPoolExecutor(2) as pool:
        holder = pool.submit(c.sql, mode_held)
        wait(c, locks + "mode = 'AccessExclusiveLock' AND granted")
        other = pool.submit(c.sql, "SELECT lakehouse.set_table_option('st3', 'auto_publish', 'off')")
        try:
            wait(c, locks + "mode = 'AccessShareLock' AND NOT granted")
        finally:
            c.sql("CREATE TABLE released()")
            holder.result()
            other.result()
            c.sql("DROP TABLE released")
    c.sql("SELECT lakehouse.set_table_option('st3', 'auto_publish', NULL)")
    # A cursor of the session's own on the table: the change is refused, as ALTER TABLE is.
    writes.expect_error(c.db, "BEGIN; DECLARE own CURSOR FOR SELECT score FROM st3; FETCH 1 FROM own; " +
                        mode.replace("st2", "st3").format("'staged'"), "55006", "being used by active queries in this session")
    assert c.sql("SELECT write_mode IS NULL FROM lakehouse.managed_tables WHERE relid = 'st3'::regclass") == "t"


def option_change_locks(c):
    """ALTER TABLE ... SET or RESET (write_mode) is checked on the table that core changes, with the options as core
    stores them, and holds ACCESS EXCLUSIVE from the check to its transaction's end."""
    row = "SELECT lakehouse.set_table_option('{0}', 'write_mode', {1})"
    change = "ALTER TABLE {0} {1} (write_mode{2})"
    locks = "SELECT count(*) FROM pg_locks WHERE locktype = 'relation' AND relation = '{0}'::regclass AND "
    blocked = locks + "mode = 'AccessExclusiveLock' AND NOT granted"
    waiting = "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid = '{0}'::regclass AND NOT published"
    option = "SELECT coalesce(array_to_string(reloptions, ','), '') FROM pg_class WHERE oid = '{0}'::regclass"
    insert = "INSERT INTO {0}(score) VALUES (-71)"
    refused = "unpublished staged rows"

    def table(name, mode="staged"):
        c.sql(f"CREATE TABLE {name}(score bigint, label text, f float8) USING lakehouse WITH (write_mode = '{mode}'); "
              f"SELECT lakehouse.attach_table('{name}', '{c.db}.events_wide', 'fdwcat')")

    def meanwhile(first, name, *others):
        """`first` is one session's open transaction. Each of `others`, (statement, words of its refusal or
        None), then waits for the table `name`, one after the other, and goes on when `first` commits."""
        with ThreadPoolExecutor(1 + len(others)) as pool:
            held = pool.submit(c.sql, "BEGIN; " + first + "; " + UNTIL_RELEASED + "COMMIT")
            asked = []
            try:
                oid = c.sql(f"SELECT '{name}'::regclass::oid")
                wait(c, "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND wait_event = 'PgSleep' "
                        "AND query LIKE '%released%' AND datname = current_database()")
                for n, (statement, words) in enumerate(others, 1):
                    asked.append(pool.submit(c.sql, statement) if words is None else
                                 pool.submit(writes.expect_error, c.db, statement, "0A000", words))
                    wait(c, f"SELECT (count(*) = {n})::int FROM pg_locks WHERE locktype = 'relation' AND relation = {oid} AND NOT granted")
            finally:
                c.sql("CREATE TABLE released()")
                try:
                    held.result()
                    for other in asked:
                        other.result()
                finally:
                    c.sql("DROP TABLE released")

    # A writer's rows are seen, although it commits them after the change was asked for.
    table("lk")
    to_cow = change.format("lk", "SET", " = 'cow'")
    meanwhile(insert.format("lk"), "lk", (to_cow, refused), (change.format("lk", "RESET", ""), refused))
    assert c.sql(waiting.format("lk")) == "1" and c.sql(option.format("lk")) == "write_mode=staged"
    # While a change is under way, a writer, the same change and one of the row wait, and find what it did.
    c.sql(row.format("lk", "'staged'"))
    meanwhile(change.format("lk", "RESET", ""), "lk", (insert.format("lk"), None), (change.format("lk", "RESET", ""), None),
              (to_cow, refused), (row.format("lk", "'cow'"), refused))
    assert c.sql(option.format("lk")) == "" and c.sql(waiting.format("lk")) == "2"
    for reader in ("cow", "staged"):
        assert c.sql(f"SET lakehouse.write_mode = '{reader}'; SELECT count(*) FROM lk WHERE score = -71") == "2", reader
    c.sql("SELECT lakehouse.publish_staged('lk'); " + row.format("lk", "NULL"))
    # A reset with nothing to reset when it was asked for, and an option and a row by the time it runs.
    meanwhile(change.format("lk", "SET", " = 'staged'") + "; " + insert.format("lk"), "lk", (change.format("lk", "RESET", ""), refused))
    assert c.sql(option.format("lk")) == "write_mode=staged"
    # The same change twice at once: one after the other. The option comes with one that needs more than its lock.
    table("lk_twice", "cow")
    meanwhile("LOCK TABLE lk_twice IN ACCESS SHARE MODE", "lk_twice",
              *[(change.format("lk_twice", "SET", " = 'staged'") + ", ALTER COLUMN f SET DEFAULT 1", None)] * 2)
    assert c.sql(option.format("lk_twice")) == "write_mode=staged"
    # Two transactions that have read the table and then change it: one fails, as in core, and the other goes on.
    for name, statement in (("lk_twice", change.format("lk_twice", "RESET", "")), ("lk_heap", "ALTER TABLE lk_heap ADD COLUMN b int")):
        c.sql("CREATE TABLE IF NOT EXISTS lk_heap(a int)")
        with ThreadPoolExecutor(2) as pool:
            both = [pool.submit(c.sql, f"BEGIN; SELECT count(*) FROM {name}; {UNTIL_RELEASED}{statement}; COMMIT") for _ in range(2)]
            try:
                wait(c, f"SELECT (count(*) = 2)::int FROM pg_locks WHERE relation = '{name}'::regclass AND mode = 'AccessShareLock'")
            finally:
                c.sql("CREATE TABLE released()")
            errors = [str(b.exception()) for b in both if b.exception()]
        c.sql("DROP TABLE released")
        assert len(errors) == 1 and "ERROR:  40P01: deadlock detected" in errors[0], (name, errors)
    assert c.sql(option.format("lk_twice")) == ""
    # One that has read it is not held up by another session's change that waits for it, and makes its own.
    wanted = change.format("lk_twice", "SET", " = 'staged'")
    with ThreadPoolExecutor(2) as pool:
        both = [pool.submit(c.sql, f"BEGIN; SELECT count(*) FROM lk_twice; {UNTIL_RELEASED}GRANT SELECT ON lk_twice TO PUBLIC; "
                                   f"TRUNCATE lk_twice; ROLLBACK TO s; {wanted}; COMMIT".replace("GRANT", "SAVEPOINT s; GRANT", 1))]
        try:
            wait(c, "SELECT count(*) FROM pg_locks WHERE relation = 'lk_twice'::regclass AND mode = 'AccessShareLock'")
            both.append(pool.submit(c.sql, wanted))
            wait(c, blocked.format("lk_twice"))
        finally:
            c.sql("CREATE TABLE released()")
            for one in both:
                one.result()
            c.sql("DROP TABLE released")
    assert c.sql(option.format("lk_twice")) == "write_mode=staged"
    # The name means another table by the time the lock is held: that one is checked.
    table("lk_empty")
    table("lk_rows")
    c.sql(insert.format("lk_rows"))
    meanwhile("ALTER TABLE lk_empty RENAME TO lk_away; ALTER TABLE lk_rows RENAME TO lk_empty", "lk_empty",
              (change.format("lk_empty", "RESET", ""), refused))
    assert c.sql(waiting.format("lk_empty")) == "1" and c.sql(option.format("lk_empty")) == "write_mode=staged"
    # So is a table that takes the place of a heap table, or of none (the caller has looked, and found nothing).
    c.sql("ALTER TABLE lk_empty RENAME TO lk_rows; CREATE TABLE lk_place(a int)")
    for statement, words in ((change.format("lk_place", "SET", " = 'cow'"), refused),
                             ("ALTER TABLE lk_place SET (table = 'ns.other')", "once its identity is fixed")):
        meanwhile("ALTER TABLE lk_place RENAME TO lk_gone; ALTER TABLE lk_rows RENAME TO lk_place", "lk_place", (statement, words))
        c.sql("ALTER TABLE lk_place RENAME TO lk_rows; ALTER TABLE lk_gone RENAME TO lk_place")
    c.sql("DROP TABLE lk_place")
    with ThreadPoolExecutor(1) as pool:
        late = pool.submit(writes.expect_error, c.db, "BEGIN; SELECT to_regclass('lk_place'); " + UNTIL_RELEASED +
                           change.format("IF EXISTS lk_place", "SET", " = 'cow'"), "0A000", refused)
        try:
            wait(c, "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND wait_event = 'PgSleep' "
                    "AND query LIKE '%released%' AND datname = current_database()")
            c.sql("ALTER TABLE lk_rows RENAME TO lk_place")
        finally:
            c.sql("CREATE TABLE released()")
            late.result()
            c.sql("DROP TABLE released")
    assert c.sql(waiting.format("lk_place")) == "1" and c.sql(option.format("lk_place")) == "write_mode=staged"
    # The value is core's to read: a word without quotes.
    writes.expect_error(c.db, change.format("lk_place", "SET", " = cow"), "0A000", refused)
    c.sql(row.format("lk_place", "'staged'"))
    c.sql(change.format("lk_place", "RESET", "") + "; " + change.format("lk_place", "SET", " = staged"))
    # A row that an event trigger of the statement stages is seen too.
    c.sql("CREATE FUNCTION lk_audit() RETURNS event_trigger LANGUAGE plpgsql AS "
          "$$ BEGIN INSERT INTO lk_audited(score) VALUES (1); END $$")
    table("lk_audited")
    c.sql("CREATE EVENT TRIGGER lk_audit ON ddl_command_start WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION lk_audit()")
    try:
        writes.expect_error(c.db, change.format("lk_audited", "SET", " = 'cow'"), "0A000", refused)
    finally:
        c.sql("DROP EVENT TRIGGER lk_audit")
    # A change of the parent alone, as core makes it: neither the child's rows nor its readers count.
    table("lk_parent", "cow")
    c.sql("CREATE TABLE lk_child() INHERITS (lk_parent) USING lakehouse WITH (write_mode = 'staged'); "
          f"SELECT lakehouse.attach_table('lk_child', '{c.db}.events_wide', 'fdwcat')")
    c.sql(insert.format("lk_child"))
    seen = c.sql("BEGIN; " + insert.format("lk_child") + "; " + change.format("lk_parent", "SET", " = 'staged'") + "; " +
                 change.format("lk_parent", "SET", " = 'cow'") + "; " + locks.format("lk_child") + "mode = 'AccessExclusiveLock'; COMMIT")
    assert seen == "0" and c.sql(option.format("lk_child")) == "write_mode=staged", seen
    # What core refuses at once waits for nothing, although the table is being read: another kind of statement or of
    # relation, a caller who does not own the table, a transaction that cannot write.
    role = "lk_role_" + c.db
    c.sql(f"CREATE ROLE {role}; CREATE TABLE lk_parts(a int) PARTITION BY RANGE (a) USING lakehouse")
    used = ("lk_parent", "lk_place", "lk_parts", "lk_heap")
    with ThreadPoolExecutor(1) as pool:
        reader = pool.submit(c.sql, "BEGIN; LOCK TABLE " + ", ".join(used) + f" IN ACCESS SHARE MODE; {UNTIL_RELEASED}COMMIT")
        try:
            for name in used:
                wait(c, locks.format(name) + "mode = 'AccessShareLock' AND granted")
            soon = "BEGIN; SET LOCAL lock_timeout = '300ms'; "
            to_staged = " = 'staged'"
            for before, statement, state, words in (
                    ("", "ALTER VIEW lk_parent SET (write_mode = 'staged')", "42809", "is not a view"),
                    ("", "ALTER MATERIALIZED VIEW lk_parent SET (write_mode = 'staged')", "42809", "is not a materialized view"),
                    ("", change.format("lk_parts", "SET", to_staged), "42809", "partitioned table"),
                    ("", change.format("lk_heap", "SET", to_staged), "22023", "unrecognized parameter"),
                    (f"SET LOCAL ROLE {role}; ", change.format("lk_place", "SET", " = 'cow'"), "42501", "must be owner of table lk_place"),
                    ("SET TRANSACTION READ ONLY; ", change.format("lk_place", "SET", " = 'cow'"), "25006", "read-only transaction")):
                writes.expect_error(c.db, soon + before + statement, state, words)
            # an option of another namespace is core's
            c.sql(soon + "ALTER TABLE lk_parent SET (toast.write_mode = 'staged'); ROLLBACK")
            # one that core lets through does wait
            writes.expect_error(c.db, soon + change.format("lk_parent", "SET", to_staged), "55P03", "lock timeout")
        finally:
            c.sql("CREATE TABLE released()")
            reader.result()
            c.sql("DROP TABLE released")
    c.sql(f"DROP ROLE {role}; DROP TABLE lk_parts")
    # A table that the name meant while the statement waited, and no longer means, is let go.
    table("lk_was", "cow")
    table("lk_next", "cow")
    was = c.sql("SELECT 'lk_was'::regclass::oid")
    kept = f"SELECT count(*) FROM pg_locks WHERE relation = {was} AND pid = pg_backend_pid(); "
    with ThreadPoolExecutor(2) as pool:
        swap = pool.submit(c.sql, "BEGIN; ALTER TABLE lk_was RENAME TO lk_old; ALTER TABLE lk_next RENAME TO lk_was; " + UNTIL_RELEASED + "COMMIT")
        try:
            wait(c, f"SELECT count(*) FROM pg_locks WHERE relation = {was} AND mode = 'AccessExclusiveLock' AND granted")
            asked = pool.submit(c.sql, "BEGIN; " + change.format("lk_was", "SET", " = 'staged'") + "; " + kept + "COMMIT")
            wait(c, f"SELECT count(*) FROM pg_locks WHERE relation = {was} AND NOT granted")
        finally:
            c.sql("CREATE TABLE released()")
            swap.result()
            try:
                assert asked.result() == "0", asked.result()
            finally:
                c.sql("DROP TABLE released")
    assert c.sql(option.format("lk_was")) == "write_mode=staged" and c.sql(option.format("lk_old")) == "write_mode=cow"
    # The lock comes before core's own, for each form of the statement and for a materialized view: a GRANT by a reader
    # of the table does not deadlock with the change that waits for it.
    c.sql("CREATE MATERIALIZED VIEW lk_view USING lakehouse AS SELECT 1 AS a WITH NO DATA; "
          "CREATE TABLE lk_plain(a int) USING lakehouse WITH (write_mode = 'cow')")
    until_grant = "BEGIN; LOCK TABLE {0} IN ACCESS SHARE MODE; " + UNTIL_RELEASED + "GRANT SELECT ON {0} TO PUBLIC; COMMIT"
    for name, statement in (("lk_view", "ALTER MATERIALIZED VIEW lk_view SET (write_mode = 'cow')"),
                            ("lk_view", "ALTER TABLE lk_view SET (write_mode = 'staged')"),
                            ("lk_plain", change.format("lk_plain", "RESET", "")),
                            ("lk_plain", "ALTER TABLE lk_plain SET (table = 'ns.other')")):
        # LOCK TABLE takes no materialized view
        read = until_grant.format(name).replace("LOCK TABLE lk_view IN ACCESS SHARE MODE", "EXPLAIN SELECT * FROM lk_view")
        with ThreadPoolExecutor(2) as pool:
            reader = pool.submit(c.sql, read)
            try:
                wait(c, locks.format(name) + "mode = 'AccessShareLock' AND granted")
                asked = pool.submit(c.sql, statement)
                wait(c, blocked.format(name))
            finally:
                c.sql("CREATE TABLE released()")
                try:
                    reader.result()
                    asked.result()
                finally:
                    c.sql("DROP TABLE released")
    # So it does for the table that the name means after the wait, here by a rename of its schema.
    c.sql("CREATE SCHEMA lk_live; CREATE SCHEMA lk_soon")
    table("lk_live.t", "cow")
    table("lk_soon.t", "cow")
    first, second = (c.sql(f"SELECT '{name}.t'::regclass::oid") for name in ("lk_live", "lk_soon"))
    lock = "SELECT count(*) FROM pg_locks WHERE relation = {0} AND mode = '{1}' AND {2}"
    with ThreadPoolExecutor(3) as pool:
        both = [pool.submit(c.sql, "BEGIN; LOCK TABLE lk_live.t IN ACCESS SHARE MODE; " + UNTIL_RELEASED.replace("released", "let_go") + "COMMIT")]
        try:
            wait(c, lock.format(first, "AccessShareLock", "granted"))
            both.append(pool.submit(c.sql, change.format("lk_live.t", "SET", " = 'staged'")))
            wait(c, lock.format(first, "AccessExclusiveLock", "NOT granted"))
            c.sql("BEGIN; ALTER SCHEMA lk_live RENAME TO lk_gone; ALTER SCHEMA lk_soon RENAME TO lk_live; COMMIT")
            both.append(pool.submit(c.sql, until_grant.format("lk_live.t")))
            wait(c, lock.format(second, "AccessShareLock", "granted"))
            c.sql("CREATE TABLE let_go()")
            wait(c, lock.format(second, "AccessExclusiveLock", "NOT granted"))
        finally:
            c.sql("CREATE TABLE IF NOT EXISTS let_go(); CREATE TABLE released()")
            try:
                for one in both:
                    one.result()
            finally:
                c.sql("DROP TABLE released, let_go")
    assert c.sql(option.format("lk_live.t")) == "write_mode=staged" and c.sql(option.format("lk_gone.t")) == "write_mode=cow"
    # And for a table renamed into place before the statement, in a session that has looked the name up before that.
    table("lk_moved", "cow")
    c.sql("CREATE TABLE lk_stale(a int)")
    moved = c.sql("SELECT 'lk_moved'::regclass::oid")
    late = subprocess.Popen(PSQL + ["-d", c.db], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    with ThreadPoolExecutor(1) as pool:
        # the first statement loads the library
        late.stdin.write("SET lakehouse.write_mode = 'cow'; SELECT count(*) FROM lk_moved WHERE false; BEGIN; "
                         "SELECT 'lk_stale'::regclass; SELECT pg_advisory_xact_lock(4712);\n")
        late.stdin.flush()
        wait(c, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 4712 AND granted")
        c.sql("BEGIN; ALTER TABLE lk_stale RENAME TO lk_heap2; ALTER TABLE lk_moved RENAME TO lk_stale; COMMIT")
        reader = pool.submit(c.sql, until_grant.format("lk_stale"))
        try:
            wait(c, lock.format(moved, "AccessShareLock", "granted"))
            late.stdin.write(change.format("lk_stale", "SET", " = 'staged'") + "; COMMIT;\n")
            late.stdin.flush()
            wait(c, lock.format(moved, "AccessExclusiveLock", "NOT granted"))
        finally:
            c.sql("CREATE TABLE released()")
            try:
                reader.result()
                _, error = late.communicate(timeout=60)
            finally:
                c.sql("DROP TABLE released")
    assert late.returncode == 0 and "ERROR" not in error, error
    assert c.sql(option.format("lk_stale")) == "write_mode=staged"
    # An identity key is held to the same lock: the table gets its identity while the change waits.
    c.sql("CREATE TABLE lk_new(score bigint, label text, f float8) USING lakehouse")
    meanwhile(f"SELECT lakehouse.attach_table('lk_new', '{c.db}.events_wide', 'fdwcat')", "lk_new",
              ("ALTER TABLE lk_new SET (table = 'ns.other')", "once its identity is fixed"))
    assert c.sql(option.format("lk_new")) == ""


def mode_in_transaction(c):
    """A transaction writes in the mode the table has when it writes, and the mode does not change under what it wrote."""
    mode = "SELECT lakehouse.set_table_option('{0}', 'write_mode', {1}); "
    waiting = "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid = '{0}'::regclass AND NOT published"
    session = "SET lakehouse.write_mode = '{0}'; "
    insert = "INSERT INTO {0}(score) VALUES (1), (2); "
    # The transaction has the table's write state and nothing in it yet: after a publish
    # of nothing, and after an insert that it undid.
    touch = "SELECT lakehouse.publish_staged('{0}'); "
    undone = touch + "SAVEPOINT s; " + insert + "ROLLBACK TO s; "
    tables = (("made_staged", "events_nan", "f float8", "cow", "staged", touch),
              ("made_cow", "events_dates", "d date", "staged", "cow", touch),
              ("undone_staged", "float_bits", "f float8, r float4", "cow", "staged", undone),
              ("undone_cow", "restored", "label text DEFAULT 'r' NOT NULL", "staged", "cow", undone))
    for table, remote, columns, before, after, first in tables:
        c.sql(f"CREATE TABLE {table}(score bigint, {columns}) USING lakehouse; "
              f"SELECT lakehouse.attach_table('{table}', '{c.db}.{remote}', 'fdwcat')")
        own = c.sql(session.format(before) + "BEGIN; " + first.format(table) + mode.format(table, f"'{after}'") +
                    insert.format(table) + f"SELECT count(*) FROM {table}; COMMIT")
        assert own.splitlines()[-1] == "2", (table, own)
        for reader in ("cow", "staged"):
            assert c.sql(session.format(reader) + f"SELECT count(*), sum(score) FROM {table}") == "2|3", (table, reader)
        assert c.sql(waiting.format(table)) == ("1" if after == "staged" else "0"), table
    # Rows on their way in one mode: the mode stays, by a value and by a reset.
    written = "made_cow"
    c.sql(mode.format(written, "NULL"))
    changed = "write_mode cannot change on a managed table this transaction has changed"
    for before, value in (("cow", "'staged'"), ("staged", "'cow'")):
        writes.expect_error(c.db, session.format(before) + "BEGIN; " + insert.format(written) + mode.format(written, value),
                            "0A000", changed)
    # A TRUNCATE is such a change.
    writes.expect_error(c.db, session.format("cow") + f"BEGIN; TRUNCATE {written}; " + mode.format(written, "'staged'"),
                        "0A000", changed)
    # So is a deletion, and an update.
    for change in (f"DELETE FROM {written} WHERE score = 1; ", f"UPDATE {written} SET score = 9 WHERE score = 2; "):
        writes.expect_error(c.db, session.format("cow") + "BEGIN; " + change + mode.format(written, "'staged'"),
                            "0A000", changed)
    # Rows written in cow mode are not rows that wait: the mode they were written in may be named.
    c.sql(session.format("cow") + "BEGIN; " + insert.format(written) + mode.format(written, "'cow'") + "COMMIT")
    assert c.sql(f"SELECT write_mode FROM lakehouse.managed_tables WHERE relid = '{written}'::regclass") == "cow"
    assert c.sql(waiting.format(written)) == "0"
    writes.expect_error(c.db, session.format("staged") + "BEGIN; " + insert.format(written) + mode.format(written, "NULL"),
                        "0A000", changed)
    # A change that a subtransaction made and undid is no change: the row, the lock and the mode are as before.
    undone = c.sql(session.format("staged") + "BEGIN; SAVEPOINT s; " + mode.format(written, "'staged'") + "ROLLBACK TO s; " +
                   f"SELECT 'locks=' || count(*) FROM pg_locks WHERE relation = '{written}'::regclass AND pid = pg_backend_pid(); " +
                   insert.format(written) + "COMMIT")
    assert "locks=0" in undone, undone
    assert c.sql(f"SELECT write_mode FROM lakehouse.managed_tables WHERE relid = '{written}'::regclass") == "cow"
    assert c.sql(waiting.format(written)) == "0"
    assert c.sql(session.format("staged") + f"SELECT count(*) FROM {written}") == "6"
    # The mode it wrote in may be named again.
    c.sql(session.format("staged") + "BEGIN; " + insert.format(written) + mode.format(written, "'cow'") + "COMMIT")
    assert c.sql(session.format("staged") + f"SELECT count(*) FROM {written}") == "8"
    assert c.sql(waiting.format(written)) == "0"
    other_mode = "changed in another mode"
    # Rows written in cow mode under the option cow, the row then set to staged: a reset of the
    # option would make the table staged around them, and is refused.
    c.sql(f"ALTER TABLE {written} SET (write_mode = 'cow')")
    writes.expect_error(c.db, session.format("staged") + "BEGIN; " + insert.format(written) + mode.format(written, "'staged'") +
                        f"ALTER TABLE {written} RESET (write_mode)", "0A000", other_mode)
    assert c.sql(f"SELECT write_mode FROM lakehouse.managed_tables WHERE relid = '{written}'::regclass") == "cow"
    c.sql(f"ALTER TABLE {written} RESET (write_mode)")
    # The option is held to the same rule as the row. A reset falls to the row's cow.
    for change in (insert.format(written), f"TRUNCATE {written}; ", f"DELETE FROM {written} WHERE score = 1; "):
        writes.expect_error(c.db, session.format("cow") + "BEGIN; " + change + f"ALTER TABLE {written} SET (write_mode = 'staged')",
                            "0A000", other_mode)
    writes.expect_error(c.db, session.format("cow") + "BEGIN; " + insert.format(written) + f"ALTER TABLE {written} SET (write_mode = staged)",
                        "0A000", other_mode)
    writes.expect_error(c.db, session.format("cow") + "BEGIN; " + insert.format(written) + f"ALTER TABLE {written} SET (write_mode = 30)",
                        "0A000", other_mode)
    c.sql("BEGIN; " + insert.format(written) + f"ALTER TABLE {written} SET (write_mode = 'cow'); ALTER TABLE {written} RESET (write_mode); "
          "ROLLBACK")
    # With no value in the row a reset falls to the session's setting. One with nothing to reset changes nothing.
    c.sql(f"ALTER TABLE {written} SET (write_mode = 'cow'); " + mode.format(written, "NULL"))
    reset = "BEGIN; " + insert.format(written) + f"ALTER TABLE {written} RESET (write_mode)"
    writes.expect_error(c.db, session.format("staged") + reset, "0A000", other_mode)
    c.sql(session.format("cow") + reset + "; ROLLBACK")
    c.sql(f"ALTER TABLE {written} RESET (write_mode)")
    c.sql(session.format("cow") + "BEGIN; " + insert.format(written) + session.format("staged") +
          f"ALTER TABLE {written} RESET (write_mode); ROLLBACK")
    c.sql(mode.format(written, "'cow'"))
    assert c.sql(session.format("staged") + f"SELECT count(*) FROM {written}") == "8"


def mode_and_estimate(c):
    """A plan kept from before the row changed is made again: a staged table takes no row count from its snapshot."""
    c.sql("CREATE TABLE st4(score bigint, label text, f float8) USING lakehouse; "
          f"SELECT lakehouse.attach_table('st4', '{c.db}.events_wide', 'fdwcat')")
    explain = "EXPLAIN (COSTS ON) EXECUTE q; "
    got = c.sql("SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT * FROM st4; " + explain +
                "SELECT lakehouse.set_table_option('st4', 'write_mode', 'staged'); " + explain)
    rows = re.findall(r"rows=(\d+)", got)
    assert len(rows) == 2 and rows[0] != rows[1], got
    # Staged without a recorded base: none of the lake's rows, until the base is adopted.
    c.sql("SELECT lakehouse.set_table_option('st4', 'write_mode', NULL)")
    lake = c.sql("SELECT count(*) FROM st4")
    assert int(lake) > 0, lake
    assert c.sql("SELECT lakehouse.set_table_option('st4', 'write_mode', 'staged'); SELECT count(*) FROM st4").splitlines()[-1] == "0"
    assert c.sql("SELECT lakehouse.adopt_base('st4') > 0; SELECT count(*) FROM st4").splitlines() == ["t", lake]
    # Both in one transaction: no reader sees the table between the two.
    c.sql("CREATE TABLE st6(score bigint, label text, f float8) USING lakehouse; "
          f"SELECT lakehouse.attach_table('st6', '{c.db}.events_wide', 'fdwcat')")
    c.sql("BEGIN; SELECT lakehouse.set_table_option('st6', 'write_mode', 'staged'); "
          "SELECT lakehouse.adopt_base('st6'); COMMIT")
    assert c.sql("SELECT count(*) FROM st6") == lake


def check(c):
    both = "ALTER TABLE {0} DROP COLUMN obsolete; "
    columns = "(obsolete text, score bigint, label text, f float8)"
    c.sql(f"CREATE TABLE st{columns} USING lakehouse WITH (write_mode = 'staged'); "
          f"CREATE TABLE plain{columns}; " + both.format("st") + both.format("plain") +
          f"SELECT lakehouse.attach_table('st', '{c.db}.events_wide', 'fdwcat')")

    def write(low, high, label):
        c.sql((insert(low, high, label)).format("st") + insert(low, high, label).format("plain"))

    # Nothing published: the answer is the local rows, and the catalog is not asked.
    write(1, 1000, "base")
    c.sql("ANALYZE st")
    c.resets()
    for settings in (SERIAL, PARALLEL, WORKERS):
        assert answers(c.db, settings, "st", False) == answers(c.db, SERIAL, "plain", False), settings
    assert not c.origin["loads"], c.origin["loads"]
    publish = "SELECT lakehouse.publish_staged('st')"
    assert int(c.sql(publish)) == 1
    for low in (1001, 2001):
        write(low, low + 999, "base")
        assert int(c.sql(publish)) == 1
    # Not published: one segment inside the files' ranges, one above them.
    # Enough of them that a process claims several at a time.
    write(491, 510, "late")
    write(3001, 3010, "late")
    for table in ("st", "plain"):
        c.sql("".join(f"INSERT INTO {table} VALUES ({low}, 'tiny', 0.5);\n" for low in range(4001, 4201)))

    c.sql("ANALYZE st")
    plan = c.sql(SERIAL + "EXPLAIN (VERBOSE, COSTS OFF) " + QUERIES["arms of a union"].format("st"))
    assert re.search(r"LakehouseManagedScan\) on public.st\n +Output: st.f, st.f, st.score\n", plan), plan
    plan = c.sql(SERIAL + "EXPLAIN (VERBOSE, COSTS OFF) " + QUERIES["expressions below an outer join"].format("st"))
    assert re.search(r"LakehouseManagedScan\) on public.st\n +Output: .*\b7\b", plan), plan
    want = answers(c.db, SERIAL, "plain", False)
    assert all(want[name] for name in QUERIES if name != "nothing"), want
    for settings in (SERIAL, PARALLEL, WORKERS):
        assert answers(c.db, settings, "st", False) == want, settings
    # and rows of this transaction, which only it can see
    own = "BEGIN; " + insert(495, 505, "mine") + insert(3006, 3007, "mine")
    mine = answers(c.db, SERIAL + own.format("plain"), "plain", True)
    assert mine != want
    for settings in (SERIAL, PARALLEL, WORKERS):
        assert answers(c.db, settings + own.format("st"), "st", True) == mine, settings

    # A cursor reads backwards if it was declared so, and refuses otherwise.
    fetches = "CURSOR FOR SELECT score FROM {0} WHERE score > 2990 ORDER BY score + 0; FETCH 5 FROM c; FETCH BACKWARD 2 FROM c; FETCH FIRST FROM c; ROLLBACK"
    unsorted = "BEGIN; DECLARE c CURSOR FOR SELECT score FROM st WHERE score > 2990; FETCH 5 FROM c; "
    scroll = [c.sql("BEGIN; DECLARE c SCROLL " + fetches.format(t)) for t in ("st", "plain")]
    assert scroll[0] == scroll[1] and len(scroll[0].splitlines()) == 8, scroll
    rows = c.sql("BEGIN; DECLARE c SCROLL " + unsorted.partition("DECLARE c ")[2]
                 + "FETCH BACKWARD 2 FROM c; FETCH FIRST FROM c; ROLLBACK").splitlines()
    assert rows[5:] == [rows[3], rows[2], rows[0]], rows
    for back in ("BACKWARD 2", "FIRST"):
        writes.expect_error(c.db, unsorted + f"FETCH {back} FROM c", "55000", "cursor can only scan forward")

    # What the files cost: the columns named, and one file of three.
    seen = {}
    for name in ("one file and other rows", "no file, only other rows", "one column",
                 "a filter on a column not returned"):
        text = c.sql(PARALLEL + ANALYZE + QUERIES[name].format("st"))
        assert "Parallel " + MANAGED in text and "Seq Scan" not in text, text
        assert int(re.search(r"Workers Launched: (\d+)", text)[1]) > 0, text
        projection = json.loads(re.search(r"Lakehouse Projection: (\[.*?\])", text)[1])
        pruned = re.search(r"Iceberg files pruned: (\d+)", text)
        seen[name] = (projection, int(pruned[1]) if pruned else 0)
    assert seen == {"one file and other rows": (["score", "label"], 2),
                    "no file, only other rows": (["score"], 3),
                    "one column": (["f"], 0),
                    "a filter on a column not returned": (["score", "label", "f"], 2)}, seen

    # Every query of the comparison above had workers, and no row of the leader's.
    # A read of no column is a plain scan, and the arms of a union have no parallel one.
    for name, query in QUERIES.items():
        if name in ("no column", "arms of a union"):
            continue
        text = c.sql("SET enable_material = off; " + WORKERS + ANALYZE + query.format("st"))
        launched = re.findall(r"Workers Launched: (\d+)", text)
        assert "Parallel " + MANAGED in text and launched and "0" not in launched, (name, text)

    # The ledger is the table's own: a reader without rights to it gets every
    # row from the workers, through a view of the owner.
    role = f"reader_{c.db}"
    c.sql(f"CREATE ROLE {role}; CREATE VIEW st_view AS SELECT * FROM st; GRANT SELECT ON st_view TO {role}")
    try:
        writes.expect_error(c.db, f"SET ROLE {role}; SELECT count(*) FROM lakehouse.lakehouse_delta_segments", "42501", "permission denied")
        query = f"SET ROLE {role}; " + WORKERS + "{0}SELECT count(*), sum(score) FROM {1}"
        assert c.sql(query.format("", "st_view")) == c.sql("SELECT count(*), sum(score) FROM plain")
        text = c.sql(query.format(ANALYZE, "st_view"))
        assert "Parallel " + MANAGED in text and "Workers Launched: 0" not in text, text
    finally:
        c.sql(f"DROP VIEW st_view; DROP ROLE {role}")

    # A parameter leaves out the files its value would, and no row from elsewhere.
    ask = "one file and other rows"
    query = QUERIES[ask].replace("400", "$1").replace("510", "$2")
    generic = "SET plan_cache_mode = force_generic_plan; PREPARE q(bigint, bigint) AS " + query.format("st") + "; "
    for settings in (SERIAL, WORKERS):
        text = c.sql(settings + generic + ANALYZE + "EXECUTE q(400, 510)")
        assert MANAGED in text and "Iceberg files pruned: 2" in text and "$1" in text, text
        assert (settings == WORKERS) == ("Parallel " + MANAGED in text), text
        assert sorted(c.sql(settings + generic + "EXECUTE q(400, 510)").splitlines()) == want[ask]
        assert sorted(c.sql(settings + generic + own.format("st") + "EXECUTE q(400, 510); ROLLBACK").splitlines()) == mine[ask]

    # The setting decides for a table without the option, when a plan runs and
    # not when it was made: with it the unpublished rows are read as well.
    c.sql(f"CREATE TABLE st2(score bigint, label text, f float8) USING lakehouse; "
          f"SELECT lakehouse.attach_table('st2', '{c.db}.events_wide', 'fdwcat')")
    c.sql("SET lakehouse.write_mode = 'staged'; SELECT lakehouse.adopt_base('st2'); INSERT INTO st2 VALUES (400, 'late', 1)")
    query = "SELECT count(*), sum(score) FROM st2 WHERE score BETWEEN 391 AND 410"
    modes = [("staged", "21|8410"), ("cow", "20|8010")]
    for first, second in (modes, modes[::-1]):
        got = c.sql(WORKERS + "SET plan_cache_mode = force_generic_plan; "
                    f"SET lakehouse.write_mode = '{first[0]}'; PREPARE q AS {query}; EXECUTE q; "
                    f"SET lakehouse.write_mode = '{second[0]}'; EXECUTE q").splitlines()
        assert got == [first[1], second[1]], (first, second, got)
    mode_in_row(c)
    mode_in_transaction(c)
    mode_and_estimate(c)
    publish_during_read(c, publish)
    membership_costs(c)  # before the table of the next one has files
    membership_between_scans(c)
    current_of(c)
    few_of_many(c, publish)
    backwards(c)
    # Last: it publishes to the remote table that the comparisons above read.
    option_change_locks(c)
    not_preloaded()
    c.report(case="managed-staged-scan", queries=len(QUERIES), plans=seen)


if __name__ == "__main__":
    writes.run_database(False, "UTF8", check)
