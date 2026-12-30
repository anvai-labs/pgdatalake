"""Exercise rollback-only COW DML with several live scans of one attached table."""
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from publication_fixture import HDR, MEM, SEG, sql

locator = import_module("managed-locator-check")
login = import_module("scoped-read-check").login
LEDGER = f"""SELECT (SELECT count(*) FROM {SEG}), (SELECT count(*) FROM {HDR}),
                    (SELECT count(*) FROM {MEM}), (SELECT count(*) FROM lakehouse.publication_attempts)"""


def refuses(run, command):
    run("SAVEPOINT attempt")
    try:
        run(command, "55000")
    except AssertionError as exc:
        raise AssertionError(f"expected SQLSTATE 55000 from {command}") from exc
    run("ROLLBACK TO attempt")
    run("RELEASE attempt")


def ctid_conditions(run, select_rows, fanout):
    """A read by ctid finds the row that has it, whatever the plan; a write
    does not use its target's ctid, which may name another row by then."""
    rows = run(select_rows)
    own = "SELECT ctid FROM events WHERE score = 0"
    # the shapes for which core builds a TID scan, and their answers
    reads = [
        ("SELECT score FROM events WHERE ctid = '(0,1)'", ["20"]),
        (f"SELECT ctid FROM events WHERE ctid = ANY (ARRAY['(0,1)', '({fanout},3)']::tid[]) ORDER BY 1",
         ["(0,1)", f"({fanout},3)"]),
        (f"SELECT count(*) FROM events WHERE ctid BETWEEN '({fanout},1)' AND '({fanout},2)'", ["2"]),
        ("SELECT count(*) FROM events WHERE ctid > '(0,1)'", ["3"]),
        (f"SELECT count(*) FROM events WHERE ctid IN ({own})", ["2"]),
        ("SELECT count(*) FROM events a JOIN events b ON a.ctid = b.ctid", ["4"]),
        ("SELECT count(b.score) FROM events a LEFT JOIN events b ON a.ctid = b.ctid AND a.score = 0", ["2"]),
        ("SELECT score FROM events WHERE ctid = (SELECT min(ctid) FROM events)", ["20"]),
        ("SELECT score FROM events WHERE ctid = '(0,9)'", []),
    ]
    for settings in ([], ["enable_hashjoin", "enable_mergejoin", "enable_seqscan"]):
        run("SAVEPOINT plans")
        for name in settings:
            run(f"SET LOCAL {name} = off")
        for query, answer in reads:
            plan = "\n".join(run("EXPLAIN (COSTS OFF) " + query))
            assert "Tid" not in plan, plan
            got = run(query)
            assert got == answer, (settings, query, got)
        run("PREPARE by_ctid(tid) AS SELECT score FROM events WHERE ctid = $1")
        for mode in ("force_custom_plan", "force_generic_plan"):
            run(f"SET LOCAL plan_cache_mode = {mode}")
            assert run("EXECUTE by_ctid('(0,1)')") == ["20"], mode
        run("DEALLOCATE by_ctid")
        run("ROLLBACK TO plans")
        run("RELEASE plans")

    run("CREATE TEMP TABLE saved AS SELECT '(0,1)'::tid AS row_id, 20 AS score")
    wheres = [
        "ctid = '(0,1)'",
        "score = 20 OR '(0,1)' = ctid",
        "ctid <> '(0,1)'",
        "ctid IS NOT DISTINCT FROM '(0,1)'",
        "ctid = ANY (ARRAY['(0,1)']::tid[])",
        "ctid > '(0,1)'",
        "(ctid, 0) < ('(0,2)', 0)",
        "tideq(ctid, '(0,1)')",
        "greatest(ctid, '(0,1)')::text = '(0,1)'",
        "CASE ctid WHEN '(0,1)' THEN true ELSE false END",
        "array_position(ARRAY['(0,1)']::tid[], ctid) IS NOT NULL",
        # values of another table, a list or an array
        "ctid IN (SELECT row_id FROM saved)",
        "ctid = (SELECT row_id FROM saved)",
        "ctid IN (VALUES ('(0,1)'::tid), ('(0,2)'::tid))",
        "ctid IN (SELECT unnest(ARRAY['(0,1)']::tid[]))",
        # inside a sub query, flattened by the planner or not
        "EXISTS (SELECT 1 FROM saved s WHERE s.row_id = events.ctid)",
        "EXISTS (SELECT 1 FROM saved s WHERE s.row_id = events.ctid OFFSET 0)",
        "(SELECT count(*) FROM saved s WHERE s.row_id = events.ctid) > 0",
        "(SELECT events.ctid = '(0,1)')",
        "(SELECT (SELECT count(*) FROM saved s WHERE s.row_id = events.ctid)) > 0",
        # one that core turns into a semi-join over a lateral sub query
        "score IN (SELECT s.score FROM saved s WHERE s.row_id = events.ctid LIMIT 1)",
        "score >= ANY (SELECT max(s.score) FROM saved s WHERE s.row_id = events.ctid)",
        "score IN (VALUES (CASE WHEN events.ctid = '(0,1)' THEN 20 END), (-1))",
        "score IN (SELECT x FROM generate_series(20, CASE WHEN events.ctid = '(0,1)' THEN 20 ELSE 0 END) x)",
        # a ctid the statement reads itself
        f"ctid IN ({own})",
        "ctid = (SELECT max(ctid) FROM events)",
        f"ctid = '(0,1)' OR ctid IN ({own})",
    ]

    def refused(command):
        run("SAVEPOINT attempt")
        try:
            run(command, "0A000")
        except AssertionError as exc:
            raise AssertionError(f"expected SQLSTATE 0A000 from {command}") from exc
        run("ROLLBACK TO attempt")
        run("RELEASE attempt")

    for where in wheres:
        refused(f"DELETE FROM events WHERE {where}")
        refused(f"UPDATE events SET score = 99 WHERE {where}")
        refused(f"EXPLAIN DELETE FROM events WHERE {where}")
    refused("UPDATE events SET score = CASE WHEN ctid = '(0,1)' THEN 99 ELSE score END")
    refused("UPDATE events SET (score) = (SELECT 99 FROM saved s WHERE s.row_id = events.ctid)")
    refused("UPDATE events SET (score) = (SELECT CASE WHEN count(*) = 1 THEN 99 END FROM saved s "
            "WHERE s.row_id = events.ctid)")
    refused("DELETE FROM events e USING saved s WHERE e.ctid = s.row_id")
    refused("DELETE FROM events a USING events b WHERE a.score = b.score AND a.ctid < b.ctid")
    refused(f"WITH old AS MATERIALIZED ({own}) DELETE FROM events USING old WHERE events.ctid = old.ctid")
    refused("MERGE INTO events e USING saved s ON e.ctid = s.row_id WHEN MATCHED THEN DELETE")
    refused("MERGE INTO events e USING saved s ON true WHEN MATCHED AND (SELECT e.ctid = s.row_id) THEN DELETE")
    refused("MERGE INTO events e USING saved s ON true WHEN MATCHED THEN "
            "UPDATE SET score = CASE (SELECT e.ctid) WHEN s.row_id THEN 99 END")
    run("CREATE TEMP VIEW as_view AS SELECT * FROM events WHERE ctid = '(0,1)'")
    run("CREATE TEMP VIEW barrier WITH (security_barrier) AS SELECT * FROM events WHERE ctid = '(0,1)'")
    run("CREATE TEMP VIEW shown AS SELECT ctid AS place, score FROM events")
    refused("DELETE FROM as_view")
    refused("DELETE FROM barrier")
    refused("MERGE INTO shown e USING saved s ON true WHEN MATCHED AND e.place = '(0,1)' THEN DELETE")
    for ty, where in (("tid", "ctid = $1"), ("tid", "(ctid, 0) <= ($1, 0)"), ("tid[]", "ctid = ANY ($1)")):
        run(f"PREPARE remembered({ty}) AS DELETE FROM events WHERE {where}")
        for mode in ("force_custom_plan", "force_generic_plan"):
            run(f"SET LOCAL plan_cache_mode = {mode}")
            refused("EXECUTE remembered(" + ("'(0,1)')" if ty == "tid" else "'{\"(0,1)\"}')"))
        run("DEALLOCATE remembered")
    run("SET LOCAL plan_cache_mode = auto")
    refused("DO $$ DECLARE r record; BEGIN FOR r IN SELECT ctid AS t FROM events LOOP "
            "DELETE FROM events WHERE ctid = r.t; END LOOP; END $$")
    # The cursor form needs the lookup the access method lacks.
    run("DECLARE here CURSOR FOR SELECT score FROM events")
    run("FETCH 1 FROM here")
    refused("DELETE FROM events WHERE CURRENT OF here")
    run("CLOSE here")

    refused("WITH gone AS (DELETE FROM events WHERE ctid = '(0,1)' RETURNING score) SELECT * FROM gone")

    # Not refused: the cast to text, in a sub query too, another system column,
    # and RETURNING, which shows the ctid of a deleted row and a placeholder
    # for a new one.
    in_text = "s.row_id::text = events.ctid::text"
    for where in ("ctid::text = '(0,1)'",
                  f"(SELECT count(*) FROM saved s WHERE {in_text}) > 0",
                  f"EXISTS (SELECT 1 FROM saved s WHERE {in_text} OFFSET 0)",
                  f"score = -5 OR EXISTS (SELECT 1 FROM saved s WHERE {in_text})",
                  f"tableoid = 'events'::regclass AND score IN (SELECT s.score FROM saved s WHERE {in_text} LIMIT 1)"):
        run("SAVEPOINT attempt")
        got = run(f"DELETE FROM events WHERE {where} RETURNING ctid, score")
        assert got == ["(0,1)|20"], (where, got)
        assert "(0,1)|20" not in run(select_rows), where
        run("ROLLBACK TO attempt")
        run("RELEASE attempt")
    # Nor, when planned: the ctid of another reading of the table (which fails
    # with 55000 as any second scan does), a read by an INSERT, and a target
    # that is not managed.
    for command in ("DELETE FROM events e USING events o WHERE o.ctid = '(0,1)' AND e.score = o.score",
                    "DELETE FROM events WHERE score IN (SELECT score FROM saved WHERE ctid = '(0,1)')",
                    "INSERT INTO events SELECT score FROM events WHERE ctid = '(0,1)'"):
        run("EXPLAIN " + command)
    run("DELETE FROM saved USING events WHERE events.ctid = '(0,1)' AND saved.row_id = events.ctid")
    assert run("SELECT count(*) FROM saved") == ["0"]
    for command, shown in (
            ("UPDATE events SET score = 99 WHERE ctid::text = '(0,1)' RETURNING ctid, score", "(4294967295,0)|99"),
            ("UPDATE events SET score = 99 WHERE ctid::text = '(0,1)' RETURNING old.ctid, old.score", "(0,1)|20"),
            ("MERGE INTO events e USING (VALUES (1)) v(x) ON e.ctid::text = '(0,1)' WHEN MATCHED THEN DELETE "
             "RETURNING e.ctid, score", "(0,1)|20")):
        run("SAVEPOINT attempt")
        got = run(command)
        assert got == [shown], (command, got)
        run("ROLLBACK TO attempt")
        run("RELEASE attempt")
    run("DROP VIEW as_view, barrier, shown")
    run("DROP TABLE saved")
    assert run(select_rows) == rows


def ctid_child_replaced(db, run, role, rows):
    """A managed table that takes the place of a heap partition while the
    write waits for a lock is refused like any other."""
    sql(db, """
        CREATE TABLE top (score bigint) PARTITION BY LIST (score);
        CREATE TABLE mid PARTITION OF top DEFAULT PARTITION BY LIST (score);
        CREATE TABLE cold_heap PARTITION OF mid DEFAULT;
    """)
    with login(db, role) as other:
        pid = other("SELECT pg_backend_pid()")[0]
        run("BEGIN")
        run("ALTER TABLE mid DETACH PARTITION cold_heap")
        with ThreadPoolExecutor(1) as pool:
            write = pool.submit(other, "DELETE FROM top WHERE ctid = '(0,1)'", "0A000")
            deadline = time.monotonic() + 30
            while run(f"SELECT count(*) FROM pg_locks WHERE pid = {pid} AND NOT granted") != ["1"]:
                assert not write.done() and time.monotonic() < deadline, "the write did not wait"
                time.sleep(0.02)
            run("ALTER TABLE mid ATTACH PARTITION events DEFAULT")
            run("COMMIT")
            write.result(60)
    sql(db, "ALTER TABLE mid DETACH PARTITION events; DROP TABLE top, cold_heap")
    assert run("SELECT score FROM events ORDER BY ctid") == rows


def row_trigger_from_before(db, run, select_rows):
    """A table that got an AFTER ROW trigger before they were refused (made
    here by turning a statement trigger into one) refuses the writes of its kind,
    and no others."""
    rows = run(select_rows)
    for event, bit, writes in (("DELETE", 8, {"DELETE": "0A000", "UPDATE": "00000"}),
                               ("UPDATE", 16, {"DELETE": "00000", "UPDATE": "0A000"})):
        sql(db, f"""
            CREATE FUNCTION old_style() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
            CREATE TRIGGER old_style AFTER {event} ON events FOR EACH STATEMENT EXECUTE FUNCTION old_style();
            BEGIN;
            SET LOCAL allow_system_table_mods = on;
            UPDATE pg_trigger SET tgtype = {bit | 1} WHERE tgrelid = 'events'::regclass AND tgname = 'old_style';
            ALTER TABLE events DISABLE TRIGGER old_style;
            ALTER TABLE events ENABLE TRIGGER old_style;
            COMMIT;
        """)
        for write, state in writes.items():
            command = {"DELETE": "DELETE FROM events WHERE score = 20",
                       "UPDATE": "UPDATE events SET score = 99 WHERE score = 20"}[write]
            run("BEGIN")
            if state == "00000":
                run(command)
            else:
                run(command, state)
            run("ROLLBACK")
        sql(db, "DROP FUNCTION old_style() CASCADE")
    assert run(select_rows) == rows


def ctid_after_recheck(db, run, role, fanout):
    """A write to a heap table that waited for another writer computes its row
    again. The managed row it joined keeps its ctid, for conditions, for
    stored values and in what it returns."""
    sql(db, f"""
        CREATE TABLE kept (id int PRIMARY KEY, n int, place tid);
        INSERT INTO kept VALUES (1, 0, '(0,1)'), (2, 0, '({fanout},3)'), (3, 0, '(7,7)');
    """)
    joined = "FROM events e WHERE e.ctid::text = '(0,1)' AND kept.id = 1"
    cases = [
        # statement, its answer, what the table holds after it, and the place
        # the row has until the other writer sets it to (0,1)
        (f"UPDATE kept SET place = e.ctid, n = n + 10 {joined} RETURNING n, place, e.ctid, e.score",
         ["11|(0,1)|(0,1)|20"], "1|11|(0,1)", "(0,1)"),
        ("UPDATE kept SET n = n + 10 FROM events e WHERE kept.place = e.ctid AND kept.id = 1 RETURNING n",
         ["11"], "1|11|(0,1)", "(0,1)"),
        ("DELETE FROM kept USING events e WHERE (e.ctid::text = '(0,1)' OR n = 1) AND kept.place <> e.ctid"
         " AND kept.id = 1 RETURNING n", [], "1|1|(0,1)", "(7,7)"),
        ("SELECT n, e.ctid FROM kept, events e WHERE kept.id = 1 AND kept.place = e.ctid FOR UPDATE OF kept",
         ["1|(0,1)"], "1|1|(0,1)", "(0,1)"),
        ("MERGE INTO kept USING (SELECT ctid AS c FROM events WHERE ctid::text = '(0,1)') e ON kept.place = e.c"
         " WHEN MATCHED THEN UPDATE SET n = n + 10 WHEN NOT MATCHED THEN INSERT VALUES (9, 9, e.c)",
         [], "1|11|(0,1)", "(0,1)"),
    ]
    with login(db, role) as other:
        pid = other("SELECT pg_backend_pid()")[0]
        for statement, answer, holds, place in cases:
            run(f"UPDATE kept SET n = 0, place = '{place}' WHERE id = 1")
            run("BEGIN")
            run("UPDATE kept SET n = 1, place = '(0,1)' WHERE id = 1")
            with ThreadPoolExecutor(1) as pool:
                write = pool.submit(other, statement)
                deadline = time.monotonic() + 30
                while run(f"SELECT count(*) FROM pg_locks WHERE pid = {pid} AND NOT granted") != ["1"]:
                    assert not write.done() and time.monotonic() < deadline, (statement, "did not wait")
                    time.sleep(0.02)
                run("COMMIT")
                got = write.result(60)
            assert got == answer, (statement, got)
            left = run("SELECT * FROM kept WHERE id NOT IN (2, 3) ORDER BY id")
            assert left == [holds], (statement, left)
    sql(db, "DROP TABLE kept")


def exercise(db, directory):
    location = f"s3://warehouse/{db}"
    locator.materialize(directory, location, uuid4(), 2, new_file_first=True)
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    objects = {f"/warehouse/{db}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'

    # Keep metadata objects immutable. Only the catalog's main pointer advances.
    metadata = json.loads((directory / "metadata.json").read_bytes())
    parent, head = metadata["snapshots"]
    parent_pin = parent["snapshot-id"]
    objects[f"/warehouse/{db}/parent.json"] = json.dumps({
        **metadata, "current-snapshot-id": parent_pin, "last-sequence-number": parent["sequence-number"],
        "last-updated-ms": parent["timestamp-ms"], "snapshots": [parent],
        "snapshot-log": metadata["snapshot-log"][:1],
        "refs": {"main": {"type": "branch", "snapshot-id": parent_pin}},
    }).encode()

    def point_to(name):
        objects[route] = json.dumps({"metadata-location": f"{location}/{name}"}).encode()

    select_rows = "SELECT ctid::text, score FROM events ORDER BY 1, 2"
    target = "WHERE ctid::text = '(0,1)' AND score = 20"
    delete = f"DELETE FROM events {target}"
    update = f"UPDATE events SET score = 99 {target}"
    fanout = int(sql(db, "SHOW block_size")) // 4
    a_rows = [f"({fanout},{index})|{score}" for index, score in enumerate((0, 0, 20), start=1)]
    head_rows = sorted(["(0,1)|20", *a_rows])

    def controls(run):
        for command, staged in ((delete, []), (update, ["staged|99"])):
            run("SAVEPOINT single_scan")
            run(command)
            rows = run("""SELECT CASE WHEN score = 99 THEN 'staged' ELSE ctid::text END, score
                          FROM events ORDER BY 1, 2""")
            assert rows == [*a_rows, *staged], (command, rows)
            assert run(LEDGER) == ["0|0|0|0"]
            run("ROLLBACK TO single_scan")
            run("RELEASE single_scan")
            assert run(select_rows) == head_rows

    point_to("parent.json")
    with locator.origins(objects) as (endpoint, calls):
        locator.attach(db, endpoint)
        role = sql(db, "SELECT current_user")
        # A volatile qualification runs after the outer scan emitted its row.
        # The inner scan either ends normally or unwinds through a subabort.
        sql(db, """
            CREATE FUNCTION nested_scan(fail boolean) RETURNS boolean
            LANGUAGE plpgsql VOLATILE AS $$
            BEGIN
                IF fail THEN
                    PERFORM 1 / (score - score) FROM events LIMIT 1;
                ELSE
                    PERFORM score FROM events LIMIT 1;
                END IF;
                RETURN true;
            EXCEPTION WHEN division_by_zero THEN
                RETURN true;
            END $$;
        """)
        with login(db, role) as run:
            # each statement reads the pointer the catalog names now: no
            # table answers kept (spec 23 §4)
            run("SET lakehouse.catalog_table_ttl_sec = 0")
            run("BEGIN")
            run("DECLARE old NO SCROLL CURSOR FOR SELECT ctid::text, score FROM events")
            assert run("FETCH 1 FROM old") == ["(0,1)|0"]
            point_to("metadata.json")
            assert run(select_rows) == head_rows
            for command in (delete, update):
                refuses(run, command)
                assert run(select_rows) == head_rows
            # Rollback destroys the nested cursor but must preserve the old
            # cursor's registration. Releasing a savepoint must preserve a live
            # cursor through an unrelated sibling's abort as well.
            run("SAVEPOINT nested")
            run("DECLARE abandoned CURSOR FOR SELECT score FROM events")
            assert run("FETCH 1 FROM abandoned") == ["20"]
            run("SELECT 1 / 0", "22012")
            run("ROLLBACK TO nested")
            run("RELEASE nested")
            refuses(run, delete)
            assert run("FETCH ALL FROM old") == ["(0,2)|0", "(0,3)|20"]
            run("CLOSE old")
            controls(run)
            run("SAVEPOINT promoted")
            run("DECLARE kept CURSOR FOR SELECT score FROM events")
            assert run("FETCH 1 FROM kept") == ["20"]
            run("RELEASE promoted")
            run("SAVEPOINT sibling")
            run("SELECT 1 / 0", "22012")
            run("ROLLBACK TO sibling")
            run("RELEASE sibling")
            refuses(run, update)
            run("CLOSE kept")
            controls(run)

            # A merge join buffers both inputs in sorts before ModifyTable
            # consumes target TIDs. Verify this shape on the actual planner.
            run("SET LOCAL enable_hashjoin = off")
            run("SET LOCAL enable_nestloop = off")
            join = """DELETE FROM events target USING events peer
                      WHERE target.score = peer.score AND target.ctid::text = '(0,1)'
                      AND target.ctid::text <> peer.ctid::text"""
            plan = json.loads("\n".join(run("EXPLAIN (FORMAT JSON) " + join)))[0]["Plan"]
            merge, = plan["Plans"]
            assert merge["Node Type"] == "Merge Join", merge
            sorts = merge["Plans"]
            assert all(node["Node Type"] == "Sort" for node in sorts), sorts
            assert sorted(node["Plans"][0]["Alias"] for node in sorts) == ["peer", "target"], sorts
            refuses(run, join)
            for command in (delete, update):
                for fail in ("false", "true"):
                    refuses(run, f"{command} AND nested_scan({fail})")
            controls(run)

            # Each SPI command in a DO block has its own executor. Once it ends
            # its CTIDs cannot supply a target tuple to the following command.
            run("SET LOCAL lakehouse.telemetry = off")
            delete_a = f"DELETE FROM events WHERE ctid::text = '({fanout},1)'"
            # An unreferenced data-modifying CTE executes at ExecutorFinish.
            def at_finish(command):
                return f"WITH removed AS ({command} RETURNING 1) SELECT 1 INTO ignored"

            for first, second, survivors in (
                (delete_a, delete, a_rows[1:]),
                ("PERFORM score FROM events LIMIT 1", delete, a_rows),
                (at_finish(delete_a), at_finish(delete), a_rows[1:]),
            ):
                run("SAVEPOINT sequential_spi")
                run(f"DO $$ DECLARE ignored int; BEGIN {first}; {second}; END $$")
                assert run(select_rows) == survivors, first
                run("ROLLBACK TO sequential_spi")
                run("RELEASE sequential_spi")
                assert run(select_rows) == head_rows

            # A top-level abort closes the portal too. Reuse the backend so
            # stale process-local registrations would affect the control.
            run("DECLARE until_abort CURSOR FOR SELECT score FROM events")
            assert run("FETCH 1 FROM until_abort") == ["20"]
            refuses(run, delete)
            run("ROLLBACK")
            run("BEGIN")
            controls(run)
            run("ROLLBACK")

            # The same ctid names another row under the other snapshot.
            by_ctid = "SELECT score FROM events WHERE ctid = '(0,1)'"
            point_to("parent.json")
            assert run(by_ctid) == ["0"]
            point_to("metadata.json")
            assert run(by_ctid) == ["20"]
            run("BEGIN")
            ctid_conditions(run, select_rows, fanout)
            run("ROLLBACK")
            ctid_child_replaced(db, run, role, run("SELECT score FROM events ORDER BY ctid"))
            ctid_after_recheck(db, run, role, fanout)
            row_trigger_from_before(db, run, select_rows)
        assert sql(db, select_rows).splitlines() == head_rows
        assert sql(db, LEDGER) == "0|0|0|0"
        assert all(method in {"GET", "HEAD"} for method, _ in calls), calls
        print(json.dumps({"case": "managed-scan-origin", "parent": parent_pin,
                          "head": head["snapshot-id"], "portal_sqlstate": "55000",
                          "sorted_self_join_sqlstate": "55000", "nested_scan_sqlstate": "55000",
                          "sequential_spi_sqlstate": "00000",
                          "ctid_reads_exact": True, "ctid_write_sqlstate": "0A000", "ledger_rows": 0, "origin_writes": 0}))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the managed scan origin check requires Python assertions")
    db = "scan_origin_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE {db}")
