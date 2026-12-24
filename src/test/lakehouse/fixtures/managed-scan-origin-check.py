"""Exercise rollback-only COW DML with several live scans of one attached table."""
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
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
            run("SET lakehouse.table_max_age = 0")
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
        assert sql(db, select_rows).splitlines() == head_rows
        assert sql(db, LEDGER) == "0|0|0|0"
        assert all(method in {"GET", "HEAD"} for method, _ in calls), calls
        print(json.dumps({"case": "managed-scan-origin", "parent": parent_pin,
                          "head": head["snapshot-id"], "portal_sqlstate": "55000",
                          "sorted_self_join_sqlstate": "55000", "nested_scan_sqlstate": "55000",
                          "sequential_spi_sqlstate": "00000", "ledger_rows": 0, "origin_writes": 0}))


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
