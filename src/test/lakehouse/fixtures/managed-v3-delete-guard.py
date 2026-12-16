"""Check exact v3 anchor reads, visible COUNT, and the bound mutation gate.

Run with the fork's psql and PG* pointing to a disposable cluster. The
catalog and object fixtures are private loopback endpoints. No Docker or
catalog service is required.
"""
import argparse
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from uuid import UUID, uuid4

from embedded_reader_fixture import materialize_v3, V3_CHILD, V3_PARENT, V3_UUID
from publication_fixture import HDR, PSQL, SEG, sql


@contextmanager
def origins(objects, route=None, pointer=None, headers=None):
    """Fake catalog + object store. `calls` records (method, path); with
    `headers` (a list) every request also appends (method, path,
    Authorization) so a fixture can see which storage credential signed it."""
    calls = []

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            calls.append((self.command, self.path))
            if headers is not None:
                headers.append((self.command, self.path, self.headers.get("Authorization")))
            if self.command in {"POST", "PUT", "DELETE"}:
                self.send_error(405)
                return
            if self.path == route:
                data = json.dumps({"metadata-location": pointer}).encode()
            elif self.path in objects:
                data = objects[self.path]
                # A cancellation fixture can hold a request until the client
                # disconnects, then signal that no reply should be sent.
                if data is None:
                    return
            else:
                self.send_error(404)
                return
            size = len(data)
            byte_range = self.headers.get("Range")
            if byte_range:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not match or int(match[1]) >= size:
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) + 1, size) if match[2] else size
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{size}")
                data = data[start:end]
            else:
                self.send_response(200)
            self.send_header("ETag", '"fixture"')
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", calls
        finally:
            server.shutdown()
            worker.join()


def refused(db, statement, sqlstate, *words):
    """The statement fails with `sqlstate` and its message names `words`."""
    result = subprocess.run(PSQL + ["-d", db], input=statement, capture_output=True, text=True,
                            timeout=35, env=dict(os.environ, PGAPPNAME="ledger_check", PGCONNECT_TIMEOUT="5"))
    assert result.returncode, (statement, result.stdout)
    assert f"ERROR:  {sqlstate}:" in result.stderr, (statement, result.stderr)
    assert all(word in result.stderr for word in words), (statement, result.stderr)
    return result.stderr


def exercise_local_delete(db, reader, binding, location, calls, route, restart, move_main):
    login = import_module("scoped-read-check").login
    base = ["10", "20", "20"]
    deleted = ["10", "20"]
    row_query = "SELECT score FROM managed ORDER BY score"
    count_query = "SELECT count(*) FROM managed"
    target = f"({int(sql(db, 'SHOW block_size')) // 4},1)"
    delete = f"DELETE FROM managed WHERE score=20 AND ctid::text='{target}'"
    sql(db, "ALTER EXTENSION lakehouse UPDATE TO '1.33'")
    # The setting exists whatever the extension's SQL version; the ledger it
    # writes does not before 1.34.  That refusal names the version, not the
    # anchor, and leaves the table as it was.
    message = refused(db, f"SET lakehouse.managed_v3_tombstone = on; SET ROLE {reader}; {delete}",
                      "0A000", "1.34")
    assert "no triggers" not in message, message
    assert sql(db, f"SET ROLE {reader}; {row_query}") == "\n".join(base)
    assert sql(db, "SELECT to_regclass('lakehouse.managed_v3_tombstones')") == ""
    assert sql(db, """
        SET default_table_access_method = lakehouse;
        ALTER EXTENSION lakehouse UPDATE;
        SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
        WHERE c.oid IN ('lakehouse.managed_v3_tombstones'::regclass,
                        'lakehouse.managed_table_attachments'::regclass)
        ORDER BY 1
    """) == "heap\nheap"
    with login(db, "postgres") as writer, login(db, "postgres") as old, \
            login(db, "postgres") as stale:
        writer("SET lakehouse.managed_v3_tombstone = on")
        old("SET lakehouse.managed_v3_tombstone = on")
        writer(f"SET ROLE {reader}")
        old(f"SET ROLE {reader}")
        # The old-row-version gate stays closed for any trigger on the table,
        # not only a row trigger on DELETE.  (Before the readers take their
        # snapshots: the drop below needs a lock their open transactions hold.)
        sql(db, "CREATE FUNCTION v3_guard_noop() RETURNS trigger LANGUAGE plpgsql"
                " AS $$ BEGIN RETURN NULL; END $$;"
                " CREATE TRIGGER v3_guard_after AFTER INSERT ON managed FOR EACH ROW"
                " EXECUTE FUNCTION v3_guard_noop()")
        refused(db, f"SET lakehouse.managed_v3_tombstone = on; SET ROLE {reader}; {delete}", "0A000", "no triggers")
        sql(db, "DROP TRIGGER v3_guard_after ON managed; DROP FUNCTION v3_guard_noop()")
        assert writer(row_query) == base
        old("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert old(row_query) == base
        stale(f"SET ROLE {reader}")
        stale("BEGIN ISOLATION LEVEL REPEATABLE READ")
        assert stale(row_query) == base
        writer("BEGIN")
        writer("SAVEPOINT before_delete")
        writer(delete)
        assert writer(row_query) == deleted
        assert writer(count_query) == ["2"]
        assert old(row_query) == base
        writer("ROLLBACK TO before_delete")
        assert writer(row_query) == base
        writer(delete + " RETURNING score", "0A000")
        writer("ROLLBACK TO before_delete")
        assert writer(row_query) == base
        duplicate_join = ("DELETE FROM managed USING (VALUES (10::bigint), (10::bigint)) src(k)"
                          " WHERE managed.score=src.k")
        assert writer("\\set QUIET 0\n" + duplicate_join) == ["DELETE 1"]
        assert writer("\\set QUIET 1\n" + row_query) == ["20", "20"]
        writer("ROLLBACK TO before_delete")
        assert writer(row_query) == base
        writer("DELETE FROM managed WHERE score=20", "40001")
        writer("ROLLBACK TO before_delete")
        assert writer(row_query) == base
        writer(delete)
        writer("ROLLBACK")
        assert writer(row_query) == base
        sql(db, f"SET ROLE {reader}; SELECT * FROM lakehouse.managed_v3_tombstones", error="42501")
        writer("BEGIN")
        writer("SET LOCAL synchronous_commit = on")
        assert writer(f"SELECT ctid::text FROM managed WHERE score=20 AND ctid::text='{target}'") == [target]
        writer(delete)
        # The deleting transaction holds a share-row-exclusive lock until it
        # ends: other writers and ANALYZE wait on it, a reader does not and
        # sees the bag before the delete.
        with login(db, "postgres") as competitor, login(db, "postgres") as analyzer:
            competitor("SET lakehouse.managed_v3_tombstone = on")
            competitor(f"SET ROLE {reader}")
            competitor("SET lock_timeout = '250ms'")
            competitor(delete, "55P03")
            competitor("INSERT INTO managed VALUES (98)", "55P03")
            assert competitor(f"SELECT string_agg(score::text, ',' ORDER BY score) FROM managed") == [",".join(base)]
            analyzer("SET lock_timeout = '250ms'")
            analyzer("ANALYZE managed", "55P03")
        writer("COMMIT")
        assert old(row_query) == base
        assert old(count_query) == ["3"]
        # An append from a transaction whose snapshot predates the delete's
        # commit is refused when it commits, until the ledger row is removed:
        # the capture's probes read the latest snapshot.
        stale("INSERT INTO managed VALUES (99)")
        stale("COMMIT", "55000")
        assert stale(row_query) == deleted
        old("SAVEPOINT stale_delete")
        old(delete, "40001")
        old("ROLLBACK TO stale_delete")
        # The access method names the pending tombstone itself: a REPEATABLE
        # READ snapshot that predates the first delete's commit would otherwise
        # surface the ledger insert as core's concurrent-update serialization
        # error.
        message = old("SELECT :'LAST_ERROR_MESSAGE'")
        assert message == ["managed v3 DELETE already has a pending tombstone"], message
        assert old(row_query) == base
        # A DROP from this snapshot sees no tombstone to delete first, and the
        # capture state's delete trips the ledger's foreign key: fail-closed,
        # with the table and its ledger intact.  A new transaction drops it.
        old("RESET ROLE; SET LOCAL lock_timeout = '250ms'; DROP TABLE managed", "23503")
        old("COMMIT")
        assert sql(db, "SELECT count(*) FROM lakehouse.managed_v3_tombstones") == "1"
        old(f"SET ROLE {reader}")
        assert old(row_query) == deleted
        assert old(count_query) == ["2"]

    def ledger():
        return json.loads(sql(db, """
            SELECT json_build_object('operation', operation_id, 'binding', binding_id, 'uuid', table_uuid,
                'parent', parent_snapshot_id, 'file', convert_from(data_file, 'UTF8'),
                'sequence', data_sequence_number, 'position', row_position)
            FROM lakehouse.managed_v3_tombstones
        """))

    captured = ledger()
    assert captured["operation"] and captured["operation"] == str(UUID(captured["operation"]))
    expected = {"operation": captured["operation"], "binding": str(binding), "uuid": str(V3_UUID), "parent": V3_CHILD,
                "file": location + "/data/b.parquet", "sequence": 1, "position": 0}
    assert ledger() == expected, ledger()
    # Fault-inject a position already masked by the anchor's Puffin vector.
    # Even a LIMIT returning an earlier file must verify the locator first.
    with login(db, "postgres") as corrupt:
        corrupt("BEGIN")
        corrupt("UPDATE lakehouse.managed_v3_tombstones SET row_position=1")
        corrupt(f"SET ROLE {reader}")
        for statement in ("SELECT score FROM managed LIMIT 1", count_query):
            corrupt("SAVEPOINT invalid_locator")
            mark = len(calls)
            corrupt(statement, "55000")
            assert not any(item.endswith(".parquet") for _, item in calls[mark:])
            corrupt("ROLLBACK TO invalid_locator")
        corrupt("ROLLBACK")
    assert ledger() == expected
    horizon = sql(db, "SELECT pg_current_wal_flush_lsn()")
    if restart:
        subprocess.run([os.getenv("PG_CTL", "pg_ctl"), "restart", "-D", restart,
                        "-m", "immediate", "-w", "-l", str(Path(restart).parent / "server.log")],
                       check=True, timeout=45, capture_output=True)
        assert ledger() == expected
        assert sql(db, "SELECT pg_current_wal_lsn() >= '" + horizon + "'::pg_lsn") == "t"
    assert sql(db, "SHOW lakehouse.managed_v3_tombstone") == "off"
    assert sql(db, f"SET ROLE {reader}; {row_query}") == "\n".join(deleted)
    assert sql(db, "SELECT score FROM published ORDER BY score") == "\n".join(base)
    assert sql(db, f"SET ROLE {reader}; {count_query}") == "2"
    with move_main():
        for statement in (row_query, count_query):
            sql(db, f"SET ROLE {reader}; {statement}", error="0A000")
    assert sql(db, f"SET ROLE {reader}; {row_query}") == "\n".join(deleted)
    sql(db, f"SET ROLE {reader}; INSERT INTO managed VALUES (99)", error="55000")
    sql(db, f"SELECT lakehouse.revoke_managed_capture('managed', '{binding}', 1)", error="55000")
    # Column DDL on a capture-bound table needs a fresh enrollment, which the
    # pending tombstone forbids: refuse it ahead of the statement, with the
    # table and its ledger unchanged, and name the two ways out this slice
    # has. (Without a tombstone the DDL passes as on the base;
    # managed-capture-binding-check.py holds that contract and carries the
    # typmod shape, which this column, a bigint, cannot spell.)
    for statement in ("ALTER TABLE managed ADD COLUMN x int",
                      "ALTER TABLE managed RENAME COLUMN score TO s",
                      "ALTER TABLE managed DROP COLUMN score",
                      "ALTER TABLE managed ALTER COLUMN score TYPE bigint"):
        refused(db, statement, "0A000", "pending v3 tombstone",
                "until the ledger row is removed or the relation is dropped")
        assert sql(db, f"SET ROLE {reader}; {row_query}") == "\n".join(deleted)
        assert sql(db, f"SET ROLE {reader}; {count_query}") == "2"
    # SET NOT NULL writes attnotnull before its validation scan, and that
    # bound scan's binding check then trips on the change (55000 "source
    # schema changed"), so it cannot land on a capture-bound table by itself.
    # A validated CHECK (score IS NOT NULL) lets it skip the scan: that is the
    # state in which it would land without the hook.  It takes an owner the
    # bound scan admits -- a superuser never is (an operator-owned credential
    # mapping) -- so the reader, who holds the read grant, takes the table.
    sql(db, f"GRANT CREATE ON SCHEMA public TO {reader}; ALTER TABLE managed OWNER TO {reader}")
    sql(db, f"""
        SET ROLE {reader};
        BEGIN;
        ALTER TABLE managed ADD CONSTRAINT managed_score_nn CHECK (score IS NOT NULL) NOT VALID;
        ALTER TABLE managed VALIDATE CONSTRAINT managed_score_nn;
        COMMIT;
    """)
    assert sql(db, "SELECT convalidated FROM pg_constraint WHERE conrelid = 'managed'::regclass"
                   " AND conname = 'managed_score_nn'") == "t"
    # With the hook the refusal comes ahead of the statement; were it ever to
    # pass, the script rolls it back, and the column stays nullable.
    refused(db, f"SET ROLE {reader}; BEGIN; ALTER TABLE managed ALTER COLUMN score SET NOT NULL; ROLLBACK;",
            "0A000", "pending v3 tombstone")
    assert sql(db, "SELECT attnotnull FROM pg_attribute WHERE attrelid = 'managed'::regclass"
                   " AND attname = 'score'") == "f"
    sql(db, f"SET ROLE {reader}; ALTER TABLE managed DROP CONSTRAINT managed_score_nn")
    assert ledger() == expected
    assert sql(db, f"SELECT count(*) FROM {SEG}") == "0"
    assert sql(db, "SELECT count(*) FROM lakehouse.publication_attempts") == "0"
    assert all(method in {"GET", "HEAD"} for method, _ in calls), calls
    # Dropping the relation discards its pending tombstone with its capture
    # state: the drop collector deletes the ledger row before the state row
    # it references. A second drop is core's own error.
    relid = sql(db, "SELECT 'managed'::regclass::oid")
    assert sql(db, "SELECT count(*) FROM lakehouse.managed_capture_state WHERE relid = " + relid) == "1"
    sql(db, "DROP TABLE managed")
    for table in ("managed_v3_tombstones", "managed_capture_state"):
        assert sql(db, f"SELECT count(*) FROM lakehouse.{table} WHERE relid = {relid}") == "0", table
    sql(db, "DROP TABLE managed", error="42P01")
    print(json.dumps({"case": "managed-v3-local-delete", "tombstone": expected,
                      "before": base, "after": deleted, "published": base,
                      "wal_flush_lsn": horizon, "restarted": restart is not None,
                      "catalog_gets": calls.count(("GET", route)),
                      "origin_writes": 0, "dropped_with_pending_tombstone": True}))


def anchor_objects(directory, location, anchor, *, side=None):
    materialize_v3(directory, location, side=side)
    metadata = json.loads((directory / "metadata/v3.metadata.json").read_bytes())
    child_metadata = json.dumps(metadata).encode()
    parent, = (s for s in metadata["snapshots"] if s["snapshot-id"] == V3_PARENT)
    metadata.update({
        "current-snapshot-id": V3_PARENT, "last-sequence-number": parent["sequence-number"],
        "last-updated-ms": parent["timestamp-ms"], "snapshots": [parent],
        "snapshot-log": [{"snapshot-id": V3_PARENT, "timestamp-ms": parent["timestamp-ms"]}],
        "refs": {"main": {"type": "branch", "snapshot-id": V3_PARENT}},
    })
    pointer = f"{location}/metadata/anchor.metadata.json"
    path = "/" + pointer.removeprefix("s3://")
    prefix = "/" + location.removeprefix("s3://")
    objects = {f"{prefix}/{f.relative_to(directory).as_posix()}": f.read_bytes()
               for f in directory.rglob("*") if f.is_file()}
    parent_metadata = json.dumps(metadata).encode()
    objects[path] = parent_metadata if anchor == V3_PARENT else child_metadata
    return objects, pointer, parent_metadata, child_metadata


def exercise(db, reader, directory, anchor, local_delete=False, restart=None):
    location = f"s3://warehouse/{db}"
    route = f"/v1/enrolled/namespaces/{db}/tables/events"
    objects, pointer, parent_metadata, child_metadata = anchor_objects(directory, location, anchor)
    path = "/" + pointer.removeprefix("s3://")
    binding = uuid4()

    with origins(objects, route, pointer) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse VERSION '1.6';
            ALTER EXTENSION lakehouse UPDATE TO '1.20';
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
                catalog_prefix 'enrolled', s3_region 'us-east-1',
                storage_root '{location}', expected_table_uuid '{V3_UUID}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS (
                s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE published(score bigint) SERVER catalog
                OPTIONS (table '{db}.events', snapshot_id '{anchor}');
            CREATE SERVER managed_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
                endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE TABLE managed(score bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('managed', '{db}.events', 'managed_catalog');
            SELECT lakehouse.enroll_managed_capture_with_anchor('managed', '{db}.events',
                'managed_catalog', '{uuid4()}', '{binding}', '{uuid4()}', '{V3_UUID}',
                '{location}', 0, 0, {anchor});
            GRANT SELECT, INSERT, DELETE ON managed TO {reader};
            GRANT USAGE ON SCHEMA lakehouse TO {reader};
            CREATE SERVER reader FOREIGN DATA WRAPPER lakehouse_publication_credentials;
            CREATE USER MAPPING FOR {reader} SERVER reader OPTIONS (
                purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            SELECT lakehouse.grant_managed_read('{binding}', '{reader}', umid, 'enrolled')
              FROM pg_user_mappings WHERE srvname = 'reader' AND usename = '{reader}';
        """)
        if local_delete:
            @contextmanager
            def move_main():
                original = objects[path]
                objects[path] = parent_metadata
                try:
                    yield
                finally:
                    objects[path] = original

            exercise_local_delete(db, reader, binding, location, calls, route, restart, move_main)
            return
        rows = json.loads(sql(db, "SELECT json_agg(score ORDER BY score) FROM published"))
        expected = [10, 20, 20, 30] if anchor == V3_PARENT else [10, 20, 20]
        assert rows == expected, rows

        def managed(statement, error=None):
            return sql(db, f"SET ROLE {reader}; {statement}", error=error)

        mark = len(calls)
        assert json.loads(managed("SELECT json_agg(score ORDER BY score) FROM managed")) == rows
        assert calls[mark:].count(("GET", route)) == 1
        count_query = "SELECT count(*) FROM managed"
        mark = len(calls)
        explain = managed("EXPLAIN (VERBOSE, COSTS OFF) " + count_query)
        assert "managed_count_cut" in explain, explain
        assert calls[mark:] == [], calls[mark:]
        assert int(managed(count_query)) == len(rows)
        count_calls = calls[mark:]
        assert count_calls.count(("GET", route)) == 1, count_calls
        for name in ("a.parquet", "b.parquet"):
            assert any(method == "GET" and item.endswith("/" + name) for method, item in count_calls), count_calls
        assert any(item.endswith("/shared.puffin") for _, item in count_calls) == (anchor == V3_CHILD)
        # Manifest row counts still exist when a required Parquet file is
        # unavailable. The rewritten COUNT must surface the failed read.
        missing = f"/warehouse/{db}/data/b.parquet"
        saved = objects.pop(missing)
        mark = len(calls)
        managed(count_query, error="58030")
        assert any(item == missing for _, item in calls[mark:])
        objects[missing] = saved
        with import_module("scoped-read-check").login(db, sql(db, "SELECT current_user")) as run:
            run(f"SET ROLE {reader}")
            run("BEGIN")
            target = f"({int(run('SHOW block_size')[0]) // 4},1)"
            qual = f"WHERE score=20 AND ctid::text='{target}'"
            assert run("SELECT ctid::text FROM managed " + qual) == [target]
            run("SAVEPOINT attempt")
            run("DELETE FROM managed " + qual + " RETURNING score", "0A000")
            run("ROLLBACK TO attempt")
            row_query = "SELECT score FROM managed ORDER BY score"
            assert run(row_query) == list(map(str, rows))
            assert run(count_query) == [str(len(rows))]

            # A rolled-back INSERT can leave an allocated writer entry too.
            # Preserve refusal while an outer savepoint still owns a live row.
            run("INSERT INTO managed VALUES (98)")
            run("SAVEPOINT inner_insert")
            run("INSERT INTO managed VALUES (99)")
            for statement in (row_query, count_query):
                run("ROLLBACK TO inner_insert")
                mark = len(calls)
                run(statement, "0A000")
                assert calls[mark:] == []
            run("ROLLBACK TO attempt")
            assert run(row_query) == list(map(str, rows))
            assert run(count_query) == [str(len(rows))]
            run("DECLARE held_base NO SCROLL CURSOR FOR SELECT score FROM managed")
            first = run("FETCH 1 FROM held_base")
            assert len(first) == 1
            run("INSERT INTO managed VALUES (97)")
            assert sorted(map(int, first + run("FETCH ALL FROM held_base"))) == rows
            run("CLOSE held_base")
            run("ROLLBACK TO attempt")
            run("COMMIT")

        # Enrollment zero and a genuinely unpartitioned table are both
        # common. The wire declaration must distinguish them from absence.
        good_metadata = objects[path]
        for container, member in (("schemas", "schema-id"), ("partition-specs", "fields")):
            malformed = json.loads(good_metadata)
            del malformed[container][0][member]
            objects[path] = json.dumps(malformed).encode()
            for statement in ("SELECT score FROM managed LIMIT 1", count_query):
                mark = len(calls)
                managed(statement, error="0A000")
                assert calls[mark:] == [("GET", route), ("GET", path)], calls[mark:]
        objects[path] = good_metadata

        # The enrollment admits exactly the observed main anchor in this profile.
        objects[path] = child_metadata if anchor == V3_PARENT else parent_metadata
        mark = len(calls)
        managed("SELECT score FROM managed LIMIT 1", error="0A000")
        assert calls[mark:] == [("GET", route), ("GET", path)], calls[mark:]
        objects[path] = parent_metadata if anchor == V3_PARENT else child_metadata
        ledger = json.loads(sql(db, f"""
            SELECT json_build_object('segments', (SELECT count(*) FROM {SEG}),
                'claims', (SELECT count(*) FROM {HDR}),
                'attempts', (SELECT count(*) FROM lakehouse.publication_attempts))
        """))
        assert ledger == {"segments": 0, "claims": 0, "attempts": 0}, ledger
        with import_module("scoped-read-check").login(db, sql(db, "SELECT current_user")) as run:
            run(f"SET ROLE {reader}")
            # Rollback releases the insert's relation lock. A new binding can
            # be granted while this transaction still remembers the old one.
            run("BEGIN")
            run("SAVEPOINT rebind")
            run("INSERT INTO managed VALUES (97)")
            run("ROLLBACK TO rebind")
            replacement = uuid4()
            sql(db, f"""
                BEGIN;
                SET LOCAL lock_timeout = '5s';
                SELECT lakehouse.revoke_managed_capture('managed', '{binding}', 1);
                SELECT lakehouse.enroll_managed_capture('managed', target_identity, 'managed_catalog',
                    incarnation_id, '{replacement}', 2, authority_id, table_uuid, storage_root, schema_id, spec_id)
                  FROM lakehouse.managed_capture_bindings WHERE binding_id = '{binding}';
                SELECT lakehouse.grant_managed_read('{replacement}', '{reader}', umid, 'enrolled')
                  FROM pg_user_mappings WHERE srvname = 'reader' AND usename = '{reader}';
                COMMIT;
            """)
            mark = len(calls)
            for statement in (row_query, count_query, "INSERT INTO managed VALUES (96)"):
                run(statement, "55000")
                run("ROLLBACK TO rebind")
            assert calls[mark:] == []
            run("ROLLBACK")

            # Bound INSERT already captures locally. A visible segment must make
            # this base-only reader decline, including the COUNT plan.
            # Both cursors take the same statement snapshot at DECLARE. Fetch
            # after a concurrent commit to distinguish it from a fresh snapshot.
            run("BEGIN ISOLATION LEVEL READ COMMITTED")
            run("DECLARE base_rows NO SCROLL CURSOR FOR SELECT score FROM managed ORDER BY score")
            run("DECLARE base_count NO SCROLL CURSOR FOR " + count_query)
            sql(db, "INSERT INTO managed VALUES (99)")
            assert run("FETCH ALL FROM base_rows") == list(map(str, rows))
            assert run("FETCH ALL FROM base_count") == [str(len(rows))]
            run("COMMIT")
        for statement in ("SELECT score FROM managed LIMIT 1", count_query):
            managed(statement, error="55000")
        writes = [c for c in calls if c[0] not in {"GET", "HEAD"}]
        assert not writes, writes
        print(json.dumps({"case": "bound-v3-read-anchor", "anchor": anchor,
                          "managed_and_fdw_rows": rows, "count": len(rows), "count_catalog_gets": 1,
                          "missing_schema_id_or_spec_fields_sqlstate": "0A000",
                          "missing_required_parquet_count_sqlstate": "58030",
                          "single_delete_target_ctid": target, "matched_delete_rows": 1,
                          "count_after_savepoint_rollback": len(rows), "rotated_binding_sqlstate": "55000",
                          "delete_sqlstate": "0A000", "moved_anchor_sqlstate": "0A000",
                          "cursor_count_before_concurrent_append": len(rows),
                          "visible_append_sqlstate": "55000", "origin_writes": len(writes),
                          "ledger_after_refused_delete": ledger}))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("the managed v3 guard requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--local-delete", action="store_true")
    parser.add_argument("--restart-fixture", metavar="PGDATA")
    args = parser.parse_args()
    for anchor in (V3_CHILD,) if args.local_delete else (V3_PARENT, V3_CHILD):
        db = "managed_v3_" + uuid4().hex
        reader = db + "_reader"
        sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(db, f"CREATE ROLE {reader}")
            with TemporaryDirectory() as directory:
                exercise(db, reader, Path(directory), anchor, args.local_delete,
                         args.restart_fixture)
        finally:
            sql("postgres", f"DROP DATABASE {db}")
            sql("postgres", f"DROP ROLE IF EXISTS {reader}")
