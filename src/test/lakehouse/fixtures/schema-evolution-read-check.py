"""Published files written before an added column still read (spec 22 §2.2).

The column-layout guards exempt a capture-bound table, leaving it to the
certified publication path's schema approval — and whether a table's
published files read cleanly after its schema grew had not been shown either
way (the reviews of #199). The probe found the reader at fault, on the
unscoped path every attached and staged table reads through (#224): it
resolved each projected column by name and refused the whole scan when a
file predated the column. This pins the fix at the file level, where it
lives. A remote table's schema grows (an optional column added by a REST
schema commit), files written under the new shape land beside files written
under the old one, and every reader sees every row — the old files
answering NULL for the column they never had, the old readers skipping the
column they never wanted.

  1. `events` (id, val): a legacy staged table publishes rows 1, 2  -> file A
  2. the remote schema grows: `extra` (optional string, field 3)
  3. a second local table (id, val, extra) attached to the same remote table
     publishes rows 3, 4 with values                          -> file B
  4. the new table reads 1, 2 (extra NULL) and 3, 4 (extra set)
  5. the old table publishes row 5, still two columns wide    -> file C
  6. the old table reads 1..5 — file B carries a column its projection
     never asks for
  7. the new table publishes row 6 with a value               -> file D
  8. the new table reads 1..6 — 5 NULL like 1 and 2
  9. a predicate on `extra` spans all four files
 10. a column IS its field ID: `extra` is dropped and a new `extra` (a new
     field ID) added through the catalog — the old files' column of that
     name is not the new one, and every row reads NULL for it
 11. the old table's ADD COLUMN is still refused (its layout is fixed),
     which is what makes the second table the sanctioned route.

A staged table reads the remote table as of its own last publish (spec 15
§3.4): each table answers from the base its ledger names, so steps 4, 6
and 8 each follow that table's own publish.

The NULL is proven, not assumed: the file's own Iceberg field IDs must show
the column was not yet written (the legacy publisher stamps every column),
and only a column the table's schema calls optional reads that way. On a
file that carries IDs a column is its ID, never its name: a dropped
column's name, reused by a new column, does not make the old values the
new column's.

Environment: PGHOST/PGPORT/PGUSER/PGDATABASE/PSQL for a postgres with the
lakehouse extension (created here); the docker fixture stack (Lakekeeper on
8181, SeaweedFS on 9000). Dependency-free (stdlib only).
"""
import http.client
import json
import os
import subprocess
import uuid

CATALOG = ("127.0.0.1", 8181)


def rest(path, method="GET", body=None):
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request(method, path, None if body is None else json.dumps(body),
                     {"Content-Type": "application/json"} if body is not None else {})
        reply = conn.getresponse()
        raw = reply.read()
        try:
            parsed = json.loads(raw or b"null")
        except ValueError:
            parsed = None
        return reply.status, parsed
    finally:
        conn.close()


def psql(sql, check=True):
    return subprocess.run(
        [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
        input="SET TimeZone = 'UTC';\n" + sql, text=True, capture_output=True,
        timeout=120, check=check, env=os.environ,
    )


def schema_commit(prefix, ns, head, updates):
    """Commit schema updates on `main` at `head` (a schema commit adds no snapshot)."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events",
                 json.dumps({"requirements": [
                     {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": head}],
                     "updates": updates}),
                 {"Content-Type": "application/json"})
    reply = conn.getresponse()
    status, body = reply.status, reply.read()
    conn.close()
    assert 200 <= status < 300, (status, body)


def ids(table):
    """What a table reads, one `id=<extra>` per row, ascending (NULLs as `<NULL>`)."""
    return psql(f"SELECT id || '=' || coalesce(extra, '<NULL>') FROM {table} ORDER BY id;").stdout.split()


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "sevo_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    old, new = f"{ns}_old", f"{ns}_new"
    schema = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "val", "type": "string", "required": False}]}
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                 json.dumps({"namespace": [ns], "properties": {}}),
                 {"Content-Type": "application/json"})
    reply = conn.getresponse()
    status = reply.status
    reply.read()
    assert 200 <= status < 300, status
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables",
                 json.dumps({"name": "events", "schema": schema,
                             "properties": {"format-version": "2"},
                             "write": {"order": {"order-id": 0, "fields": []}}}),
                 {"Content-Type": "application/json"})
    reply = conn.getresponse()
    status = reply.status
    reply.read()
    conn.close()
    assert 200 <= status < 300, status
    try:
        psql(f"""
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE FOREIGN DATA WRAPPER {ns} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {ns}_srv FOREIGN DATA WRAPPER {ns} OPTIONS
    (endpoint 'http://127.0.0.1:{CATALOG[1]}/catalog', warehouse 'smoke',
     s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER {ns}_srv OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE TABLE {old} (id bigint, val text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('{old}'::regclass, '{table}', '{ns}_srv');
CREATE TABLE {new} (id bigint, val text, extra text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('{new}'::regclass, '{table}', '{ns}_srv');
-- 1. the old shape, published
SET lakehouse.write_mode = 'staged';
INSERT INTO {old} VALUES (1, 'one'), (2, 'two');
SELECT lakehouse.publish_table('{old}'::regclass);
""")
        head = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]
        head = head["metadata"]["refs"]["main"]["snapshot-id"]
        # 2. the remote schema grows: an optional column the old files never had
        grown = {"type": "struct", "schema-id": 1, "fields": schema["fields"] + [
            {"id": 3, "name": "extra", "type": "string", "required": False}]}
        schema_commit(prefix, ns, head, [
            {"action": "add-schema", "schema": grown},
            {"action": "set-current-schema", "schema-id": 1}])
        # 3. the new shape, published beside it
        psql(f"""
SET lakehouse.write_mode = 'staged';
INSERT INTO {new} VALUES (3, 'three', 'x'), (4, 'four', 'y');
SELECT lakehouse.publish_table('{new}'::regclass);
""")
        # 4. file A lacks `extra`: its rows read NULL for it
        got = ids(new)
        assert got == ["1=<NULL>", "2=<NULL>", "3=x", "4=y"], got
        # 5. the old table publishes again, two columns wide -> file C
        psql(f"""
SET lakehouse.write_mode = 'staged';
INSERT INTO {old} VALUES (5, 'five');
SELECT lakehouse.publish_table('{old}'::regclass);
""")
        # 6. file B carries `extra`: the old reader skips what it never asked for
        got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {old};").stdout.strip()
        assert got == "1,2,3,4,5", got
        got = psql(f"SELECT val FROM {old} WHERE id = 4;").stdout.strip()
        assert got == "four", got
        # 7. the new table publishes again -> file D
        psql(f"""
SET lakehouse.write_mode = 'staged';
INSERT INTO {new} VALUES (6, 'six', 'z');
SELECT lakehouse.publish_table('{new}'::regclass);
""")
        # 8. file C lacks `extra` too: row 5 reads NULL like 1 and 2
        got = ids(new)
        assert got == ["1=<NULL>", "2=<NULL>", "3=x", "4=y", "5=<NULL>", "6=z"], got
        # 9. a predicate on the column spans the files that have it and those that lack it
        got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {new} WHERE extra = 'x';").stdout.strip()
        assert got == "3", got
        got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {new} WHERE extra IS NULL;").stdout.strip()
        assert got == "1,2,5", got
        got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {new} WHERE extra <> 'x';").stdout.strip()
        assert got == "4,6", got
        got = psql(f"SELECT count(*) FROM {new};").stdout.strip()
        assert got == "6", got
        md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
        assert md["current-schema-id"] == 1 and len(md["snapshots"]) == 4, (md["current-schema-id"], len(md["snapshots"]))
        # 10. drop `extra` (back to the two-column schema, field 3 gone) and add
        # a new `extra` (field 4): the files carry the dropped column under
        # that name, which is not the new one
        readded = {"type": "struct", "schema-id": 2, "fields": schema["fields"] + [
            {"id": 4, "name": "extra", "type": "string", "required": False}]}
        head = md["refs"]["main"]["snapshot-id"]
        schema_commit(prefix, ns, head, [{"action": "set-current-schema", "schema-id": 0}])
        schema_commit(prefix, ns, head, [
            {"action": "add-schema", "schema": readded},
            {"action": "set-current-schema", "schema-id": 2}])
        got = ids(new)
        assert got == [f"{i}=<NULL>" for i in range(1, 7)], got
        got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {old};").stdout.strip()
        assert got == "1,2,3,4,5", got
        md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
        assert md["current-schema-id"] == 2 and len(md["snapshots"]) == 4, (md["current-schema-id"], len(md["snapshots"]))
        # 11. the old local table's layout is still fixed: the second table is the route
        r = psql(f"ALTER TABLE {old} ADD COLUMN extra text;", check=False)
        assert r.returncode != 0 and "once its schema is fixed" in r.stderr, r.stderr
        print("schema-evolution-read: files written before an added column read with NULLs; every reader sees every row")
        print("schema-evolution-read acceptance: ALL CHECKS PASSED")
    finally:
        psql(f"DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid IN ('{old}'::regclass, '{new}'::regclass);"
             f"DROP TABLE IF EXISTS {old}, {new} CASCADE; DROP FOREIGN DATA WRAPPER IF EXISTS {ns} CASCADE;", check=False)
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}", "DELETE")


if __name__ == "__main__":
    main()
