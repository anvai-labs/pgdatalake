"""A segment written under an older layout publishes with NULL for the cells it lacks.

Module 03's rule "segments written under an older layout read padded" has
two halves: the read decodes a short row with NULL for the columns it lacks
(pinned by regress `managed_ddl` since #199), and the publish pads the same
way before the row reaches the Parquet writer (`parse_row_json_padded` on the
publish path). The second half had no test (spec 22 §2.2: "Two layout pads
have no test"). The state is one no DDL reaches after #199 — a legacy table
cannot be written without an identity, and with one `ADD COLUMN` is refused —
so the fixture writes the segment by hand, as the regress test does:

  1. remote table `events (id bigint, val text, extra text)`; a staged local
     table of those three columns attached to it;
  2. an unpublished ledger segment whose one row has two cells, `[[8, "eight"]]`;
  3. the table reads it `8 | eight | NULL` (the read pad);
  4. `lakehouse.publish_table` publishes it — one snapshot, the segment
     flipped — and the table still reads `8 | eight | NULL`, now from the
     file, whose `extra` is NULL.

Without the publish pad step 4 refuses the row (`row 0: write path: row has
2 cells, schema has 3 columns`) and the segment stays unpublished.

Environment: PGHOST/PGPORT/PGUSER/PGDATABASE/PSQL for a postgres with the
lakehouse extension (created here); the docker fixture stack (Lakekeeper on
8181, SeaweedFS on 9000), the publisher OFF. Dependency-free (stdlib only).
"""
import http.client
import json
import os
import subprocess
import uuid

CATALOG = ("127.0.0.1", 8181)
SEG_ID = 990001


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


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "pad_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    local = f"{ns}_t"
    schema = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "val", "type": "string", "required": False},
        {"id": 3, "name": "extra", "type": "string", "required": False}]}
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
CREATE TABLE {local} (id bigint, val text, extra text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('{local}'::regclass, '{table}', '{ns}_srv');
-- 2. a segment from before `extra` existed: two cells where the table has three columns
INSERT INTO lakehouse.lakehouse_delta_segments (seg_id, relid, payload, row_count)
    OVERRIDING SYSTEM VALUE VALUES ({SEG_ID}, '{local}'::regclass, convert_to('[[8, "eight"]]', 'UTF8'), 1);
""")
        read = f"SELECT id || '|' || val || '|' || coalesce(extra, '<NULL>') FROM {local};"
        # 3. the read pad: the row reads with NULL for the cell it lacks
        got = psql(read).stdout.strip()
        assert got == "8|eight|<NULL>", got
        got = psql(f"SELECT count(*) FROM {local};").stdout.strip()
        assert got == "1", got
        # 4. the publish pad: the row reaches the writer padded, and the file says NULL
        # (segments, snapshot id, state)
        got = psql(f"SELECT lakehouse.publish_table('{local}'::regclass);").stdout.strip()
        receipt = got.strip("()").split(",")
        assert len(receipt) == 3 and receipt[0] == "1" and receipt[2] == "published", got
        snapshot = int(receipt[1])
        md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
        assert [s["snapshot-id"] for s in md["snapshots"]] == [snapshot], md["snapshots"]
        assert md["refs"]["main"]["snapshot-id"] == snapshot, md["refs"]
        got = psql(f"SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                   f" WHERE relid = '{local}'::regclass AND NOT published;").stdout.strip()
        assert got == "0", "the segment was not flipped"
        got = psql(read).stdout.strip()
        assert got == "8|eight|<NULL>", got
        got = psql(f"SELECT count(*), count(extra), count(val) FROM {local};").stdout.strip()
        assert got == "1|0|1", got
        print("layout-pad-publish: a short segment publishes with NULL for the column it lacks")
        print("layout-pad-publish acceptance: ALL CHECKS PASSED")
    finally:
        psql(f"DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = '{local}'::regclass;"
             f"DROP TABLE IF EXISTS {local} CASCADE; DROP FOREIGN DATA WRAPPER IF EXISTS {ns} CASCADE;", check=False)
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}", "DELETE")


if __name__ == "__main__":
    main()
