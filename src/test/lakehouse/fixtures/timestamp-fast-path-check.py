"""Timestamp fast path agrees with timestamp_in (spec 06 §batch_fill, #186).

A column of LOWER precision reading files written at full precision (a file
from another engine, or a second local table over the same remote table)
must round exactly like PostgreSQL's timestamp_in does: AdjustTimestampFor-
Typmod rounds the POSTGRESQL-epoch value away from zero, so an exact half
second before 2000 rounds DOWN and one after 2000 rounds UP. The batch fast
path rounded the file's 1970-epoch value instead and disagreed by one unit on
every exact half of 1970..2000. PostgreSQL's own cast is the oracle.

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

# id, literal (UTC for the zone-aware column): exact halves on both sides of
# 2000, the last instant of 1999, and a plain full-precision value
ROWS = [
    (1, "1985-07-01 12:00:00.5"),
    (2, "2001-01-01 00:00:00.5"),
    (3, "1999-12-31 23:59:59.5"),
    (4, "2000-01-01 00:00:00.5"),
    (5, "1970-01-01 00:00:00.0005"),
    (6, "2024-05-06 07:08:09.123456"),
]


def rest(path):
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request("GET", path)
        reply = conn.getresponse()
        return reply.status, json.loads(reply.read() or b"null")
    finally:
        conn.close()


def psql(sql, check=True):
    return subprocess.run(
        [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
        input=sql, text=True, capture_output=True, timeout=120,
        check=check, env=os.environ,
    )


def create_remote_table(prefix, ns):
    """Namespace `ns` (if absent) with table `events` (id bigint, ts
    timestamp, tstz timestamptz)."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    status, _body = rest(f"/catalog/v1/{prefix}/namespaces/{ns}")
    if status == 404:
        conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                     json.dumps({"namespace": [ns], "properties": {}}),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        status = reply.status
        reply.read()
        assert 200 <= status < 300, status
    schema = {"type": "struct", "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "ts", "type": "timestamp", "required": False},
        {"id": 3, "name": "tstz", "type": "timestamptz", "required": False}]}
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


def drop_remote_table(prefix, ns):
    """Exact names only: the table, then the namespace, of this scenario."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true")
    conn.getresponse().read()
    conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}")
    conn.getresponse().read()
    conn.close()


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "tsfp_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    try:
        values = ", ".join(f"({i}, '{lit}', '{lit}+00')" for i, lit in ROWS)
        psql(f"""
SET TimeZone = 'UTC';
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE FOREIGN DATA WRAPPER {ns} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {ns}_srv FOREIGN DATA WRAPPER {ns} OPTIONS
    (endpoint 'http://127.0.0.1:{CATALOG[1]}/catalog', warehouse 'smoke',
     s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER {ns}_srv OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
-- written at full precision, then published: the files carry the halves
CREATE TABLE {ns}_full (id bigint, ts timestamp(6), tstz timestamptz(6))
    USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('{ns}_full'::regclass, '{table}', '{ns}_srv');
SET lakehouse.write_mode = 'staged';
INSERT INTO {ns}_full VALUES {values};
SELECT lakehouse.publish_table('{ns}_full'::regclass);
-- read at lower precision: the fast path rounds the files' values
CREATE TABLE {ns}_s (id bigint, ts timestamp(0), tstz timestamptz(0))
    USING lakehouse;
SELECT lakehouse.attach_table('{ns}_s'::regclass, '{table}', '{ns}_srv');
CREATE TABLE {ns}_ms (id bigint, ts timestamp(3), tstz timestamptz(3))
    USING lakehouse;
SELECT lakehouse.attach_table('{ns}_ms'::regclass, '{table}', '{ns}_srv');
""")
        checks = 0
        for local, typmod in ((f"{ns}_s", 0), (f"{ns}_ms", 3)):
            got = psql(f"SET TimeZone = 'UTC'; SELECT id || '=' || ts::text || '/' || tstz::text "
                       f"FROM {local} ORDER BY id;").stdout.splitlines()
            literals = ", ".join(
                f"({i}, '{lit}'::timestamp({typmod})::text, "
                f"'{lit}+00'::timestamptz({typmod})::text)" for i, lit in ROWS)
            want = psql(f"SET TimeZone = 'UTC'; SELECT id || '=' || ts || '/' || tstz "
                        f"FROM (VALUES {literals}) v(id, ts, tstz) ORDER BY id;").stdout.splitlines()
            assert got == want, (typmod, got, want)
            checks += 1
        # the full-precision table itself reads its own values back exactly
        got = psql(f"SELECT id || '=' || ts::text FROM {ns}_full ORDER BY id;").stdout.splitlines()
        want = psql("SELECT id || '=' || ts::text FROM (VALUES " + ", ".join(
            f"({i}, '{lit}'::timestamp(6))" for i, lit in ROWS) + ") v(id, ts) ORDER BY id;").stdout.splitlines()
        assert got == want, (got, want)
        print(f"timestamp-fast-path: {checks} lower-precision columns agree with "
              f"PostgreSQL's own rounding on {len(ROWS)} values; full precision exact")
        print("timestamp-fast-path acceptance: ALL CHECKS PASSED")
    finally:
        psql(f"DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = '{ns}_full'::regclass;"
             f"DROP TABLE IF EXISTS {ns}_full, {ns}_s, {ns}_ms CASCADE;"
             f"DROP FOREIGN DATA WRAPPER IF EXISTS {ns} CASCADE;", check=False)
        drop_remote_table(prefix, ns)


if __name__ == "__main__":
    main()
