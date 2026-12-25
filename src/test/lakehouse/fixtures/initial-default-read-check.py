"""A column added with an initial default (Iceberg format version 3), read on
the unscoped path: a file written before the column reads the default, as
Trino reads it; a file written after carries its own values; a predicate on
the column sees the default as the value it is.

Column defaults are a format-version-3 feature: the catalog refuses a
non-null initial default on a version-2 table. Trino writes the table (the
managed writer emits version 2), the REST API adds the defaulted column, and
a plain foreign table — no pin, no storage root — reads it.
"""
import http.client
import json
import os
import subprocess
import uuid
from importlib import import_module

CATALOG = ("127.0.0.1", 8181)
trino = import_module("stock-fdw-check").trino
psql = import_module("schema-evolution-read-check").psql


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


def commit_schema(prefix, ns, head, updates):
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


def main():
    if not __debug__:
        raise RuntimeError("the check requires Python assertions")
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "dflt_" + uuid.uuid4().hex[:10]
    table = f"iceberg.{ns}.events"
    db = "dflt_" + uuid.uuid4().hex[:10]
    psql(f'CREATE DATABASE "{db}"', check=False)
    try:
        trino(f"CREATE SCHEMA iceberg.{ns}")
        try:
            trino(f"CREATE TABLE {table} (id bigint, val varchar) WITH "
                  f"(format='PARQUET', format_version=3, location='s3://warehouse/default-read/{ns}')")
            trino(f"INSERT INTO {table} VALUES (1,'a'),(2,'b')")
            md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
            assert md["format-version"] == 3, md["format-version"]
            head = md["refs"]["main"]["snapshot-id"]
            schema = md["schemas"][0]
            defaulted = {"type": "struct", "schema-id": 1, "fields": schema["fields"] + [
                {"id": 3, "name": "grade", "type": "long", "required": False, "initial-default": 7}]}
            commit_schema(prefix, ns, head, [
                {"action": "add-schema", "schema": defaulted},
                {"action": "set-current-schema", "schema-id": 1}])
            trino(f"INSERT INTO {table} VALUES (3,'c',9)")
            expected = "1\t7\n2\t7\n3\t9"
            actual = trino(f"SELECT id, grade FROM {table} ORDER BY id")
            print("trino:", actual.replace("\t", "=").replace("\n", " "), flush=True)
            assert actual == expected, actual

            got = subprocess.run(
                [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", db],
                input=f"""
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE SERVER dflt_srv FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
    (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke',
     s3_endpoint 'http://127.0.0.1:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER dflt_srv OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE FOREIGN TABLE dflt_rows (id bigint, val varchar, grade bigint) SERVER dflt_srv
    OPTIONS (table '{ns}.events');
SELECT string_agg(id::text || '=' || grade::text, ',' ORDER BY id) FROM dflt_rows;
SELECT string_agg(id::text, ',' ORDER BY id) FROM dflt_rows WHERE grade = 7;
SELECT count(*) FROM dflt_rows WHERE grade IS NULL;
SELECT string_agg(id::text, ',' ORDER BY id) FROM dflt_rows WHERE grade <> 7;
""", text=True, capture_output=True, timeout=120)
            assert got.returncode == 0, got.stderr
            rows, seven, nulls, not_seven = got.stdout.strip().split("\n")
            assert rows == "1=7,2=7,3=9", rows
            assert seven == "1,2", seven
            assert nulls == "0", nulls
            assert not_seven == "3", not_seven
            # 2. the column is dropped and added again under a new ID with its
            # own default. A file written in between spells the dropped
            # column under that name, with values of its own: its statistics
            # are not this column's, so a predicate on the column must prune
            # nothing -- every row reads the new default, as Trino reads it
            trino(f"INSERT INTO {table} VALUES (4,'d',9)")
            md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
            head = md["refs"]["main"]["snapshot-id"]
            # dropping the column restores the first schema (the catalog keeps
            # one schema per distinct field list); the column comes back under
            # a new ID in a new schema
            readded = {"type": "struct", "schema-id": 2, "fields": defaulted["fields"][:2] + [
                {"id": 4, "name": "grade", "type": "long", "required": False, "initial-default": 8}]}
            commit_schema(prefix, ns, head, [{"action": "set-current-schema", "schema-id": 0}])
            commit_schema(prefix, ns, head, [{"action": "add-schema", "schema": readded}])
            commit_schema(prefix, ns, head, [{"action": "set-current-schema", "schema-id": 2}])
            md = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
            assert md["current-schema-id"] == 2 and len(md["schemas"]) == 3, (md["current-schema-id"], len(md["schemas"]))
            actual = trino(f"SELECT id, grade FROM {table} ORDER BY id")
            assert actual == "1\t8\n2\t8\n3\t8\n4\t8", actual
            got = subprocess.run(
                [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", db],
                input=f"""
SELECT string_agg(id::text || '=' || grade::text, ',' ORDER BY id) FROM dflt_rows;
SELECT string_agg(id::text, ',' ORDER BY id) FROM dflt_rows WHERE grade = 8;
SELECT string_agg(id::text, ',' ORDER BY id) FROM dflt_rows WHERE grade < 9;
SELECT count(*) FROM dflt_rows WHERE grade <> 8;
""", text=True, capture_output=True, timeout=120)
            assert got.returncode == 0, got.stderr
            rows, eight, below, other = got.stdout.strip().split("\n")
            assert rows == "1=8,2=8,3=8,4=8", rows
            assert eight == "1,2,3,4", eight
            assert below == "1,2,3,4", below
            assert other == "0", other
            print("initial-default-read: a column added with an initial default reads the default "
                  "from the files written before it, on the unscoped path, as Trino reads it; "
                  "a dropped column of that name lends no statistics to a predicate on the column")
            print("initial-default-read acceptance: ALL CHECKS PASSED")
        finally:
            rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true", "DELETE")
            trino(f"DROP TABLE IF EXISTS {table}")
            trino(f"DROP SCHEMA IF EXISTS iceberg.{ns}")
    finally:
        psql(f'DROP DATABASE IF EXISTS "{db}"', check=False)


if __name__ == "__main__":
    main()
