"""A timestamptz column lands in Parquet as isAdjustedToUTC=true (#155).

No publish fixture ever carried a `timestamptz` column end to end, which is
how #147 (timestamptz could never flush) survived every fixture until the ds3
pilot. #148 pinned the Arrow layer where that bug lived; `staged-read-check.sh`
pins the read-back. This check pins the FILE: it publishes a table with a
`timestamptz` and a plain `timestamp` column, opens the published Parquet data
files from the object store with pyarrow, and asserts the footer's logical
types (`Timestamp(isAdjustedToUTC=True)` for the zone-aware column, `False`
for the naive one), the Arrow schema (tz=UTC vs no tz), the stored instants
(read with pyarrow, in UTC) and the read-back through the managed table.

Environment: PGHOST/PGPORT/PGUSER/PGDATABASE/PSQL for a postgres with the
lakehouse extension (created here); the docker fixture stack (Lakekeeper on
8181, SeaweedFS on 9000, credentials lakehouse-test / lakehouse-test-password,
bucket `warehouse`, one prefix per table uuid). Needs pyarrow (CI installs it).
"""
import datetime
import http.client
import json
import os
import subprocess
import uuid

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet as pq

CATALOG = ("127.0.0.1", 8181)
S3 = ("localhost", 9000)
S3_KEYS = ("lakehouse-test", "lakehouse-test-password")

# id, val, occurred_at (timestamptz), ts (timestamp): instants across the
# range a warehouse keeps, given in UTC; the two columns never share a
# wall time, so a mix-up between them cannot pass
ROWS = [
    (1, "now-ish", "2024-05-06 07:08:09.123456+00", "1999-12-31 23:59:59.999999"),
    (2, "epoch", "1970-01-01 00:00:00+00", "2000-01-01 00:00:00"),
    (3, "before the postgres epoch", "1985-07-01 12:00:00.5+00", "1985-06-30 11:00:00.25"),
    (4, "far past", "0001-01-01 00:00:00+00", "0001-06-01 12:00:00"),
    (5, "far future", "9999-12-31 23:59:59.999999+00", "9999-06-30 12:00:00"),
    (6, "null", None, None),
]


def rest(path, method="GET", body=None):
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request(method, path, None if body is None else json.dumps(body),
                     {"Content-Type": "application/json"} if body is not None else {})
        reply = conn.getresponse()
        raw = reply.read()
        try:
            body = json.loads(raw or b"null")
        except ValueError:      # an error page is not JSON: the status says it
            body = None
        return reply.status, body
    finally:
        conn.close()


def psql(sql, check=True):
    return subprocess.run(
        [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
        input="SET TimeZone = 'UTC';\n" + sql, text=True, capture_output=True,
        timeout=120, check=check, env=os.environ,
    )


def data_files(table_uuid):
    """The table's published Parquet data files, read from the object store."""
    s3 = pyarrow.fs.S3FileSystem(endpoint_override=f"http://{S3[0]}:{S3[1]}",
                                 access_key=S3_KEYS[0], secret_key=S3_KEYS[1],
                                 scheme="http", allow_bucket_creation=False)
    infos = s3.get_file_info(pyarrow.fs.FileSelector(f"warehouse/{table_uuid}/data",
                                                     recursive=True))
    files = [i.path for i in infos if i.type == pyarrow.fs.FileType.File
             and i.path.endswith(".parquet")]
    assert files, f"no parquet data files under warehouse/{table_uuid}/data"
    return s3, files


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "tstz_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    try:
        status, _ = rest(f"/catalog/v1/{prefix}/namespaces/{ns}")
        if status == 404:
            assert 200 <= rest(f"/catalog/v1/{prefix}/namespaces", "POST",
                               {"namespace": [ns], "properties": {}})[0] < 300
        schema = {"type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": False},
            {"id": 2, "name": "val", "type": "string", "required": False},
            {"id": 3, "name": "occurred_at", "type": "timestamptz", "required": False},
            {"id": 4, "name": "ts", "type": "timestamp", "required": False}]}
        status, _ = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables", "POST", {
            "name": "events", "schema": schema, "properties": {"format-version": "2"},
            "write": {"order": {"order-id": 0, "fields": []}}})
        assert 200 <= status < 300, status
        values = ", ".join(
            f"({i}, '{v}', " + (f"'{t}'" if t else "NULL") + ", "
            + (f"'{n}'" if n else "NULL") + ")" for i, v, t, n in ROWS)
        receipt = psql(f"""
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE FOREIGN DATA WRAPPER {ns} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {ns}_srv FOREIGN DATA WRAPPER {ns} OPTIONS
    (endpoint 'http://127.0.0.1:{CATALOG[1]}/catalog', warehouse 'smoke',
     s3_endpoint 'http://{S3[0]}:{S3[1]}');
CREATE USER MAPPING FOR CURRENT_USER SERVER {ns}_srv OPTIONS
    (s3_access_key '{S3_KEYS[0]}', s3_secret_key '{S3_KEYS[1]}');
CREATE TABLE {ns}_t (id bigint, val text, occurred_at timestamptz, ts timestamp)
    USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('{ns}_t'::regclass, '{table}', '{ns}_srv');
SET lakehouse.write_mode = 'staged';
INSERT INTO {ns}_t VALUES {values};
SELECT published_segments::text || ',' || state FROM lakehouse.publish_table('{ns}_t'::regclass);
""").stdout.strip().splitlines()[-1]
        assert receipt.endswith(",published"), receipt

        # ---- the file: the footer's logical types and the stored instants
        metadata = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]
        table_uuid = metadata["table-uuid"]
        # the Iceberg schema says what the columns are; the files must agree
        current = next(sc for sc in metadata["schemas"]
                       if sc["schema-id"] == metadata["current-schema-id"])
        types = {f["name"]: f["type"] for f in current["fields"]}
        assert types["occurred_at"] == "timestamptz" and types["ts"] == "timestamp", types
        s3, files = data_files(table_uuid)
        rows = {}
        for path in files:
            parquet = pq.ParquetFile(s3.open_input_file(path))
            names = parquet.schema_arrow.names
            assert {"id", "occurred_at", "ts"} <= set(names), names
            assert pa.types.is_timestamp(parquet.schema_arrow.field("occurred_at").type)
            assert parquet.schema_arrow.field("occurred_at").type.tz == "UTC", parquet.schema_arrow
            assert parquet.schema_arrow.field("ts").type.tz is None, parquet.schema_arrow
            # the footer's logical type: pyarrow renders Timestamp as
            # "Timestamp(isAdjustedToUTC=true, unit=MICROS, ...)"
            logical = {leaf.path: str(leaf.logical_type) for leaf in parquet.schema}
            assert "isAdjustedToUTC=true" in logical["occurred_at"], logical
            assert "isAdjustedToUTC=false" in logical["ts"], logical
            for r in parquet.read(columns=["id", "occurred_at", "ts"]).to_pylist():
                rows[r["id"]] = (r["occurred_at"], r["ts"])
        assert sorted(rows) == [r[0] for r in ROWS], sorted(rows)

        # ---- read-back through the managed table, and the oracle
        got = psql(f"SELECT id || '=' || coalesce(occurred_at::text, '-') || '/' || coalesce(ts::text, '-') "
                   f"FROM {ns}_t ORDER BY id;").stdout.splitlines()
        literals = ", ".join(
            f"({i}, " + (f"'{t}'::timestamptz" if t else "NULL") + ", "
            + (f"'{n}'::timestamp" if n else "NULL") + ")" for i, _v, t, n in ROWS)
        want = psql(f"SELECT id || '=' || coalesce(t::text, '-') || '/' || coalesce(n::text, '-') "
                    f"FROM (VALUES {literals}) v(id, t, n) ORDER BY id;").stdout.splitlines()
        assert got == want, (got, want)
        # the instants pyarrow read from the file agree with PostgreSQL's own,
        # for both columns
        epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        for i, _v, t, n in ROWS:
            for literal, value, typ in zip((t, n), rows[i], ("timestamptz", "timestamp")):
                if not literal:
                    assert value is None, (i, typ, value)
                    continue
                want_us = int(psql(f"SELECT (extract(epoch from '{literal}'::{typ})"
                                   f" * 1000000)::bigint;").stdout.strip())
                got_us = (value.replace(tzinfo=None) - epoch.replace(tzinfo=None)) \
                    // datetime.timedelta(microseconds=1)
                assert got_us == want_us, (i, typ, value, want_us)
        print(f"timestamptz-footer: {len(files)} data file(s), footer isAdjustedToUTC true/false as "
              f"declared, {len(ROWS)} rows read back exact")
        print("timestamptz-footer acceptance: ALL CHECKS PASSED")
    finally:
        psql(f"DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = '{ns}_t'::regclass;"
             f"DROP TABLE IF EXISTS {ns}_t CASCADE; DROP FOREIGN DATA WRAPPER IF EXISTS {ns} CASCADE;",
             check=False)
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}", "DELETE")


if __name__ == "__main__":
    main()
