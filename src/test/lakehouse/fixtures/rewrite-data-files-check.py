"""Pinned Iceberg binpack on the publisher-off Lakekeeper/SeaweedFS smoke stack."""
import hashlib
import json
from pathlib import Path
import runpy

import pyarrow.fs as fs
import pyarrow.parquet as pq


# Use the writer smoke's disposable database, unique namespace and table cleanup.
fixture = runpy.run_path(str(Path(__file__).with_name("writer-emission-check.py")))
sql, catalog = fixture["sql"], fixture["catalog"]


def write(name, i):
    # Each autocommit INSERT contributes one file (or one staged segment).
    return f"INSERT INTO {name} VALUES ({i}, 'item-{i}'), ({i}, NULL), ({i}, 'item-{i}');"


def expected(n):
    return [(i, value) for i in range(1, n + 1) for value in (f"item-{i}", f"item-{i}", None)]


def digest(db, name, n):
    rows = expected(n)
    text = ",".join(f"{i}:{value or '#'}" for i, value in rows)
    want = hashlib.sha256(text.encode()).hexdigest()
    got = sql(db, f"""
        SELECT count(*), encode(sha256(convert_to(
          string_agg(id::text || ':' || coalesce(val,'#'), ',' ORDER BY id, val COLLATE "C"),
          'UTF8')), 'hex') FROM {name}
    """)
    assert got == f"{len(rows)}|{want}", (name, got, want)
    return want


def inventory(db, name):
    return json.loads(sql(db, f"""
        SELECT coalesce(json_agg(f ORDER BY file_path), '[]')
        FROM lakehouse.data_files('{name}') AS f
    """))


def objects(s3, root):
    assert root.startswith("s3://warehouse/") and root.rstrip("/") != "s3://warehouse"
    selector = fs.FileSelector(root.removeprefix("s3://"), recursive=True)
    return {info.path: info.size for info in s3.get_file_info(selector) if info.type == fs.FileType.File}


def call(name, pin, options=""):
    return (f"SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}', {pin}"
            f"{', ' if options else ''}{options}) AS r;")


def refuse(db, statement, code):
    result = sql(db, rf"""\set ON_ERROR_STOP off
{statement}
\set state :SQLSTATE
\set ON_ERROR_STOP on
SELECT :'state';
""")
    assert result == code, (statement, result, code)


def ledger(db):
    return sql(db, """SELECT seg_id, row_count, published, published_snapshot_id
        FROM lakehouse.lakehouse_delta_segments WHERE relid='managed'::regclass ORDER BY seg_id""")


def base(db):
    return int(sql(db, """SELECT base_snapshot_id FROM lakehouse.managed_tables
                          WHERE relid='managed'::regclass"""))


def check_rewrite(db, name, path, n, s3):
    start = catalog("GET", path)
    md = start["metadata"]
    pin = md["current-snapshot-id"]
    history = {snap["snapshot-id"] for snap in md["snapshots"]}
    assert len(history) == n and pin in history
    pinned = f"{name}_old"
    sql(db, f"""CREATE FOREIGN TABLE {pinned}(id bigint, val text)
        SERVER fixture OPTIONS (table '{db}.{name}', snapshot_id '{pin}')""")
    files = inventory(db, name)
    assert len(files) == n and inventory(db, pinned) == files
    assert all(f["snapshot_id_resolved"] == pin and f["record_count"] == 3 for f in files)
    size = sum(f["file_size_in_bytes"] for f in files)
    initial = objects(s3, md["location"])
    for file in files:
        assert initial[file["file_path"].removeprefix("s3://")] == file["file_size_in_bytes"]
    before = digest(db, name, n)
    assert digest(db, pinned, n) == before
    if name == "managed":
        old_ledger = ledger(db)
        assert base(db) == pin and old_ledger == "", old_ledger    # published rows are deleted

    def check_unchanged():
        actual = catalog("GET", path)
        assert actual["metadata-location"] == start["metadata-location"]
        assert actual["metadata"]["current-snapshot-id"] == pin
        assert inventory(db, name) == files
        assert objects(s3, md["location"]) == initial
        if name == "managed":
            assert base(db) == pin and ledger(db) == old_ledger

    for exact in (False, True):
        plan = json.loads(sql(db, call(name, pin, "exact => true" if exact else "")))
        assert plan["status"] == ("exact" if exact else "planned"), plan
        assert plan["source_snapshot"] == pin and plan["new_snapshot"] is None
        assert plan["files_in"] == n and plan["bytes_in"] == size
        assert plan["files_out"] == 1 and plan["output_is_estimate"] == (not exact)
        if not exact:
            operation = plan["operation_id"]
            assert operation and plan["bytes_out"] == size
        else:
            assert plan["operation_id"] == operation
            predicted = plan["bytes_out"]
            assert predicted > 0
        check_unchanged()

    execute = call(name, pin, "dry_run => false")
    result = json.loads(sql(db, execute))
    assert result["status"] == "replaced" and result["operation_id"] == operation, result
    assert result["source_snapshot"] == pin and result["new_snapshot"] not in history
    assert result["files_in"] == n and result["bytes_in"] == size
    assert result["files_out"] == 1 and result["bytes_out"] == predicted and not result["output_is_estimate"]
    current = result["new_snapshot"]
    after = catalog("GET", path)
    snapshots = {s["snapshot-id"]: s for s in after["metadata"]["snapshots"]}
    assert after["metadata"]["current-snapshot-id"] == current and set(snapshots) == history | {current}
    assert snapshots[current]["parent-snapshot-id"] == pin
    summary = snapshots[current]["summary"]
    assert summary["operation"] == "replace" and summary["pgdatalake.rewrite-id"] == operation
    assert "pgdatalake.segment-ids" not in summary and "pgdatalake.operation-id" not in summary
    assert int(summary["deleted-records"]) == int(summary["added-records"]) == 3 * n
    if name == "managed":
        assert base(db) == current and ledger(db) == old_ledger

    output, = inventory(db, name)
    assert output["snapshot_id_resolved"] == current and output["record_count"] == 3 * n
    assert output["file_size_in_bytes"] == predicted
    assert output["file_path"].startswith(md["location"].rstrip("/") + "/data/")
    assert output["file_path"] not in {f["file_path"] for f in files}
    key = output["file_path"].removeprefix("s3://")
    assert s3.get_file_info(key).size == predicted
    decoded = pq.read_table(key, filesystem=s3).to_pydict()
    rows = sorted(zip(decoded["id"], decoded["val"]), key=lambda r: (r[0], r[1] is None, r[1]))
    assert rows == expected(n)
    assert digest(db, name, n) == digest(db, pinned, n) == before
    assert inventory(db, pinned) == files

    # Repeating a completed request recovers its receipt. A different stale
    # request must fail the head check instead of rewriting the new result.
    installed = objects(s3, md["location"])
    assert initial.items() <= installed.items()
    replay = json.loads(sql(db, execute))
    assert replay == dict(result, status="replayed"), replay
    refuse(db, call(name, pin, "target_size => '64MB', dry_run => false"), "40001")
    noop = json.loads(sql(db, call(name, current, "dry_run => false")))
    assert noop["status"] == "noop" and noop["new_snapshot"] is None
    assert catalog("GET", path)["metadata-location"] == after["metadata-location"]
    assert objects(s3, md["location"]) == installed
    assert inventory(db, name) == [output]
    if name == "managed":
        assert base(db) == current and ledger(db) == old_ledger
    print(f"{name} {n} -> 1 file, {size} -> {predicted} bytes, {3*n} rows, SHA256 {before}", flush=True)


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with fixture["scratch"]() as (db, tables):
        sql(db, """
            CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        with fixture["remote"](tables, "external_files") as path:
            sql(db, f"""CREATE FOREIGN TABLE external_files(id bigint, val text)
                SERVER fixture OPTIONS (table '{db}.external_files', writable 'true')""")
            sql(db, "\n".join(write("external_files", i) for i in range(1, 56)))
            check_rewrite(db, "external_files", path, 55, s3)
        if sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'").endswith("-fdw"):
            return
        with fixture["remote"](tables, "cow_files") as path:
            sql(db, f"""CREATE TABLE cow_files(id bigint, val text) USING lakehouse WITH (write_mode=cow);
                SELECT lakehouse.attach_table('cow_files', '{db}.cow_files', 'fixture')""")
            sql(db, "\n".join(write("cow_files", i) for i in range(1, 5)))
            check_rewrite(db, "cow_files", path, 4, s3)
        with fixture["remote"](tables, "managed") as path:
            sql(db, f"""CREATE TABLE managed(id bigint, val text) USING lakehouse WITH (write_mode=staged);
                SELECT lakehouse.attach_table('managed', '{db}.managed', 'fixture')""")
            publish = "SELECT lakehouse.publish_staged('managed');"
            for i in range(1, 4):
                assert sql(db, write("managed", i) + "\n" + publish) == "1"
            sql(db, write("managed", 4))
            pin = base(db)
            pending = ledger(db)
            assert len(inventory(db, "managed")) == 3
            assert sql(db, """SELECT count(*) FROM lakehouse.lakehouse_delta_segments
                                WHERE relid='managed'::regclass AND NOT published""") == "1"
            refuse(db, call("managed", pin, "dry_run => false"), "55000")
            assert base(db) == pin and ledger(db) == pending
            assert catalog("GET", path)["metadata"]["current-snapshot-id"] == pin
            digest(db, "managed", 4)
            assert sql(db, publish) == "1"
            check_rewrite(db, "managed", path, 4, s3)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    main()
