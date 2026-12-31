"""Check clustered keys, deletes and scoped planning on both PostgreSQL hosts."""
import argparse
from importlib import import_module
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from embedded_reader_fixture import materialize, write_parquet

cluster = import_module("fdw-file-open-admission-check").cluster
origins = import_module("managed-v3-delete-guard").origins
FILES = 12
ROWS = 30000
DELETED = 20000
LOCATION = "s3://warehouse/sampling/events"


def fixture(directory, identity, *, invalid=False):
    fields = [{"id": i, "name": name, "type": kind, "required": False}
              for i, (name, kind) in enumerate([("serial_id", "long"), ("bucket", "long"),
                                               ("sensor", "int"), ("label", "string")], 1)]
    # One value per ten rows aligns exactly with the former one-in-ten
    # stratified sampler. The surviving groups still have ten rows each.
    files = [{"id": f"part-{part}.parquet", "physical_fields": fields,
              "data_sequence_number": 1, "row_group_size": 4096,
              "rows": [(i, i // 10, i % 7, None if i % 2 else "even")
                       for i in range(part * ROWS, (part + 1) * ROWS)]}
             for part in range(1 if invalid else FILES)]
    vector = {
        "table": {"table_uuid": identity, "snapshot_id": "501", "schema_id": 1,
                  "ref": "main", "format_version": 2, "partition_spec": []},
        "schema": fields, "data_files": files,
        "position_deletes": [{"data_file": "part-0.parquet", "positions": range(DELETED),
                              "data_sequence_number": 2}], "equality_deletes": [],
    }
    # A malformed unscoped head must not select recorded costs merely
    # because its row count looks like an internal sentinel.
    name = "invalid" if invalid else "events"
    if invalid:
        vector["position_deletes"] = []
        vector["data_files"] = [dict(files[0], bounds={"record_count": -1})]
    location = f"s3://warehouse/sampling/{name}"
    pointer = materialize(vector, directory, location)
    objects = {f"/warehouse/sampling/{name}/{p.relative_to(directory)}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    objects["/v1/config?warehouse=smoke"] = b'{"defaults":{},"overrides":{"prefix":"local"}}'
    objects[f"/v1/local/namespaces/sampling/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata/{pointer.name}",
        "metadata": json.loads(pointer.read_text())}).encode()
    return objects


def sample_snapshot(directory, name, fields, paths, rows_per_file, *, metrics=None):
    location = f"s3://warehouse/sampling/{name}"
    helper = import_module("managed-analyze-check")
    helper.write_snapshot(directory, location, uuid4(), fields, paths, rows_per_file, metrics=metrics)
    objects = {f"/warehouse/sampling/{name}/{p.name}": p.read_bytes() for p in directory.iterdir()}
    objects[f"/v1/local/namespaces/sampling/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_text())}).encode()
    return objects


def boundary_fixture(directory):
    """49 files in exactly 32 byte strata, with no file crossing a boundary."""
    directory.mkdir()
    fields = [{"id": 1, "name": "id", "type": "long", "required": False}]
    paths = []
    # 49 * (1024.0 / 1568) rounds below 32. Make the first 17
    # strata two files each, and the remaining 15 one file each.
    for i, kib in enumerate([24, 25] * 17 + [49] * 15):
        path = directory / f"part-{i:02d}.parquet"
        write_parquet(path, fields, [(i,)])
        raw = path.read_bytes()
        footer = int.from_bytes(raw[-8:-4], "little") + 8
        path.write_bytes(raw[:-footer] + bytes(kib * 1024 - len(raw)) + raw[-footer:])
        paths.append(path)
    return sample_snapshot(directory, "boundary", fields, paths, 1)


def check_boundary(sql, endpoint, calls):
    before = len(calls)
    sql(f"""
        CREATE SERVER sampling FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER sampling OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE FOREIGN TABLE boundary (id bigint) SERVER sampling OPTIONS (table 'sampling.boundary');
        SET lakehouse.analyze_budget_mb=1;
        ANALYZE boundary;
    """)
    files = {path for method, path in calls[before:] if method == "GET" and "/boundary/part-" in path}
    assert len(files) == 32, len(files)


def tied_fixture(directory):
    """Four frequent keys leave a dominant fifth key in the histogram."""
    directory.mkdir()
    fields = [{"id": 1, "name": "k", "type": "long", "required": False}]
    rows = [(i,) for i in range(4) for _ in range(112)] + [(4,)] * 60 + [(i,) for i in range(5, 9)]
    path = directory / "keys.parquet"
    write_parquet(path, fields, rows)
    return sample_snapshot(directory, "tied", fields, [path], len(rows))


def check_tied_histogram(sql, calls):
    sql("""CREATE FOREIGN TABLE tied (k bigint) SERVER sampling OPTIONS (table 'sampling.tied');
           ALTER FOREIGN TABLE tied ALTER COLUMN k SET STATISTICS 4;
           ANALYZE tied;""")
    before = len(calls)
    bounds = sql("SELECT histogram_bounds::text FROM pg_stats WHERE tablename='tied' AND attname='k'")
    assert bounds == "{4,4,4,4,8}", bounds
    # Each of the four residual bins carries 16 rows. Three point bins
    # contribute to 4, plus its share of the final five-key interval.
    estimates = json.loads(sql("""SELECT json_build_array(
        lakehouse.shadow_integer_join_rows('tied', 'k', ARRAY[0,4,4,NULL]::bigint[]),
        lakehouse.shadow_integer_join_rows('tied', 'k', ARRAY[0,1,2,3,4,5,6,7,8]::bigint[]),
        lakehouse.shadow_integer_join_rows('tied', 'k', ARRAY[4,9]::bigint[]))"""))
    assert estimates[0] is not None and abs(estimates[0] - 214.4) < 1e-6, estimates
    assert estimates[1:] == [512, None], estimates
    assert len(calls) == before, calls[before:]


def check(sql, endpoint, calls, identity):
    sql(f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER scoped FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
           storage_root '{LOCATION}', expected_table_uuid '{identity}',
           catalog_prefix 'local', s3_region 'us-east-1');
        CREATE USER MAPPING FOR CURRENT_USER SERVER scoped OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE events (serial_id bigint, bucket bigint, sensor integer, label text)
          SERVER scoped OPTIONS (table 'sampling.events', snapshot_id '501');
    """)
    grouped = int(sql("SHOW server_version_num")) >= 180000
    if not grouped:
        # PostgreSQL 17 has no grouping range table entry: grouped membership
        # is not built and its setting is not defined. The plan decisions
        # below are skipped there; the ANALYZE passes still run.
        try:
            sql("SHOW lakehouse.grouped_membership")
        except RuntimeError as error:
            assert 'unrecognized configuration parameter "lakehouse.grouped_membership"' in str(error), error
        else:
            raise AssertionError("lakehouse.grouped_membership is defined on PostgreSQL 17")
    query = """WITH pairs AS (SELECT a.bucket FROM events a, events b
                    WHERE a.bucket=b.bucket AND a.sensor<>b.sensor)
               SELECT count(*) FROM events WHERE bucket IN (SELECT bucket FROM pairs)
                 AND bucket IN (SELECT bucket FROM pairs)"""

    def decision(source, expected, setup=""):
        if not grouped:
            return
        before = len(calls)
        plan = sql(f"SET lakehouse.stats_source={source}; "
                   f"{setup} EXPLAIN (COSTS OFF, VERBOSE) {query}")
        assert len(calls) == before, calls[before:]
        assert ("Filter: (count(DISTINCT" in plan) == expected, plan

    assert not grouped or sql("SHOW lakehouse.grouped_membership") == "auto"
    decision("dynamic", False)
    for budget in (64, 1, 64):
        start = len(calls)
        messages = []
        sql(f"SET default_statistics_target=120; SET lakehouse.analyze_budget_mb={budget}; "
            "ANALYZE VERBOSE events", messages=messages)
        files = {path for method, path in calls[start:] if method == "GET" and "/data/part-" in path}
        count = int(sql("SELECT reltuples::bigint FROM pg_class WHERE oid='events'::regclass"))
        stats = json.loads(sql("""SELECT json_object_agg(attname, json_build_array(
            n_distinct, null_frac, correlation)) FROM pg_stats
            WHERE schemaname='public' AND tablename='events'"""))
        assert stats["sensor"][0] == 7 and 0.47 < stats["label"][1] < 0.53, stats
        assert stats["serial_id"][0] == -1 and stats["serial_id"][2] > 0.99, stats
        if budget == 1:
            assert any("budget-limited" in line for line in messages), messages
            assert any("unsampled files" in line for line in messages), messages
            assert 0 < len(files) < FILES and count == FILES * ROWS, (files, count)
        else:
            assert len(files) == FILES and count == FILES * ROWS - DELETED, (files, count)
            d = stats["bucket"][0]
            estimated = d if d >= 0 else -d * count
            assert 0.85 < estimated / (count / 10) < 1.15, stats
            assert any("sampled 36000 rows" in line and "full reservoir" in line for line in messages), messages
            decision("recorded", True)
            decision("dynamic", True)
        print(budget, len(files), count, stats)

    if not grouped:
        return
    sql("""CREATE ROLE sampling_reader;
        GRANT USAGE ON FOREIGN SERVER scoped TO sampling_reader;
        GRANT SELECT(bucket,sensor) ON events TO sampling_reader;
        CREATE USER MAPPING FOR sampling_reader SERVER scoped OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token')""")
    decision("dynamic", False, "SET ROLE sampling_reader;")
    sql("GRANT SELECT ON events TO sampling_reader")
    decision("dynamic", True, "SET ROLE sampling_reader;")
    sql("DROP USER MAPPING FOR sampling_reader SERVER scoped")
    decision("dynamic", False, "SET ROLE sampling_reader;")
    sql("ALTER FOREIGN TABLE events OPTIONS (DROP snapshot_id)")
    # A scoped attachment still requires a pin. Even force must decline
    # before consulting the origin or using the existing local statistics.
    for source in ("dynamic", "recorded"):
        decision(source, False)
        decision(source, False, "SET lakehouse.grouped_membership=force;")

    # Keep the valid local statistics, but remove the scope and consult
    # an unscoped table with a malformed count. Only recorded may group.
    sql("""ALTER SERVER scoped OPTIONS (DROP storage_root, DROP expected_table_uuid,
           DROP catalog_prefix, DROP s3_region);
           ALTER FOREIGN TABLE events OPTIONS (SET table 'sampling.invalid', ADD snapshot_id '501')""")
    decision("recorded", True)
    messages = []
    plan = sql("SET lakehouse.stats_source=dynamic; SET lakehouse.grouped_membership=auto; "
               f"SET client_min_messages=debug1; EXPLAIN (COSTS OFF, VERBOSE) {query}", messages=messages)
    assert any("(-1 rows, snapshot 501," in line for line in messages), messages
    assert "Filter: (count(DISTINCT" not in plan, plan


def main():
    if not __debug__:
        raise RuntimeError("sampling checks require assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    args = parser.parse_args()
    identity = str(uuid4())
    with TemporaryDirectory() as tmp:
        objects = fixture(Path(tmp) / "valid", identity)
        objects.update(fixture(Path(tmp) / "invalid", identity, invalid=True))
        objects.update(boundary_fixture(Path(tmp) / "boundary"))
        objects.update(tied_fixture(Path(tmp) / "tied"))
        with origins(objects) as (endpoint, calls), cluster(args.bindir, args.module, 4) as sql:
            check(sql, endpoint, calls, identity)
            check_boundary(sql, endpoint, calls)
            check_tied_histogram(sql, calls)


if __name__ == "__main__":
    main()
