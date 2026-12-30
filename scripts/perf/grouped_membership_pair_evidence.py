"""Account separately for collecting pin-bound pair statistics and using them in EXPLAIN."""
import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from time import monotonic_ns

from avro.datafile import DataFileReader
from avro.io import DatumReader
import duckdb

from grouped_membership_matrix import CASES, fixture, membership_settings, request_counts, signals_objects

from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, materialize, write_avro


def publish_append(objects, route, directory, row):
    """Publish a child snapshot while retaining the parent's data and delete manifests."""
    response = json.loads(objects[route])
    metadata = response["metadata"]
    parent, = metadata["snapshots"]
    fields = metadata["schemas"][-1]["fields"]
    location = metadata["location"]
    sequence = metadata["last-sequence-number"] + 1
    timestamp = metadata["last-updated-ms"] + 1
    stage = directory / "append"
    materialize({
        "table": dict(table_uuid=metadata["table-uuid"], snapshot_id="502", schema_id=parent["schema-id"],
                      ref="main", format_version=2, partition_spec=[]),
        "schema": fields,
        "data_files": [dict(id="append.parquet", physical_fields=fields, rows=[row], data_sequence_number=sequence)],
        "position_deletes": [], "equality_deletes": [],
    }, stage, location + "/append")
    manifests = []
    for path in (directory / "metadata/snap-501.avro", stage / "metadata/snap-502.avro"):
        with DataFileReader(path.open("rb"), DatumReader()) as reader:
            manifests.extend(reader)
    child_list = directory / "metadata/snap-502.avro"
    write_avro(child_list, MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "502", "parent-snapshot-id": "501", "sequence-number": str(sequence), "format-version": "2",
    }, manifests)
    child = {"snapshot-id": 502, "parent-snapshot-id": 501, "sequence-number": sequence,
             "timestamp-ms": timestamp, "schema-id": parent["schema-id"], "summary": {"operation": "append"},
             "manifest-list": location + "/metadata/snap-502.avro"}
    metadata["snapshots"].append(child)
    metadata["snapshot-log"].append({"timestamp-ms": timestamp, "snapshot-id": 502})
    metadata["metadata-log"] = [{"timestamp-ms": metadata["last-updated-ms"], "metadata-file": response["metadata-location"]}]
    metadata.update({"last-sequence-number": sequence, "current-snapshot-id": 502, "last-updated-ms": timestamp})
    metadata["refs"]["main"]["snapshot-id"] = 502
    prefix = "/" + location.removeprefix("s3://")
    for path in (stage / "data/append.parquet", stage / "metadata/data.avro", child_list):
        objects[f"{prefix}/{path.relative_to(directory)}"] = path.read_bytes()
    response["metadata-location"] = location + "/metadata/v2.metadata.json"
    objects[prefix + "/metadata/v2.metadata.json"] = json.dumps(metadata).encode()
    objects[route] = json.dumps(response).encode()


def run(bindir, module):
    records = []
    truth = {}
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        oracle = stack.enter_context(duckdb.connect())
        objects, ddl = signals_objects(oracle, Path(tmp))
        route = "/v1/local/namespaces/membership/tables/signals"
        identity = json.loads(objects[route])["metadata"]["table-uuid"]
        responses = []
        endpoint, calls = stack.enter_context(fixture.stock.origins(objects, responses=responses))
        sql = stack.enter_context(fixture.admission.cluster(bindir, module, 4))

        sql(f"""CREATE EXTENSION lakehouse; CREATE SCHEMA remote;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}',warehouse 'smoke',s3_endpoint '{endpoint}',
                 storage_root 's3://warehouse/membership/signals',expected_table_uuid '{identity}',
                 catalog_prefix 'local',s3_region 'us-east-1');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture',s3_secret_key 'fixture-secret',token 'fixture-token'); {ddl}""")

        settings = membership_settings(sql)

        def observed(phase, geometry, statement, *, mode="dynamic", enabled=True, error=None):
            mark, body_mark = len(calls), len(responses)
            messages = []
            setup = (settings + f"; SET lakehouse.stats_source={mode}; SET lakehouse.grouped_membership=auto;"
                     f"SET lakehouse.group_estimates={'on' if enabled else 'off'}; SET client_min_messages=debug1; ")
            start = monotonic_ns()
            result = sql(setup + statement, messages=messages, error=error)
            elapsed_ms = round((monotonic_ns() - start) / 1e6, 3)
            record = dict(phase=phase, geometry=geometry, stats_source=mode, group_estimates=enabled,
                          client_elapsed_ms=elapsed_ms, requests=request_counts(calls[mark:], responses[body_mark:]))
            records.append(record)
            if error:
                record["expected_sqlstate"] = error
            if statement.startswith("EXPLAIN (COSTS OFF)"):
                debug = "\n".join(messages)
                counts = re.search(r"paired membership comparisons (\d+), unequal pairs (\d+)", debug)
                producer = re.search(r"CTE producer rows (\d+) vs (\d+),", debug)
                record["pair_counts"] = list(map(int, counts.groups())) if counts else None
                record["producer_rows"] = list(map(int, producer.groups())) if producer else None
                if "Filter: (count(DISTINCT" in result:
                    record["shape"] = "grouped"
                else:
                    assert any("Join Filter:" in line and "<>" in line for line in result.splitlines()), result
                    record["shape"] = "pairs"
                assert not any(record["requests"].values()), record
            return result, record

        def explain(phase, geometry, **kwargs):
            key, value, _ = CASES[geometry]
            return observed(phase, geometry, "EXPLAIN (COSTS OFF) " + fixture.membership(key, value), **kwargs)[1]

        def refresh(geometry, **kwargs):
            key, value, _ = CASES[geometry]
            return observed("refresh", geometry,
                            f"SELECT * FROM lakehouse.refresh_distinct('remote.signals',ARRAY['{key}','{value}'],8)",
                            **kwargs)

        for name, (key, value, expected) in CASES.items():
            comparisons, unequal, groups = oracle.execute(f"""
                SELECT count(*), count(*) FILTER (WHERE a.{value}<>b.{value}),
                       count(DISTINCT a.{key}) FILTER (WHERE a.{value}<>b.{value})
                FROM signals a JOIN signals b ON a.{key}=b.{key}""").fetchone()
            truth[name] = dict(comparisons=comparisons, unequal=unequal, groups=groups, result=expected)
            assert oracle.execute(fixture.membership(key, value)).fetchone() == (expected,)
            assert explain("fresh", name)["pair_counts"] is None
        _, rejected = refresh("hot_mixed", error="55000")
        assert not any(rejected["requests"].values())
        observed("analyze", None, "ANALYZE remote.signals")
        for name in CASES:
            assert explain("analyze_only", name)["pair_counts"] is None
        for name, (key, value, expected) in CASES.items():
            result, maintenance = refresh(name)
            # Both columns report the requested snapshot, one file and 8,192 live rows.
            rows = [line.split("|") for line in result.splitlines()]
            assert [row[0] for row in rows] == [key, value]
            assert all(row[1:4] == ["501", "1", "8192"] for row in rows)
            assert maintenance["requests"]["object_get"] > 0
            for mode in ("dynamic", "recorded"):
                assert explain("refreshed", name, mode=mode, enabled=False)["pair_counts"] is None
                measured = explain("refreshed", name, mode=mode)
                actual = truth[name]
                assert measured["pair_counts"] == [actual["comparisons"], actual["unequal"]], measured
                assert measured["producer_rows"] == [actual["unequal"], actual["groups"]], measured
            for enabled in (False, True):
                result, execution = observed("execute", name, fixture.membership(key, value), enabled=enabled)
                assert int(result) == expected
                execution["result"] = int(result)
                if name == "hot_single":
                    plan, profile = observed("profile", name, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
                                             + fixture.membership(key, value), enabled=enabled)
                    def scans(node):
                        if node["Node Type"] in ("CTE Scan", "Foreign Scan"):
                            yield dict(node=node["Node Type"], alias=node["Alias"],
                                       loops=node["Actual Loops"], rows_per_loop=node["Actual Rows"])
                        for child in node.get("Plans", []):
                            yield from scans(child)
                    profile["scans"] = list(scans(json.loads(plan)[0]["Plan"]))
        assert explain("replaced_pair", "hot_mixed")["pair_counts"] is None
        appended = (8192, 8192, 0, 0, 6)
        publish_append(objects, route, Path(tmp) / "signals", appended)
        oracle.execute("INSERT INTO signals VALUES (?, ?, ?, ?, ?)", appended)
        statement = fixture.membership(*CASES["hot_single"][:2])
        child_result, = oracle.execute(statement).fetchone()
        assert child_result == 669
        sql("ALTER FOREIGN TABLE remote.signals OPTIONS (SET snapshot_id '502')")
        assert explain("different_pin", "hot_single")["pair_counts"] is None
        result, child = observed("execute_child_pin", "hot_single", statement)
        assert int(result) == child_result
        child.update(snapshot_id=502, result=int(result), oracle_result=child_result)
        sql("ALTER FOREIGN TABLE remote.signals OPTIONS (SET snapshot_id '501')")
        assert explain("restored_pin", "hot_single")["pair_counts"] == [
            truth["hot_single"]["comparisons"], truth["hot_single"]["unequal"]]
        result, parent = observed("execute_restored_pin", "hot_single", statement)
        assert int(result) == truth["hot_single"]["result"]
        parent.update(snapshot_id=501, result=int(result), oracle_result=truth["hot_single"]["result"])
        return dict(postgres=sql("SHOW server_version"), extension=sql("SELECT extversion FROM pg_extension WHERE extname='lakehouse'"),
                    module_sha256=hashlib.sha256(module.read_bytes()).hexdigest(), truth=truth, phases=records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--module", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("requires Python assertions")
    receipt = run(args.bindir.resolve(), args.module.resolve(strict=True))
    args.output.write_text(json.dumps(receipt, indent=2) + "\n")
