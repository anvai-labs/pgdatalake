"""Read the shared Iceberg v2 fixture using native Glue and S3 on AWS Emulator."""
from collections import Counter
import configparser
from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

REGION = "us-west-2"
BUCKET = "mvp-warehouse"
ROOT = f"s3://{BUCKET}/orders"


def local_endpoint(ready):
    endpoint = ready["endpoint_url"]
    route = urlsplit(endpoint)
    if (route.scheme != "https" or route.hostname != "127.0.0.1" or route.username is not None
            or not route.port or route.path not in ("", "/") or route.query or route.fragment):
        raise ValueError("expected a disposable TLS loopback endpoint")
    return endpoint


def client(ready, session, service):
    from botocore.config import Config

    return session.client(service, endpoint_url=local_endpoint(ready), verify=ready["ca_file"],
                          config=Config(inject_host_prefix=False, proxies={}, s3={"addressing_style": "path"},
                                        retries={"total_max_attempts": 1}))


def clients(ready):
    import boto3

    local_endpoint(ready)
    credentials = configparser.ConfigParser()
    credentials.read(Path(ready["config_file"]).with_name("emulator_credentials"))
    key, secret = (credentials["default"][name] for name in ("aws_access_key_id", "aws_secret_access_key"))
    if not key.startswith("EMULATOR"):
        raise ValueError("expected emulator-issued credentials")
    session = boto3.Session(aws_access_key_id=key, aws_secret_access_key=secret, region_name=REGION)

    account = client(ready, session, "sts").get_caller_identity()["Account"]
    assert account == "000000000000"
    return account, key, secret, session, client(ready, session, "s3"), client(ready, session, "glue")


def reader_identity(ready, admin, name="fixture-reader"):
    """Create a reader whose inline policy can change without rotating its key."""
    import boto3

    iam = client(ready, admin, "iam")
    user = iam.create_user(UserName=name)["User"]
    keys = iam.create_access_key(UserName=name)["AccessKey"]
    access, secret = keys["AccessKeyId"], keys["SecretAccessKey"]
    reader = boto3.Session(aws_access_key_id=access, aws_secret_access_key=secret, region_name=REGION)
    identity = client(ready, reader, "sts").get_caller_identity()
    assert identity["Arn"] == user["Arn"]

    def set_policy(statements):
        policy = {"Version": "2012-10-17", "Statement": statements}
        iam.put_user_policy(UserName=name, PolicyName="reader", PolicyDocument=json.dumps(policy))

    return access, secret, set_policy


def publish_fixture(s3, glue, account, vector, directory, name):
    from embedded_reader_fixture import materialize

    root = f"s3://{BUCKET}/{name}"
    metadata = materialize(vector, directory, root)
    for obj in directory.rglob("*"):
        if obj.is_file():
            s3.put_object(Bucket=BUCKET, Key=f"{name}/" + obj.relative_to(directory).as_posix(),
                          Body=obj.read_bytes())
    pointer = f"{root}/{metadata.relative_to(directory).as_posix()}"
    manifest = json.loads(metadata.read_bytes())["snapshots"][0]["manifest-list"]
    evidence = sha256((directory / manifest.removeprefix(root + "/")).read_bytes()).hexdigest()
    definition = {"Name": name, "TableType": "EXTERNAL_TABLE",
                  "StorageDescriptor": {"Location": root, "Columns": [{"Name": "score", "Type": "bigint"}]},
                  "Parameters": {"table_type": "ICEBERG", "metadata_location": pointer}}
    glue.create_table(CatalogId=account, DatabaseName="sales", TableInput=definition)
    return definition, evidence


def glue_rows(vector, host, witness, options):
    from embedded_reader_fixture import check_installed_rows
    from pgdatalake_embedded import RecordedRun
    from pgdatalake_embedded.glue import scan_glue

    pin = vector["table"]

    def scan(run_id, fields, consume, owner):
        run = RecordedRun.exact(host, run_id=run_id, alias="orders", source="catalog",
                                snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                                field_ids=fields, witness_kind="manifest_list_sha256", witness=witness)
        return scan_glue(host, run, **options, authorize=lambda: 1,
                         on_batch=consume, admission=owner, observe=True)

    return check_installed_rows(vector, scan)


def cancel_inflight(objects, second_file, host, run, options, receipt):
    """Hold a real object request after one delivery. No sleep decides the race."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from unittest import TestCase
    from pgdatalake_embedded import ReaderAdmission, ReadCancellation
    from pgdatalake_embedded.glue import scan_glue
    from validation_origin import revocable_origins

    owner = ReaderAdmission(1, 1, 4096)
    token = ReadCancellation()
    blocked, resume = Event(), Event()
    delivered = []

    def hold(path):
        if path == second_file and not resume.is_set():
            blocked.set()
            if not resume.wait(30):
                raise TimeoutError("test did not release the object response")

    with revocable_origins(objects, delay=hold) as (origin, _, _):
        route = dict(options, storage_endpoint=origin, reader_cache=None, admission=owner)
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(scan_glue, host, run, **route, authorize=lambda: 1,
                               on_batch=lambda batch: delivered.append(batch.num_rows),
                               cancellation=token, observe=True)
            try:
                assert blocked.wait(20), "second file was never requested"
                assert not task.done() and delivered == [3] and owner.active_streams == 1
                token.cancel()
            finally:
                resume.set()
            with TestCase().assertRaisesRegex(RuntimeError, "interrupted"):
                task.result(timeout=20)
        assert delivered == [3]
        assert owner.active_streams == owner.retained_batches == owner.retained_bytes == 0
        retry = []
        report = scan_glue(host, run, **route, authorize=lambda: 1,
                           on_batch=lambda batch: retry.extend(batch.column(0).to_pylist()), observe=True)
        assert Counter(retry) == Counter(receipt["rows"])
        assert report["scan"]["groups"] == {"examined": 2, "pruned": 0}
        assert owner.active_streams == owner.retained_batches == owner.retained_bytes == 0


def exercise(ready, directory, stream_host=None):
    from botocore.exceptions import ClientError
    from botocore.stub import Stubber
    from embedded_reader_fixture import (VECTOR_PATH, alternate_generation, check_recorded_coverage, exact_score_receipt,
                                         materialize, write_parquet)
    from pgdatalake_embedded import Enrollment, ReaderCache, RecordedRun, S3DataValidatorLimits, ValidationGrant
    from pgdatalake_embedded.glue import GlueTable, scan_glue
    from validation_origin import revocable_origins

    from validator_restart import publication, restart_cases
    from release_selection import exercise as release_checks

    from recorded_stream_check import exercise_stream
    from embedded_reader_fixture import check_decode_batches, decode_fixture

    endpoint = ready["endpoint_url"]
    account, key, secret, session, s3, glue = clients(ready)
    s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    vector = json.loads(VECTOR_PATH.read_bytes())
    # Pad a position-deleted value. Keep the projected scores and the other
    # file unchanged so the same pin exercises both sides of the threshold.
    vector["data_files"][0]["rows"][1][0] = "position" * 450
    pin = vector["table"]
    glue.create_database(CatalogId=account, DatabaseInput={"Name": "sales"})
    definition, evidence = publish_fixture(s3, glue, account, vector, directory, "orders")
    table = GlueTable(glue, account, "sales", "orders")
    assert table.describe()["StorageDescriptor"]["Columns"][0]["Type"] == "bigint"
    host = Enrollment("trial", "glue-sales", "emulator-glue-s3", "orders", 1, pin["table_uuid"])

    def assignment(enrollment, witness=evidence):
        return RecordedRun.exact(enrollment, run_id="mvp", alias="orders", source="catalog",
                                 snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"], field_ids=[7],
                                 witness_kind="manifest_list_sha256", witness=witness)

    run = assignment(host)
    options = dict(table=table, published_root=ROOT, storage_endpoint=endpoint, region=REGION,
                   access_key_id=key, secret_access_key=secret)

    def read(permit, on_batch, **kwargs):
        return scan_glue(host, run, **options, authorize=permit, on_batch=on_batch, **kwargs)

    batches = []
    assert read(lambda: 1, batches.append) is None
    receipt = exact_score_receipt(run, batches)

    portable = {pin["snapshot_id"]: glue_rows(vector, host, evidence, options)}
    control = alternate_generation(vector)
    other, witness = publish_fixture(s3, glue, account, control, directory.parent / "control", "control")
    second_host = replace(host, binding_id="control", table_uuid=control["table"]["table_uuid"])
    second_route = dict(options, table=GlueTable(glue, account, "sales", "control"),
                        published_root=other["StorageDescriptor"]["Location"])
    portable[control["table"]["snapshot_id"]] = glue_rows(control, second_host, witness, second_route)

    sample = decode_fixture()
    target, digest = publish_fixture(s3, glue, account, sample, directory.parent / "decode", "decode")
    decode_host = replace(host, binding_id="decode", table_uuid=sample["table"]["table_uuid"])
    route = dict(options, table=GlueTable(glue, account, "sales", "decode"),
                 published_root=target["StorageDescriptor"]["Location"])
    check_decode_batches(sample, decode_host, "catalog", "manifest_list_sha256", digest, scan_glue, **route)

    from unittest.mock import patch
    import pgdatalake_embedded as package

    for owner, expected in ((package.InventoryCache(), (1, 1)),
                            (package.InventoryCache(ttl_ms=0), (0, 0))):
        with patch.object(glue, "get_table", wraps=glue.get_table) as calls:
            for _ in range(2):
                rows = []
                read(lambda: 1, rows.append, inventory_cache=owner)
                assert exact_score_receipt(run, rows) == receipt
            assert calls.call_count == 2
        assert (owner.fills, owner.hits) == expected, (owner.fills, owner.hits)


    # The two-group fixture can pass even if the reader inherits budgeted.
    # Check the actual native configuration on failure, cancellation and retry.
    with patch.object(package._native, "Worker", wraps=package._native.Worker) as workers:
        terminal = exercise_stream(vector, directory.parent / "stream", s3, glue, account,
                                   publish_fixture, options, stream_host)
    assert workers.call_count == len(terminal["python"]) == 3
    for call in workers.call_args_list:
        assert json.loads(call.args[0])["read_preferences"]["window_growth"] == "off"

    options["reader_cache"] = ReaderCache(memory_bytes=1 << 20)
    cold = []
    read(lambda: 1, cold.append)
    assert exact_score_receipt(run, cold) == receipt

    def binding(**limits):
        with patch.object(package._native, "Worker") as worker:
            scan_glue(host, run, **options, authorize=lambda: 1,
                      on_batch=lambda batch: None, **limits)
        return json.loads(worker.call_args.args[0])

    assert "read_preferences" not in binding()
    assert "read_preferences" not in binding(read_preferences=None)
    for mode in ("off", "on", "auto", "budgeted", "bulk"):
        assert binding(read_preferences=package.ReadPreferences(window_growth=mode))["read_preferences"] == {
            "version": 1, "window_growth": mode}
        policy_batches = []
        scan_glue(host, run, **options, authorize=lambda: 1, on_batch=policy_batches.append,
                  read_preferences=package.ReadPreferences(window_growth=mode))
        assert exact_score_receipt(run, policy_batches) == receipt
    release_checks(s3, REGION)
    cases = ["exact_rows", "reopened_with_cache", "signed_release_selection"]
    check_recorded_coverage(read, 1, receipt["rows"])
    cases.append("completed_coverage")
    from pgdatalake_embedded import ReaderAdmission, ReadCancellation
    from unittest import TestCase
    raises = TestCase().assertRaisesRegex
    bulk = []
    owner = ReaderAdmission(1, 4, 4096)
    stop = ReadCancellation()

    def interrupt(batch):
        assert owner.retained_bytes > 0 and owner.active_streams == 1
        with raises(RuntimeError, "stream limit"):
            scan_glue(host, run, **options, authorize=lambda: 1, on_batch=bulk.append,
                      admission=owner)
        stop.cancel()

    with raises(RuntimeError, "interrupted"):
        scan_glue(host, run, **options, authorize=lambda: 1, on_batch=interrupt,
                  admission=owner, cancellation=stop, observe=True)
    assert owner.active_streams == owner.retained_bytes == 0
    retry = []
    scan_glue(host, run, **options, authorize=lambda: 1, on_batch=retry.append, admission=owner)
    assert exact_score_receipt(run, retry) == receipt
    assert owner.active_streams == 0 and owner.retained_batches == len(retry)
    retry.clear()
    assert owner.retained_bytes == owner.retained_batches == 0
    cases.append("shared_admission_and_cancel")
    # Use the same real Glue lookup and pin with an observable loopback
    # object endpoint. A value-only check misses an ignored Python option.
    objects = {f"/{BUCKET}/orders/{p.relative_to(directory).as_posix()}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    large, small = (f"/{BUCKET}/orders/data/{f['id']}" for f in vector["data_files"])
    assert len(objects[large]) > 2048 >= len(objects[small])
    cancel_inflight(objects, small, host, run, options, receipt)
    cases.append("cancel_during_data_request")
    traffic, preconditions, interrupt, probes = [], [], {}, []
    with revocable_origins(objects, traffic=traffic, preconditions=preconditions,
                           interrupt=interrupt, probes=probes) as (origin, _, _):
        restart_cases(__file__, ready, directory, host, run, origin, REGION, objects,
                      (large, small), preconditions, probes, traffic, table, ROOT)
        cases.extend(["validator_restart", "local_winner_race", "dispatch_rollback"])
        default = ReaderCache(memory_bytes=1 << 20, validation_age_shadow=True)
        prefix = ReaderCache(memory_bytes=1 << 20, range_validation_prefix=True)

        def observed_read(cache, enrollment=host, assignment=run, **extra):
            traffic.clear()
            out = []
            route = dict(options, storage_endpoint=origin, reader_cache=cache)
            scan_glue(enrollment, assignment, **route, **extra, authorize=lambda: 1, on_batch=out.append)
            assert exact_score_receipt(run, out) == receipt
            return sorted((p, part, n) for p, part, n in traffic if p in (large, small))

        assert default.validation_max_age == 300
        lease_host = replace(host, validator_limits=S3DataValidatorLimits(2, 4096))
        sidecar = publication(lease_host, run, origin, REGION, objects, (large, small))
        lease_run = replace(run, validator_sha256=sha256(sidecar).digest())
        grant = ValidationGrant(remaining_seconds=300)
        leased = ReaderCache(memory_bytes=1 << 20, validation_max_age=600).with_validation_grant(grant)
        strict = leased.with_validation_max_age(0)
        assert (leased.validation_max_age, strict.validation_max_age) == (600, 0)

        def read_verified(view):
            return observed_read(view, lease_host, lease_run, validator_sidecar=sidecar)

        assert read_verified(leased)
        assert read_verified(leased) == []
        expected_probes = sorted([(large, True, 1), (small, True, 1)])
        assert read_verified(strict) == expected_probes
        grant.revoke()
        assert read_verified(leased) == expected_probes
        active = leased.with_validation_grant(ValidationGrant(300))
        assert read_verified(active) == expected_probes
        assert read_verified(active) == []
        delivered = []
        try:
            scan_glue(lease_host, lease_run,
                      **dict(options, storage_endpoint=origin, reader_cache=active),
                      validator_sidecar=sidecar, authorize=lambda: None if delivered else 1,
                      on_batch=delivered.append)
        except PermissionError:
            assert len(delivered) == 1
        else:
            raise AssertionError("expected live authorization to refuse")
        assert read_verified(active) == expected_probes
        assert read_verified(active) == expected_probes

        study = ReaderCache(memory_bytes=1 << 20, validation_age_shadow=True).with_validation_grant(
            ValidationGrant(300))
        assert read_verified(study)
        for _ in range(2):
            assert read_verified(study) == expected_probes
        stats = study.validation_age_stats()
        assert (stats["probes"], stats["hits_configured"]) == (4, 2), stats
        cases.append("host_validation_max_age")

        observed_read(default)
        observed_read(prefix)
        for cache, size in ((default, 1), (prefix, 2048), (default, 1)):
            assert observed_read(cache) == sorted([(large, True, size), (small, True, 1)])
        stats = default.validation_age_stats()
        assert (stats["probes"], stats["hits_300s"], stats["hits_600s"]) == (4, 2, 2), stats
        assert prefix.validation_age_stats() is None
        interrupt[(large, "bytes=0-2047")] = 1024
        try:
            observed_read(prefix)
        except RuntimeError:
            assert not interrupt
            assert [n for p, _, n in traffic if p == large] == [1024], traffic
        else:
            raise AssertionError("interrupted validation used a stitched body")
        # This check requires independently primed bytes after the error.
        prefix = ReaderCache(memory_bytes=1 << 20, range_validation_prefix=True)
        observed_read(prefix)
        objects[large] = objects[large][:-1] + b"X"
        try:
            observed_read(prefix)
        except RuntimeError:
            assert preconditions == [(large, "bytes=0-2047")], preconditions
        else:
            raise AssertionError("warm prefix ignored same-length replacement")

    options["reader_cache"] = ReaderCache(memory_bytes=1 << 20, range_validation_prefix=True)
    for _ in range(2):
        reopened = []
        read(lambda: 1, reopened.append)
        assert exact_score_receipt(run, reopened) == receipt
    cases.append("explicit_range_validation_prefix")
    revoked = []
    try:
        read(lambda: None if revoked else 1, revoked.append)
    except PermissionError:
        assert len(revoked) == 1
        cases.append("revoked_after_first_batch")
    else:
        raise AssertionError("cache allowed delivery after revocation")

    def refused(label, expected, permit=lambda: 1):
        delivered = []
        try:
            read(permit, delivered.append)
        except expected:
            assert not delivered
            cases.append(label)
        else:
            raise AssertionError(label)

    refused("stale_grant_generation", ValueError, lambda: 2)

    # The routes deliberately share every enrollment field, object, range,
    # pin and manifest. Only the catalog designation changes. Mutate one
    # score at a fixed file length so crossing a namespace fails If-Match.
    file = vector["data_files"][0]
    first = "data/" + file["id"]
    original = (directory / first).read_bytes()
    schema = {field["id"]: field for field in vector["schema"]}
    fields = [schema[field["id"]] | field for field in file["physical_fields"]]

    def publish(score):
        path = directory / "replacement.parquet"
        write_parquet(path, fields, [["keep", score], *file["rows"][1:]])
        body = path.read_bytes()
        assert len(body) == len(original)
        s3.put_object(Bucket=BUCKET, Key="orders/" + first, Body=body)

    observed = {}

    def scores(label, expected, target=table, enrollment=host, witness=evidence):
        out = []
        scan_glue(enrollment, assignment(enrollment, witness), **dict(options, table=target),
                  authorize=lambda: enrollment.generation, on_batch=out.append)
        rows = [value for batch in out for value in batch.column(0).to_pylist()]
        assert rows == [expected, 20, None, 12, 20, 30], rows
        observed[label] = rows[0]

    sibling = replace(table, name="orders_archive")
    other_db = replace(table, database="archive")
    glue.create_database(CatalogId=account, DatabaseInput={"Name": other_db.database})
    for target in (sibling, other_db):
        glue.create_table(CatalogId=account, DatabaseName=target.database,
                          TableInput=dict(definition, Name=target.name))
    publish(13)
    scores("same_object_other_table", 13, sibling)
    publish(14)
    scores("same_object_other_database", 14, other_db)
    # Stub only the alternate Glue catalog ID and endpoint lookups.
    # The signed object reads still reach the same emulator S3 objects.
    alt = session.client("glue", endpoint_url=endpoint + "/alternate", verify=ready["ca_file"])
    for label, score, target in (
        ("stubbed_catalog_id", 15, replace(table, catalog_id="000000000001")),
        ("stubbed_catalog_endpoint", 16, replace(table, client=alt)),
    ):
        publish(score)
        with Stubber(target.client) as stub:
            lookup = dict(CatalogId=target.catalog_id, DatabaseName=target.database, Name=target.name)
            stub.add_response("get_table", {"Table": dict(definition, **lookup)}, lookup)
            scores(label, score, target)
            stub.assert_no_pending_responses()
    publish(17)
    scores("new_grant_generation", 17, enrollment=replace(host, generation=2))

    # Publish another metadata pointer and an independently encoded Avro
    # manifest list at the same numeric pin. A stale witness must fail.
    fresh = materialize(vector, directory.parent / "refreshed", ROOT)
    graph = json.loads(fresh.read_bytes())
    new_list = (fresh.parent / Path(graph["snapshots"][0]["manifest-list"]).name).read_bytes()
    new_evidence = sha256(new_list).hexdigest()
    assert new_evidence != evidence
    graph["snapshots"][0]["manifest-list"] = ROOT + "/metadata/fresh.avro"
    s3.put_object(Bucket=BUCKET, Key="orders/metadata/fresh.avro", Body=new_list)
    s3.put_object(Bucket=BUCKET, Key="orders/metadata/fresh.json", Body=json.dumps(graph).encode())
    refreshed = dict(definition, Parameters=dict(definition["Parameters"], metadata_location=ROOT + "/metadata/fresh.json"))
    glue.update_table(CatalogId=account, DatabaseName="sales", TableInput=refreshed)
    refused("stale_manifest_witness", ValueError)
    publish(18)
    scores("new_manifest_witness", 18, witness=new_evidence)
    glue.update_table(CatalogId=account, DatabaseName="sales", TableInput=definition)
    s3.put_object(Bucket=BUCKET, Key="orders/" + first, Body=original)
    scores("original_route", 10)
    publish(13)
    refused("replaced_cached_object", RuntimeError)
    scores("unaffected_sibling", 13, sibling)
    s3.put_object(Bucket=BUCKET, Key="orders/" + first, Body=original)
    scores("recovered_after_replacement", 10)
    cases.extend(observed)

    # Lose access while GetTable is in flight. The missing object makes any
    # attempted storage read observable via the provider's NotFound error.
    missing = dict(definition, Parameters={"table_type": "ICEBERG", "metadata_location": ROOT + "/missing"})
    glue.update_table(CatalogId=account, DatabaseName="sales", TableInput=missing)
    completed_lookups = []
    def expire_after_lookup(**_kwargs):
        completed_lookups.append(True)
    event = "after-call.glue.GetTable"
    glue.meta.events.register(event, expire_after_lookup)
    try:
        refused("revoked_after_lookup_before_storage", PermissionError,
                lambda: None if completed_lookups else 1)
        assert len(completed_lookups) == 1
    finally:
        glue.meta.events.unregister(event, expire_after_lookup)
    glue.update_table(CatalogId=account, DatabaseName="sales", TableInput=dict(definition, Parameters={}))
    refused("ordinary_external_table", ValueError)
    foreign = dict(definition, Parameters={"table_type": "ICEBERG", "metadata_location": f"s3://{BUCKET}/sibling/missing"})
    glue.update_table(CatalogId=account, DatabaseName="sales", TableInput=foreign)
    refused("foreign_metadata_root", PermissionError)
    glue.delete_table(CatalogId=account, DatabaseName="sales", Name="orders")
    refused("grant_denied_before_lookup", PermissionError, lambda: None)
    try:
        table.describe()
    except ClientError as error:
        assert error.response["Error"]["Code"] == "EntityNotFoundException"
        cases.append("absent_table")
    else:
        raise AssertionError("missing Glue table visible")
    print(json.dumps({**receipt, "terminal_checks": terminal, "portable_rows": portable, "account": account, "region": REGION, "cases": cases,
                      "first_scores": observed, "data_file_bytes": len(original)}))


def iam_contract(ready, admin, glue, bucket, key, expected):
    """Exercise the pinned emulator's policy behavior under a distinct identity."""
    import boto3
    from botocore.exceptions import ClientError

    glue.create_database(DatabaseInput={"Name": "sales"})
    glue.create_table(DatabaseName="sales", TableInput={
        "Name": "orders", "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {"Location": f"s3://{bucket}/", "Columns": [{"Name": "score", "Type": "bigint"}]},
    })
    access, secret, set_policy = reader_identity(ready, admin)
    reader = boto3.Session(aws_access_key_id=access, aws_secret_access_key=secret, region_name=REGION)
    s3 = client(ready, reader, "s3")
    catalog = client(ready, reader, "glue")
    checks = {}
    allow = {"Effect": "Allow", "Action": ["s3:GetObject", "glue:GetTable"], "Resource": "*"}
    deny = {**allow, "Effect": "Deny"}
    for phase, policy, want in (("ungranted", None, 403), ("granted", [allow], 206),
                                ("denied", [allow, deny], 403), ("regranted", [allow], 206)):
        if policy:
            set_policy(policy)
        try:
            reply = s3.get_object(Bucket=bucket, Key=key, Range="bytes=1-5")
        except ClientError as error:
            assert error.response["Error"]["Code"] == "AccessDenied"
            status = error.response["ResponseMetadata"]["HTTPStatusCode"]
        else:
            with reply["Body"] as body:
                assert body.read() == expected[1:6]
            status = reply["ResponseMetadata"]["HTTPStatusCode"]
        assert status == want, (phase, status)
        # 1.0.580 serves GetTable even under explicit denial. Pin this
        # limitation so the fixture cannot certify Glue authorization.
        table = catalog.get_table(DatabaseName="sales", Name="orders")
        assert table["Table"]["StorageDescriptor"]["Location"] == f"s3://{bucket}/"
        glue_status = table["ResponseMetadata"]["HTTPStatusCode"]
        assert glue_status == 200, (phase, glue_status)
        checks[phase] = {"GetObject": status, "GetTable": glue_status}
    print(json.dumps({"case": "aws-emulator-iam", "checks": checks, "glue_enforced": False}), flush=True)


def s3_contract(ready):
    """Qualify the pinned server's byte ranges and conditional mutations."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from botocore.exceptions import ClientError

    _, _, _, admin, s3, glue = clients(ready)
    bucket = "lakehouse-fixture-contract"
    key = "immutable"
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": REGION})

    def precondition_failed(request):
        try:
            request()
        except ClientError as error:
            assert error.response["ResponseMetadata"]["HTTPStatusCode"] == 412, error
        else:
            raise AssertionError("expected S3 to refuse the precondition")

    original = b"Iceberg fixture contract"
    replacement = b"conditional replacement"
    tag = s3.put_object(Bucket=bucket, Key=key, Body=original, IfNoneMatch="*")["ETag"]
    part = s3.get_object(Bucket=bucket, Key=key, Range="bytes=1-5", IfMatch=tag)
    with part["Body"] as body:
        assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
        assert part["ContentRange"] == f"bytes 1-5/{len(original)}"
        assert body.read() == original[1:6]
    precondition_failed(lambda: s3.get_object(Bucket=bucket, Key=key, Range="bytes=1-5",
                                              IfMatch='"stale"'))
    precondition_failed(lambda: s3.put_object(Bucket=bucket, Key=key, Body=replacement,
                                              IfNoneMatch="*"))
    with s3.get_object(Bucket=bucket, Key=key)["Body"] as body:
        assert body.read() == original
    s3.put_object(Bucket=bucket, Key=key, Body=replacement, IfMatch=tag)
    precondition_failed(lambda: s3.put_object(Bucket=bucket, Key=key, Body=original, IfMatch=tag))
    with s3.get_object(Bucket=bucket, Key=key)["Body"] as body:
        assert body.read() == replacement

    barrier = Barrier(2)
    race_key = "conditional-create-race"

    def race(payload):
        barrier.wait(timeout=5)
        try:
            response = s3.put_object(Bucket=bucket, Key=race_key, Body=payload, IfNoneMatch="*")
            return response["ResponseMetadata"]["HTTPStatusCode"], payload
        except ClientError as error:
            return error.response["ResponseMetadata"]["HTTPStatusCode"], payload

    with ThreadPoolExecutor(max_workers=2) as workers:
        writes = sorted(workers.map(race, (b"first candidate", b"second candidate")))
    assert [status for status, _ in writes] == [200, 412], writes
    with s3.get_object(Bucket=bucket, Key=race_key)["Body"] as body:
        assert body.read() == writes[0][1]
    iam_contract(ready, admin, glue, bucket, key, replacement)
    print(json.dumps({"case": "aws-emulator-s3-contract", "range": 206, "stale_read": 412,
                      "duplicate_create": 412, "stale_update": 412, "create_race": [200, 412]}),
          flush=True)


@contextmanager
def emulator(binary):
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        path = work / "emulator.log"
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env.update(AWS_EC2_METADATA_DISABLED="true", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        print(subprocess.check_output([binary, "-v"], env=env, text=True).strip(), flush=True)
        with path.open("w") as log:
            proc = subprocess.Popen([binary, "--port", "0", "--bind", "127.0.0.1", "--telemetry", "off",
                                     "--auth", "on", "--idle-timeout", "120"], env=env, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline and proc.poll() is None:
                for line in path.read_text().splitlines():
                    try:
                        event = json.loads(line)
                    except ValueError:
                        continue
                    ready = event.get("fields", event)
                    if ready.get("message") == "emulator server information":
                        local_endpoint(ready)
                        env.update(AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull)
                        env["SSL_CERT_FILE"] = ready["ca_file"]
                        yield ready, env, work
                        return
                time.sleep(0.2)
            raise RuntimeError("emulator did not become ready")
        finally:
            proc.terminate()
            proc.wait(timeout=15)


def main(binary, *stream_host, s3_only=False):
    with emulator(binary) as (ready, env, work):
        worker = ["--s3-contract-worker"] if s3_only else ["--worker", str(work / "orders"), *stream_host]
        subprocess.run([sys.executable, __file__, *worker], env=env, input=json.dumps(ready), text=True, check=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires Python assertions")
    if sys.argv[1:2] == ["--reopen"]:
        from pgdatalake_embedded.glue import GlueTable
        from validator_restart import reopen

        ready, receipt, origin, request = json.load(sys.stdin)
        account, key, secret, _, _, glue = clients(ready)
        reopen(Path(sys.argv[2]), sys.argv[3], GlueTable(glue, account, "sales", "orders"),
               REGION, ROOT, key, secret, ready["endpoint_url"],
               bytes.fromhex(receipt), origin, bytes.fromhex(request))
    elif sys.argv[1:2] == ["--worker"]:
        exercise(json.load(sys.stdin), Path(sys.argv[2]), *sys.argv[3:])
    elif sys.argv[1:2] == ["--s3-contract-worker"]:
        s3_contract(json.load(sys.stdin))
    elif sys.argv[1:2] == ["--s3-contract"]:
        main(Path(sys.argv[2]).resolve(strict=True), s3_only=True)
    else:
        main(Path(sys.argv[1]).resolve(strict=True), *sys.argv[2:])
