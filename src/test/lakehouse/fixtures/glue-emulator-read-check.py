"""Read the shared Iceberg v2 fixture using native Glue and S3 on AWS Emulator."""
import configparser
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


def exercise(ready, directory):
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
    from embedded_reader_fixture import VECTOR_PATH, exact_score_receipt, materialize
    from pgdatalake_embedded import Enrollment, ReaderCache, RecordedRun
    from pgdatalake_embedded.glue import GlueTable, scan_glue

    endpoint = ready["endpoint_url"]
    route = urlsplit(endpoint)
    if route.scheme != "https" or route.hostname != "127.0.0.1":
        raise ValueError("expected a disposable TLS loopback endpoint")
    credentials = configparser.ConfigParser()
    credentials.read(Path(ready["config_file"]).with_name("emulator_credentials"))
    key, secret = (credentials["default"][name] for name in ("aws_access_key_id", "aws_secret_access_key"))
    if not key.startswith("EMULATOR"):
        raise ValueError("expected emulator-issued credentials")
    session = boto3.Session(aws_access_key_id=key, aws_secret_access_key=secret, region_name=REGION)

    def client(api):
        return session.client(api, endpoint_url=endpoint, verify=ready["ca_file"],
                              config=Config(inject_host_prefix=False, s3={"addressing_style": "path"},
                                            retries={"total_max_attempts": 1}))

    account = client("sts").get_caller_identity()["Account"]
    assert account == "000000000000"
    s3, glue = client("s3"), client("glue")
    s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    vector = json.loads(VECTOR_PATH.read_bytes())
    metadata = materialize(vector, directory, ROOT)
    for obj in directory.rglob("*"):
        if obj.is_file():
            s3.put_object(Bucket=BUCKET, Key="orders/" + obj.relative_to(directory).as_posix(), Body=obj.read_bytes())
    pin = vector["table"]
    pointer = f"{ROOT}/{metadata.relative_to(directory).as_posix()}"
    manifest = json.loads(metadata.read_bytes())["snapshots"][0]["manifest-list"]
    evidence = sha256((directory / manifest.removeprefix(ROOT + "/")).read_bytes()).hexdigest()
    glue.create_database(CatalogId=account, DatabaseInput={"Name": "sales"})
    definition = {"Name": "orders", "TableType": "EXTERNAL_TABLE",
                  "StorageDescriptor": {"Location": ROOT, "Columns": [{"Name": "score", "Type": "bigint"}]},
                  "Parameters": {"table_type": "ICEBERG", "metadata_location": pointer}}
    glue.create_table(CatalogId=account, DatabaseName="sales", TableInput=definition)
    table = GlueTable(glue, account, "sales", "orders")
    assert table.describe()["StorageDescriptor"]["Columns"][0]["Type"] == "bigint"
    host = Enrollment("trial", "glue-sales", "emulator-glue-s3", "orders", 1, pin["table_uuid"])
    run = RecordedRun.exact(host, run_id="mvp", alias="orders", source="catalog", snapshot_id=pin["snapshot_id"],
                            schema_id=pin["schema_id"], field_ids=[7], witness_kind="manifest_list_sha256", witness=evidence)
    options = dict(table=table, published_root=ROOT, storage_endpoint=endpoint, region=REGION,
                   access_key_id=key, secret_access_key=secret)

    def read(permit, on_batch):
        scan_glue(host, run, **options, authorize=permit, on_batch=on_batch)

    batches = []
    read(lambda: 1, batches.append)
    receipt = exact_score_receipt(run, batches)

    options["reader_cache"] = ReaderCache(memory_bytes=1 << 20)
    cold = []
    read(lambda: 1, cold.append)
    assert exact_score_receipt(run, cold) == receipt
    bulk = []
    scan_glue(host, run, **options, authorize=lambda: 1, on_batch=bulk.append,
              read_window_growth="bulk")
    assert exact_score_receipt(run, bulk) == receipt
    cases = ["exact_rows", "reopened_with_cache"]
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

    # Change only the Parquet writer label. The same-length replacement
    # remains readable without a pin but must fail a warm conditional GET.
    first = "data/" + vector["data_files"][0]["id"]
    original = (directory / first).read_bytes()
    changed = original.replace(b"parquet-cpp-arrow", b"parquet-cpp-Arrow")
    assert changed != original
    s3.put_object(Bucket=BUCKET, Key="orders/" + first, Body=changed)
    uncached = []
    scan_glue(host, run, **dict(options, reader_cache=None), authorize=lambda: 1, on_batch=uncached.append)
    assert exact_score_receipt(run, uncached) == receipt
    refused("replaced_cached_object", RuntimeError)
    s3.put_object(Bucket=BUCKET, Key="orders/" + first, Body=original)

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
    print(json.dumps({**receipt, "account": account, "region": REGION, "cases": cases}))


def main(binary):
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        path = work / "emulator.log"
        env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
        env["AWS_EC2_METADATA_DISABLED"] = "true"
        print(subprocess.check_output([binary, "-v"], text=True).strip(), flush=True)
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
                        env["SSL_CERT_FILE"] = ready["ca_file"]
                        subprocess.run([sys.executable, __file__, "--worker", str(work / "orders")], env=env,
                                       input=json.dumps(ready), text=True, check=True)
                        return
                time.sleep(0.2)
            raise RuntimeError("emulator did not become ready")
        finally:
            proc.terminate()
            proc.wait(timeout=15)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires Python assertions")
    if sys.argv[1:2] == ["--worker"]:
        exercise(json.load(sys.stdin), Path(sys.argv[2]))
    else:
        main(Path(sys.argv[1]).resolve(strict=True))
