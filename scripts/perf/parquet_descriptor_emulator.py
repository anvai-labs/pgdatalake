"""Pinned local Glue catalog and S3 objects for the PostgreSQL PM14 fixture."""

import json
import os
import unittest
from collections import Counter
from contextlib import ExitStack, contextmanager
from functools import partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from parquet_descriptor_workloads import COLUMNS, prepare


@contextmanager
def observed_calls(aws):
    """Meter the fixture's SDK replies, excluding headers, object names and credentials."""
    calls = []
    connect = aws.client

    def client(ready, session, service):
        sdk = connect(ready, session, service)

        def record(model, http_response, parsed, **kwargs):
            if parsed["ResponseMetadata"].get("RetryAttempts") != 0:
                raise ValueError("need separate observations for retried calls")
            status = http_response.status_code
            read = service == "s3" and model.name == "GetObject" and status in (200, 206)
            calls.append((service, model.name, status, parsed["ContentLength"] if read else 0))

        sdk.meta.events.register("after-call.*.*", record)
        return sdk

    with patch.object(aws, "client", client):
        yield calls


def stock_diagnostics(sql):
    """Bind the two uninstalled diagnostics only in this disposable stock database."""
    if int(sql("SHOW server_version_num")) // 10000 != 19:
        raise ValueError("stock diagnostics require PostgreSQL 19")
    handler = sql("""
        SELECT p.probin FROM pg_foreign_data_wrapper f
        JOIN pg_proc p ON p.oid = f.fdwhandler
        WHERE f.fdwname = 'lakehouse_fdw'
    """)
    if handler != "$libdir/anvai_lake_fdw":
        raise ValueError("expected the installed stock lakehouse FDW")
    # Other connections must never see the default PUBLIC execute grant.
    ddl = "".join(
        f"""
        CREATE FUNCTION lakehouse.{name}() RETURNS jsonb
        AS '$libdir/anvai_lake_fdw', 'pg_lakehouse_{name}' LANGUAGE C VOLATILE;
        REVOKE ALL ON FUNCTION lakehouse.{name}() FROM PUBLIC;
    """
        for name in ("cache_memory_stats", "request_stats")
    )
    sql(f"BEGIN;{ddl}COMMIT;")


@contextmanager
def installed_fixture(layout, *, observe=False):
    """Isolate one layout's emulator, SDK clients and PostgreSQL server environment."""
    import parquet_descriptor_check as study

    if not __debug__:
        raise ValueError("enable fixture assertions")
    aws = import_module("glue-emulator-read-check")
    binary = Path(os.environ["AWS_EMULATOR_BIN"]).resolve(strict=True)
    bindir = Path(os.environ["PARQUET_FORK_BIN"]).resolve(strict=True)
    if os.getenv("PARQUET_STOCK_19") == "1":
        # Scope the alternate startup to these callers, leaving the study untouched.
        study = SimpleNamespace(**vars(study))
        study.start = partial(study.start, stock_diagnostics=stock_diagnostics)
    with ExitStack() as stack:
        ready, env, work = stack.enter_context(aws.emulator(binary))
        env["AWS_DEFAULT_REGION"] = aws.REGION
        for name in ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE"):
            env.pop(name, None)
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        calls = stack.enter_context(observed_calls(aws)) if observe else None
        table = fixture(ready, work, layout)
        table.calls = calls
        yield study, aws, ready, table, bindir, stack


class Catalog:
    """Adapt the one test table to the FDW's existing REST load route."""

    def __init__(self, glue, account, definition):
        self.glue = glue
        self.account = account
        self.name = definition["Name"]
        self.root = definition["StorageDescriptor"]["Location"]
        self.pointer = definition["Parameters"]["metadata_location"]
        self.lookups = []

    def __call__(self, method, path, headers):
        if method == "GET" and path.split("?")[0] == "/v1/config":
            return 200, [("Content-Length", "2")], b"{}"
        if method != "GET" or path != "/v1/namespaces/ns/tables/events":
            return 404, [], b""
        table = self.glue.get_table(CatalogId=self.account, DatabaseName="ns", Name=self.name)["Table"]
        properties = table.get("Parameters", {})
        pointer = properties.get("metadata_location")
        if (
            table.get("Name") != self.name
            or table.get("TableType") != "EXTERNAL_TABLE"
            or "TargetTable" in table
            or table.get("StorageDescriptor", {}).get("Location") != self.root
            or properties.get("table_type") != "ICEBERG"
            or pointer != self.pointer
        ):
            return 404, [], b""
        self.lookups.append(pointer)
        data = json.dumps({"metadata-location": pointer}).encode()
        return 200, [("Content-Length", str(len(data)))], data


def fixture(ready, work, layout):
    """Create one database, table and bucket on an empty emulator."""
    # Import the runner only on the installed path. It locates the shared fixtures.
    import parquet_descriptor_check as study

    aws = import_module("glue-emulator-read-check")
    account, _, _, admin, s3, glue = aws.clients(ready)
    root = f"{study.ROOT}/{layout}"
    source = Path(os.environ["SF10_ROOT"]) / "web_sales/data.parquet"
    metadata, objects, query, expected, pin, columns, digest = prepare(
        source, work / layout, layout, study.embedded, root
    )
    paths = {p for p in objects if "/data/part-" in p and p.endswith(".parquet")}
    if len(paths) != 8:
        raise ValueError("expected eight snapshot files")
    bucket = "warehouse"
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": aws.REGION})
    glue.create_database(CatalogId=account, DatabaseInput={"Name": "ns"})

    def upload(path, payload):
        if path not in objects or not path.startswith(f"/{bucket}/"):
            raise ValueError("unknown fixture object")
        return s3.put_object(Bucket=bucket, Key=path.split("/", 2)[2], Body=payload)["ETag"]

    tags = {path: upload(path, payload) for path, payload in objects.items()}
    definition = {
        "Name": layout,
        "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {
            "Location": root,
            "Columns": [{"Name": name, "Type": "bigint"} for name in COLUMNS[layout]],
        },
        "Parameters": {"table_type": "ICEBERG", "metadata_location": json.loads(metadata)["metadata-location"]},
    }
    glue.create_table(CatalogId=account, DatabaseName="ns", TableInput=definition)
    catalog = Catalog(glue, account, definition)
    return SimpleNamespace(
        catalog=catalog,
        admin=admin,
        bucket=bucket,
        s3=s3,
        pin=pin,
        objects=objects,
        target=min(paths),
        paths=paths,
        query=query,
        expected=expected,
        tags=tags,
        columns=columns,
        source_hash=digest,
        lookups=catalog.lookups,
        upload=upload,
    )


def start_readers(study, stack, bindir, table, storage):
    """Start one disposable host for a direct endpoint or a signed relay."""
    endpoint = stack.enter_context(study.fixture.recorder(table.catalog))
    if callable(storage):
        storage = stack.enter_context(study.fixture.recorder(storage))
    host, _ = study.start(stack, bindir, endpoint, storage, table.pin, columns=table.columns)
    return partial(
        study.psycopg.connect, host=host, port=5432, user="postgres", dbname="postgres", autocommit=True, options=""
    )


def map_reader(conn, access, secret, *, role=None):
    """Use disposable credentials without emitting them on mapping failures."""
    import psycopg
    from psycopg import sql

    try:
        keys = sql.Literal(access), sql.Literal(secret)
        if role is None:
            statement = sql.SQL(
                "ALTER USER MAPPING FOR CURRENT_USER SERVER source OPTIONS (SET s3_access_key {}, SET s3_secret_key {})"
            ).format(*keys)
        else:
            statement = sql.SQL(
                "CREATE USER MAPPING FOR {} SERVER source OPTIONS (s3_access_key {}, s3_secret_key {})"
            ).format(sql.Identifier(role), *keys)
        conn.execute(statement)
    except psycopg.Error:
        raise AssertionError("could not configure the emulator reader") from None


REQUIRED = ("AWS_EMULATOR_BIN", "PARQUET_FORK_BIN", "SF10_ROOT")


@unittest.skipUnless(
    all(os.getenv(key) for key in REQUIRED),
    "needs AWS Emulator, installed PostgreSQL and pinned SF10 inputs",
)
class EmulatorCase(unittest.TestCase):
    def scan(self, conn, table):
        from parquet_descriptor_check import BIGINT_OID

        cursor = conn.execute(table.query)
        self.assertEqual([c.type_code for c in cursor.description], [BIGINT_OID] * len(table.expected[0]))
        self.assertEqual(Counter(cursor.fetchall()), Counter(table.expected))
        return self.stats(conn)

    def failed_scan(self, conn, table, fault, state):
        import psycopg

        with self.assertRaises(psycopg.Error, msg=fault) as raised:
            conn.execute(table.query).fetchall()
        self.assertEqual(raised.exception.sqlstate, state, fault)
        return self.stats(conn)

    def stats(self, conn):
        report = conn.execute("SELECT lakehouse.cache_memory_stats()").fetchone()[0]
        self.assertEqual(report["parquet_retention"]["pinned"], 0)
        return report["parquet_metadata"], report["parquet_retention"]


class ObjectBridge:
    """Relay ranges through boto3 and optionally mutate on a warm conditional probe."""

    def __init__(self, table):
        self.table = table
        self.phase = None
        self.fault = None
        self.reads = []
        self.failures = []
        self.pending = set()

    def check_complete(self):
        if self.pending:
            raise ValueError("incomplete request at the signed relay")

    def read_body(self, path, reply, body):
        return body.read()

    def __call__(self, method, path, headers):
        # Leave a marker on exceptions. The HTTP handler and the test
        # thread see different errors when a request disconnects.
        token = object()
        self.pending.add(token)
        reply = self.relay(method, path, headers)
        self.pending.remove(token)
        return reply

    def relay(self, method, path, headers):
        from botocore.exceptions import ClientError

        table = self.table
        if method != "GET" or path not in table.objects:
            return 404, [], b""
        key = path.split("/", 2)[2]
        options = {
            option: headers[field]
            for option, field in (("Range", "Range"), ("IfMatch", "If-Match"))
            if headers.get(field)
        }
        request = (self.phase, path, options.get("Range"), options.get("IfMatch"))
        if self.fault and path == table.target and options.get("Range") == "bytes=0-0":
            assert options["IfMatch"] == table.tags[path]
            if self.fault == "loss":
                table.s3.delete_object(Bucket=table.bucket, Key=key)
            else:
                original = table.objects[path]
                changed = original[:-1] + bytes([original[-1] ^ 1])
                tag = table.upload(path, changed)
                assert tag != table.tags[path]
            self.fault = None
        try:
            reply = table.s3.get_object(Bucket=table.bucket, Key=key, **options)
        except ClientError as exc:
            status = exc.response["ResponseMetadata"]["HTTPStatusCode"]
            self.failures.append((path, status))
            self.reads.append((*request, status, 0))
            return status, [("Content-Length", "0")], b""
        with reply["Body"] as body:
            data = self.read_body(path, reply, body)
        assert reply["ETag"] == table.tags[path]
        status = reply["ResponseMetadata"]["HTTPStatusCode"]
        self.reads.append((*request, status, len(data)))
        fields = [("ETag", reply["ETag"]), ("Content-Length", str(reply["ContentLength"]))]
        if "ContentRange" in reply:
            fields.append(("Content-Range", reply["ContentRange"]))
        return status, fields, data


# Run this same subset on both installations. The wider descriptor suite
# includes fork-only tests and allows missing prerequisites during discovery.
INSTALLED_CASES = (
    "test_parquet_descriptor_emulator.EmulatorReaderTest",
    "test_parquet_descriptor_providers.ProviderTest",
    "test_parquet_descriptor_writers.ConditionalWriterTest",
    "test_parquet_descriptor_cancel.CancelTest",
    "test_parquet_descriptor_isolation.IsolationTest",
)


if __name__ == "__main__":
    missing = [key for key in REQUIRED if not os.getenv(key)]
    if missing:
        raise SystemExit("Missing " + ", ".join(missing))
    if os.getenv("PARQUET_STOCK_19", "0") not in ("0", "1"):
        raise SystemExit("PARQUET_STOCK_19 must be 0 or 1")
    suite = unittest.TestLoader().loadTestsFromNames(INSTALLED_CASES)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful() or result.skipped or result.testsRun != 6:
        raise SystemExit("Incomplete emulator qualification")
