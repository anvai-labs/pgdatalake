"""Pinned local Glue catalog and S3 objects for the PostgreSQL PM14 fixture."""

import json
import os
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
    ddl = "".join(f"""
        CREATE FUNCTION lakehouse.{name}() RETURNS jsonb
        AS '$libdir/anvai_lake_fdw', 'pg_lakehouse_{name}' LANGUAGE C VOLATILE;
        REVOKE ALL ON FUNCTION lakehouse.{name}() FROM PUBLIC;
    """ for name in ("cache_memory_stats", "request_stats"))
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
