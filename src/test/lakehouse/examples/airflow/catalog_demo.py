"""Workers for the single-host Airflow catalog example. Importing this module does no I/O."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile

from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

PUBLISHED = "file:///published/orders"
ALIAS = "orders"
RUN = "published-orders-demo"


def host_root():
    return Path(os.environ["PGDATALAKE_DEMO_ROOT"])


def enrollment():
    return Enrollment(**json.loads((host_root() / "enrollment.json").read_bytes()))


def read_local(on_batch):
    root = host_root()
    run = RecordedRun(RUN, ALIAS, (root / "request.json").read_bytes(), (root / "record.json").read_bytes())
    metadata = json.loads((root / "metadata.json").read_bytes())

    def grant():
        value = (root / "grant").read_text()
        return int(value) if value else None

    scan_local(enrollment(), run, directory=root / "orders", published_root=PUBLISHED,
               metadata_uri=metadata["uri"], metadata_sha256=metadata["sha256"],
               authorize=grant, on_batch=on_batch)


def scores(batch):
    import pyarrow as pa

    field = batch.schema.field(0)
    if len(batch.schema) != 1 or field.type != pa.int64() or not field.nullable or field.metadata[b"PARQUET:field_id"] != b"7":
        raise ValueError("expected nullable Iceberg long field 7")
    return batch.column(0).to_pylist()


def receipt(values):
    ordered = sorted(values, key=lambda x: (x is None, x or 0))
    if ordered != [10, 12, 20, 20, 30, None]:
        raise ValueError(f"unexpected score rows {ordered!r}")
    pin = json.loads((host_root() / "request.json").read_bytes())["inputs"][ALIAS]["snapshot_id"]
    return {"snapshot_id": pin, "field_id": 7, "rows": len(ordered),
            "row_sha256": hashlib.sha256(json.dumps(ordered).encode()).hexdigest()}


def python_read():
    values = []
    read_local(lambda batch: values.extend(scores(batch)))
    return receipt(values)


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def offline_sql():
    # Only the installing host chooses the command. The SQL role gets SELECT alone.
    args = [sys.executable, str(Path(__file__).resolve()), "stream"]
    return [
        "CREATE EXTENSION file_fdw",
        "CREATE SERVER embedded FOREIGN DATA WRAPPER file_fdw",
        "CREATE FOREIGN TABLE orders(score bigint) SERVER embedded OPTIONS "
        f"(program {literal(shlex.join(args))}, format 'text')",
    ]


def lakekeeper_sql():
    binding = json.loads((host_root() / "lakekeeper.json").read_bytes())
    # This separate catalog copy is registered by the fixture publisher. Use its
    # independent enrollment and the exact logical snapshot from the supervisor.
    intent = json.loads((host_root() / "request.json").read_bytes())["inputs"][ALIAS]
    if (binding["table_uuid"], binding["snapshot_id"]) != (intent["table_uuid"], intent["snapshot_id"]):
        raise ValueError("catalog enrollment differs from the requested identity")
    return [
        "CREATE EXTENSION lakehouse",
        "CREATE SERVER enrolled FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS "
        f"(endpoint {literal(binding['endpoint'])}, catalog_prefix {literal(binding['prefix'])}, "
        f"warehouse 'smoke', storage_root {literal(binding['root'])}, "
        f"expected_table_uuid {literal(binding['table_uuid'])}, "
        "s3_endpoint 'http://127.0.0.1:9000', s3_region 'us-east-1')",
        "CREATE USER MAPPING FOR reader SERVER enrolled OPTIONS "
        "(s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password')",
        "CREATE FOREIGN TABLE orders(score bigint) SERVER enrolled OPTIONS "
        f"(table {literal(binding['namespace'] + '.events')}, snapshot_id {literal(intent['snapshot_id'])})",
    ]


def postgres_read(profile="local"):
    bindir = Path(os.environ["PG_BINDIR"]).resolve(strict=True)
    ddl = {"local": offline_sql, "lakekeeper": lakekeeper_sql}[profile]()
    statements = [
        "SET standard_conforming_strings TO on", "BEGIN", "CREATE ROLE reader", *ddl,
        "GRANT SELECT ON orders TO reader", "SET LOCAL ROLE reader",
        "COPY (SELECT 'DEMO_ROWS=' || json_agg(score ORDER BY score)::text FROM orders) TO STDOUT",
        "COMMIT",
    ]
    with tempfile.TemporaryDirectory(prefix="airflow-pg-") as data:
        subprocess.run([bindir / "initdb", "-D", data, "--no-sync", "--no-locale", "-U", "demo",
                        "--auth=reject"], capture_output=True, check=True, timeout=60)
        result = subprocess.run([bindir / "postgres", "--single", "-D", data, "postgres"],
                                input=";\n".join(statements) + ";\n", capture_output=True,
                                text=True, timeout=90, env=dict(os.environ, LC_ALL="C"))
    # The standalone backend can exit zero after a SQL error.
    if result.returncode or re.search(r"\b(?:ERROR|FATAL|PANIC):", result.stderr):
        raise RuntimeError(result.stderr)
    rows = re.findall(r"DEMO_ROWS=(\[[^\n]*\])", result.stdout)
    if len(rows) != 1:
        raise RuntimeError("missing PostgreSQL result")
    return receipt(json.loads(rows[0]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["stream"])
    parser.parse_args()

    def write_batch(batch):
        for score in scores(batch):
            print(r"\N" if score is None else score)

    read_local(write_batch)
