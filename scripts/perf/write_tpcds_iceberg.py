"""Write TPC-DS parquet directories as Iceberg tables into a REST-catalog
warehouse, following the protocol of scripts/perf/write_tpch_iceberg.py:
pyiceberg, an Iceberg schema derived from the parquet schema, no
partitioning.

A table is written in ONE commit, from all of its parquet files, so it has
one snapshot however many data files. pyiceberg bin-packs the rows into data
files of at most TPCDS_TARGET_FILE_BYTES of in-memory rows, each written as
one row group with ZSTD. The target decides the pruning granularity: a date
range is pruned at the file, then the row group, so smaller files mean fewer
rows read for a narrow range and more requests for a wide one. The tables of
the original load have 260,000 to 500,000 rows per file (SF10 `store_sales`
393,216; SF1 `inventory` 500,000). The default target gives `inventory` about
524,000 rows per file (32 in-memory bytes each, measured). State the target
with the receipt.

This never drops anything implicitly: a table that already exists is
refused unless REPLACE=1, and only the tables named in TPCDS_TABLES are
written. The row count is read back through the catalog before the script
reports a table as written.

Environment (all required unless shown):
  TPCDS_SRC               directory holding <table>/*.parquet
  TPCDS_TABLES            comma-separated table names to write
  TPCDS_NS                target namespace
  LK_URI                  REST catalog URI
  LK_WAREHOUSE            warehouse name (default smoke)
  S3_ENDPOINT             object-store endpoint, host[:port] or URL
  S3_ACCESS_KEY_ID
  S3_SECRET_ACCESS_KEY
  S3_REGION               (default us-east-1)
  TPCDS_TARGET_FILE_BYTES data-file target (default 16777216)
  REPLACE                 1 to drop and recreate an existing table

Needs pyiceberg and pyarrow; they are not dependencies of the repository.
"""
import json
import os
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.types import (BooleanType, DateType, DecimalType, DoubleType,
                             FloatType, IntegerType, LongType, NestedField,
                             StringType, TimeType, TimestampType,
                             TimestamptzType)

REQUIRED = ("TPCDS_SRC", "TPCDS_TABLES", "TPCDS_NS", "LK_URI",
            "S3_ENDPOINT", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY")
DEFAULT_TARGET_FILE_BYTES = 16 * 1024 * 1024


def need(name, default=None):
    value = os.environ.get(name, default)
    if value is None:
        raise SystemExit(f"{name} is required")
    return value


def arrow_to_iceberg(field):
    t = field.type
    if pa.types.is_boolean(t):
        return BooleanType()
    if pa.types.is_int32(t):
        return IntegerType()
    if pa.types.is_int64(t):
        return LongType()
    if pa.types.is_float32(t):
        return FloatType()
    if pa.types.is_float64(t):
        return DoubleType()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return StringType()
    if pa.types.is_date(t):
        return DateType()
    if pa.types.is_time(t):
        return TimeType()
    if pa.types.is_decimal(t):
        return DecimalType(t.precision, t.scale)
    if pa.types.is_timestamp(t):
        return TimestamptzType() if t.tz else TimestampType()
    raise SystemExit(f"unsupported arrow type for {field.name}: {t}")


def point_io_at(table, endpoint):
    """Lakekeeper's per-table config names the object store by its
    Docker-internal hostname (s3.endpoint = http://s3:9000), so a client on
    another host must repoint the table's I/O. This changes the client's I/O
    properties only; the table's stored properties are untouched."""
    props = getattr(table.io, "properties", None)
    if props is None:
        raise SystemExit("this pyiceberg version does not expose io.properties")
    for key in list(props):
        if key.startswith(("s3.signer", "signer.")):
            del props[key]
    props["s3.endpoint"] = endpoint
    props["s3.path-style-access"] = "true"
    props["s3.remote-signing-enabled"] = "false"


def read_all(directory):
    """Every parquet file of one table as one arrow table."""
    files = sorted(directory.glob("*.parquet"))
    if not files:
        raise SystemExit(f"no parquet files under {directory}")
    return pa.concat_tables([pq.read_table(path) for path in files])


def main():
    missing = [name for name in REQUIRED if not os.environ.get(name)]
    if missing:
        raise SystemExit("missing environment: " + ", ".join(missing))
    src = Path(need("TPCDS_SRC"))
    tables = [t.strip() for t in need("TPCDS_TABLES").split(",") if t.strip()]
    namespace = need("TPCDS_NS")
    warehouse = need("LK_WAREHOUSE", "smoke")
    endpoint = need("S3_ENDPOINT")
    if "://" not in endpoint:
        endpoint = f"http://{endpoint}"
    target = int(need("TPCDS_TARGET_FILE_BYTES", DEFAULT_TARGET_FILE_BYTES))
    replace = os.environ.get("REPLACE", "0") == "1"

    catalog = load_catalog(
        "tpcds", type="rest", uri=need("LK_URI"), warehouse=warehouse,
        **{"s3.endpoint": endpoint,
           "s3.access-key-id": need("S3_ACCESS_KEY_ID"),
           "s3.secret-access-key": need("S3_SECRET_ACCESS_KEY"),
           "s3.region": need("S3_REGION", "us-east-1"),
           "s3.path-style-access": "true"})

    try:
        catalog.create_namespace(namespace)
        print(f"created namespace {namespace}", flush=True)
    except Exception:                                      # noqa: BLE001 - it exists
        pass

    # Every table is checked before any is written, so a refused load leaves
    # nothing half done.
    for table in tables:
        name = f"{namespace}.{table}"
        if (namespace, table) in catalog.list_tables(namespace):
            if not replace:
                raise SystemExit(f"{name} already exists; set REPLACE=1 to recreate it")
            catalog.drop_table(name)
            print(f"dropped existing {name}", flush=True)

    written = {}
    for table in tables:
        name = f"{namespace}.{table}"
        arrow = read_all(src / table)
        fields = [NestedField(i, f.name, arrow_to_iceberg(f), required=not f.nullable)
                  for i, f in enumerate(arrow.schema, start=1)]
        iceberg = catalog.create_table(
            name, schema=Schema(*fields), partition_spec=PartitionSpec(),
            properties={"write.target-file-size-bytes": str(target),
                        "write.target-row-group-size-bytes": str(target)})
        point_io_at(iceberg, endpoint)
        rows = arrow.num_rows
        iceberg.append(arrow)               # one commit: one snapshot
        del arrow
        # read the committed snapshot back through the catalog
        reloaded = catalog.load_table(name)
        point_io_at(reloaded, endpoint)
        metadata = reloaded.metadata
        current = metadata.current_snapshot_id
        snapshot = next((s for s in metadata.snapshots if s.snapshot_id == current), None)
        summary = snapshot.summary if snapshot else {}
        stored = reloaded.scan().to_arrow().num_rows
        if stored != rows:
            raise SystemExit(f"{name}: wrote {rows} rows but read back {stored}")
        if len(metadata.snapshots) != 1:
            raise SystemExit(f"{name}: {len(metadata.snapshots)} snapshots; one commit was expected")
        written[table] = {"rows": rows, "data_files": int(summary.get("total-data-files", 0)),
                          "bytes": int(summary.get("total-files-size", 0)),
                          "snapshot_id": str(current), "target_file_bytes": target}
        print(f"{name}: {rows:,} rows in {written[table]['data_files']} file(s), "
              f"{written[table]['bytes']:,} bytes, one snapshot, read back {stored:,}", flush=True)
    print("WRITTEN " + json.dumps({"namespace": namespace, "tables": written}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
