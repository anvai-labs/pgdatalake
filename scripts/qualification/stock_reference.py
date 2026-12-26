"""Load the 24 pinned R1 inputs into a fresh schema on stock PostgreSQL 19."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

FIXTURES = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
SOURCE = FIXTURES / "stock-heap-equality-sf10.json"


def expected_tables(raw):
    record = json.loads(raw)
    pins = record["sf10_snapshot_ids_before"]
    counts = record["native_row_counts"]["sf10"]
    if len(pins) != 24 or pins.keys() != counts.keys():
        raise ValueError("incomplete SF10 input list")
    return {name: (pin, counts[name]) for name, pin in pins.items()}


def identity(table):
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ValueError("missing current snapshot")
    # PyIceberg can project an explicit snapshot using its historical
    # fields. Equal names and types cannot distinguish a replaced field.
    if snapshot.schema_id is None or snapshot.schema_id != table.schema().schema_id:
        raise ValueError("missing or mismatched snapshot schema")
    return dict(snapshot_schema_id=snapshot.schema_id,
                uuid=str(table.metadata.table_uuid), snapshot_id=str(snapshot.snapshot_id),
                schema_id=table.schema().schema_id,
                metadata_location_sha256=sha256(table.metadata_location.encode()).hexdigest())


# The stock fixture declares these four Iceberg strings with SQL widths.
WIDTHS = {"sm_type": 30, "sm_code": 10, "sm_carrier": 30, "sm_contract": 20}


def pg_type(name, field):
    from pyiceberg import types

    kind = field.field_type
    if name == "ship_mode" and field.name in WIDTHS:
        if not isinstance(kind, types.StringType):
            raise ValueError("expected ship_mode string")
        return f"character varying({WIDTHS[field.name]})"
    if isinstance(kind, types.DecimalType):
        return f"numeric({kind.precision},{kind.scale})"
    return {types.LongType: "bigint", types.IntegerType: "integer",
            types.StringType: "text", types.DateType: "date"}[type(kind)]


def copy_table(cur, name, table, pin):
    import pyarrow as pa
    import pyarrow.csv as csv
    from psycopg import sql

    target = sql.Identifier("r1_native", name)
    columns = [(field.name, pg_type(name, field)) for field in table.schema().fields]
    defs = sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(key), sql.SQL(kind))
                              for key, kind in columns)
    cur.execute(sql.SQL("CREATE TABLE {} ({})").format(target, defs))
    scan = table.scan(snapshot_id=int(pin))
    options = csv.WriteOptions(include_header=False, quoting_style="all_valid")
    with cur.copy(sql.SQL("COPY {} FROM STDIN (FORMAT csv, ENCODING 'UTF8')").format(target)) as stream:
        for batch in scan.to_arrow_batch_reader():
            if batch.schema.names != [key for key, _ in columns]:
                raise ValueError(f"{name}: unexpected column order")
            buf = pa.BufferOutputStream()
            csv.write_csv(batch, buf, write_options=options)
            stream.write(memoryview(buf.getvalue()))
    cur.execute("SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
                "WHERE attrelid = %s::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
                (target.as_string(cur),))
    if cur.fetchall() != columns:
        raise ValueError(f"{name}: unexpected PostgreSQL columns")
    cur.execute(sql.SQL("ANALYZE {}").format(target))
    cur.execute(sql.SQL("SELECT count(*) FROM {}").format(target))
    return cur.fetchone()[0], columns


def build(catalog, namespace, db, expected):
    """Use fresh catalog loads at each boundary and explicit pins for every scan."""
    if db.info.server_version // 10000 != 19:
        raise ValueError("requires PostgreSQL 19")
    tables = {name: catalog.load_table((namespace, name)) for name in expected}
    before = {name: identity(table) for name, table in tables.items()}
    for name, (pin, _) in expected.items():
        if not re.fullmatch("[1-9][0-9]*", pin) or before[name]["snapshot_id"] != pin:
            raise ValueError(f"{name}: unexpected snapshot")
    rows, columns = {}, {}
    with db.transaction(), db.cursor() as cur:
        cur.execute("SET LOCAL search_path = pg_catalog")
        cur.execute("SET LOCAL DateStyle = 'ISO, YMD'")
        cur.execute("CREATE SCHEMA r1_native")
        for name, (pin, count) in expected.items():
            rows[name], columns[name] = copy_table(cur, name, tables[name], pin)
            if rows[name] != count:
                raise ValueError(f"{name}: unexpected row count")
        after = {name: identity(catalog.load_table((namespace, name))) for name in expected}
        if before != after:
            raise ValueError("catalog binding changed during load")
    return dict(before=before, after=after, rows=rows, columns=columns)


def main():
    import psycopg
    import pyarrow
    import pyiceberg
    from pyiceberg.catalog import load_catalog

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", help="configured PyIceberg catalog name")
    parser.add_argument("namespace", help="single Iceberg namespace component")
    args = parser.parse_args()
    raw = SOURCE.read_bytes()
    expected = expected_tables(raw)
    with psycopg.connect(autocommit=True) as db:
        result = build(load_catalog(args.catalog), args.namespace, db, expected)
        result.update(postgres=db.info.server_version, pyarrow=pyarrow.__version__,
                      pyiceberg=pyiceberg.__version__, psycopg=psycopg.__version__,
                      source_sha256=sha256(raw).hexdigest())
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    # Avoid emitting connection strings or row contents on failure.
    import logging
    logging.disable(logging.CRITICAL)
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"Reference load failed ({type(exc).__name__})") from None
