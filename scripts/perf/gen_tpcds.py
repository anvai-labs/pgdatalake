"""Generate TPC-DS SF=10 tables to <out>/<table>/*.parquet with DuckDB's dsdgen.

Environment:
    TPCDS_OUT     output directory (default /tmp/tpcds)
    TPCDS_TABLES  comma-separated tables to export (default: all 24)
    TPCDS_SF      scale factor (default 10)
    TPCDS_THREADS DuckDB threads (default 16)

The export is the full TPC-DS set of 24 tables. The original export listed 22
and left out `inventory` and `ship_mode`, which ten of the 99 queries need.
The layout is the same for every table: 128 MiB files, 262,144-row groups.

One correction of the generator's types, so a table has one shape at every
scale: dsdgen types three `inventory` keys BIGINT, where TPC-DS declares them
INTEGER and the SF1 tables carry INTEGER. They are cast on export.
(`ship_mode` is not corrected: today's dsdgen emits a later TPC-DS shape of
that table with six columns; the rig keeps the sixteen-column SF1 table, a
dimension that does not change with scale.)

scripts/perf/write_tpcds_iceberg.py loads the result.
"""
import os

TABLES = [
    "call_center", "catalog_page", "catalog_returns", "catalog_sales", "customer",
    "customer_address", "customer_demographics", "date_dim", "household_demographics",
    "income_band", "inventory", "item", "promotion", "reason", "ship_mode", "store",
    "store_returns", "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
    "web_sales", "web_site",
]

# table -> {column: the TPC-DS type}, where dsdgen's type differs from it
CASTS = {
    "inventory": {"inv_date_sk": "INTEGER", "inv_item_sk": "INTEGER",
                  "inv_warehouse_sk": "INTEGER"},
}


def select_sql(table, columns):
    """The export query of one table: every column, in order, with the
    corrected columns cast."""
    casts = CASTS.get(table, {})
    if not casts:
        return f"SELECT * FROM {table}"
    if set(casts) - set(columns):
        raise SystemExit(f"{table}: no such columns to cast: {sorted(set(casts) - set(columns))}")
    projection = ", ".join(f"CAST({column} AS {casts[column]}) AS {column}"
                          if column in casts else column for column in columns)
    return f"SELECT {projection} FROM {table}"


def main():
    import duckdb

    out = os.environ.get("TPCDS_OUT", "/tmp/tpcds")
    wanted = os.environ.get("TPCDS_TABLES", "")
    tables = [t.strip() for t in wanted.split(",") if t.strip()] or TABLES
    unknown = sorted(set(tables) - set(TABLES))
    if unknown:
        raise SystemExit(f"not TPC-DS tables: {unknown}")
    scale = int(os.environ.get("TPCDS_SF", "10"))
    con = duckdb.connect()
    con.execute(f"SET threads TO {int(os.environ.get('TPCDS_THREADS', '16'))}")
    con.execute("INSTALL tpcds; LOAD tpcds;")
    con.execute(f"CALL dsdgen(sf = {scale})")
    os.makedirs(out, exist_ok=True)
    for t in tables:
        d = os.path.join(out, t)
        os.makedirs(d, exist_ok=True)
        n = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        columns = [row[0] for row in con.execute(f"DESCRIBE {t}").fetchall()]
        con.execute(f"COPY ({select_sql(t, columns)}) TO '{d}' "
                    "(FORMAT PARQUET, FILE_SIZE_BYTES 134217728, ROW_GROUP_SIZE 262144)")
        print(f"{t}: {n} rows -> {len(os.listdir(d))} file(s)", flush=True)
    print("done")


if __name__ == "__main__":
    main()
