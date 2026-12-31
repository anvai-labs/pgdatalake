"""Pinned SF10 projections for the local Parquet descriptor study."""

import hashlib
import json
from unittest.mock import patch
from uuid import UUID, uuid5


PINS = {
    "sales_ship_date": "b60d4778aa06c8bf8814ef99aaa519e41e3ee9f27e039ceb0287edcc9b2c3be7",
    "returns_disjunction": "cdcfe30eefe0cbaeb91dbde69eeca6c6d926b7adbd1451286013fd92df71c06a",
}
WORKLOADS = tuple(PINS)
ROW_COUNTS = {"sales_ship_date": 1354, "returns_disjunction": 1230}
COLUMNS = {
    "sales_ship_date": ["ws_ship_date_sk", "ws_order_number", "ws_warehouse_sk",
                        "ws_ship_addr_sk", "ws_web_site_sk"],
    "returns_disjunction": ["wr_order_number"],
}


def query_rows(layout, rows):
    """Evaluate the SQL projection on the original input before sorting or striping."""
    if layout == "sales_ship_date":
        query = ("SELECT ws_order_number, ws_warehouse_sk, ws_ship_addr_sk, ws_web_site_sk "
                 "FROM events WHERE ws_ship_date_sk BETWEEN 2451927 AND 2451932")
        return query, [row[1:] for row in rows if row[0] is not None and 2451927 <= row[0] <= 2451932]
    if layout == "returns_disjunction":
        query = ("SELECT wr_order_number FROM events WHERE wr_order_number BETWEEN 50000 AND 50511 "
                 "OR wr_order_number BETWEEN 150000 AND 150511")
        return query, [(n,) for (n,) in rows
                       if n is not None and (50000 <= n <= 50511 or 150000 <= n <= 150511)]
    raise ValueError(f"unknown SF10 descriptor workload {layout}")


def prepare(source, directory, layout, embedded, root):
    """Build eight indexed files from the pinned web_sales or sibling web_returns extract."""
    columns = COLUMNS[layout]
    if layout == "returns_disjunction":
        source = source.absolute().parents[1] / "web_returns/data.parquet"
    payload = source.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    if digest != PINS[layout]:
        raise ValueError(f"expected the pinned SF10 extract for {layout}")

    import pyarrow as pa
    import pyarrow.parquet as pq

    # Decode the same bytes we checked. Keep each nullable field with its order.
    batch = next(pq.ParquetFile(pa.BufferReader(payload)).iter_batches(262144, columns=columns))
    assert batch.num_rows == 262144 and batch.schema.names == columns
    assert all(field.type == pa.int64() for field in batch.schema)
    rows = list(zip(*(column.to_pylist() for column in batch.columns)))
    query, expected = query_rows(layout, rows)
    assert len(expected) == ROW_COUNTS[layout]

    # Overlap file bounds but preserve sorted pages within each file, NULLs last.
    rows.sort(key=lambda row: (row[0] is None, row[0]))
    table = json.loads(embedded.VECTOR_PATH.read_text())["table"]
    table["table_uuid"] = str(uuid5(UUID(table["table_uuid"]), layout))
    schema = [dict(id=i, name=name, type="long", required=False)
              for i, name in enumerate(columns, 1)]
    files = [dict(id=f"part-{i}.parquet", physical_fields=schema, data_sequence_number=4,
                  rows=rows[i::8], row_group_size=8192) for i in range(8)]
    vector = dict(table=table, schema=schema, data_files=files, position_deletes=[], equality_deletes=[])
    write = pq.write_table

    def indexed(*args, **kwargs):
        write(*args, **kwargs, use_dictionary=False, write_batch_size=512,
              data_page_size=4096, write_page_index=True)

    with patch.object(pq, "write_table", indexed):
        pointer = embedded.materialize(vector, directory, root)
    objects = {root.removeprefix("s3:/") + "/" + str(path.relative_to(directory)): path.read_bytes()
               for path in directory.rglob("*") if path.is_file()}
    metadata = json.dumps({"metadata-location": root + "/" + str(pointer.relative_to(directory))}).encode()
    ddl = ", ".join(f"{name} bigint" for name in columns)
    return metadata, objects, query, expected, table["snapshot_id"], ddl, digest
