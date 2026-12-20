"""Local correctness control for an approved immutable SF store_sales binding.

Run against trusted local publications only. The caller owns the directory
grant and guarantees immutability of the complete tree for the trial.
"""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
from time import monotonic
from urllib.parse import unquote, urlsplit


COLUMN = "ss_sold_date_sk"


def file_digest(path):
    digest = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def check_pin(pin):
    root = Path(pin["root"]).resolve(strict=True)
    uri = urlsplit(pin["metadata_uri"])
    path = Path(unquote(uri.path))
    if (root.as_uri() != pin["published_root"] or uri.scheme != "file"
            or not path.is_absolute() or path.parent != root / "metadata"
            or path.as_uri() != pin["metadata_uri"] or path.resolve() != path
            or file_digest(path) != pin["metadata_sha256"]):
        raise ValueError("expected exact local metadata and digest")
    doc = json.loads(path.read_bytes())
    if (doc["format-version"] != 2 or doc["location"] != root.as_uri()
            or doc["table-uuid"] != pin["table_uuid"]
            or str(doc["current-snapshot-id"]) != pin["snapshot_id"]
            or doc["current-schema-id"] != pin["schema_id"]):
        raise ValueError("binding disagrees with metadata")
    return path


def summary(counts):
    pairs = sorted((key, n) for key, n in counts.items() if key is not None)
    canonical = json.dumps(["int64", counts.get(None, 0), pairs], separators=(",", ":"))
    return dict(rows=sum(counts.values()), nulls=counts.get(None, 0),
                distinct=len(pairs), digest=sha256(canonical.encode()).hexdigest())


def compare(expected, actual):
    if not expected or expected != actual:
        raise ValueError("empty oracle or unequal projected multiset")


def collect(stream):
    import pyarrow as pa
    import pyarrow.compute as pc

    counts = Counter()

    def receive(batch):
        if batch.num_columns != 1 or batch.column(0).type != pa.int64():
            raise ValueError("expected one signed int64 column")
        for row in pc.value_counts(batch.column(0)).to_pylist():
            counts[row["values"]] += row["counts"]

    stream(receive)
    return counts


def oracle(pin):
    from pyiceberg.table import StaticTable
    from pyiceberg.types import LongType

    table = StaticTable.from_metadata(pin["metadata_uri"])
    field = table.schema().find_field(COLUMN)
    if not isinstance(field.field_type, LongType) or field.required:
        raise ValueError("expected a nullable Iceberg long")
    scan = table.scan(snapshot_id=int(pin["snapshot_id"]), selected_fields=(COLUMN,))

    def stream(receive):
        with scan.to_arrow_batch_reader() as batches:
            for batch in batches:
                receive(batch)

    return field.field_id, collect(stream)


def embedded(pin, field_id, sink=collect, *, decode_batch_rows=None):
    from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

    host = Enrollment("local-test", "publisher", "local", "store_sales", 1, pin["table_uuid"])
    run = RecordedRun.exact(host, run_id="projection", alias="store_sales", source="static_metadata",
                            snapshot_id=pin["snapshot_id"], schema_id=pin["schema_id"],
                            field_ids=[field_id], witness_kind="sha256", witness=pin["metadata_sha256"])
    # Earlier wheels lack the decode option and used off for read-window growth.
    options = {} if decode_batch_rows is None else {"decode_batch_rows": decode_batch_rows}
    return sink(lambda receive: scan_local(
        host, run, directory=Path(pin["root"]), published_root=pin["published_root"],
        metadata_uri=pin["metadata_uri"], metadata_sha256=pin["metadata_sha256"],
        authorize=lambda: host.generation, on_batch=receive, read_window_growth="off", **options))


def duck(pin, sink=collect):
    import duckdb

    def stream(receive):
        with duckdb.connect(config={"threads": 1, "autoinstall_known_extensions": False}) as db:
            db.execute("LOAD iceberg")
            query = f"SELECT {COLUMN} FROM iceberg_scan(?, snapshot_from_id=?)"
            rows = db.execute(query, [pin["metadata_uri"], int(pin["snapshot_id"])])
            with rows.to_arrow_reader() as batches:
                for batch in batches:
                    receive(batch)

    return sink(stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bindings", type=Path)
    parser.add_argument("--duckdb", action="store_true", help="also exercise installed DuckDB Iceberg")
    args = parser.parse_args()
    start = monotonic()
    import pyarrow
    import pyiceberg
    from pgdatalake_embedded import _native

    pyarrow.set_cpu_count(1)
    pyarrow.set_io_thread_count(1)
    pin = json.loads(args.bindings.read_bytes())["store_sales"]
    check_pin(pin)
    field_id, expected = oracle(pin)
    compare(expected, embedded(pin, field_id))
    result = dict(scope="local correctness only", column=COLUMN, field_id=field_id,
                  snapshot=pin["snapshot_id"], metadata_sha256=pin["metadata_sha256"],
                  reader_sha256=file_digest(Path(_native.__file__)), pyarrow=pyarrow.__version__,
                  pyiceberg=pyiceberg.__version__, **summary(expected))
    if args.duckdb:
        import duckdb
        compare(expected, duck(pin))
        result["duckdb"] = duckdb.__version__
    check_pin(pin)
    result.update(elapsed_s=round(monotonic() - start, 6),
                  cost="withheld, no isolated launch, shape or rate card")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
