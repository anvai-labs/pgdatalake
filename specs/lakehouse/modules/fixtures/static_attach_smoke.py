"""Independent local Iceberg control for module 01b, using PyIceberg."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from urllib.parse import unquote, urlsplit


def produce(warehouse):
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    catalog = load_catalog("fixture", type="in-memory", warehouse=warehouse.as_uri())
    catalog.create_namespace("sales")
    table = catalog.create_table(
        "sales.orders", Schema(NestedField(1, "score", LongType(), required=False))
    )
    descriptors = []
    for values in ([10, 20, 20, None], [30]):
        table.append(pa.table({"score": pa.array(values, type=pa.int64())}))
        metadata = Path(unquote(urlsplit(table.metadata_location).path))
        descriptors.append({
            "version": 1,
            "binding_id": "local-orders",
            "generation": 1,
            "storage_profile": "local-fixture",
            "root": table.location(),
            "metadata_uri": table.metadata_location,
            "metadata_sha256": hashlib.sha256(metadata.read_bytes()).hexdigest(),
            "table_uuid": str(table.metadata.table_uuid),
            "ref": "main",
            "snapshot_id": str(table.current_snapshot().snapshot_id),
        })
    return descriptors


def read_scores(descriptor):
    from pyiceberg.table import StaticTable

    metadata = Path(unquote(urlsplit(descriptor["metadata_uri"]).path))
    if hashlib.sha256(metadata.read_bytes()).hexdigest() != descriptor["metadata_sha256"]:
        raise ValueError("fixture metadata changed")
    table = StaticTable.from_metadata(descriptor["metadata_uri"])
    if str(table.metadata.table_uuid) != descriptor["table_uuid"]:
        raise ValueError("fixture table identity changed")
    rows = table.scan(
        snapshot_id=int(descriptor["snapshot_id"]), selected_fields=("score",)
    ).to_arrow()
    return sorted(rows.column("score").to_pylist(), key=lambda n: (n is None, n))


def smoke():
    with tempfile.TemporaryDirectory() as temp:
        # The producer's in-memory catalog disappears before the reader starts.
        produced = subprocess.check_output([sys.executable, __file__, "produce", temp], text=True)
        parent, child = json.loads(produced)
        if parent["snapshot_id"] == child["snapshot_id"]:
            raise AssertionError("expected two distinct pins")
        requests = [parent, child, dict(child, snapshot_id=parent["snapshot_id"])]
        observed = subprocess.check_output(
            [sys.executable, __file__, "read"], input=json.dumps(requests), text=True
        )
        expected = [[10, 20, 20, None], [10, 20, 20, 30, None], [10, 20, 20, None]]
        if json.loads(observed) != expected:
            raise AssertionError(f"unexpected pinned rows: {observed}")
        print("Static attach passed on local disk: parent, child and retained parent from child metadata")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "produce":
        print(json.dumps(produce(Path(sys.argv[2]).resolve())))
    elif sys.argv[1:] == ["read"]:
        print(json.dumps([read_scores(request) for request in json.load(sys.stdin)]))
    elif len(sys.argv) == 1:
        smoke()
    else:
        raise SystemExit("usage: static_attach_smoke.py")
