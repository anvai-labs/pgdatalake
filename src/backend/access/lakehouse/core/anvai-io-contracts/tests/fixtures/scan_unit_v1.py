"""Write scan-unit-v1.json, the ScanUnit v1 vectors, from the text of 06h.

This does not use the crate, so the crate cannot agree with itself.
Run: python3 scan_unit_v1.py > scan-unit-v1.json
"""
import hashlib
import json
import struct
import uuid

TABLE = "ea230505-d856-4ebe-9f70-09f007f68e4c"
SNAPSHOT, SCHEMA = 9007199254740993, 2


def number(value):
    return struct.pack(">q", value)


def file(path, size, sequence):
    raw = path.encode()
    return number(len(raw)) + raw + number(-1 if size is None else size) + number(sequence)


def absent(value):
    return number(-1 if value is None else value)


data = [("s3://w/t/a.parquet", 1024, 1), ("s3://w/t/ü.parquet", None, 2**63 - 1), ("", 0, 0)]
deletes = [("s3://w/t/d.puffin", 77, 3, 4, 40), ("s3://w/t/e.parquet", None, 3, None, None)]


def vector(snapshot):
    inventory = b"anvai-lake-io/scan-inventory/v1\0" + uuid.UUID(TABLE).bytes
    inventory += number(snapshot) + number(SCHEMA)
    inventory += number(len(data)) + b"".join(file(*f) for f in data)
    inventory += number(len(deletes))
    for path, size, sequence, offset, length in deletes:
        inventory += file(path, size, sequence) + absent(offset) + absent(length)

    unit = json.dumps({
        "version": 1,
        "audience": "reader-a",
        "statement": "nightly-17",
        "epoch": "18446744073709551615",
        "partition": "0",
        "input": {
            "resolved_by": "catalog", "authority": "warehouse-a", "profile": "s3-v1",
            "binding_id": "orders-a", "generation": 7, "table_uuid": TABLE, "ref": "main",
            "field_ids": [7, 3], "snapshot_id": str(snapshot), "schema_id": SCHEMA,
            "metadata_identity": {"kind": "sha256", "value": "d2ea" * 16},
        },
        "predicate": hashlib.sha256(b"evidence").hexdigest(),
        "inventory": hashlib.sha256(inventory).hexdigest(),
        "tasks": "3",
        "max_files": "2",
        "target_file_bytes": "67108864",
        "start": "0",
        "end": "2",
        "expires_at_ms": "1798000000000",
    }, separators=(",", ":"))

    return {
        "unit": unit,
        "message_hex": (b"anvai-lake-io/scan-unit/v1\0" + unit.encode()).hex(),
        "predicate_sha256": hashlib.sha256(b"evidence").hexdigest(),
        "inventory_hex": inventory.hex(),
        "inventory_sha256": hashlib.sha256(inventory).hexdigest(),
    }


# Preserve the original top-level vector for scan evidence and other consumers.
vectors = vector(SNAPSHOT)
vectors["snapshot_min"] = vector(-(2**63))
vectors["snapshot_max"] = vector(2**63 - 1)
print(json.dumps(vectors, indent=1))
