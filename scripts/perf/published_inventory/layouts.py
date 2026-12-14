"""Publish independent, immutable layout pins over one set of local fixture files.

The source must be a synthetic, single-snapshot Iceberg v2 append of
unpartitioned Parquet with a long ss_ticket_number. Only the supplied
loopback Garage fixture receives objects. Installation and upload are
separate from the measured reader.
"""

import argparse
import hashlib
import json
import re
import uuid
from pathlib import Path
from urllib.parse import unquote, urlsplit

import boto3
import numpy as np
import pyarrow.parquet as pq
import pyiceberg.manifest as m
from botocore.config import Config
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table.metadata import TableMetadataUtil
from pyiceberg.types import LongType


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def local(uri, root):
    parts = urlsplit(uri)
    require(parts.scheme == "file" and not parts.netloc, "local fixture required")
    path = Path(unquote(parts.path)).resolve(strict=True)
    require(path.is_relative_to(root), "outside the synthetic publication")
    return path


def widths(files):
    """First a fragmented snapshot, then metadata-only replacements."""
    return sorted({files, *(n for n in (1, 4, 16, 64) if n < files)})


def relocate(record, schema, **changes):
    fields = {field.name: getattr(record, field.name) for field in schema.fields}
    require(changes.keys() <= fields.keys(), "unexpected field")
    return type(record).from_args(_table_format_version=2, **(fields | changes))


def measure(file, digest):
    observed = 0
    for batch in pq.ParquetFile(file).iter_batches(columns=["ss_ticket_number"]):
        values = batch.column(0)
        encoded = np.zeros(len(values), dtype=[("present", "u1"), ("value", "<i8")])
        encoded["present"] = values.is_valid().to_numpy(zero_copy_only=False)
        encoded["value"] = values.fill_null(0).to_numpy(zero_copy_only=False)
        digest.update(encoded.tobytes())
        observed += len(values)
    return observed


def manifest(io, folder, root, table, entries, pin, name, original):
    with m.write_manifest(
        2, table.spec(), table.schema(), io.new_output((folder / name).as_uri()), pin, "null"
    ) as writer:
        for entry in entries:
            if original:
                writer.add(entry)
            else:
                writer.existing(entry)
    return relocate(
        writer.to_manifest_file(),
        m.MANIFEST_LIST_FILE_SCHEMAS[2],
        manifest_path=f"{root}/metadata/{name}",
    )


def publish(source, folder, bucket, prefix, upload):
    """Synthesize a fresh lineage. Never alter the input table or a pin."""
    require(re.fullmatch(r"[a-z0-9-]+", prefix), "one prefix component required")
    source_meta = source.resolve(strict=True)
    require(
        source_meta.is_file() and source_meta.parent.name == "metadata",
        "specify the pinned metadata file",
    )
    base = source_meta.parent.parent
    raw = json.loads(source_meta.read_bytes())
    table = TableMetadataUtil.parse_raw(source_meta.read_bytes())
    snapshot = table.current_snapshot()
    require(table.format_version == 2 and len(table.snapshots) == 1, "need a single v2 snapshot")
    require(
        not table.spec().fields and table.schema().schema_id == 0, "unpartitioned schema 0 required"
    )
    field = table.schema().find_field("ss_ticket_number")
    require(isinstance(field.field_type, LongType), "expected 64-bit tickets")
    require(snapshot.sequence_number == 1, "require the first append")
    folder.mkdir(parents=True, exist_ok=False)
    io = PyArrowFileIO()
    local(snapshot.manifest_list, base)
    inputs = []
    for child in snapshot.manifests(io):
        local(child.manifest_path, base)
        require(child.content == m.ManifestContent.DATA, "data manifests only")
        inputs.extend(child.fetch_manifest_entry(io, discard_deleted=False))
    require(inputs, "nonempty data required")
    root = f"s3://{bucket}/{prefix}"
    entries = []
    digest = hashlib.sha256()
    rows = 0
    total_bytes = 0
    seen = set()
    for number, entry in enumerate(inputs):
        data = entry.data_file
        require(
            entry.status == m.ManifestEntryStatus.ADDED and data.content == 0,
            "need live append entries",
        )
        require(data.file_format == m.FileFormat.PARQUET, "Parquet required")
        path = local(data.file_path, base)
        require(
            path not in seen and path.stat().st_size == data.file_size_in_bytes,
            "duplicate or truncated file",
        )
        seen.add(path)
        count = measure(path, digest)
        require(count == data.record_count, "Parquet count mismatch")
        rows += count
        total_bytes += path.stat().st_size
        suffix = f"data/{number:06d}.parquet"
        upload(f"{prefix}/{suffix}", path)
        relocated = relocate(data, m.DATA_FILE_TYPE[2], file_path=f"{root}/{suffix}")
        entries.append(
            m.ManifestEntry.from_args(
                status=m.ManifestEntryStatus.ADDED,
                snapshot_id=1,
                sequence_number=1,
                file_sequence_number=1,
                data_file=relocated,
            )
        )
    raw.update(
        {
            "location": root,
            "table-uuid": str(uuid.uuid4()),
            "metadata-log": [],
            "snapshot-log": [],
            "snapshots": [],
            "statistics": [],
            "partition-statistics": [],
        }
    )
    layouts = []
    for seq, width in enumerate(widths(len(entries)), start=1):
        parent = seq - 1 if seq > 1 else None
        children = []
        for start in range(0, len(entries), width):
            name = f"m-{seq:03d}-{start:06d}.avro"
            child = manifest(
                io, folder, root, table, entries[start : start + width], seq, name, not parent
            )
            require(
                child.manifest_length > 2048, "the wide-probe experiment requires larger manifests"
            )
            upload(f"{prefix}/metadata/{name}", folder / name)
            children.append(child)
        list_file = folder / f"list-{seq:03d}.avro"
        with m.write_manifest_list(
            2, io.new_output(list_file.as_uri()), seq, parent, seq, "null"
        ) as writer:
            writer.add_manifests(children)
        upload(f"{prefix}/metadata/{list_file.name}", list_file)
        timestamp = table.last_updated_ms + seq
        summary = {
            "operation": "replace",
            "total-data-files": str(len(entries)),
            "total-delete-files": "0",
            "total-records": str(rows),
            "total-files-size": str(total_bytes),
            "total-position-deletes": "0",
            "total-equality-deletes": "0",
        }
        if parent is None:
            summary.update(
                {
                    "operation": "append",
                    "added-data-files": str(len(entries)),
                    "added-records": str(rows),
                    "added-files-size": str(total_bytes),
                }
            )
        current = {
            "snapshot-id": seq,
            "sequence-number": seq,
            "timestamp-ms": timestamp,
            "manifest-list": f"{root}/metadata/{list_file.name}",
            "schema-id": 0,
            "summary": summary,
        }
        if parent is not None:
            current["parent-snapshot-id"] = parent
        raw["snapshots"].append(current)
        raw["snapshot-log"].append({"timestamp-ms": timestamp, "snapshot-id": seq})
        raw.update(
            {
                "current-snapshot-id": seq,
                "last-updated-ms": timestamp,
                "last-sequence-number": seq,
                "refs": {"main": {"snapshot-id": seq, "type": "branch"}},
            }
        )
        layouts.append(
            {
                "pin": seq,
                "width": width,
                "manifests": len(children),
                "list_sha256": hashlib.sha256(list_file.read_bytes()).hexdigest(),
                "list_bytes": list_file.stat().st_size,
                "child_bytes": sum(x.manifest_length for x in children),
            }
        )
    metadata = folder / "table.metadata.json"
    metadata.write_text(json.dumps(raw, separators=(",", ":")))
    TableMetadataUtil.parse_raw(metadata.read_bytes())
    upload(f"{prefix}/metadata/{metadata.name}", metadata)
    return {
        "root": root,
        "metadata": f"{root}/metadata/{metadata.name}",
        "metadata_bytes": metadata.stat().st_size,
        "table_uuid": raw["table-uuid"],
        "files": len(entries),
        "data_bytes": total_bytes,
        "rows": rows,
        "field": field.field_id,
        "digest": digest.hexdigest(),
        "layouts": layouts,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("client", type=Path, help="private loopback configuration")
    parser.add_argument("--prefix", required=True)
    args = parser.parse_args()
    client = json.loads(args.client.read_bytes())
    require(re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", client["endpoint"]), "loopback required")
    bucket = client["bucket"]
    require(bucket == "published-inventory", "disposable bucket required")
    s3 = boto3.client(
        "s3",
        endpoint_url=client["endpoint"],
        region_name="garage",
        aws_access_key_id=client["key"],
        aws_secret_access_key=client["secret"],
        config=Config(
            s3={"addressing_style": "path"},
            proxies={},
            request_checksum_calculation="when_required",
        ),
    )

    def upload(key, path):
        with path.open("rb") as file:
            s3.put_object(Bucket=bucket, Key=key, Body=file, IfNoneMatch="*")

    fixture = publish(args.source, args.output.resolve(), bucket, args.prefix, upload)
    (args.output / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")
    print(
        "published",
        fixture["files"],
        "data files,",
        fixture["rows"],
        "rows,",
        len(fixture["layouts"]),
        "layouts",
    )


if __name__ == "__main__":
    main()
