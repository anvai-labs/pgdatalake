"""Check every layout, attestation and alternated arm before exporting measurements."""

import argparse
import csv
import hashlib
import json
import re
import statistics
from pathlib import Path

import pyiceberg.manifest as m
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table.metadata import TableMetadataUtil

from layouts import require, widths

FIELDS = (
    "pin width files manifests round inventory validation_concurrency validation_bytes "
    "data_cache rows digest resolutions grants open_us total_us metadata_requests "
    "metadata_whole metadata_ranges metadata_bytes data_requests data_bytes inventory_bytes hits fills"
).split()
PROFILES = (
    (1, "data-cache-prefix", 1),
    (1, "data-cache-prefix", 4),
    (1, "data-cache-prefix", 8),
    (1, "remote-prefix", 4),
    (1, "remote", 1),
    (10, "data-cache-prefix", 1),
    (10, "data-cache-prefix", 4),
    (10, "data-cache-prefix", 8),
    (10, "remote-prefix", 4),
)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify_publication(folder, fixture):
    """Use PyIceberg's reader on the local copies of the exact staged Avro objects."""
    root = fixture["root"]
    folder = folder.resolve()

    class Local(PyArrowFileIO):
        def new_input(self, location):
            name = location.rsplit("/", 1)[-1]
            require(
                location == f"{root}/metadata/{name}" and re.fullmatch(r"[\w.-]+\.avro", name),
                "unexpected manifest path",
            )
            return super().new_input((folder / name).as_uri())

    io = Local()
    metadata = folder / "table.metadata.json"
    table = TableMetadataUtil.parse_raw(metadata.read_bytes())
    expected = widths(fixture["files"])
    require(
        metadata.stat().st_size == fixture["metadata_bytes"]
        and fixture["metadata"] == f"{root}/metadata/{metadata.name}"
        and str(table.table_uuid) == fixture["table_uuid"]
        and table.location == root
        and table.schema().find_field("ss_ticket_number").field_id == fixture["field"]
        and len(table.snapshots) == len(expected) == len(fixture["layouts"])
        and table.current_snapshot_id == len(expected),
        "incorrect publication",
    )
    baseline = None
    for index, (snapshot, layout, width) in enumerate(
        zip(table.snapshots, fixture["layouts"], expected), 1
    ):
        name = f"list-{index:03d}.avro"
        require(
            index == layout["pin"] == snapshot.snapshot_id == snapshot.sequence_number
            and snapshot.parent_snapshot_id == (index - 1 or None)
            and snapshot.manifest_list == f"{root}/metadata/{name}"
            and width == layout["width"]
            and sha(folder / name) == layout["list_sha256"]
            and (folder / name).stat().st_size == layout["list_bytes"],
            "snapshot or manifest list changed",
        )
        children = list(m.read_manifest_list(io.new_input(snapshot.manifest_list)))
        require(
            len(children) == layout["manifests"] == (fixture["files"] + width - 1) // width,
            "manifest count changed",
        )
        child_bytes = 0
        files = {}
        for child in children:
            length = len(io.new_input(child.manifest_path))
            require(
                length == child.manifest_length
                and length > 2048
                and child.added_snapshot_id == index
                and child.sequence_number == index
                and child.min_sequence_number == 1,
                "invalid manifest",
            )
            child_bytes += length
            entries = child.fetch_manifest_entry(io, discard_deleted=False)
            require(len(entries) == min(width, fixture["files"] - len(files)), "wrong packing")
            for e in entries:
                status = (
                    m.ManifestEntryStatus.ADDED if index == 1 else m.ManifestEntryStatus.EXISTING
                )
                require(
                    e.status == status
                    and e.sequence_number == e.file_sequence_number == e.snapshot_id == 1,
                    "changed sequence or file visibility",
                )
                data = e.data_file
                require(
                    data.file_path == f"{root}/data/{len(files):06d}.parquet"
                    and data.content == m.DataFileContent.DATA,
                    "unexpected file order or identity",
                )
                files[data.file_path] = {
                    field.name: getattr(data, field.name) for field in m.DATA_FILE_TYPE[2].fields
                }
        require(
            len(files) == fixture["files"]
            and child_bytes == layout["child_bytes"]
            and sum(d["record_count"] for d in files.values()) == fixture["rows"]
            and sum(d["file_size_in_bytes"] for d in files.values()) == fixture["data_bytes"],
            "changed file counts or bytes",
        )
        if baseline is not None:
            require(baseline == files, "data file metrics differ across layouts")
        baseline = files


def validate(fixture, data, passes, mode, concurrency):
    require(
        len(data) == passes * 2 * len(fixture["layouts"]), "incomplete run or duplicate records"
    )
    probe = 2048 if mode.endswith("-prefix") else 1
    cached = mode.startswith("data-cache")
    for i, record in enumerate(data):
        index, slot = divmod(i, 2 * passes)
        round_id, pos = divmod(slot, 2)
        inventory = bool((round_id + pos) % 2)
        warm = inventory and round_id > 0
        layout = fixture["layouts"][index]
        count = layout["manifests"]
        transferred = count * probe if warm else layout["child_bytes"]
        expected = dict(
            pin=layout["pin"],
            width=layout["width"],
            files=fixture["files"],
            manifests=count,
            round=round_id,
            inventory=inventory,
            data_cache=cached,
            validation_bytes=probe,
            validation_concurrency=concurrency,
            rows=fixture["rows"],
            digest=fixture["digest"],
            resolutions=1,
            metadata_requests=count + 2,
            metadata_whole=0 if warm else count,
            metadata_ranges=2 + count if warm else 2,
            metadata_bytes=fixture["metadata_bytes"] + layout["list_bytes"] + transferred,
            hits=round_id if inventory else 0,
            fills=int(inventory),
        )
        require(set(record) == set(FIELDS), "unrecognized receipt shape")
        for field, value in expected.items():
            require(
                type(record[field]) is type(value) and record[field] == value,
                f"wrong {field} for row {i}",
            )
        for field in set(FIELDS) - expected.keys():
            require(type(record[field]) is int and record[field] >= 0, "invalid count or duration")
        require(
            record["grants"] >= 2
            and record["total_us"] >= record["open_us"] > 0
            and record["data_requests"] > 0
            and record["data_bytes"] > 0
            and (
                0 < record["inventory_bytes"] <= 32 << 20
                if inventory
                else record["inventory_bytes"] == 0
            ),
            "invalid admission, capacity or timing",
        )
        if cached and round_id > 0:
            require(
                record["data_requests"] == fixture["files"]
                and record["data_bytes"] == probe * fixture["files"],
                "unexpected data validation",
            )
        if pos:
            require(
                all(
                    record[field] == data[i - 1][field]
                    for field in ("grants", "data_requests", "data_bytes")
                ),
                "mismatched data path or authorization work",
            )


def check_scale(fixture, scale):
    require(
        fixture["rows"] == {1: 2_880_404, 10: 28_800_991}.get(scale)
        and re.fullmatch("[0-9a-f]{64}", fixture["digest"]),
        "incorrect store_sales scale or digest",
    )


def export(folder, output, binary, passes):
    attempts, results, fingerprints = [], [], {}
    for scale, mode, width in PROFILES:
        layout_folder = folder / f"layout-{scale}a"
        fixture = json.loads((layout_folder / "fixture.json").read_bytes())
        check_scale(fixture, scale)
        if scale not in fingerprints:
            verify_publication(layout_folder, fixture)
            fingerprints[scale] = {
                "configuration": sha(layout_folder / "fixture.json"),
                "metadata": sha(layout_folder / "table.metadata.json"),
                "snapshots": fixture["layouts"],
                "metadata_bytes": fixture["metadata_bytes"],
                "data_bytes": fixture["data_bytes"],
                "files": fixture["files"],
                "rows": fixture["rows"],
                "digest": fixture["digest"],
            }
        path = folder / f"{binary.name}-{scale}a-{mode}-{width}.jsonl"
        data = [json.loads(line) for line in path.read_text().splitlines()]
        validate(fixture, data, passes, mode, width)
        attempts.extend({"scale": scale, "mode": mode, **r} for r in data)
        for layout in fixture["layouts"]:
            for inventory in (False, True):
                group = [
                    r for r in data if r["pin"] == layout["pin"] and r["inventory"] == inventory
                ]
                cold, *warm = group
                results.append(
                    dict(
                        scale=scale,
                        mode=mode,
                        concurrency=width,
                        width=layout["width"],
                        inventory=inventory,
                        n=len(warm),
                        cold_total_us=cold["total_us"],
                        cold_open_us=cold["open_us"],
                        **{
                            field: statistics.median(r[field] for r in warm)
                            for field in (
                                "open_us",
                                "total_us",
                                "metadata_requests",
                                "metadata_bytes",
                                "data_requests",
                                "data_bytes",
                                "inventory_bytes",
                            )
                        },
                    )
                )
    output.mkdir(parents=True, exist_ok=False)
    for name, rows in [("attempts", attempts), ("medians", results)]:
        with (output / (name + ".csv")).open("x", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=rows[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    summary = {
        "binary_sha256": sha(binary),
        "passes": passes,
        "opens": len(attempts),
        "fixtures": fingerprints,
        "attempts_sha256": sha(output / "attempts.csv"),
        "medians_sha256": sha(output / "medians.csv"),
    }
    (output / "receipts.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    print("checked", len(attempts), "opens and", len(results), "arms")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    # New runs record three passes (RULES §10); pass the recorded count
    # (e.g. 7 for the 2026-12-14 receipts) to re-check older records.
    parser.add_argument("--passes", type=int, choices=range(2, 101), default=3)
    args = parser.parse_args()
    export(args.folder, args.output, args.binary, args.passes)
