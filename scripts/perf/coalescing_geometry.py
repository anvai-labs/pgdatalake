"""Inventory static Parquet geometry at an Iceberg snapshot for physical projections."""

import argparse
import hashlib
import json
import re
from pathlib import Path
from uuid import UUID

MAX_GROUP_ROWS = 1024
MAX_COMPRESSED_BYTES = 64 * 1024


class GeometryError(ValueError):
    """A pinned manifest or its footer geometry cannot be qualified."""


class _FileLengthMismatch(Exception):
    """The file length observed by the footer reader disagrees with the manifest."""


def _uuid(value):
    try:
        return str(UUID(str(value)))
    except ValueError:
        raise GeometryError("expected a valid Iceberg table UUID") from None


def _projections(projections):
    result = []
    for columns in projections:
        if not columns or isinstance(columns, str):
            raise GeometryError("expected nonempty lists of physical column names")
        if any(not isinstance(name, str) or not name or "." in name for name in columns):
            raise GeometryError("expected flat, exact physical column names")
        if len({name.casefold() for name in columns}) != len(columns):
            raise GeometryError("duplicate physical column in projection")
        result.append(list(columns))
    if not result:
        raise GeometryError("supply at least one physical projection")
    return result


def _read_footer(table, data_file):
    with table.io.new_input(str(data_file.file_path)).open(seekable=True) as stream:
        stream.seek(0, 2)
        file_bytes = stream.tell()
        if file_bytes != data_file.file_size_in_bytes:
            raise _FileLengthMismatch
        stream.seek(0)

        import pyarrow.parquet as pq

        return pq.read_metadata(stream), file_bytes


def _pin(table, expected_uuid, snapshot_id):
    if _uuid(table.metadata.table_uuid) != expected_uuid:
        raise GeometryError("table UUID differs from the expected enrollment")
    snapshot = table.snapshot_by_id(snapshot_id)
    if snapshot is None or snapshot.snapshot_id != snapshot_id:
        raise GeometryError("expected snapshot is missing from the enrolled table")
    return snapshot.manifest_list


def _checked_ranges(columns, file_end):
    for column in columns:
        start, end = column["range_start"], column["range_end_exclusive"]
        if type(start) is not int or type(end) is not int or not 4 <= start < end <= file_end:
            raise GeometryError("invalid Parquet column chunk range")
    ordered = sorted(columns, key=lambda c: c["range_start"])
    if any(left["range_end_exclusive"] > right["range_start"]
           for left, right in zip(ordered, ordered[1:])):
        raise GeometryError("overlapping Parquet column chunk ranges")
    return ordered


def _column_extent(chunk, rows, data_end):
    data_offset = chunk.data_page_offset
    dictionary_offset = chunk.dictionary_page_offset
    size = chunk.total_compressed_size
    if (type(data_offset) is not int or type(size) is not int or size < 0
            or (dictionary_offset is not None and type(dictionary_offset) is not int)):
        raise GeometryError("invalid Parquet page offset or compressed size")
    if rows == 0:
        if type(chunk.num_values) is not int or chunk.num_values != 0:
            raise GeometryError("empty Parquet row group contains values")
        if dictionary_offset is None and size == 0 and (data_offset == 0 or 4 <= data_offset <= data_end):
            return None
    start = data_offset if dictionary_offset is None else dictionary_offset
    end = start + size
    # An empty group can have a dictionary page and no data page.
    dictionary_only = rows == 0 and data_offset == 0 and dictionary_offset is not None
    if not dictionary_only and not start <= data_offset < end:
        raise GeometryError("invalid Parquet page offset")
    return {"range_start": start, "range_end_exclusive": end}


def _capture_footer(footer, data_file, data_end, selected):
    schema = [footer.schema.column(i) for i in range(footer.num_columns)]
    names = [leaf.name for leaf in schema]
    if any(leaf.path != leaf.name or "." in leaf.name or leaf.max_repetition_level
           for leaf in schema):
        raise GeometryError("nested or repeated Parquet schema")
    if len({name.casefold() for name in names}) != len(names):
        raise GeometryError("ambiguous physical column names")
    if selected.difference(names):
        raise GeometryError("projected physical column not found in Parquet footer")
    groups = []
    extents = []
    for group_index in range(footer.num_row_groups):
        group = footer.row_group(group_index)
        rows = group.num_rows
        if type(rows) is not int or rows < 0:
            raise GeometryError("invalid Parquet row group count")
        if group.num_columns != len(names):
            raise GeometryError("inconsistent Parquet column counts")
        columns = []
        for index, name in enumerate(names):
            chunk = group.column(index)
            if chunk.path_in_schema != name or chunk.file_path:
                raise GeometryError("unexpected column location in Parquet row group")
            extent = _column_extent(chunk, rows, data_end)
            if extent is not None:
                extents.append(extent)
            # Keep schema and index information even when no data bytes are due.
            demand = extent if rows else {"range_start": None, "range_end_exclusive": None}
            try:
                legacy_index = chunk.has_index_page
            except (AttributeError, NotImplementedError):
                legacy_index = None
            columns.append({"name": name, **demand,
                            "offset_index": chunk.has_offset_index,
                            "column_index": chunk.has_column_index,
                            "legacy_index_page": legacy_index})
        legacy_indexes = {column["legacy_index_page"] for column in columns}
        legacy_status = ("present" if True in legacy_indexes else
                         "unknown" if None in legacy_indexes else "absent")
        groups.append({"rows": rows, "legacy_index_pages": legacy_status,
                       "columns": [column for column in columns if column["name"] in selected]})
    _checked_ranges(extents, data_end)
    if footer.num_rows != data_file.record_count:
        raise GeometryError("Parquet footer row count differs from manifest")
    return groups


def collect_geometry(table, *, expected_uuid, snapshot_id, projections, read_footer=None):
    """Read pinned footers using the enrolled FileIO.

    An optional read_footer(table, file) returns (metadata, observed_file_bytes).
    Its length must come from the same authorized object as its footer.
    """
    expected_uuid = _uuid(expected_uuid)
    if type(snapshot_id) is not int or not -(2**63) <= snapshot_id < 2**63:
        raise GeometryError("expected a signed 64-bit Iceberg snapshot ID")
    manifest_list = _pin(table, expected_uuid, snapshot_id)
    projections = _projections(projections)
    selected = {name for projection in projections for name in projection}

    try:
        scan = table.scan(snapshot_id=snapshot_id)
        resolved = scan.snapshot()
    except Exception:
        raise GeometryError("could not resolve the pinned Iceberg scan") from None
    if _uuid(scan.table_metadata.table_uuid) != expected_uuid:
        raise GeometryError("scan table UUID differs from the expected enrollment")
    # The raw ID is used by REST planning. Local planning resolves the snapshot
    # again, and some PyIceberg versions resolve an explicit 0 as a floating pin.
    if (scan.snapshot_id != snapshot_id or resolved is None
            or resolved.snapshot_id != snapshot_id or resolved.manifest_list != manifest_list):
        raise GeometryError("scan snapshot differs from the expected snapshot and manifest")
    try:
        tasks = list(scan.plan_files())
    except Exception:
        raise GeometryError("could not plan the pinned Iceberg snapshot") from None
    if _pin(table, expected_uuid, snapshot_id) != manifest_list:
        raise GeometryError("snapshot manifest changed during planning")
    paths = [str(task.file.file_path) for task in tasks]
    if len(set(paths)) != len(paths):
        raise GeometryError("duplicate data file tasks in the pinned manifest")
    if any(task.delete_files for task in tasks):
        raise GeometryError("pinned scan has unsupported delete files")

    source = "caller_supplied_footer_reader" if read_footer else "pyarrow_via_enrolled_file_io"
    read_footer = read_footer or _read_footer
    files = []
    for path, task in zip(paths, tasks):
        data_file = task.file
        file_id = hashlib.sha256(path.encode()).hexdigest()[:16]
        if str(data_file.file_format).upper().rsplit(".", 1)[-1] != "PARQUET":
            raise GeometryError(f"{file_id}: expected a Parquet data file")
        try:
            footer, file_bytes = read_footer(table, data_file)
            if type(file_bytes) is not int or file_bytes != data_file.file_size_in_bytes:
                raise _FileLengthMismatch
        except _FileLengthMismatch:
            raise GeometryError(f"{file_id}: Parquet source length differs from the manifest") from None
        except Exception:
            raise GeometryError(f"{file_id}: could not read Parquet metadata") from None
        try:
            if type(footer.serialized_size) is not int or footer.serialized_size <= 0:
                raise GeometryError("invalid serialized Parquet footer size")
            data_end = file_bytes - footer.serialized_size - 8
            groups = _capture_footer(footer, data_file, data_end, selected)
        except GeometryError as error:
            raise GeometryError(f"{file_id}: {error}") from None
        except Exception:
            raise GeometryError(f"{file_id}: could not read Parquet footer geometry") from None
        files.append({"file_id": file_id, "file_bytes": file_bytes, "data_end_exclusive": data_end,
                      "records": data_file.record_count,
                      "groups": groups})
    if _pin(table, expected_uuid, snapshot_id) != manifest_list:
        raise GeometryError("snapshot manifest changed during collection")
    return analyze_geometry({"version": 1, "table_uuid": expected_uuid,
                             "snapshot_id": str(snapshot_id), "projections": projections,
                             "footer_source": source, "files": files})


def _projection_geometry(columns, projection, reasons):
    selected = [column for column in columns if column["name"] in projection]
    if len(selected) != len(projection):
        raise GeometryError("projected physical column not found in Parquet geometry")
    ranges = [column for column in selected if column["range_start"] is not None]
    gaps = [right["range_start"] - left["range_end_exclusive"]
            for left, right in zip(ranges, ranges[1:])]
    projected_bytes = sum(c["range_end_exclusive"] - c["range_start"] for c in ranges)
    disqualifiers = list(reasons)
    if len(ranges) < 2:
        disqualifiers.append("fewer_than_two_projected_chunks")
    if any(gaps):
        disqualifiers.append("projection_has_gap")
    if projected_bytes > MAX_COMPRESSED_BYTES:
        disqualifiers.append("projection_exceeds_compressed_byte_cap")
    return {"columns": [c["name"] for c in selected], "gaps_bytes": gaps,
            "projected_bytes": projected_bytes, "zero_gap_edges": gaps.count(0),
            "minimum_zero_gap_intervals": 1 + sum(gap > 0 for gap in gaps) if ranges else 0,
            "current_coalescer_static_disqualifiers": disqualifiers}


def analyze_geometry(receipt):
    """Recompute static geometry from a version 1 sanitized footer capture."""
    if type(receipt["version"]) is not int or receipt["version"] != 1:
        raise GeometryError("expected a version 1 footer capture")
    pin = receipt["snapshot_id"]
    if not isinstance(pin, str) or not re.fullmatch(r"0|-?[1-9][0-9]{0,18}", pin):
        raise GeometryError("expected a canonical Iceberg snapshot ID")
    if not -(2**63) <= int(pin) < 2**63:
        raise GeometryError("expected a signed 64-bit Iceberg snapshot ID")
    projections = _projections(receipt["projections"])
    files = []
    ids = set()
    for file in sorted(receipt["files"], key=lambda item: item["file_id"]):
        file_id, file_bytes, records = (file[k] for k in ("file_id", "file_bytes", "records"))
        if not re.fullmatch("[0-9a-f]{16}", file_id) or file_id in ids:
            raise GeometryError("invalid or duplicate anonymous file ID")
        ids.add(file_id)
        groups = file["groups"]
        if (type(records) is not int or type(file_bytes) is not int or file_bytes < 12
                or sum(group["rows"] for group in groups) != records):
            raise GeometryError("invalid manifest file bounds or row count")
        data_end = file.get("data_end_exclusive")
        if type(data_end) is not int or not 4 <= data_end < file_bytes - 8:
            raise GeometryError("invalid or missing Parquet file data bound")
        analyzed = []
        extents = []
        for group in groups:
            rows = group["rows"]
            if type(rows) is not int or rows < 0:
                raise GeometryError("invalid Parquet row group count")
            columns = [
                {k: column[k] for k in ("name", "range_start", "range_end_exclusive",
                                        "offset_index", "column_index", "legacy_index_page")}
                for column in group["columns"]
            ]
            _projections([[column["name"] for column in columns]])
            if rows == 0:
                if any(c["range_start"] is not None or c["range_end_exclusive"] is not None
                       for c in columns):
                    raise GeometryError("empty Parquet row group cannot have projected chunk ranges")
            else:
                columns = _checked_ranges(columns, data_end)
                extents.extend(columns)
            reasons = []
            if len(groups) != 1:
                reasons.append("file_has_multiple_row_groups")
            if not 1 <= rows <= MAX_GROUP_ROWS:
                reasons.append("group_outside_row_cap")
            legacy_status = group["legacy_index_pages"]
            if legacy_status not in {"present", "absent", "unknown"}:
                raise GeometryError("invalid legacy index-page status")
            if any(type(c[key]) is not bool for c in columns for key in ("offset_index", "column_index")):
                raise GeometryError("invalid Parquet index flags")
            projected_legacy = [c["legacy_index_page"] for c in columns]
            if (any(type(value) is not bool and value is not None for value in projected_legacy)
                    or (True in projected_legacy and legacy_status != "present")
                    or (None in projected_legacy and legacy_status == "absent")):
                raise GeometryError("inconsistent legacy index-page status")
            if legacy_status == "present":
                reasons.append("legacy_index_page_present")
            unresolved = ["legacy_index_page_presence_unknown"] if legacy_status == "unknown" else []
            analyzed.append({"rows": rows, "legacy_index_pages": legacy_status, "columns": columns,
                             "unresolved_checks": unresolved, "projections": [
                                 _projection_geometry(columns, projection, reasons)
                                 for projection in projections
                             ]})
        _checked_ranges(extents, data_end)
        files.append({"file_id": file_id, "file_bytes": file_bytes, "data_end_exclusive": data_end,
                      "records": records, "groups": analyzed})
    totals = []
    for index, projection in enumerate(projections):
        outcomes = [group["projections"][index] for file in files for group in file["groups"]]
        totals.append({
            "columns": projection,
            "projected_bytes": sum(item["projected_bytes"] for item in outcomes),
            "zero_gap_edges": sum(item["zero_gap_edges"] for item in outcomes),
            "minimum_zero_gap_intervals": sum(item["minimum_zero_gap_intervals"] for item in outcomes),
            "static_candidate_groups": sum(not item["current_coalescer_static_disqualifiers"]
                                           for item in outcomes),
        })
    footer_source = receipt.get("footer_source", "sanitized_footer_capture")
    if footer_source not in {"pyarrow_via_enrolled_file_io", "caller_supplied_footer_reader",
                             "sanitized_footer_capture"}:
        raise GeometryError("unknown footer source")
    return {
        "version": 1, "table_uuid": _uuid(receipt["table_uuid"]), "snapshot_id": pin,
        "evidence": "static_parquet_footer_geometry",
        "footer_source": footer_source,
        "unmeasured": ["runtime_projection_and_pruning", "first_decoder_demand_and_window_state",
                       "wire_requests_and_bytes", "elapsed_time"],
        "coalescer_limits": {"rows": MAX_GROUP_ROWS, "compressed_bytes": MAX_COMPRESSED_BYTES},
        "projections": projections, "projection_totals": totals, "files": files,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", help="configured PyIceberg catalog name")
    parser.add_argument("--table", help="Iceberg namespace and table")
    parser.add_argument("--table-uuid", help="expected table UUID")
    parser.add_argument("--snapshot-id", type=int, help="exact Iceberg snapshot ID")
    parser.add_argument("--projection", action="append", help="comma-separated physical columns")
    parser.add_argument("--replay", type=Path, help="recompute geometry from a sanitized JSON capture")
    args = parser.parse_args()
    try:
        catalog_options = (args.catalog, args.table, args.table_uuid, args.snapshot_id, args.projection)
        if args.replay:
            if any(option is not None for option in catalog_options):
                parser.error("--replay cannot be combined with catalog options")
            capture = json.loads(args.replay.read_text())
            result = ([analyze_geometry(table) for table in capture] if isinstance(capture, list)
                      else analyze_geometry(capture))
        else:
            if any(option is None for option in catalog_options):
                parser.error("supply a catalog, table, UUID, snapshot ID and physical projection")
            from pyiceberg.catalog import load_catalog

            table = load_catalog(args.catalog).load_table(args.table)
            result = collect_geometry(table, expected_uuid=args.table_uuid, snapshot_id=args.snapshot_id,
                                      projections=[arg.split(",") for arg in args.projection])
    except GeometryError as error:
        parser.error(str(error))
    except Exception:
        parser.error("could not load the requested capture or catalog table")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
