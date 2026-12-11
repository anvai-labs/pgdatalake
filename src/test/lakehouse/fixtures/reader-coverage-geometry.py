"""Qualify pinned whole-file forecasts under disjoint manifests and Parquet row-group pruning."""
import argparse
from collections import defaultdict
from hashlib import file_digest, sha256
from importlib import import_module
from io import BytesIO
import json
from pathlib import Path
import subprocess
from urllib.parse import unquote, urlsplit

from avro.datafile import DataFileReader
from avro.io import DatumReader
import pyarrow.parquet as pq

scale = import_module("managed-cut-pruning-scale")
ROW_GROUP_ROWS = 8192


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def object_path(uri):
    assert uri.startswith("s3://"), uri
    return "/" + uri.removeprefix("s3://")


def write_disjoint(table, source):
    projected = f"(SELECT {scale.PROJECTION} FROM {source}) AS projected"
    lo, hi = map(int, scale.trino(f"SELECT min(grp) FILTER (WHERE grp>=0), max(grp) FROM {projected}").split())
    middle = (lo + hi) // 2
    for op in ("<=", ">"):
        statement = f"INSERT INTO {table} SELECT * FROM {projected} WHERE grp {op} {middle}"
        subprocess.run(scale.fdw.trino_command(
            statement, "--session", f"iceberg.parquet_writer_row_group_max_row_count={ROW_GROUP_ROWS}",
            "--session", "iceberg.parquet_writer_batch_size=2048"), check=True, timeout=900)


def manifest_traversal(f, s3, paths, bounds, field, band):
    """Read one explicitly selected set of small fixture manifests. The list has already been read."""
    f.requests.clear()
    matched = set()
    for path in sorted(paths):
        with s3.open_input_file(path[1:]) as source:
            assert 0 < source.size() <= 8 * 1024 * 1024
            contents = source.read()
        with DataFileReader(BytesIO(contents), DatumReader()) as entries:
            lo, hi = bounds[path]
            for entry in entries:
                if entry["status"] not in (0, 1):
                    continue
                data = entry["data_file"]
                value = data["partition"][field]
                assert data["content"] == 0 and lo <= value <= hi
                if value == band:
                    matched.add(object_path(data["file_path"]))
    assert matched == f.layout[band]
    scale.capture(f.requests)
    assert {unquote(urlsplit(r[2]).path) for r in f.requests} == set(paths)
    return scale.io_totals(f.requests)


def inspect_layout(f, band):
    """Independently read the Avro summaries and selected Parquet footers outside the samples."""
    spec, = f.md["partition-specs"]
    part, = spec["fields"]
    schema, = f.md["schemas"]
    group, = [field for field in schema["fields"] if field["name"] == "grp"]
    assert (part["transform"], part["source-id"], group["type"]) == ("identity", group["id"], "long")
    snap, = [s for s in f.md["snapshots"] if s["snapshot-id"] == f.pin]
    s3 = scale.reader.fixture_s3(f.storage)
    manifest_list = object_path(snap["manifest-list"])
    f.requests.clear()
    with s3.open_input_file(manifest_list[1:]) as source, DataFileReader(source, DatumReader()) as records:
        manifests = {}
        for record in records:
            assert record["content"] == 0 and record["partition_spec_id"] == spec["spec-id"]
            summary, = record["partitions"]
            lower, upper = summary["lower_bound"], summary["upper_bound"]
            assert len(lower) == len(upper) == 8 and not summary["contains_null"]
            path = object_path(record["manifest_path"])
            assert path not in manifests
            manifests[path] = [int.from_bytes(v, "little", signed=True) for v in (lower, upper)]
    eligible = {p for p, (lo, hi) in manifests.items() if lo <= band <= hi}
    assert len(manifests) > len(eligible) > 0
    _, list_io = scale.capture(f.requests)
    visits = {name: manifest_traversal(f, s3, paths, manifests, part["name"], band)
              for name, paths in (("all_manifest_objects", manifests), ("eligible_manifest_objects", eligible))}
    f.requests.clear()
    footers = {}
    for path in sorted(f.layout[band]):
        with s3.open_input_file(path[1:]) as source:
            footer = pq.ParquetFile(source).metadata
            col, = [i for i in range(footer.num_columns) if footer.schema.column(i).name == "item"]
            bounds = []
            for i in range(footer.num_row_groups):
                stats = footer.row_group(i).column(col).statistics
                assert stats and stats.has_min_max
                bounds.append([stats.min, stats.max])
            footers[path] = bounds
    _, footer_io = scale.capture(f.requests, allowed_files=f.layout[band])
    # Retain at least one qualifying group in every eligible file. The range
    # then cuts within those files; the set of surviving files stays fixed.
    threshold = max(sorted(lo for lo, _ in groups)[len(groups)//2] for groups in footers.values())
    kept = sum(lo <= threshold for groups in footers.values() for lo, _ in groups)
    count = sum(map(len, footers.values()))
    assert 0 < kept < count
    return manifest_list, manifests, footers, threshold, {"manifest_list": list_io, "footers": footer_io, **visits}


def trace(requests, files, manifest_list, manifest_ids):
    """Split successful signed requests into disjoint physical components."""
    by_file, by_manifest = defaultdict(list), defaultdict(list)
    metadata, lists, other = [], [], []
    for r in requests:
        path = unquote(urlsplit(r[2]).path)
        if path in files:
            by_file[path].append(r)
            continue
        assert not path.endswith(".parquet"), path
        metadata.append(r)
        if path in manifest_ids:
            by_manifest[manifest_ids[path]].append(r)
        elif path == manifest_list:
            lists.append(r)
        else:
            other.append(r)
    def signature(records):
        return digest(sorted((r[1], unquote(urlsplit(r[2]).path), r[3] or "", r[4], r[6]) for r in records))

    return {"manifest_list": scale.io_totals(lists), "manifests": {i: scale.io_totals(rs) for i, rs in by_manifest.items()},
            "other_metadata": scale.io_totals(other), "shared": scale.io_totals(metadata),
            "metadata_sha256": signature(metadata), "request_sha256": signature(requests), "observed": scale.io_totals(requests)}, {
                p: scale.io_totals(rs) for p, rs in by_file.items()}


def bound_scope(f, arm, full_geometry):
    reader = [f.receipt["local_client_install_module_sha256"], arm, f.receipt["reader_settings"],
              f.receipt["effective_scan_settings"], "signed-loopback-s3"]
    if arm == "managed_on":
        full = scale.file_pass_scope(f.db, f.role, f.admin, f.md, f.pin, full_geometry, reader)
    else:
        # The FDW uses its own foreign server and mapping on the same snapshot.
        f.admin.execute("""SELECT ft.ftrelid, s.oid, r.oid, um.oid FROM pg_foreign_table ft
            JOIN pg_foreign_server s ON s.oid=ft.ftserver JOIN pg_user_mapping um ON um.umserver=s.oid
            JOIN pg_roles r ON r.oid=um.umuser WHERE ft.ftrelid='published'::regclass AND r.rolname=%s
            AND %s=ANY(ft.ftoptions) AND %s=ANY(s.srvoptions) AND has_table_privilege(r.oid, ft.ftrelid, 'SELECT')
            AND has_server_privilege(r.oid, s.oid, 'USAGE')""",
                        (f.role, f"snapshot_id={f.pin}", f"expected_table_uuid={f.md['table-uuid']}"))
        admission, = f.admin.fetchall()
        full = {"visibility": digest([f.db, admission]), "table_uuid": f.md["table-uuid"], "snapshot_id": str(f.pin),
                "geometry": digest(full_geometry), "reader_profile": digest(reader)}
    return full


def freeze(driver, f, arm, paths, selected, files, baseline, manifests, eligible, band, threshold):
    geometry = [paths, f.md["schemas"], f.md["partition-specs"], scale.COLUMNS]
    full = bound_scope(f, arm, [geometry, sorted(manifests), "whole-files"])
    # Hold the pin, authorization, read policy and file ordinals fixed. Only
    # the metadata traversal or the within-file coverage differs across targets.
    targets = {name: {"selected": selected, "demand": "complete_files_once", "scope": {**full, "geometry": geom}}
               for name, geom in (("whole_band", full["geometry"]),
                                  ("selected_manifests", digest([geometry, sorted(eligible), "whole-files"])),
                                  ("within_file", digest([geometry, sorted(manifests), ["grp", band, "item<=", threshold]])))}
    request = {"scope": full, "shared": baseline["shared"], "observed": baseline["observed"],
               "files": [files[p] for p in paths], "targets": targets}
    forecasts = json.loads(subprocess.check_output([driver], input=json.dumps(request), text=True, timeout=30))
    assert forecasts["whole_band"] and forecasts["within_file"] is None and forecasts["selected_manifests"] is None
    return {"request": request, "forecasts": forecasts}


def qualify(scale_name, pin, driver):
    with scale.prepared_scale(scale_name, 1, pin, sorted_writer=write_disjoint) as f:
        receipt = f.receipt
        band = (f.low + f.high) // 2
        paths = sorted(set.union(*f.layout.values()))
        selected = [i for i, path in enumerate(paths) if path in f.layout[band]]
        manifest_list, manifests, footers, threshold, acquisition = inspect_layout(f, band)
        ids = {path: i for i, path in enumerate(sorted(manifests))}
        eligible = {p for p, (lo, hi) in manifests.items() if lo <= band <= hi}
        receipt["fixture_sha256"] = sha256(Path(__file__).read_bytes()).hexdigest()
        with driver.open("rb") as executable:
            receipt["driver_sha256"] = file_digest(executable, "sha256").hexdigest()
        receipt["layout"] = {"band": band, "threshold": threshold, "writer_row_group_max_rows": ROW_GROUP_ROWS,
                             "manifests": {ids[p]: bounds for p, bounds in manifests.items()},
                             "eligible_manifests": sorted(ids[p] for p in eligible),
                             "item_bounds_by_file_ordinal": {i: footers[paths[i]] for i in selected},
                             "inspection_io": acquisition}
        for name, pred, allowed in (("all", f"grp BETWEEN {min(f.layout)} AND {max(f.layout)}", set(paths)),
                                    ("whole_band", f"grp={band}", f.layout[band]),
                                    ("within_file", f"grp={band} AND item<={threshold}", f.layout[band])):
            expected = scale.reference(f"(SELECT {scale.PROJECTION} FROM {f.src}) AS projected", pred)
            assert expected == scale.reference(f.pinned, pred)
            rows = sum(row[2] for row in expected)
            assert rows > 0
            if name == "all":
                assert rows == receipt["source_rows"]
            elif name == "within_file":
                assert rows < receipt["shapes"]["whole_band"]["rows"]
            shape = {"predicate": pred, "rows": rows, "result_sha256": digest(expected), "arms": {}}
            receipt["shapes"][name] = shape
            for arm in ("managed_on", "fdw_on"):
                sample = scale.sample(f.db, f.role, arm, pred, expected, f.requests, allowed, f.admin)
                physical, file_io = trace(f.requests, allowed, manifest_list, ids)
                shape["arms"][arm] = {"sample": sample, "trace": physical}
                if name == "whole_band":
                    base = receipt["shapes"]["all"]["arms"][arm]
                    same_metadata = physical["metadata_sha256"] == base["trace"]["metadata_sha256"]
                    shape["arms"][arm]["same_metadata_as_calibration"] = same_metadata
                    if same_metadata:
                        assert physical["observed"] == base["control"]["forecasts"]["whole_band"]
                coverage = sample["managed_published"] if arm == "managed_on" else sample
                if arm == "managed_on":
                    assert coverage["scope"] == "backend_executor_calls" and not coverage["parallel_workers_included"]
                    assert coverage["source"] == "tableam_getnextslot" and coverage["file_opens"] == len(allowed)
                if name != "all":
                    pairs = [pair for groups in footers.values() for pair in groups]
                    assert coverage["row_groups_examined"] == len(pairs)
                    expected_pruned = sum(lo > threshold for lo, _ in pairs) if name == "within_file" else 0
                    assert coverage["row_groups_pruned"] == expected_pruned
                if name == "all":
                    assert set(physical["manifests"]) == set(ids.values())
                    shape["arms"][arm]["control"] = freeze(driver, f, arm, paths, selected, file_io, physical,
                                                          manifests, eligible, band, threshold)
        return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--source-pin", type=int, required=True)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires Python assertions")
    result = qualify(args.scale, args.source_pin, args.driver.resolve(strict=True))
    args.output.write_text(json.dumps(result, indent=2) + "\n")
