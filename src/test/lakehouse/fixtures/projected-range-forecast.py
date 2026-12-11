"""Freeze per-file GET/byte forecasts before executing held-out row-group filters."""

import argparse
from base64 import b64encode
from hashlib import file_digest, sha256
from importlib import import_module
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit
import zlib

import pyarrow.parquet as pq

geom = import_module("reader-coverage-geometry")
scale = geom.scale


def narrow(table, predicate):
    return (
        f"SELECT grp, item % 17 AS item_band, count(*) FROM {table} WHERE {predicate} "
        "GROUP BY grp, item % 17 ORDER BY grp, item_band NULLS LAST"
    )


def file_geometry(f, path):
    f.requests.clear()
    with scale.reader.fixture_s3(f.storage).open_input_file(path[1:]) as source:
        size = source.size()
        meta = pq.ParquetFile(source).metadata
        length = meta.serialized_size + 8
        assert 8 <= length <= min(size - 4, 256 * 1024 + 8)
        footer = source.read_at(length, size - length)
    assert footer[-4:] == b"PAR1" and int.from_bytes(footer[-8:-4], "little") + 8 == len(footer) == length
    _, acquisition = scale.capture(f.requests, allowed_files={path})
    fields = [meta.schema.column(j).name for j in range(meta.num_columns)]
    assert fields == ["grp", "item", "qty"]  # the physical schema of this fixture's copy
    bounds, envelopes = [], []
    for i in range(meta.num_row_groups):
        group = meta.row_group(i)
        stats = group.column(fields.index("item")).statistics
        assert stats and stats.has_min_max
        bounds.append((stats.min, stats.max))
        spans = []
        for j in range(meta.num_columns):
            chunk = group.column(j)
            start = chunk.dictionary_page_offset if chunk.has_dictionary_page else chunk.data_page_offset
            spans.append((start, start + chunk.total_compressed_size))
        envelopes.append((min(a for a, _ in spans), max(b for _, b in spans)))
    assert len(bounds) >= 4 and all(a[1] <= b[0] for a, b in zip(envelopes, envelopes[1:]))
    return size, footer, fields, bounds, envelopes, acquisition


def targets(band, bounds):
    n = len(bounds)
    pivot = bounds[n // 2]
    conditions = {
        "prefix": (None, pivot[0]),
        "suffix": (pivot[1], None),
        "interior": (bounds[n // 3][0], bounds[2 * n // 3][1]),
        "point": (pivot[0], pivot[0]),
    }
    result = {}
    for name, (lo, hi) in conditions.items():
        clauses = [f"grp={band}"]
        if lo is not None:
            clauses.append(f"item>={lo}")
        if hi is not None:
            clauses.append(f"item<={hi}")
        retained = [
            i
            for i, (left, right) in enumerate(bounds)
            if (lo is None or right >= lo) and (hi is None or left <= hi)
        ]
        assert 0 < len(retained) < n
        result[name] = {"predicate": " AND ".join(clauses), "groups": retained}
    return result


def partition_trace(requests, path):
    shared, file_requests, ranges = [], [], []
    for r in requests:
        if unquote(urlsplit(r[2]).path) != path:
            shared.append(r)
            continue
        assert r[1] == "GET" and r[4] == 206 and r[5]
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", r[3] or "")
        assert match
        a, b = map(int, match.groups())
        assert b + 1 - a == r[6] > 0
        file_requests.append(r)
        ranges.append([a, b + 1])
    signature = geom.digest(
        sorted((r[1], unquote(urlsplit(r[2]).path), r[3] or "", r[4], r[6]) for r in shared)
    )
    return {
        "shared": scale.io_totals(shared),
        "shared_sha256": signature,
        "observed_file": scale.io_totals(file_requests),
        "ranges": sorted(ranges),
    }


def evaluate(f, arm, path, predicate, expected, query):
    policy = f.receipt["reader_settings"]
    sample = scale.sample(
        f.db,
        f.role,
        arm,
        predicate,
        expected,
        f.requests,
        {path},
        f.admin,
        query=query,
        expected_planner_settings=(policy["lakehouse.stats_source"], policy["lakehouse.stats_memo_tables"]),
    )
    return sample, partition_trace(f.requests, path)


def reference(f, predicate, query):
    expected = scale.reference(
        f"(SELECT {scale.PROJECTION} FROM {f.src}) AS projected", predicate, query=query
    )
    assert expected and expected == scale.reference(f.pinned, predicate, query=query)
    return expected


def predict(driver, local_footer, f, arm, selected_leaves, layout, trace, cases):
    path, size, footer_sha = layout
    scope = geom.bound_scope(
        f,
        arm,
        [
            "projected-ranges-v1",
            path,
            size,
            footer_sha,
            selected_leaves,
            f.md["current-schema-id"],
            f.md["default-spec-id"],
            trace["shared_sha256"],
        ],
    )
    queries = {name: {"groups": case["groups"]} for name, case in cases.items()}
    queries["partial"] = {"groups": None}
    queries["changed_profile"] = {
        "groups": queries["prefix"]["groups"],
        "scope": {**scope, "reader_profile": geom.digest(["different-policy"])},
    }
    control = {
        "scope": scope,
        "file_len": size,
        "leaves": selected_leaves,
        "ranges": trace["ranges"],
        "observed_file": trace["observed_file"],
        "shared": trace["shared"],
        "targets": queries,
    }
    forecast = json.loads(
        subprocess.check_output([driver, local_footer], input=json.dumps(control), text=True, timeout=30)
    )
    assert forecast["partial"] is None and forecast["changed_profile"] is None
    return {"leaves": selected_leaves, "scope": scope, "forecasts": forecast}


def qualify(scale_name, pin, driver):
    with scale.prepared_scale(
        scale_name, 1, pin, sorted_writer=geom.write_disjoint
    ) as f, TemporaryDirectory() as tmp:
        d = f.receipt
        # The statement-wide proxy sees planning and execution. Qualify the
        # recorded-statistics path; dynamic memo hits and misses need separate controls.
        assert d["reader_settings"]["lakehouse.stats_source"] == "recorded"
        band = (f.low + f.high) // 2
        (path,) = f.layout[band]
        size, footer, fields, bounds, envelopes, acquisition = file_geometry(f, path)
        cases = targets(band, bounds)
        local_footer = Path(tmp) / "footer.bin"
        local_footer.write_bytes(footer)
        footer_sha = sha256(footer).hexdigest()
        layout = (path, size, footer_sha)
        with driver.open("rb") as executable:
            d["driver_sha256"] = file_digest(executable, "sha256").hexdigest()
        d["fixture_sha256"] = sha256(Path(__file__).read_bytes()).hexdigest()
        d["geometry_fixture_sha256"] = sha256(Path(geom.__file__).read_bytes()).hexdigest()
        d["file"] = {
            "bytes": size,
            "footer_sha256": footer_sha,
            "footer_zlib_base64": b64encode(zlib.compress(footer)).decode(),
            "field_names": fields,
            "item_bounds": bounds,
            "envelopes": envelopes,
            "acquisition": acquisition,
        }
        d["band"] = band
        d["targets"] = cases
        queries = {"three_columns": (scale.grouped, [0, 1, 2]), "two_columns": (narrow, [0, 1])}
        for name, (query, leaves) in queries.items():
            expected = reference(f, f"grp={band}", query)
            shape = {"reference_sha256": geom.digest(expected), "calibration": {}, "held_out": {}}
            d["shapes"][name] = shape
            for arm in ("managed_on", "fdw_on"):
                sample, trace = evaluate(f, arm, path, f"grp={band}", expected, query)
                # Check the logical projection first. A host may transport extra
                # columns; test that specific hypothesis against the full pass.
                alternatives = (
                    [leaves] if len(leaves) == len(fields) else [leaves, list(range(len(fields)))]
                )
                candidates = [
                    predict(driver, local_footer, f, arm, mask, layout, trace, cases)
                    for mask in alternatives
                ]
                (accepted,) = [c for c in candidates if c["forecasts"]["prefix"] is not None]
                assert all(accepted["forecasts"][k] for k in cases)
                shape["calibration"][arm] = {
                    "sample": sample,
                    "trace": trace,
                    "candidates": candidates,
                    "compatible_leaves": accepted["leaves"],
                }
        # All four full-pass calibrations and all candidate forecasts precede the probes.
        for name, (query, _) in queries.items():
            shape = d["shapes"][name]
            for case, target in cases.items():
                expected = reference(f, target["predicate"], query)
                outcome = {
                    "result_sha256": geom.digest(expected),
                    "matching_rows": sum(r[2] for r in expected),
                    "arms": {},
                }
                shape["held_out"][case] = outcome
                for arm in ("managed_on", "fdw_on"):
                    sample, wire = evaluate(f, arm, path, target["predicate"], expected, query)
                    base = shape["calibration"][arm]
                    (c,) = [v for v in base["candidates"] if v["leaves"] == base["compatible_leaves"]]
                    predicted = c["forecasts"][case]
                    assert wire["shared_sha256"] == base["trace"]["shared_sha256"]
                    cv = sample.get("managed_published", sample)
                    assert cv["row_groups_examined"] == len(bounds) and cv["row_groups_pruned"] == len(
                        bounds
                    ) - len(target["groups"])
                    retained = [envelopes[i] for i in target["groups"]]
                    replay = [
                        r
                        for r in base["trace"]["ranges"]
                        if r[0] >= size - len(footer)
                        or any(lo <= r[0] and r[1] <= hi for lo, hi in retained)
                    ]
                    outcome["arms"][arm] = {
                        "sample": sample,
                        "file": wire["observed_file"],
                        "ranges_sha256": geom.digest(wire["ranges"]),
                        "ranges_match": replay == wire["ranges"],
                        "shared_sha256": wire["shared_sha256"],
                        "totals_match": predicted["file"] == wire["observed_file"]
                        and predicted["with_shared"] == scale.io_totals(f.requests),
                    }
        return d


def projection_parity(shapes):
    parity = {}
    for name, leaves in (("three_columns", [0, 1, 2]), ("two_columns", [0, 1])):
        shape = shapes[name]
        managed = shape["calibration"]["managed_on"]
        fdw = shape["calibration"]["fdw_on"]
        held_out = {}
        for case, observation in shape["held_out"].items():
            arms = observation["arms"]
            held_out[case] = (
                arms["managed_on"]["file"] == arms["fdw_on"]["file"]
                and arms["managed_on"]["ranges_sha256"] == arms["fdw_on"]["ranges_sha256"]
            )
        parity[name] = {
            "expected_leaves": leaves,
            "calibration_match": managed["compatible_leaves"] == fdw["compatible_leaves"] == leaves
            and managed["trace"]["observed_file"] == fdw["trace"]["observed_file"]
            and managed["trace"]["ranges"] == fdw["trace"]["ranges"],
            "held_out": held_out,
        }
    return parity


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", choices=scale.SOURCES, required=True)
    parser.add_argument("--source-pin", type=int, required=True)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--require-projection-parity",
        action="store_true",
        help="require both readers to fetch identical Parquet ranges for the requested leaves",
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("qualification requires Python assertions")
    result = qualify(args.scale, args.source_pin, args.driver.resolve(strict=True))
    if args.require_projection_parity:
        result["projection_parity"] = projection_parity(result["shapes"])
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if not all(
        v["ranges_match"] and v["totals_match"]
        for s in result["shapes"].values()
        for h in s["held_out"].values()
        for v in h["arms"].values()
    ):
        raise SystemExit("held-out cost or range footprint diverged; see receipt")
    if args.require_projection_parity and not all(
        shape["calibration_match"] and all(shape["held_out"].values())
        for shape in result["projection_parity"].values()
    ):
        raise SystemExit("managed and FDW Parquet projection footprints diverged; see receipt")
