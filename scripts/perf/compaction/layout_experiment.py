"""Prepare matched Parquet layouts and repeat the guarded q9 DuckDB control."""

import argparse
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from time import perf_counter

HERE = Path(__file__).resolve().parent
ARMS = ("uncompact", "compact")
BUCKETS = ((1, 20, 3672), (21, 40, 3392), (41, 60, 32784),
           (61, 80, 26032), (81, 100, 23982))
WRITER = {"compression": "zstd", "compression_level": 3, "use_dictionary": True,
          "write_statistics": True, "data_page_version": "1.0"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checked_bytes(path, expected_digest, label):
    content = path.read_bytes()
    require(hashlib.sha256(content).hexdigest() == expected_digest, f"{label} SHA-256 mismatch")
    return content


def emit(record):
    print(json.dumps(record, allow_nan=False), flush=True)


def filename(value):
    require(isinstance(value, str) and Path(value).name == value and value.endswith(".parquet"),
            "Parquet filename must be a local basename")
    return value


def verify_files(directory, entries):
    names = [filename(entry["file"]) for entry in entries]
    require(names and len(set(names)) == len(names), f"missing or duplicate files for {directory.name}")
    require(set(names) == {path.name for path in directory.glob("*.parquet")},
            f"unexpected Parquet file set for {directory.name}")
    paths = [directory / name for name in names]
    for path, entry in zip(paths, entries, strict=True):
        require(path.stat().st_size == entry["size_bytes"], f"file size mismatch for {path.name}")
        require(sha256_file(path) == entry["sha256"], f"file SHA-256 mismatch for {path.name}")
    return paths


def verify_source(root, manifest, scale):
    directory = root / f"sf{scale}"
    entry = manifest["inputs"][str(scale)]
    fact = verify_files(directory / "store_sales", entry["store_sales"])
    reason = verify_files(directory / "reason", entry["reason"])
    require(len(reason) == 1, "the reason binding requires one file")
    return fact, reason[0]


def read_groups(paths):
    import pyarrow.parquet as pq

    for path in paths:
        source = pq.ParquetFile(path)
        for index in range(source.num_row_groups):
            yield source.read_row_group(index, use_threads=True)


def write_packed(inputs, output, groups_per_file):
    import pyarrow.parquet as pq

    output.mkdir(parents=True)
    start = perf_counter()
    writer = None
    try:
        for index, group in enumerate(read_groups(inputs)):
            if index % groups_per_file == 0:
                if writer is not None:
                    writer.close()
                target = output / f"part_{index // groups_per_file:04d}.parquet"
                writer = pq.ParquetWriter(target, group.schema, **WRITER)
            writer.write_table(group, row_group_size=group.num_rows)
    finally:
        if writer is not None:
            writer.close()
    return perf_counter() - start


def file_geometry(files):
    import pyarrow.parquet as pq

    result = []
    for path in files:
        footer = pq.read_metadata(path)
        groups = [footer.row_group(index) for index in range(footer.num_row_groups)]
        result.append({
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "sha256": sha256_file(path),
            "rows": footer.num_rows,
            "row_groups": [group.num_rows for group in groups],
            "row_group_compressed_bytes": [
                sum(group.column(index).total_compressed_size for index in range(group.num_columns))
                for group in groups
            ],
        })
    return result


def totals(files):
    return {"files": len(files), "rows": sum(file["rows"] for file in files),
            "bytes": sum(file["size_bytes"] for file in files),
            "row_groups": [rows for file in files for rows in file["row_groups"]]}


def prove_rows(original, uncompact, compact):
    rows = 0
    for index, (source, before, after) in enumerate(
            zip(read_groups(original), read_groups(uncompact), read_groups(compact), strict=True)):
        require(source.equals(before) and before.equals(after),
                f"all-column row-group values differ at group {index}")
        rows += after.num_rows
    return rows


def prepare_scale(root, source_files, reason, count, packing, manifest_digest):
    import pyarrow as pa
    import pyarrow.parquet as pq

    folders = {arm: root / arm / "store_sales" for arm in ARMS}
    root.mkdir()
    shutil.copyfile(reason, root / "reason.parquet")
    baseline_seconds = write_packed(source_files, folders["uncompact"], packing["uncompact"])
    baseline = sorted(folders["uncompact"].glob("*.parquet"))
    compaction_seconds = write_packed(baseline, folders["compact"], packing["compact"])
    compact = sorted(folders["compact"].glob("*.parquet"))
    require(0 < len(compact) < len(baseline), "rewrite did not reduce the number of data files")
    started = perf_counter()
    layouts = {arm: file_geometry(files) for arm, files in zip(ARMS, (baseline, compact), strict=True)}
    summary = {arm: totals(files) for arm, files in layouts.items()}
    require(summary["uncompact"]["row_groups"] == summary["compact"]["row_groups"],
            "rewrite changed row-group boundaries")
    compressed = [[n for file in layouts[arm] for n in file["row_group_compressed_bytes"]]
                  for arm in ARMS]
    require(compressed[0] == compressed[1], "rewrite changed compressed column bytes within row groups")
    require(prove_rows(source_files, baseline, compact) == count["fact_rows"],
            "source row count differs from the input manifest")
    reason_rows = pq.read_metadata(root / "reason.parquet").num_rows
    require(reason_rows == count["reason_rows"], "reason row count differs from the input manifest")
    report = {
        "version": 1, "manifest_sha256": manifest_digest, "pyarrow_version": pa.__version__,
        "writer": WRITER, "packing": packing,
        "all_columns_match_source_and_both_layouts": True,
        "baseline_generation_seconds": baseline_seconds,
        "compaction_read_decode_write_seconds": compaction_seconds,
        "verification_seconds": perf_counter() - started,
        "summary": summary,
        "reason_file": {"file": "reason.parquet", "rows": reason_rows,
                        "size_bytes": reason.stat().st_size, "sha256": sha256_file(reason)},
        "layouts": layouts,
    }
    (root / "layout.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def literal_paths(paths):
    # DuckDB expands glob patterns even in an explicit read_parquet file list.
    names = [str(path.absolute()) for path in paths]
    require(all(not any(char in name for char in "*?[]") for name in names),
            "DuckDB requires literal Parquet paths without glob characters")
    return names


def source_reference(db, paths):
    terms = []
    for lo, hi, _ in BUCKETS:
        condition = f"ss_quantity BETWEEN {lo} AND {hi}"
        for field in ("*", "ss_ext_list_price", "ss_net_profit"):
            terms.append(f"count({field}) FILTER (WHERE {condition})")
            if field != "*":
                terms.append(f"sum({field}) FILTER (WHERE {condition})")
    statement = "SELECT " + ",".join(terms) + " FROM read_parquet(?, hive_partitioning=false)"
    buckets = db.execute(statement, [literal_paths(paths)]).fetchone()
    values = []
    for index, (_, _, threshold) in enumerate(BUCKETS):
        count, price_n, price_sum, profit_n, profit_sum = buckets[5*index:5*index+5]
        total, n = (price_sum, price_n) if count > threshold else (profit_sum, profit_n)
        values.append(Fraction(total) / n if n else None)
    return values


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def bind(db, table, paths):
    file_list = "[" + ",".join(sql_string(path) for path in literal_paths(paths)) + "]"
    db.execute(f"CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet({file_list}, hive_partitioning=false)")


def bench_scale(db, root, scale, source, reason, manifest_digest, oracle, query, pairs, directory):
    report = json.loads((root / "layout.json").read_text())
    require(report["manifest_sha256"] == manifest_digest, "layout input manifest does not match")
    require(report["all_columns_match_source_and_both_layouts"] is True, "layout row proof is missing")
    files = {arm: verify_files(root / arm / "store_sales", report["layouts"][arm]) for arm in ARMS}
    reason_path = root / "reason.parquet"
    require(sha256_file(reason_path) == sha256_file(reason) == report["reason_file"]["sha256"],
            "prepared reason file differs from the source")
    expected = [Fraction(v) if v is not None else None for v in oracle["rational_values"]]
    require(len(expected) == 5 and oracle["row_count"] == 1, "invalid guarded q9 oracle shape")
    require(source_reference(db, source) == expected, "source aggregate does not match the oracle")
    bind(db, "reason", [reason_path])
    first_digest = None
    for pair in range(pairs + 1):
        for arm in (ARMS if pair % 2 else reversed(ARMS)):
            bind(db, "store_sales", files[arm])
            if pair == 0:
                plan = db.execute("EXPLAIN (FORMAT JSON) " + query).fetchone()[1]
                emit({"kind": "plan", "scale": scale, "arm": arm, "plan": json.loads(plan)})
            profile_path = directory / "profile.json"
            profile_path.unlink(missing_ok=True)
            db.execute("PRAGMA enable_profiling='json'")
            db.execute("SET profiling_output=" + sql_string(profile_path))
            start = perf_counter()
            result = db.execute(query).fetchall()
            elapsed = perf_counter() - start
            db.execute("PRAGMA disable_profiling")
            require(len(result) == oracle["row_count"], "q9 result row count mismatch")
            cells = result[0]
            equal = [actual is None if target is None else
                     actual is not None and math.isclose(actual, float(target), rel_tol=1e-14, abs_tol=1e-14)
                     for actual, target in zip(cells, expected, strict=True)]
            require(all(equal), "q9 result differs from the source rational oracle")
            hex_values = [value.hex() if value is not None else None for value in cells]
            digest = hashlib.sha256(json.dumps(hex_values).encode()).hexdigest()
            if first_digest is None:
                first_digest = digest
            require(digest == first_digest, "q9 floating-point digest differs between observations")
            profile = json.loads(profile_path.read_text())
            emit({"kind": "warmup" if pair == 0 else "sample", "scale": scale, "pair": pair,
                  "arm": arm, "elapsed_seconds": elapsed, "rows": result, "row_count": len(result),
                  "float_hex_digest": digest, "verified_against_rational_oracle": True,
                  "profile": {key: profile[key] for key in
                              ("cpu_time", "total_bytes_read", "system_peak_buffer_memory")
                              if key in profile}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=HERE / "experiment.json")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("prepare", "measure"):
        subparser = commands.add_parser(command)
        subparser.add_argument("--source", type=Path, required=True)
        subparser.add_argument("--layouts", type=Path, required=True)
        subparser.add_argument("--scales", type=int, nargs="+")
        if command == "measure":
            subparser.add_argument("--sql", type=Path, default=HERE / "guarded-q9.sql")
            subparser.add_argument("--oracle", type=Path, default=HERE / "oracle.json")
            subparser.add_argument("--pairs", type=int, default=3)  # RULES §10
            subparser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()
    try:
        run(args)
    except (OSError, ValueError, KeyError) as error:
        parser.exit(1, f"layout experiment: {error}\n")


def run(args):
    manifest_bytes = args.manifest.read_bytes()
    manifest_digest = hashlib.sha256(manifest_bytes).hexdigest()
    manifest = json.loads(manifest_bytes)
    require(manifest["version"] == 1, "unsupported input manifest version")
    packing = manifest["packing"]
    require(1 <= packing["uncompact"] < packing["compact"], "invalid file packing targets")
    scales = args.scales or sorted(map(int, manifest["inputs"]))
    require(scales and all(str(scale) in manifest["inputs"] for scale in scales)
            and len(scales) == len(set(scales)), "invalid or repeated scale in the input manifest")
    if args.command == "measure":
        require(args.pairs > 0 and args.threads > 0, "pairs and threads must be positive")
        query = checked_bytes(args.sql, manifest["guarded_sql_sha256"], "SQL").decode()
        oracle = json.loads(checked_bytes(args.oracle, manifest["oracle_sha256"], "oracle"))
        require(oracle["version"] == 1, "unsupported oracle version")
    sources = {scale: verify_source(args.source, manifest, scale) for scale in scales}
    if args.command == "prepare":
        args.layouts.mkdir(parents=True, exist_ok=False)
        for scale, (source, reason) in sources.items():
            report = prepare_scale(args.layouts / f"sf{scale}", source, reason,
                                   manifest["inputs"][str(scale)], packing, manifest_digest)
            emit({"kind": "layout", "scale": scale, **report})
        return

    import duckdb

    config = {"threads": str(args.threads), "memory_limit": "8GB", "autoinstall_known_extensions": "false",
              "autoload_known_extensions": "false"}
    emit({"kind": "config", "engine": f"DuckDB {duckdb.__version__}", "transport": "local filesystem",
          "pairs": args.pairs, "threads": args.threads, "memory_limit": config["memory_limit"],
          "sql_sha256": manifest["guarded_sql_sha256"], "oracle_sha256": manifest["oracle_sha256"],
          "manifest_sha256": manifest_digest, "wire_counts_available": False})
    with duckdb.connect(config=config) as db, TemporaryDirectory(prefix="q9-profiles-") as scratch:
        for scale, (source, reason) in sources.items():
            bench_scale(db, args.layouts / f"sf{scale}", scale, source, reason, manifest_digest,
                        oracle["rows"][str(scale)], query, args.pairs, Path(scratch))


if __name__ == "__main__":
    main()
