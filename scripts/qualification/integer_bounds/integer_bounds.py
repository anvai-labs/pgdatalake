#!/usr/bin/env python3
"""Are the integer bounds and counts in Iceberg manifests exactly those of the files?

`lakehouse.metadata_aggregates` answers min, max and count(column) from them
(spec 06r). The format only asks a bound to enclose the values, so a wider one
is legal and gives a wrong answer without a sign.

    integer_bounds.py foreign DIR      Parquet files to import, right and widened, with and without field IDs
    integer_bounds.py pyiceberg DIR    tables of the installed PyIceberg
    integer_bounds.py check DIR...     compare each manifest entry with the values of its file

DIR of `pyiceberg` gets three directories: `own` holds files that PyIceberg wrote
or rewrote, or whose right footers it imported, `widened` and `widened_ids` hold
imports of files whose footers claim more than their values, without and with
Iceberg field IDs. Releases before 0.11 refuse files with field IDs.
IntegerBounds.java does the same with Iceberg Java, from the output of `foreign`,
and adds `widened_joined`, such files joined by row groups. `check` needs PyIceberg and
exits 1 when a count or bound is not exact or a directory holds no bounds. One
that is left out is counted and passes, for the reader then scans. The widened
directories are the controls: `check` has to exit 1 on each.
"""
import random
import struct
import sys
from collections import Counter
from pathlib import Path

TABLES = 48
ENDS = {"i": (-2**31, 2**31 - 1), "l": (-2**63, 2**63 - 1)}
# The largest values of the widened files, and what their footers say instead.
MARKS = {"i": (0x11121314, 0x51121314, "<i"), "l": (0x2122232425262728, 0x6122232425262728, "<q")}


def column(rng, name, count):
    low, high = ENDS[name]
    kind = rng.randrange(6)
    if kind == 0:
        return [None] * count
    if kind == 1:
        span = (low, high)
    elif kind == 2:
        span = (-9, 9)
    else:
        middle = rng.randrange(low // 2, high // 2)
        span = (middle, middle + 1000)
    values = [None if kind % 2 and rng.random() < .3 else rng.randint(*span) for _ in range(count)]
    if kind == 4:
        # Extremes in one page of the last row group, NULLs alone in the first.
        values[:count // 2] = [None] * (count // 2)
        values[-1] = rng.choice((low, high))
    if kind == 5:
        values.sort(key=lambda value: (value is None, value or 0))
    return values


def rows(rng, wide=None):
    """One file or more of rows. `wide` is the type of `i` once it has become a long."""
    import pyarrow as pa
    count = rng.choice([1, 2, 500, 7000])
    return pa.table({"i": pa.array(column(rng, "l" if wide else "i", count), wide or pa.int32()),
                     "l": pa.array(column(rng, "l", count), pa.int64()),
                     "p": pa.array([n % 3 for n in range(count)], pa.int32())})


def write_foreign(directory):
    """Files another tool wrote. The widened ones differ in the footer alone."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    ids = pa.schema([pa.field(name, kind, metadata={"PARQUET:field_id": str(n)})
                     for n, (name, kind) in enumerate((("i", pa.int32()), ("l", pa.int64()), ("p", pa.int32())), 1)])
    for kind in ("right", "right_ids", "widened", "widened_ids"):
        (directory / kind).mkdir(parents=True, exist_ok=True)
    for seed in range(24):
        rng = random.Random(1000 + seed % 12)
        table = rows(rng) if seed < 12 else rows(rng).cast(ids)
        pq.write_table(table, directory / ("right" if seed < 12 else "right_ids") / f"{seed}.parquet",
                       row_group_size=rng.choice([300, 100000]), data_page_size=rng.choice([64, 1 << 20]),
                       use_dictionary=seed % 2 == 0)
    for seed in range(6):
        table = pa.table({"i": pa.array([seed, MARKS["i"][0], None], pa.int32()),
                          "l": pa.array([MARKS["l"][0], None, seed], pa.int64()),
                          "p": pa.array([0, 1, 2], pa.int32())})
        table = table if seed < 3 else table.cast(ids)
        path = directory / ("widened" if seed < 3 else "widened_ids") / f"{seed}.parquet"
        pq.write_table(table, path, use_dictionary=False)
        data = bytearray(path.read_bytes())
        start = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]
        footer = bytes(data[start:])
        for value, claimed, form in MARKS.values():
            assert struct.pack(form, value) in footer, path
            footer = footer.replace(struct.pack(form, value), struct.pack(form, claimed))
        path.write_bytes(bytes(data[:start]) + footer)
        assert pq.read_table(path).equals(table)


def write_pyiceberg(directory):
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, LongType, NestedField
    write_foreign(directory / "foreign")
    schema = Schema(NestedField(1, "i", IntegerType(), required=False), NestedField(2, "l", LongType(), required=False),
                    NestedField(3, "p", IntegerType(), required=False))
    for kind in ("own", "widened", "widened_ids"):
        root = directory / kind
        root.mkdir(parents=True, exist_ok=True)
        catalog = SqlCatalog("bounds", uri=f"sqlite:///{root}/catalog.db", warehouse=f"file://{root}")
        catalog.create_namespace("t")
        for foreign in ("right", "right_ids") if kind == "own" else (kind,):
            table = catalog.create_table(f"t.{foreign}", schema)
            try:
                table.add_files([str(path) for path in sorted((directory / "foreign" / foreign).glob("*.parquet"))])
            except NotImplementedError as refusal:
                if not foreign.endswith("_ids"):
                    raise
                print("refused:", foreign, str(refusal)[-60:])
        if kind != "own":
            continue
        for seed in range(TABLES):
            rng = random.Random(seed)
            table = catalog.create_table(f"t.s{seed}", schema, properties={
                "write.parquet.row-group-limit": rng.choice(["300", "1048576"]),
                "write.parquet.page-size-bytes": rng.choice(["64", "1048576"]),
                "write.parquet.dict-size-bytes": rng.choice(["64", "2097152"]),
                "write.metadata.metrics.default": rng.choice(["truncate(16)", "truncate(2)", "full"])})
            if seed % 4 == 1:
                with table.update_spec() as spec:
                    spec.add_identity("p")
            for _ in range(rng.choice([1, 3])):
                table.append(rows(rng))
            if seed % 4 == 2:
                # Files that keep some of their rows are written again.
                table.delete(f"i > {rng.randrange(-5, 5)}")
                table.delete("p = 1")
            if seed % 4 == 3:
                table.overwrite(rows(rng), overwrite_filter="p = 0")
                with table.update_schema() as change:
                    change.update_column("i", LongType())
                table.append(rows(rng, pa.int64()))


def check(directory):
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from pyiceberg.table import StaticTable
    seen, writers, wrong = Counter(exact=0), set(), []
    last = {}
    for path in directory.rglob("*.metadata.json"):
        # 00012-uuid.metadata.json or v12.metadata.json
        number = int(path.name.split("-")[0].split(".")[0].lstrip("v"))
        last[path.parent] = max(last.get(path.parent, (-1, path)), (number, path))
    for _, metadata in sorted(last.values()):
        table = StaticTable.from_metadata(str(metadata))
        entries = {}  # manifest path -> its entries, for snapshots share manifests
        for snapshot in table.metadata.snapshots:
            for manifest in snapshot.manifests(table.io):
                entries[manifest.manifest_path] = [
                    entry.data_file for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True)]
        fields = {field.name: field.field_id for field in table.schema().fields}
        for file in (file for files in entries.values() for file in files):
            name = file.file_path
            data = pq.ParquetFile(name.removeprefix("file://").removeprefix("file:"))
            writers.add(data.metadata.created_by)
            content = data.read()
            if file.record_count != content.num_rows:
                seen["wrong row count"] += 1
                wrong.append((name, "rows", file.record_count, content.num_rows))
            for column_name in ("i", "l"):
                key, values = fields[column_name], content[column_name]
                counts = (file.value_counts or {}).get(key), (file.null_value_counts or {}).get(key)
                bounds = [None if raw is None else int.from_bytes(raw, "little", signed=True)
                          for raw in ((file.lower_bounds or {}).get(key), (file.upper_bounds or {}).get(key))]
                ends = pc.min_max(values).as_py()
                have = (*counts, *bounds)
                want = (len(values), values.null_count, ends["min"], ends["max"])
                if have == want:
                    state = "exact" if ends["min"] is not None else "exact, all NULL"
                elif None in have and all(a in (None, b) for a, b in zip(have, want)):
                    state = "left out"
                else:
                    state = "wrong"
                    wrong.append((name.rsplit("/", 1)[1], column_name, have, want))
                seen[state] += 1
    print(directory, dict(seen), sorted(writers), wrong[:2], flush=True)
    return seen["exact"] > 0 and not wrong


if __name__ == "__main__":
    task, *names = sys.argv[1:]
    if not names:
        sys.exit("name a directory")
    directories = [Path(name).resolve() for name in names]
    if task == "check":
        sys.exit(0 if all([check(directory) for directory in directories]) else 1)
    {"foreign": write_foreign, "pyiceberg": write_pyiceberg}[task](directories[0])
