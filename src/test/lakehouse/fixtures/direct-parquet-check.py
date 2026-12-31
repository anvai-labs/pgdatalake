"""Exercise the source-only Reader and Writer together, without a PostgreSQL host.

Run with PyArrow and a populated Cargo cache for the locked core workspace.
Set CARGO_TARGET_DIR to an absolute build directory to reuse compiled dependencies.
"""

from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
CORE = HERE.parents[2] / "backend/access/lakehouse/core"


def check_membership(source, observed):
    # Positive membership observes existence only. Enumerate the distinct
    # original pairs so the independent self-join stays small under skew.
    pairs = {(k, v) for k, v in zip(source["device"].to_pylist(), source["channel"].to_pylist())
             if k is not None and v is not None}
    members = {k for k, v in pairs if any(k == other and v != w for other, w in pairs)}
    if not members or members == {k for k, _ in pairs}:
        raise AssertionError("fixture needs both qualifying and rejected keys")
    expected = [i for i, k in zip(source["id"].to_pylist(), source["device"].to_pylist())
                if k in members]

    # The host groups the reader's projection. A null discriminator cannot
    # qualify a group, but such an outer row can still match a qualifying key.
    groups = observed.select(["device", "channel"]).drop_null().group_by("device").aggregate(
        [("channel", "count_distinct")])
    keys = groups.filter(pc.greater(groups["channel_count_distinct"], 1))["device"]
    actual = observed.filter(pc.is_in(observed["device"], value_set=keys))["id"]
    if actual.to_pylist() != expected:
        raise AssertionError("grouped membership changed the outer row identities or multiplicities")


def exercise(root, tagged):
    count = 25_013
    fields = [("id", pa.int64()), ("label", pa.string()), ("omit", pa.float64()),
              ("amount", pa.decimal128(18, 2)), ("device", pa.int32()), ("channel", pa.int64())]
    schema = pa.schema([
        pa.field(name, typ, metadata={"PARQUET:field_id": str(i + 3)} if tagged else None)
        for i, (name, typ) in enumerate(fields)
    ])
    # Dense repeated keys. Only the final batch adds a second value,
    # differing above bit 31. Also cover null keys and null-only groups.
    width = 64
    devices = [i % width for i in range(count - 5)]
    channels = [None if i % 17 == 0 else 7 for i in range(len(devices))]
    for i in range(len(devices) - width, len(devices)):
        if devices[i] % 2 == 0:
            channels[i] = 7 + (1 << 32)
    devices.extend([None, None, -1, -1, -2])
    channels.extend([1, 2, None, None, 7])
    source = pa.Table.from_arrays([
        range(count),
        [f"value-λ{i}" if i % 3 else None for i in range(count)],
        range(count),
        [Decimal(i - 14_000).scaleb(-2) if i % 7 else None for i in range(count)],
        devices, channels,
    ], schema=schema)
    run = root / ("tagged" if tagged else "bare")
    run.mkdir()
    path = run / "input.parquet"
    pq.write_table(source, path, compression="snappy", row_group_size=3891)
    # The fixture owns the source and issues the pin before the consumer opens it.
    (run / "pin").write_bytes(sha256(path.read_bytes()).digest())
    subprocess.run(["cargo", "run", "--release", "--manifest-path", str(root / "Cargo.toml"),
                    "--offline", "--quiet", "--", str(path.stat().st_size)], cwd=run, check=True)
    output = pq.ParquetFile(run / "output.parquet")
    expected = source.select(["amount", "label", "id", "channel", "device"])
    if not expected.equals(output.read(), check_metadata=True):
        raise AssertionError("projected schema, field IDs or row values changed")
    if output.num_row_groups != 13 or output.metadata.row_group(0).column(0).compression != "ZSTD":
        raise AssertionError("unexpected output grouping or codec")
    readback = pq.ParquetFile(run / "readback.parquet").read()
    if not source.select(["id", "label", "device", "channel"]).equals(readback):
        raise AssertionError("the set reader changed projected rows")
    check_membership(source, readback)
    print(f"{run.name} Parquet, {count} projected rows, schema, values and membership match")


def main():
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        (root / "src").mkdir()
        shutil.copyfile(HERE / "direct_parquet_consumer.rs", root / "src/main.rs")
        shutil.copyfile(CORE / "Cargo.lock", root / "Cargo.lock")
        # Separate graph so the host feature selected by the core's workspace
        # cannot supply an undeclared dependency to this embedded consumer.
        (root / "Cargo.toml").write_text(f"""[package]
name = "direct-parquet-check"
version = "0.1.0"
edition = "2021"

[dependencies]
pgdatalake-core = {{ path = {json.dumps(str(CORE / "pgdatalake-core"))}, default-features = false }}
anvai-io-writer = {{ path = {json.dumps(str(CORE / "anvai-io-writer"))} }}
""")
        for tagged in (False, True):
            exercise(root, tagged)


if __name__ == "__main__":
    main()
