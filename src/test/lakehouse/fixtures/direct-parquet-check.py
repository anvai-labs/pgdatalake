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
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
CORE = HERE.parents[2] / "backend/access/lakehouse/core"


def exercise(root, tagged):
    count = 25_013
    fields = [("id", pa.int64()), ("label", pa.string()), ("omit", pa.float64()),
              ("amount", pa.decimal128(18, 2))]
    schema = pa.schema([
        pa.field(name, typ, metadata={"PARQUET:field_id": str(i + 3)} if tagged else None)
        for i, (name, typ) in enumerate(fields)
    ])
    source = pa.Table.from_arrays([
        range(count),
        [f"value-λ{i}" if i % 3 else None for i in range(count)],
        range(count),
        [Decimal(i - 14_000).scaleb(-2) if i % 7 else None for i in range(count)],
    ], schema=schema)
    run = root / ("tagged" if tagged else "bare")
    run.mkdir()
    path = run / "input.parquet"
    pq.write_table(source, path, compression="snappy", row_group_size=3891)
    # The fixture owns the source and issues the pin before the consumer opens it.
    (run / "pin").write_bytes(sha256(path.read_bytes()).digest())
    subprocess.run(["cargo", "run", "--manifest-path", str(root / "Cargo.toml"),
                    "--offline", "--quiet", "--", str(path.stat().st_size)], cwd=run, check=True)
    output = pq.ParquetFile(run / "output.parquet")
    expected = source.select(["amount", "label", "id"])
    if not expected.equals(output.read(), check_metadata=True):
        raise AssertionError("projected schema, field IDs or row values changed")
    if output.num_row_groups != 13 or output.metadata.row_group(0).column(0).compression != "ZSTD":
        raise AssertionError("unexpected output grouping or codec")
    print(f"{run.name} Parquet, {count} projected rows, schema and values match")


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
