# What does it cost to reopen the same published snapshot?

This is a local reader experiment on a synthetic `store_sales` table. Read
[the contract](../../../specs/lakehouse/modules/23a-published-inventory.md)
before interpreting a hit. Each open rechecks its grant, resolves metadata
and obtains a decision from the object store for every manifest. The
process never shares a result set.

## Separate three decisions

* **Publication.** Keep one copy of the Parquet files in Garage. Publish
  an append with one file per child manifest, followed by metadata-only
  replacement snapshots at increasing entries per child. Widths are the
  distinct values of 1, 4, 16, 64 capped at the file count, then all files.
  File sequence, visibility, paths, metrics, order and data remain identical.
  Only publication can reduce the number of manifests to validate here.
* **Opening a snapshot.** For every pin, alternate the order of a normal
  reader and a reader with a 32 MiB inventory budget. Each has its own
  owner. Pass zero includes a cold open for both. Report it separately from
  the remaining opens per arm. Compare 1, 4 and 8 concurrent validations
  using a 2 KiB prefix. Also measure the serial one-byte probe at SF1.
* **Reading Parquet.** Compare arms with the same data-cache setting. A
  separate 256 MiB data cache is initially empty for each pin and arm in
  `data-cache-prefix`. `remote` and `remote-prefix` read data on every
  pass. Project `ss_ticket_number` and hash every value in delivery order
  as a validity byte and a little-endian signed 64-bit integer, using zero
  for the payload of a null. Verify the result against independent PyArrow
  decoding. This experiment has no SQL optimizer or result cache.

`open_us` includes opening the stream through admission. `total_us` also
includes fetching data, decoding, pulling all batches and hashing the
projection. Signed GET counts are from a fresh S3 request meter on each
open. The meter sees object-store HTTP requests through response headers.
It cannot count retries internal to the HTTP client. The binary rejects
non-2xx observations, unfinished requests and non-GET operations. Payload
bytes come from the reader counters in a single-trial process. They exclude
headers, TLS, publishing, catalog RPCs and billing overhead. A resolver
callback returns the local assignment. There is no REST round trip. Do
not use global counter differences to meter concurrent production queries.

## Reproduce

Use a Linux host with Docker, a Rust toolchain and Python 3.12. Use a
fresh work directory on disk. Keep the generated Garage configuration,
keys, publication and logs private. The disposable node uses the existing
Docker bridge, rejects overlap with `192.168.1.0/24` and exposes S3 on
loopback only. From the repository root, in a single Bash shell, run

```bash
set -euo pipefail
umask 077
repo=$PWD
work=$repo/build/inventory-trial
mkdir -p "$repo/build"
mkdir "$work"
tools=$repo/scripts/perf/published_inventory
core=$repo/src/backend/access/lakehouse/core
python3.12 -m venv "$work/venv"
py=$work/venv/bin/python
"$py" -m pip install -r "$tools/requirements.txt"
(cd "$tools" && "$py" -m unittest -v test_inventory.py)
export CARGO_TARGET_DIR=$work/target
export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
(cd "$core" && cargo test --locked -p pgdatalake-core --example published_inventory &&
  cargo build --locked --release -p pgdatalake-core --example published_inventory)
cp "$CARGO_TARGET_DIR/release/examples/published_inventory" "$work/reader"
git rev-parse HEAD > "$work/source"
sha256sum "$work/reader"
```

The measured inputs were the local unpartitioned Iceberg v2 tables from
the ProximaDB native SQL qualification. To supply your own compatible
single-append tables set `source1` and `source10` to the absolute paths
of their pinned metadata JSON files and skip this block. To make new
synthetic sources with the same writer settings, use the optional DuckDB
generator. This needs its matching TPC-DS extension, memory for an Arrow
table and space for both generated databases. UUIDs and file boundaries
can differ between generations.

```bash
"$py" - "$work" <<'PY'
import sys
from pathlib import Path
from urllib.parse import unquote, urlsplit
import duckdb
from pyiceberg.catalog.memory import InMemoryCatalog

work = Path(sys.argv[1])
with duckdb.connect() as db:
    db.execute("INSTALL tpcds")
config = dict(threads=4, memory_limit="5GiB", autoinstall_known_extensions=False)
for scale in (1, 10):
    folder = work / f"sf{scale}"
    folder.mkdir()
    file = str(folder / "source.db")
    with duckdb.connect(file, config=config) as db:
        db.execute("LOAD tpcds")
        db.execute(f"CALL dsdgen(sf={scale})")
    with duckdb.connect(file, read_only=True, config=config) as db:
        batch = db.execute("SELECT * FROM store_sales").fetch_arrow_table()
    catalog = InMemoryCatalog("source", warehouse=folder.as_uri())
    catalog.create_namespace("fixture")
    table = catalog.create_table("fixture.store_sales", schema=batch.schema,
        location=(folder / "store_sales").as_uri(), properties={
            "format-version": "2", "write.parquet.row-group-limit": "65536",
            "write.target-file-size-bytes": "67108864",
            "write.parquet.compression-codec": "zstd"})
    table.append(batch)
    del batch
    (folder / "pin").write_text(unquote(urlsplit(table.metadata_location).path))
PY
source1=$(cat "$work/sf1/pin")
source10=$(cat "$work/sf10/pin")
```

Start a new Garage node and run all nine profiles sequentially. The
fixture helper requires the exact image digest. The exit trap retires
only the identified disposable node and its private configuration.

```bash
cd "$tools"
docker pull "$("$py" -c 'from garage_fixture import IMAGE; print(IMAGE)')"
"$py" garage_fixture.py start "$work/garage"
trap '"$py" garage_fixture.py stop "$work/garage"' EXIT
for sf in 1 10; do
    name=source$sf
    "$py" layouts.py "${!name}" "$work/layout-${sf}a" "$work/garage/client.json" \
        --prefix "scale-${sf}a"
done
while read -r sf mode concurrency; do
    "$work/reader" "$work/layout-${sf}a/fixture.json" "$work/garage/client.json" \
        3 "$mode" "$concurrency" > "$work/reader-${sf}a-$mode-$concurrency.jsonl"
done < <("$py" -c 'from evidence import PROFILES
for profile in PROFILES:
    print(*profile)')
"$py" evidence.py "$work" "$work/reader" "$work/evidence" --passes 3
"$py" garage_fixture.py stop "$work/garage"
trap - EXIT
```

The reader's third argument and `--passes` must match: three passes per arm
(RULES §10), of which the first is the cold open and the other two are warm, so
the warm summary covers two opens. With two warm opens the summary's median
is their mean and no min–max range is reported; `attempts.csv` keeps every
pass. The 2026-12-14 record used seven; re-check
its records with `--passes 7`.

The verifier opens the staged metadata, lists and children with PyIceberg,
checks sequence inheritance and unchanged physical records, and validates
the expected request mix, bytes, authorization work, cold fills and hits
for every arm. A missing or mismatched pair fails export. Only the redacted
`attempts.csv`, `medians.csv` and `receipts.json` belong in an evidence
bundle. These local engineering results cannot establish cloud latency,
service cost, or an audited TPC result.
