# Anvai Lake I/O Reader Conformance Kit v1

Use the kit to replay the public wire, physical and embedded reader checks
outside a PostgreSQL checkout. The Anvai Lake I/O workspace source ZIP
contains the current combined Rust and Python workspace without PostgreSQL
C sources or SQL. Its directory names stay compatible with the build.
The separate pgdatalake PostgreSQL 19 FDW
source archive carries the PGXS build, shared C source checker, SQL and
current Rust workspace. It is the existing combined implementation including
writes. None of these archives grants a supported runtime profile or write authority.

## Prepare one source candidate

Use Linux, Git and Python 3.10 or newer. From the checkout run the following
with a new output directory. The producer reads committed HEAD only. It packages raw Git
blobs with fixed ZIP timestamps. Local time zones and checkout line-ending
conversion must not change the bytes of a committed wire example.

```sh
python3 scripts/reader_conformance.py build candidate
```

Keep the emitted SHA-256 with the reviewed release record. Distribute
`manifest.json` and the required ZIP files. Record the commit, Git core
tree ID, archive SHA-256 and each host's own build and test receipts.
The v1 manifest describes unsigned source inputs. A consumer needs a
trusted copy of the script and a manifest digest from an independent
trusted channel. A digest supplied by the download itself proves no origin.

## Verify and run

Set PIN to the trusted digest. The script needs no repository to unpack.
Use fresh directories. Do not run Python with assertions disabled.

```sh
python3 scripts/reader_conformance.py unpack candidate reader kit --sha256 "$PIN"
python3 scripts/reader_conformance.py unpack candidate workspace io --sha256 "$PIN"
python3 scripts/reader_conformance.py unpack candidate stock pg19 --sha256 "$PIN"
python3 kit/scripts/qualification/test_run_input.py
python3 kit/src/test/lakehouse/fixtures/embedded-reader-physical-check.py
```

The wire checks use `jsonschema[format-nongpl]==4.23.0`. The physical and
embedded checks use `pyarrow==20.0.0` and `avro-python3==1.10.2` on Python
3.12. The independent materializer and scanner need no live catalog.
With a separately built and installed matching Python wheel run
`python3 kit/src/test/lakehouse/fixtures/embedded-package-check.py`.
For native Glue use `glue-emulator-read-check.py /path/to/aws-emulator`
from the same directory with boto3 1.41.5 and AWS Emulator 1.0.580.
The example native Arrow runner `local-run-arrow-check.py` takes the path
to the matching local_run_arrow_fixture shared library and needs libseccomp.
For ProximaDB pass the absolute kit directory as the explicit source argument
to its adapter's `tests/fixture.py` with `--catalog-cache`. The host supplies
its own dependencies and runner. No producer server or dispatch claim follows.

To build the combined workspace independently, use the pinned Rust toolchain
and a Python environment with Maturin 1.16.0. No PostgreSQL install is needed.

```sh
cd io/src/backend/access/lakehouse/core
cargo test --locked --workspace
maturin build --release --locked -m pgdatalake-python/Cargo.toml
```

For the stock build install PostgreSQL 19 development headers and PGXS,
the pinned Rust toolchain, cbindgen, Python and a C toolchain. Use an isolated
PG installation for qualification.

```sh
export PG_CONFIG=/path/to/pg19/bin/pg_config
make -C pg19/src/backend/access/lakehouse/stock
make -C pg19/src/backend/access/lakehouse/stock check-shared-sources
```

The 02d full host oracle, release attestations, extension install and upgrade
matrix and provider-specific controls remain independent qualification steps.
The kit contains no PostgreSQL server, cloud credentials, wheel or Rust binaries.
