# Apache Iceberg test fixtures & suites

Entry points (from the repo root, via the root `Makefile` forward):

| Target | What it does |
|---|---|
| `make lakehouse-up` | bring up: SeaweedFS S3, Lakekeeper (REST catalog), Azurite, fake-gcs |
| `make lakehouse-check` | `cargo test` (pgdatalake-core) + `meson test` (upstream regress + lakehouse suites) |
| `make lakehouse-conformance` | interop suite vs PyIceberg/Trino — M1+ |
| `make lakehouse-down` | tear down containers + volumes |
| `make perf-lakehouse` | perf gates (doc 10 §5) — M4+ |

The stack's network is `10.213.80.0/24`. If that range is in use, export
`LAKEHOUSE_FIXTURE_SUBNET` with another one and keep it for every command on
the stack.

A running stack must only be used from checkouts whose compose file agrees
on that network block. A stack started from a checkout without the block
(or with another subnet) has another network configuration, and the reverse
holds too: a full `up` then replaces the network and restarts the containers
without their service names, and `make lakehouse-up` stops services and
fails. Before changing sides, take the whole stack down and check that its
network is gone:

```sh
docker compose -f src/test/lakehouse/docker-compose.yml -p pgdatalake --profile trino down
docker network inspect pgdatalake_default    # must fail
```

This keeps the volumes. `make lakehouse-down` deletes them, and it leaves
Trino and the network behind when the `trino` profile service is running.

## Endpoints after `lakehouse-up` (fixture-local fake creds — never use real ones)

| Service | Endpoint | Credentials |
|---|---|---|
| S3 (SeaweedFS) | `http://localhost:9000`, bucket `warehouse` | `lakehouse-test` / `lakehouse-test-password` (read-only: `lakehouse-reader` / `lakehouse-reader-password`) |
| Lakekeeper REST | `http://localhost:8181` (v1 config: `/catalog/v1/config`) | none (bootstrap-user auth configured in M1) |
| Azurite blob | `http://localhost:10000` | `devstoreaccount1` / `Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==` (Azurite public dev key) |
| fake-gcs | `http://localhost:4443` | none |

The S3 store is SeaweedFS (`chrislusf/seaweedfs`) — MinIO deleted its Docker
Hub images in Sept 2026; see the Superseded note in specs/lakehouse/10-testing.md §1.

`meson setup build -Ddatalake=enabled -Dcassert=true && ninja` at the repo root builds the
server + the `lakehouse` extension; see specs/lakehouse/12-roadmap.md for the
milestone gates and specs/lakehouse/RULES.md §9 for the smoke-test ceremony.

## Running the grouped fixtures

With the same disposable PostgreSQL cluster and environment as the CI job,
install the client packages from the shared setup action. The Trino checks
also need the Compose Trino profile running. They use the published
coordinator at `http://127.0.0.1:18081`. For a custom `TRINO_CONTAINER`,
set `TRINO_URL` to its published HTTP or HTTPS origin. A root slash is
optional. Include the published port unless it is 80 for HTTP or 443
for HTTPS. The driver runs on the host.

```sh
python3 -m pip install trino==0.336.0 psycopg2-binary==2.9.9
fixtures=src/test/lakehouse/fixtures
# Fork or stock, with the PyArrow and Avro packages from CI
python3 "$fixtures/fixture_suite.py" pushdown
# Fork, with the external catalog and writer
python3 "$fixtures/fixture_suite.py" planner
python3 "$fixtures/fixture_suite.py" counters
```

The Trino helper accepts simple autocommit DDL, DML and queries, including
semicolon-separated batches with comments and quoted strings. Keep one
logical session per batch. The helper accepts prepared SELECT queries.
It rejects other prepared bodies, `EXECUTE IMMEDIATE` and explicit
transaction control before dispatching any statement. Use a separate
driver transaction for tests of transaction control.
The fixture text format escapes embedded tabs, line endings and backslashes
and uses `NULL` for missing scalar values.

The original scripts still work independently. For example, run
`python3 src/test/lakehouse/fixtures/decimal-pushdown-check.py` for the
decimal matrix alone. The suite prints each check's elapsed seconds.
The predicate matrices also print how many scalar queries they ran.

In CI, [ci-suites.sh](fixtures/ci-suites.sh) runs two suites at a time.
Each has its own PostgreSQL cluster. The step streams the main suite,
then prints the other suite’s log so individual JSON records stay intact.
Both must pass. A failure in either suite stops its remaining commands
and allows the other suite to finish. The stock and fork jobs retain
the extra server log on failure. To reproduce an individual check,
use the standalone command on a fresh cluster with the same settings.

## Fixture registry

The integration jobs default to the checked-in [CI image manifest](fixtures/ci-images.json).
Maintainers can preview a replacement with the `LAKEHOUSE_FIXTURE_IMAGES`
repository variable. A fork pull request can run without repository
variables, so update the checked-in manifest to roll out new digests to
every job. The manifest pairs Compose service names with registry references
pinned by SHA-256 digest. It covers the five fixtures mirrored from Docker
Hub. Azurite and Lakekeeper default to the Microsoft and Quay registries.
One more Docker Hub image is outside the manifest: the Python image in which
[staged-publish-check.sh](fixtures/staged-publish-check.sh) runs PyIceberg. It
is pinned by digest in that script and still pulled from Docker Hub.

From a host with the tested linux/amd64 images cached, preview the mirror
then publish with credentials for an approved registry namespace. The
mirror tool reads the source images from the local cache and prints the
actual destination digests. All five tagged images share one package so
its pull access can be managed together.

```sh
python3 scripts/lakehouse_fixture_images.py mirror ghcr.io/anvai-labs/pgdatalake-fixtures
python3 scripts/lakehouse_fixture_images.py mirror ghcr.io/anvai-labs/pgdatalake-fixtures \
  --publish > lakehouse-fixture-images.json
```

In the [GHCR fixture package settings](https://github.com/orgs/anvai-labs/packages/container/pgdatalake-fixtures/settings),
grant `anvai-labs/pgdatalake` at least **Read** under **Manage Actions access**.
The package can stay private. The integration jobs use their read-only
`GITHUB_TOKEN` to authenticate to GHCR, including on fork pull requests.
Publish only upstream public fixture images to this package because fork
workflows can pull its contents. Verify each manifest reference from an
authorized runner before updating the checked-in pins or setting the variable.

```sh
gh variable set LAKEHOUSE_FIXTURE_IMAGES --repo anvai-labs/pgdatalake \
  < lakehouse-fixture-images.json
```

The same manifest can configure a local run in a shell with Docker Compose.

```sh
python3 scripts/lakehouse_fixture_images.py environment < lakehouse-fixture-images.json > fixture-images.env
set -a
. ./fixture-images.env
set +a
make lakehouse-up
```

## Native AWS Emulator

The fork and stock integration fixtures cover the native provider API
differences. Separately, the official AWS Emulator can verify the S3 fixture
contract on loopback without Docker or an AWS account. Use `boto3==1.41.5`
and the pinned emulator binary from the CI setup action.

```sh
python3 src/test/lakehouse/fixtures/glue-emulator-read-check.py --s3-contract /path/to/aws-emulator
```

The stock job also runs the full Glue/S3 reader fixture against the same
emulator version. These checks qualify the selected API behaviors for
development. Real-provider retention and performance have separate lanes.

The contract checks an emulator-issued IAM reader with STS, changes its
policy and verifies ranged S3 access. Version 1.0.580 returns Glue
`GetTable` even under explicit denial. Keep host permission checks in place.

To run the untimed [PM14 tests](../../../specs/lakehouse/parquet-descriptor-study.md#aws-emulator-qualification)
from the repository root, use the verified executable from the
[CI setup action](../../../.github/actions/aws-emulator-setup/action.yml),
an installed Linux fork and the pinned SF10 `web_sales/data.parquet`
and `web_returns/data.parquet` under a common directory. The local
checks used Python 3.12, boto3 1.41.5, psycopg 3.3.9, psutil 5.9.0,
PyArrow 20.0.0 and avro-python3 1.10.2.

```sh
export AWS_EMULATOR_BIN=/path/to/aws-emulator
export PARQUET_FORK_BIN=/path/to/installed/bin
export SF10_ROOT=/path/to/sf10
python3 -B scripts/perf/parquet_descriptor_emulator.py
```

For stock PostgreSQL 19, keep the emulator and SF10 variables above.
Point the bin directory at an installation with the stock `lakehouse`
extension and `anvai_lake_fdw.so`.

```sh
PARQUET_STOCK_19=1 PARQUET_FORK_BIN=/path/to/stock19/bin \
  python3 -B scripts/perf/parquet_descriptor_emulator.py
```

The command requires six passing cases on each installation. They
exercise direct S3 access, conditional mutations, an unread trailer,
competing writers, cancellation and revocation for one of two readers.
The emulator and relay use loopback. Disposable PostgreSQL clusters
use Unix sockets. The stock fixture uses `CREATE EXTENSION` and binds two diagnostics
with public execution revoked in the same transaction. The isolation
case grants those diagnostics to two test roles only in this disposable
database. See the [concurrent checks](../../../specs/lakehouse/parquet-descriptor-study.md#concurrent-failures-and-recovery).

The wider descriptor suite also includes fork-only tests. Run it with
the fork bin directory. Ordinary unittest discovery skips installed
cases when their prerequisites are missing.

```sh
python3 -B -m unittest discover -s scripts/perf -p 'test_parquet_descriptor*.py' -v
```

Replay the archived charges offline with only the Python standard library.

```sh
python3 -B -S scripts/perf/parquet_descriptor_emulator_cost.py
```

## Bound FDW read pilot

Start the fixture services and Trino, then run `python3 src/test/lakehouse/fixtures/scoped-read-check.py`
with `PGHOST`, `PGPORT`, `PGUSER` and `PSQL` pointing to a disposable local
cluster. The fixture needs a superuser to create databases and mappings and a
local authentication rule that allows the two test login roles. Native CI runs
it on both packages. The fixture grants are in `fixtures/seaweedfs-s3.config.json`.
For an isolated gateway backed by the same fixture store, set
`SCOPED_READ_STORE_ADDR` to its `host:port`.

The smoke prints one JSON record per tenant case with the exact requested pin,
row multiplicity, token and storage-key fixture labels, timings, provider
403s, and catalog, object and forbidden-root request counts. A provider 403
incurs a real request to the enrolled object. A PostgreSQL mapping refusal
emits zero network requests.

## Embedded Airflow example

Run Python and single-user PostgreSQL against an exact Iceberg pin, with a local file profile and an optional Lakekeeper FDW comparison. [Setup and DAG](examples/airflow/README.md)
