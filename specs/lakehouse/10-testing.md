# 10 — Testing Strategy

Cross-host qualification uses the [portable reader oracle](modules/02d-embedded-published-reader.md#portable-oracle-and-handoff). Retain independent counts and row bags at an exact pin, then exercise cancellation, partial errors and outstanding batch lifetimes in each real host.

The [core release gates](modules/08a-core-release-gates.md) define the current milestone fixtures and distinguish merged provider tests, live integration and proposed release evidence.

## 1. Environment matrix

| Tier | Stores | Catalogs | Runs where |
|---|---|---|---|
| **CI-fast** (affected PRs, target < 20 min) | AWS Emulator, SeaweedFS S3, Azurite, fake-gcs-server, file:// | REST (Lakekeeper), AWS Emulator Glue, Hadoop on local FS | GitHub Actions |
| **CI-matrix** (planned nightly) | S3, Azure and GCS fixtures as selected by the matrix | REST × profiles (generic, Nessie REST, Polaris-style auth mock), AWS Emulator Glue, Hadoop | Planned GitHub Actions nightly |
| **CI-cloud** (weekly / pre-release) | real S3, ADLS Gen2, GCS | real Glue, real Nessie, Polaris sandbox, S3 Tables | org cloud account, secrets via OIDC federation |

Azurite and fake-gcs-server are mandatory parity targets — cloud-only code paths
(auth, listing semantics, checksum headers) must be exercised in CI-fast, not
just in cloud runs.

The Docker-independent `aws-storage-contract` job exercises the pinned
official AWS Emulator. It checks an exact conditional byte range, stale ETags,
create-only writes, concurrent creates, and conditional updates. The stock
lane uses the same emulator package for its native Glue/S3 adapter and runs
Lakekeeper interoperability checks against SeaweedFS.

The current Azurite and fake-gcs smoke checks are API-level object
roundtrips. For broader row-level parity, reuse the generated Parquet
payloads and expected rows across the three protocols. Materialize each
test's Iceberg metadata with its provider's root and verify it with the
native client. Garage is an S3-compatible deployment
profile and performance candidate. Garage 1.1.0 passed conditional byte
ranges and the read-only principal control but accepted a repeated
create-only PUT in the qualification probe. Require the entire storage
contract before using another S3 provider as the publisher fixture.

Create-only writes express Iceberg's immutable file contract. A provider's
WORM contract also includes retention, versioned deletion and legal holds.
Qualify those behaviors on the actual provider before enabling a
retention-dependent deployment. Emulated permissions and retention features
provide development coverage. Use pinned storage builds, data scale, storage
placement and cold or warm state for throughput and latency measurements.
Report emulator timings as fixture runtime separately.

*(Superseded 2026-11-19: the CI fixture S3 store was originally MinIO. MinIO
deleted its Docker Hub images in Sept 2026 and quay.io now requires auth for
anonymous pulls, so CI-fast/CI-matrix use **SeaweedFS S3** (`chrislusf/
seaweedfs`, upstream first-party image) with the same fake access keys and
endpoint override. Production support for real MinIO deployments is unchanged
— it is plain S3 API with endpoint override (doc 04 §); only the *docker
fixture* swapped. Revisit if Iceberg workloads hit SeaweedFS-specific gaps
(listing semantics, checksum headers).)*

### 1a. CI/CD strategy — pipelines, gates, coverage (amended 2026-11-20)

The `docs-sentinel` job runs `python3 src/test/lakehouse/test_contract_vectors.py -v` on pushes and PRs, including specification-only changes. It checks the internal consistency of the versioned examples. Provider, SQL and live-catalog tests exercise their implementation at the corresponding milestone.

The [sample cap tests](../../scripts/perf/test_sample_caps.py) check
the reader reuse fixtures at argument parsing. A request for four
pairs or samples must fail with exit code 2 and leave no receipt.
Check the option and rejected value in the error. Python versions
can differ in whether they quote the value.

**Pipeline map (2026-12-29)**

```text
push to any branch  -> contract-smoke (source list, sync tests and contract vectors)
PR to either tier   -> sentinel
                    -> changes -> rust-checks
                               -> macos-core
                               -> fixture-examples (optional)
                               -> aws-storage-contract -+
                               -> fork-tests (2 lanes) -+-> build-and-test
                               -> stock-tests ----------+
                               -> stock-pg18-tests -----+
                               -> stock-pg17-tests -----+
manual datalake-ci  -> all qualification jobs and their required checks
PR touching lakehouse sources or the package
                    -> stock-package quickstart (not a required check)
daily on main       -> read-only PostgreSQL drift and conflict report
```

A PR that changes the PostgreSQL baseline or CI policy runs all qualification jobs,
even for an upstream change outside src/. Require the classifier, Rust,
build and sentinel checks on both tiers. Skipping an unaffected job is
expected. A failed classifier blocks the PR. When only the target moves,
reuse the green checks and CLEAN review under
[RULES §5](RULES.md#reusing-green-ci-and-a-clean-review) if the unchanged
head merges cleanly and passes the delta check, including the narrow
ledger exception. A new head needs fresh CI.
Use manual dispatch for the full suite before opening a PR when necessary.
The scheduled drift report never advances the baseline.

The `stock-package` workflow builds the stock package image with the
image's own toolchain, runs the container quickstart, restarts it on its
kept volumes and collects the package files, for each of PostgreSQL 17,
18 and 19 (the `quickstart (pg<major>)` jobs). It keeps the files with
the run for seven days; the `verify-artifacts (pg<major>)` jobs download
them on a clean runner, check the tarball and the source archive against
`SHA256SUMS`, compare the two notices files with the copies in the
tarball and install the tarball on a plain PostgreSQL image of the same
major. There `verify` creates the reader's extension and, for 19,
`lakehouse_managed` with `CASCADE` in a second database: its version is
the one its control file in the tarball names, its table access method
and an event trigger on `sql_drop` belong to it, and the database with
the reader alone has neither. For 17 and 18 the tarball has no
`lakehouse_managed` file and the server offers no such extension;
`collect` checks the build stage's files the same way. Both sets of jobs take their majors from one list, which the
script prints after its strict read of `stock/docker/pg-images` (a line it
cannot read, a major named twice or a missing one fails the run;
`scripts/test_stock_package.py` holds the cases and runs them under `sh`,
`dash` and `bash`, whichever are installed), and the leg for 19 exports
nothing, as the README's default quickstart does. The `quickstart` check
passes only when that list was read and every job of both sets passed. On
a pull request it publishes nothing. A manual run with the input `attest`
set also signs a build provenance attestation for each major's three files
(`attest (pg<major>)`) and verifies it against this workflow file, the ref
and the commit (`verify-attestations (pg<major>)`); that writes to the
repository's public attestation store and to a public transparency log,
whose entry cannot be removed. Both sets of jobs require the event
`workflow_dispatch` and are not part of the `quickstart` check, so a
skipped attest on a pull request means only that nothing was signed; the
`attest` jobs alone hold the permissions that sign.
*(Superseded 2026-12-30 for "require the event `workflow_dispatch`": the
push of a release tag signs and verifies too.)* The push of a release
tag (`v<n>.<n>.<n>` or `v<n>.<n>.<n>-rc.<n>`; the fork's
`v0.1.0-reader.<n>` checkpoints start nothing) is a release build:
after the signatures are checked, `release-draft` creates a draft release for the tag with each major's tarball and checksums file
and the source archive. A manual run on such a tag with the input
`push_image` also pushes each major's image (`image (pg<major>)`) to
`ghcr.io/anvai-labs/anvai-lake` as `<version>-pg<major>` and no other
tag. Neither job runs on a pull request, so no run has yet shown them
working *(Superseded 2027-01-01: `release-draft` passed for the tags
`v0.1.0-rc.2` to `v0.1.0-rc.4`, and `image` for `v0.1.0-rc.4`, in
[run 53114519874](https://github.com/anvai-labs/pgdatalake/actions/runs/53114519874))*; the
[stock README](../../src/backend/access/lakehouse/stock/README.md#releases)
has the details.
`scripts/test_stock_package_workflow.py` is a tripwire for review, not a
security boundary: a change to the workflow's signing-related or
publishing jobs or top-level settings is meant to turn the `majors` job red until the copies
held in that file are changed in the same diff, which is where a reviewer
looks. Its rules are its code; this text does not restate them. The
boundary is the permissions and the event guards of the `attest`,
`release-draft` and `image` jobs as GitHub enforces them, and no test here shows how GitHub reads or enforces a
workflow; the loader is the test's own. Its docstring lists what is known
not to be covered, the jobs that build among them.
The same shell matrix in `scripts/test_stock_package.py` checks
required arguments to `compose-env`, `notices`, `collect` and `verify`.
Its cases about `lakehouse_managed` run `collect` and `verify` against a
stand-in for the `docker` command that answers each `psql` call from a
list: they show which answers the script refuses, not what a real
package answers, which only the workflow shows.
For an absent or empty argument require a nonzero status, a diagnostic
on standard error and no standard output. With a cleanup trap the
macOS system shell can report a missing value yet return success.
The helper checks these arguments explicitly.

Pull requests skip signing. The [manual checks][pkg] cover a
specific unsigned run and a separate signed build on each major.
The workflow pins third-party images by digest, including the
PostgreSQL bases in `stock/docker/pg-images`, the others in the compose
file.

[pkg]: PROGRESS.md#stock-package-provenance

Include both sides of the C and Rust interface in the Rust inputs.
Select C sources and headers under `src/backend/access/lakehouse` and
`src/test/lakehouse`, including test doubles. Also select the backend
directory's `meson.build`, `rust_build.py` and the stock `Makefile` and
`SHARED_SOURCES`. A change to a C caller can alter how it passes a
buffer or retains a handle while the Rust signatures stay the same.

Run the native suites as well. They compile against the generated
header and exercise the linked extension. Rust tests alone cannot
validate the caller. Keep the instrumented run for changes to the
ABI, buffers or handle lifetime.

The separate `macos-core` job follows the Linux `rust-checks` selection
for Rust inputs, workflow changes and manual runs. It runs the locked
release tests for `pgdatalake-core` with the pinned toolchain and default
features on macOS. Keeping host integration enabled exercises Unix code
whose dependencies can be missing outside Linux, as in #407. Nextest runs
each test in its own process with at most two tests at once. This
releases fixture threads between tests after thread creation failed on
hosted macOS. Each local store fixture must opt in within its own
process. Run doctests separately with Cargo.
The four required checks stay unchanged. Linux retains Clippy and the
standalone Reader checks.

**Parallel qualification (2026-12-29).** One classifier selects the
integration jobs for Rust and native changes, including live Reader
vectors, CTE parity queries, integration probes and setup action changes.
Meson also enters `config`, `contrib` and `doc/src/sgml` during setup.
Keep those inputs in scope. Specification prose and archived performance
receipts stay on the lightweight contract path.

Bound `fork-tests` to two concurrent runners. Both build the assertion
enabled fork, install it through Meson and start their own stores,
Lakekeeper, Trino and PostgreSQL. Keep checks on the same server
sequential so restarts, ports and publisher state stay local. The publication lane runs the AST,
regression, C contract, publication and early planner checks. The reader
lane starts with embedded Reader parity and runs the remaining fixtures
through extension script hygiene. Keep separate failure logs and allow
the other lane to finish after a failure. This repeats setup and builds
to overlap the long fixture sequences.

Stock PG19 builds PGXS and the embedded wheel from the pinned candidate.
PG17 and PG18 each build their release tag and package and run their
stock fixtures ([module 06n](modules/06n-pg-compat.md)). Stock runners
remain independent of the fork. Keep stock artifact names stable.

**Rust fixture examples (2026-12-30).** Start one optional Ubuntu build
of six locked release examples from the verified Reader workspace at
the same time as the integration jobs. Each fork lane and stock PG19
tries one download after building its own server, Rust archive, generated
header and C module. Allow a minute for the download. Never wait for the
producer to finish. Keep publication's local Cargo dependencies for the
instrumented backend. Build the recorded stream example offline in a
second Cargo invocation with default features disabled. This reuses
the test dependencies from the other five examples without enabling
host integration. Keep the wheel build and feature check on stock PG19.

Use only the current workflow run and attempt. The
[example helper](../../scripts/ci_rust_examples.py) compares the checkout
or unpacked workspace bytes, compiler versions, flags, target and runner
identity. PG19 also checks its own candidate manifest digest. Check the
six file names and digests before copying the required files to a fresh
directory with executable permissions. These checks detect drift and
damage. Origin relies on the same-run Actions transfer. Never use the
examples for release or across runs. A failed transfer or mismatch
requires the lane's normal locked local build to succeed. Keep the
producer, upload, download and validation or fallback in separate steps
to report their durations and log each hit or miss.

**Build dependencies (2026-12-30).** The three source-built stock
servers disable ICU and readline and omit XML. Skip their development
packages, including libxml2-dev which pulls in ICU, and the fork's
NUMA headers and ccache. Keep the full fork setup as the default.
This does not change the packaged stock builds against ICU-enabled
server headers. Install cbindgen for the integration jobs that
generate headers. The Rust checks need only the pinned toolchain
and their audit tool.

Keep the four required check names. Only a successful classifier finding
an unaffected PR may skip integration. On selected runs `build-and-test`
requires success from the classifier, AWS storage contract, fork matrix
and all three stock jobs. Require a distinct success output from each
fork lane as well. A missing output, failure, cancellation or skip blocks
the gate. Rust remains separately required.
Compare elapsed time and summed runner time separately on full runs.

**Concurrent fixture suites (2026-12-29).** Pair at most two suites
on each runner. [The Bash helper](../../src/test/lakehouse/fixtures/ci-suites.sh)
waits for both and propagates a failure from either before the job
can succeed. Use separate PostgreSQL clusters and logs. The publication
lane runs worker scope, reload, deadlines and standby alongside the
manual publication and planner checks. The worker tests use distinct
catalog namespaces. The staged append and manifest checks wait for
both suites, including the refusal to run beside an active worker.

On the reader and all stock runners, overlap text ordering, scalar
matrices and boolean conditions with the main suite. These checks
provide their own HTTP origins. The reader and PG19 also move start
values, Bloom reads and writes and page skipping to this cluster.
PG17 and PG18 retain start values, Bloom reads and page skipping
on the main cluster. Keep the same ICU, preload and helper settings.

**Fixture clients (2026-12-29).** The [grouped fixtures](../../src/test/lakehouse/README.md#running-the-grouped-fixtures)
run serially within each suite. Keep real Trino commits, snapshot boundaries and external
reads in the interoperability gates. Use the published coordinator
origin, preserving its scheme and port. Pool HTTP connections per thread.
Each call starts with independent session properties and drains every
statement in order. Rebuild request headers for each statement so that
a prepared statement survives only in its batch and only until it is
deallocated. Support simple autocommit batches only. Split outside
quotes and comments, reject explicit transaction control before sending
the batch, and escape TSV delimiters in scalar results. Permit only
`SELECT` as a prepared statement body and reject `EXECUTE IMMEDIATE`
so indirect transaction control cannot leave an intervening write
committed. Never replay a write after an ambiguous result.

The publication lane shares one immutable 5,000-row table between sizing
and ANALYZE. The reader lane shares a 2,000-row table between cache and
origin counters. Each check still owns its database and backends. Keep
the 15 separate writes for the multi-file ANALYZE check. On the reader
and three stock jobs, give each date, timestamp and decimal matrix its
own database, origin and autocommit read connection. Reset settings
before each scalar query and retain all heap comparisons and pruning
assertions. Tests of fresh sessions, request counts, prepared plans and
recovery retain their own connection boundaries.

In the [page-skipping fixture](../../src/test/lakehouse/fixtures/page-skipping-check.py),
read the matching heap keys once per predicate and deletion case.
Use the complete set for unordered membership and the sorted prefix
for serial file order. A second heap query supplies whole rows through
the largest ordered `LIMIT`. Reuse these two results across scan modes
and table access methods. Each reader query still runs separately.

Provision cached fixture images from a registry that GitHub-hosted PR
runners can read. The fork and stock jobs authenticate to a configured GHCR
mirror with a job token scoped to package reads. Keep the default digest
manifest in the source tree so PRs from forks can resolve it without
repository variables. Provision stores before installing build dependencies
so a registry failure surfaces early. The manifest and seeding commands
are documented in the
[fixture README](../../src/test/lakehouse/README.md#fixture-registry).

| Tier | Trigger | Contents | Blocking? |
|---|---|---|---|
| **quality** | Rust, sync and workflow PRs | fmt, clippy, tests and audit | yes |
| **CI-fast** | native, Rust, sync and workflow PRs | build, upstream regress and lakehouse regress | yes |
| **CI-matrix** | planned nightly on `lakehouse-dev` | full store/auth matrix (§1) | no (alert + fix-next-day contract) |
| **CI-cloud** | weekly + pre-release | real cloud stores (§1) | yes for releases |
| **coverage** | nightly on `lakehouse-dev` | Rust `llvm-cov` on pgdatalake-core, C `gcov` on lakehouse dirs, scoped to the lakehouse suites | **no** — trend artifact, threshold alarms only (see below) |
| **sanitizers** | nightly on `lakehouse-dev` | ASAN/UBSAN build of the lakehouse suites; valgrind one-shard sampling | no, but any sanitizer finding is a **P1 defect** (this class of bug = silent corruption, see 13-review incident) |

**Design rules** (why it looks like this):

- Run quality and native tests in parallel after classification. Push
  smoke also exercises the final squash commit. Keep required PR checks
  on every PR into either protected branch, regardless of source name.
- Upstream's regress suite stays in CI-fast: a fork that breaks upstream
  behavior fails even when lakehouse tests pass (RULES §9).
- Coverage: scoped to lakehouse code only (fork delta — upstream code coverage
  is upstream's own CI problem). Threshold model: **ratchet, not cliff** — the
  nightly job records line/branch coverage per crate/directory and alarms when
  it drops below the last accepted value; no hard CI-fail until the trend is
  stable, then the ratchet becomes the gate. New slices must include their
  tests in the same commit (RULES §8), which is what keeps the ratchet moving
  up.
- Sanitizer nightlies exist because the M3-R1 incident (silent tombstone
  corruption) was caught by live verification, not by tooling — the class of
  defect that must never rely on luck again.
- Under RULES §1a, select the fork explicitly. With both remotes present,
  the CLI can select upstream PostgreSQL. From the checked-out PR branch,
  check the PR run and the separate required `sentinel` on the same head.
  Upstream "CI for PostgreSQL" runs are no-ops here.

```sh
export GH_REPO=anvai-labs/pgdatalake
gh run list --workflow datalake-ci --event pull_request --commit "$(git rev-parse HEAD)"
gh pr checks --required
```

## 2. Conformance suite (the acceptance bar)

- **Iceberg spec conformance**: port the official `iceberg-python`/`iceberg-go`
  integration test corpus: table lifecycle, all type round-trips, all partition
  transforms, schema evolution sequences, snapshot expiry, v2 position/equality
  delete application, v3 deletion vectors (slice V1/V2 in doc 14;
  pyiceberg `format_version=3` fixtures — it defaults to 2). Run the *same fixtures* written by
  PyIcepire/Spark and read by us, and vice versa (write by us, read by PyIceberg).
- **REST catalog conformance**: the REST spec's official conformance suite
  (namespacing, config resolution order, commit requirements, token refresh).
- **Interop gates (must pass before any release)**:
  - Trino reads a table we wrote (all types, partition transforms, after compaction).
  - PyIceberg reads our DVs (merge-on-read output).
  - We read a Spark-written table with eq-deletes.
  - We read a table written by Trino with zstd/lz4/gzip/snappy/none codecs.

*(Slice 22 status, 2026-11-19.)* The **Trino writer fixture** is part of the
compose stack now (`docker compose -p pgdatalake up -d trino`, profile
`trino`, REST catalog over Lakekeeper; config in
`fixtures/trino-catalog.properties`). Verified live for the M1 gate:
Trino-written day-partitioned table (bigint/varchar/decimal/timestamp/
boolean) reads correctly through the FDW **including Trino's MoR
position-delete file** (Trino DELETE + our delete application agree with
Trino's own counts), and snapshot time travel matches Trino's view of
each historical snapshot. Interop fix required: Trino writes
single-valued optional manifest fields (e.g. `sort_order_id`) as plain
`Int` inside the Avro union — the manifest parser accepts that alongside
pyiceberg's shapes. Outstanding gate variants: Spark-written eq-deletes
(eq path is unit-covered), Trino codec matrix, and "Trino reads a table
we wrote" (needs our M2 writer).

*(M1 gate status, 2026-11-19: read-half conformance green on PyIceberg
fixtures incl. full type matrix; Trino-written table queryable incl. MoR
position-delete application; TPC-DS q1–q10 all execute with 0 errors —
pruning evidence 18,240 examined / 18,230 pruned, full-scale timings q1
1.2s / q2 18.0s / q3 recorded as a >60-min row-transport bottleneck with
fix path (columnar batch reads, M2 slice 24); evidence ledger at
`src/test/lakehouse/fixtures/gate-evidence-m1-tpcds.md`. Outstanding
gate variants deferred: Spark-written eq-deletes (unit-covered), Trino
codec matrix, "Trino reads a table we wrote" (M2).)*

## 3. PostgreSQL regression suites

- `src/test/regress/lakehouse/` — SQL/expected pairs (join iceberg vs heap,
  EXPLAIN plans, time travel, type matrix, error cases with SQLSTATE checks).
- isolation tests (`src/test/isolation/lakehouse/`) — concurrent DML commit races
  (AssertRefSnapshotId retry paths), RR pinning, overlay visibility, compaction
  vs DML.
  *(Not in the tree as of 2026-12-17. Related interleavings are exercised by
  the fixture drills under `src/test/lakehouse/fixtures/`, for example
  `legacy-publish-marker-check.py`: a lost catalog reply, a set that grows
  between attempts, and a commit that lands after a later attempt's lookup.)*
- `TAP` tests for bgworker maintenance, crash recovery (kill -9 between commit
  stages from doc 07 §2, verify orphan/reconcile outcomes).

## 4. Property-based / adversarial

- **Crash-point fuzz**: instrumented fault injection at every object-store call
  (fail Nth request with 500/timeout/slowdown) — the recovery invariants from
  doc 07 must hold: no partial visibility, no unbounded retry storms, orphans
  always collectable.
- **Metadata fuzz**: malformed metadata.json / manifest / footer → clean ERROR
  with file path + json-pointer location, never a crash (libFuzzer targets in the
  Rust core for the serde paths; oss-fuzz job in M3).
- **Concurrency fuzz**: multi-client random DML/DDL/maintenance against one table
  via psql sessions, assert Iceberg spec invariants post-hoc with PyIceberg audit
  (every committed snapshot valid, no orphaned commits).

## 5. Performance gates (block release)

**2026-12-15** · Apply [RULES §10.1](RULES.md#101-benchmark-cost-reporting-2026-12-15)
to every new comparison. Keep [full-launch cost](../../scripts/perf/aws-cost.md)
in the receipt alongside the existing timing and request measurements.
Separate actual cloud invoices from local timings priced at published rates.
Keep logical storage operations separate from scoped or proxy HTTP
attempts. Preserve the coverage of each meter and record missing inputs
when a plan fails, telemetry is unavailable or a pass has no observations.
Measure configured RAM and disk capacity separately from actual usage.
A RAM-backed temporary directory cannot qualify the shared disk tier.

**2026-12-22** · These are the M4 performance gates. The
[bounded performance gate](12-roadmap.md#the-bounded-performance-gate)
replaces the first row: results must equal native PostgreSQL tables, and a
DuckDB timing is a comparison. The other five rows stay gates and are
measured after the R2 train.

| Metric | Gate |
|---|---|
| Scan throughput 1-column predicate, 10GB table, fixture S3 local | Reported beside a DuckDB-on-S3 single-node baseline, and not a gate. *(Superseded 2026-12-22: the gate was ≥ 60% of that baseline.)* |
| Point INSERT commit latency (1 row, warm catalog) | < 150ms p50 against the fixture S3 |
| 1000-batch bulk load (10M rows) | ≥ 50 MB/s/backend into the fixture S3 |
| Compaction 500 small files → 50 | < 5 min, 8 workers |
| Parallel scan scaling | ≥ 5× on 8 workers vs 1 (task-parallel table) |
| Metadata planning on 2000-manifest table | < 300ms warm |

Regressions > 10% on two consecutive runs block merge; `perf/` directory holds
the harness (`make perf-lakehouse`).

### 5.1 Cross-engine reference numbers (proximaDB, 2026-11-20)

Same fixture as our TPC-DS gate (SeaweedFS, SF=10, store_sales 73-file
bin-packed layout; row counts verified against duckdb goldens; fresh
server + wiped catalog per route, warmup + 3 measured runs, median,
release builds, same machine). Delivered by the proximaDB session
(proximadb-e4); recorded here as the shared-fixture reference point
(M1 numbers are our release-build FDW runs):

| query | proximaDB native (pgwire) | DuckDB wrapper (pgwire) | stock DataFusion 55 (ListingTable) | postgres FDW (M1 gate) |
|---|---|---|---|---|
| q1 | 1.759s | 2.412s | 0.139s | 1.2s |
| q2 | 0.788s | 1.472s | 0.194s | 18.0s |
| q3 | 0.471s | 1.171s | 0.117s | >12min unfinished |

Reading: proximaDB native beats the FDW everywhere except q1; q3 goes
from >720s-unfinished to 0.47s — consistent with our retro finding #1
(row-by-row transport is THE bottleneck; columnar batch reads fix it).
Addendum from proximadb-e4 (measured, head-on): the per-query open
overhead (pgwire + LIST + 73 HEADs + footers) is only ~0.17s on the
native route — NOT the main native-vs-stock-DF gap driver (q1: 1.759
vs 0.139s leaves ~1.6s in the scan/compute operators). The real
proximaDB optimization target is the scan path itself (bloom semi-join
gate, io-trace wrapper, StatsTrust::Untrusted disabling footer elision
for external locations). Our analogous lever stays retro #3
(remote parameterization / hash-subplan conversion for correlated
subplans). proximaDB's side: TD-OLAP-4, branch
feat/external-table-df-exec.

### 5.2 INTERNAL receipts — post perf-fix #1 read-path state (2026-11-21)

NOT a marketable benchmark: single run, in-flight measurements, no
protocol polish yet. Recorded as ENGINEERING evidence for the next
slices (P0b4 etc.). Same fixture as §5.1 (TPC-DS SF=10, store_sales
73 files), release build (parquet/arrow 60.1.0 + object_store 0.14.2
+ P0b ranged/cached opens), fresh instance, postgres-native diagnosis:

- `EXPLAIN (VERBOSE) SELECT count(*) FROM store_sales`: the Parallel
  Foreign Scan's Output list carries **ALL 23 columns** — count(*)
  materializes and transports 28.8M rows × 23 columns across the FDW
  boundary; the aggregate sits ABOVE the scan.
- `pg_stat_activity`: 3 backends (leader + 2 parallel workers) all
  `active` with **empty wait events** — 100% CPU in row decode/
  transport, 0% blocked on I/O. The fetch side (P0b) is NOT the
  bottleneck anymore; executor-side transport is.
- Full-table `count(*)` measured 11:29.8 clean (689.8 s; solo run,
  no contention) — row transport; with an
  empty projection P0b's ProjectionMask already fetches no column
  chunks — elision (P0b4, spec 15 §6.6) removes the transport too by
  answering from manifest record_counts (exact for this snapshot).
- q1/q2-class queries (predicate-pruned, small results) are expected
  to show the batch-ABI + P0b wins; the q3-class full-scan canary
  remains gated on executor-side aggregation (P0b4/P0b3).

**P0b4 slice A LANDED (this PR)**: count(*) on the 28.8M-row
store_sales = **22.5-31ms** (plan-time manifest Const, exact
28,800,991) vs 11:29.8 pre-elision — ~30,000x on this shape.
EXPLAIN shows the elision marker and no data-file access; the
WHERE case correctly falls back to a real scan (1.06s on the 288k
sample, exact). Marketed §5.1-style comparison table: deferred until
the P0b3 slice lands and a clean warmup+3 protocol completes.

## Milestone TDD and smoke receipts

Use this protocol for each milestone in the [roadmap](12-roadmap.md) and
for the release blockers in the [current review](16-release-reassessment-and-scale.md).
It extends the cold-room ceremony in [RULES §9](RULES.md). A slice can land
behind a feature gate while the milestone awaits qualification.

1. **Red.** Before changing behavior, write a regression against the parent SHA. At the smallest useful layer, assert the contract with exact rows or an observable resource counter. Add a normal SQL entry-point test for bugs spanning planning, permissions, transactions or publishing. Use independent expected rows and deterministic fault barriers for concurrent cases. Confirm that the regression fails for the intended reason and record its output.
2. **Green.** Run the new test and the closest existing suites. For an optimization, run the same fixed inputs with the optimization enabled and disabled, including a negative control that forces the fallback. For a crash test, verify logical rows and the physical or ledger state after restart. Keep the test and fix in the same change.
3. **Clean.** Run formatting and lint, the locked Rust suite, the assertion-enabled SQL regressions and the relevant integration suite. Include an instrumented run for changes to ABI, buffers or handle lifetime. Exercise fresh extension install and upgrades when touching extension SQL.
4. **Smoke after each milestone.** Use a new database and disposable catalog at the candidate SHA. Build and install into an isolated directory. Run the previously accepted smoke cases plus the new milestone's positive and failure cases. Check actual rows and SQLSTATEs, remote state where applicable, and the absence of test processes after cancellation or restart. Run the full cold-room ceremony before promoting a milestone.
5. **Measure on a separate release build.** Pin inputs by snapshot and result digest. Use the same machine, fixture, settings and cache state for before and after runs. Keep instrumented and release timings separate. Record failed runs and server-side timeouts. Warm measurements record three comparable repetitions per arm and report their median and range ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)). Report tail quantiles only for operational distributions with a documented method, never from per-arm timing samples. Each claim names the path it measured.

| Milestone | Required new smoke case | Measurements to retain |
|---|---|---|
| **M0** | Clean build with feature on and off, extension install and version | Build time, test totals, binary and extension versions |
| **M1** | Live FDW read with projection, pruning, deletes and a historical snapshot. Check exact rows against an independent reader and serial/parallel equality. | Planning and first-row time, rows returned, files and groups examined/pruned/read, GET counts and bytes, peak RSS |
| **M2** | Two appends with historical reads, disjoint and conflicting writers, staged crash and replay. Include rollback and external reader results. | Foreground commit and publish times, staged bytes, file count and size, conflicts, retries, and ledger age |
| **M3** | Execution-time snapshot semantics, prepared plans, fallbacks, representative cloud transport/auth and cancellation. Run the supported four-store matrix. | End-to-end p50 and range, first-row time, request count, transferred bytes, decoded memory, aggregate input/output rows and concurrent throughput |
| **M4** | Compact and expire while snapshots are pinned. Recover a publisher backlog and run qualified SF10 canaries plus a concurrent read/write case. | SF10 per-query wall/CPU/peak RSS, cache hit ratio, disk and WAL peaks, backlog recovery, bytes rewritten, exact row digests |
| **M5** | Compare the chosen engine to the reference path on pinned inputs, including null, type and permission cases | Exact result equivalence, plan and FFI overhead, throughput, latency, CPU and memory |

File one receipt per milestone in [retro/](retro/README.md) and link it from
[PROGRESS](PROGRESS.md). Include candidate and baseline SHA, supported
feature/format matrix, toolchain, fixture IDs or digests, settings and
concurrency, test commands with pass/fail counts, manual SQL and external
oracle results, and a link to red/green output. Record each gate as PASS,
FAIL or NOT RUN with a reason. Keep raw per-run metrics and profile artifact
IDs. Measure CPU sampling and allocation or RSS profiling with symbols
for both PostgreSQL and Rust. A smoke run can establish behavior on a
small fixture. Use the qualification matrix for performance claims.

## 6. Developer loop

```bash
make lakehouse-up          # docker compose: SeaweedFS s3 + lakekeeper + azurite + fake-gcs
make lakehouse-check       # cargo test -p pgdatalake-core + regress lakehouse subset
make lakehouse-conformance # interop suite vs pyiceberg (uv-managed venv)
make lakehouse-down
```
All fixtures in `src/test/lakehouse/fixtures/`, no network at unit-test time.

These root targets are forwarded to `src/test/lakehouse/` by a small block in the
root `Makefile` (`[core-allowlist]`, 2026-11-19) — it is only reachable in
meson-only trees (no `GNUmakefile`), which is the supported build mode; see
RULES.md §9 for the meson-vs-autoconf note.

### Testing on a Mac (2026-12-05)

The lakehouse suites run on macOS with two things the Linux hosts do not
need.

- **The module must bind the server's symbols to the server.** macOS's
  linker binds a module's undefined reference to a library on the link line
  before it leaves it for load-time lookup, and macOS 26's system library
  exports `hash_create`, `hash_search` and `hash_destroy`. The managed write
  state therefore reached the system's functions and the backend crashed on
  its first INSERT into a managed table, in every write-path regress file.
  PostgreSQL's own modules are linked against the server executable
  (`-bundle_loader`), which needs the executable when the module links. The
  lakehouse module is defined earlier in the build, so it assembles its own
  link line and cannot. `src/backend/access/lakehouse/server_symbols.c`
  defines the three names in the module as private forwards to the server's
  functions. `scripts/check_core_symbol_bindings.py` reads the linker's
  record of the linked module and fails when a server symbol is bound to a
  library; the meson build runs it as the `lakehouse/core-symbol-bindings`
  test on macOS, so a new collision fails the suite. Another name gets a
  forward there. `dyld_info` lists an image linked with chained fixups with an
  ordinal column first, and each slice of a universal image on its own; the
  script reads all of these, and a symbol bound to a library in one slice
  fails. Its `--self-test` of these listings runs as
  `lakehouse/core-symbol-bindings-parser` on every host.
- **`psql` must find the build tree's `libpq`.** macOS strips
  `DYLD_LIBRARY_PATH` from the environment when the regress driver launches
  `psql` through `/bin/sh`. Configure with
  `-Dc_link_args=-Wl,-rpath,<build>/tmp_install/usr/local/pgsql/lib`, and
  after each `meson install` rewrite the installed client tools so that
  `libpq` is found through that path: `install_name_tool -change
  /usr/local/pgsql/lib/libpq.5.dylib @rpath/libpq.5.dylib <binary>` followed
  by `codesign -f -s - <binary>`.

With both, `meson test --suite lakehouse` and `meson test --suite regress` run
unchanged. The lakehouse suite loads the installed module, so after every
rebuild run the install step again (and the `libpq` rewrite) before trusting
a regress result: the binding check inspects the module in the build tree and
can fail while the suite still passes against the previous install. Evidence
produced on macOS is local-runtime evidence for the build that produced it;
provider behavior still needs the Linux hosts' fixtures.

### Write-staging serialization decision (2026-11-20)

Question raised in review follow-up: should the managed-write row
transport (C → Rust staging) use MessagePack or another binary format
instead of the typed JSON array?

**Measured** (`bench_write_push_json_throughput`, release, 5-column
rows, 100k): full JSON pipeline (serde parse → typed cells → arrow
builders) = **2.34M rows/s (11.7M cells/s)**; arrow-append floor =
7.16M rows/s. Per-row staging cost ≈ 430 ns.

**Decision: keep the typed JSON array.** The staging step runs at ~
2.3M rows/s while the pipeline's dominant costs are per-FLUSH (S3 PUT
≈ ms) and per-COMMIT (catalog RTT ≈ ms) — and the READ path's row-by-
row transport measured ~2.7k rows/s at M1 (q3, slice-24 target), three
orders of magnitude slower. A binary format (MessagePack included) buys
≤ 2-3× on a step that is <1% of pipeline time, costs a new dependency
(rmp-serde still builds a DOM unless hand-rolled), and forfeits the
debuggability that made the #8b correctness fixes easy to verify.
MessagePack specifically is NOT the better choice: it keeps the DOM
allocation profile while dropping readability.

Re-visit triggers: a scaled write benchmark (M4 perf gate) showing
staging >5% of pipeline, or the columnar-batch staging refactor
(natural home for a typed binary row format if one lands). The bench
stays `#[ignore]`d for explicit re-runs.

## Superseded

2026-12-30 · Each fork lane and stock PG19 previously compiled its own
default-feature Rust examples. The repeated builds delayed fixtures.
Share verified examples within one attempt and retain local builds on
a miss. The recorded stream example previously built after the wheel
on PG19. Building it beside the other examples avoids a second cold
build of test dependencies. Every server and extension still builds
independently.

2026-12-29 · The two fork lanes previously kept all fixtures sequential
to isolate restarts and publisher state. Independent clusters now let
publisher waits and predicate checks overlap other work on each runner.

2026-12-29 · §1a placed all fork fixtures on one runner. The Trino step
took 44 min 52 s of 53 min 36 s in the fork job of
`datalake-ci` run 52419269749.
Split it across two isolated runners to overlap independent work while
preserving serial access to each cluster.

2026-12-22 · §5 gated scan throughput at 60% or more of a DuckDB-on-S3
single-node baseline. A review of what one developer can ship found the
PostgreSQL executor cannot be held to a columnar engine's scan rate. Local
replays on regenerated data traced the SF10 disagreements they reproduced to
DuckDB's result types and integer division; the pinned rerun that would
attribute the archived differences is still owed
([hotspots](modules/08c-tpcds-hotspots.md)). The row now reports the comparison, and the gate is equality with
native PostgreSQL results ([roadmap](12-roadmap.md#the-bounded-performance-gate)).

2026-12-21 · §1a formerly let changes confined to Lakehouse C callers
skip both Rust jobs. Include those paths and their build inputs so the
core suites run alongside the cross-language integration checks.

2026-12-17 · Step 5 asked for at least five comparable warm repetitions. RULES §10 now caps a benchmark or qualification run at three timed samples per arm; receipts recorded earlier keep their counts.

2026-12-16 · §1a required new checks after every base change. The
[RULES §5](RULES.md#reusing-green-ci-and-a-clean-review) proof now lets
an unchanged PR retain its evidence when the target advances.

2026-12-14 · §1a previously ran stock and embedded qualification after the
fork in one build-and-test job. The stock tests need their own examples and
fixture services but have no dependency on fork test outcomes. Running them
independently removes the wait and exposes failures in either suite.

2026-12-13 · §1a formerly required heavy path-filtered jobs on every
branch push as well as PRs. A feature push could compare against main
and rebuild unrelated changes from lakehouse-dev. Classify the PR once
against its target and retain contract smoke on pushes.
