# Anvai Lake I/O Reader Conformance Kit v1

Use the kit to replay the public wire, physical and embedded reader checks
outside a PostgreSQL checkout. The Anvai Lake I/O workspace source ZIP
contains the current combined Rust and Python workspace without PostgreSQL
C sources or SQL. Its directory names stay compatible with the build.
The separate pgdatalake PostgreSQL 19 FDW
source archive carries the PGXS build, shared C source checker, SQL and
current Rust workspace. It is the existing combined implementation including
writes. None of these archives grants a supported runtime profile or write authority.

**2026-12-14 · Publisher vector.** The kit carries
`signed-release-v1.json` in its contract fixtures. This test envelope
bundles public verification inputs and exact JSON strings for a
two-table release. Use the installed package check and Rust
`--test signed_release` to replay it. A deployment must enroll trusted
inputs independently. These signatures concern table publication only.

**2026-12-31 · Portable Reader inputs.** The reader ZIP also
carries twenty-three JSON examples under `specs/lakehouse/modules/fixtures`.
Use `scan-unit-v1.json` for the record and tile boundaries,
`reader-f5-v1.json` for admission, `reader-f6-v1.json` for
cancellation and `reader-f5-f6-v1.json` for cancellation with a
retained slice. The producer reads each file from the same Git blob
used in both source archives. It rejects duplicate archive paths.
The Rust tests remain in the workspace. These examples neither
authorize execution nor qualify a host.

Each archive includes the independent generator `scan_unit_v1.py`
next to `scan-unit-v1.json`. In that directory of a verified archive,
regenerate the seed with Python's standard library and compare every
byte, including the decimal strings for both signed snapshot limits.

```sh
python3 -I -B scan_unit_v1.py | cmp - scan-unit-v1.json
```

For `reader-f1-v1.json`, start each trace with a fresh reader,
two output slots and enough bytes for both batches. The projection
repeats field 7 around field 17. Use the listed schema even for empty
input. Only `empty_schema` requests zero columns. In that trace keep
the two batch row counts without importing any values.

Each step gives the expected state after the event. `active_streams`
counts Reader permits. `retained_batches` lists the zero-based outputs
that still hold credit. Pull N imports batch N, read N checks its rows
again and release N drops the last array reference to that batch.
Close releases the stream without invalidating outstanding arrays.
Inject a denied grant or cancellation before publishing batch 1 in
the two failure traces. A repeated terminal pull preserves the outcome
without another request.

The Rust tests check these expectations and compare the projected rows
to two native recorded reads. Arrow majors 60 and 59 are illustrative
producer and consumer identities. Actual cross-major C Stream transfer
still requires a binding and qualification.

For `scan-unit-refusals-v1.json`, start each case from the exact
UTF-8 text in the top-level `unit` of `scan-unit-v1.json`. If
`replace` is a pair, substitute its second string for the single
occurrence of its first string. Do this before parsing. Supply
the byte array `tag` and the requested `audience`. The test host
checks the tagged message and tag bytes and uses `accept` to
return success or `invalid_tag`. Compare `calls` with the host
call count and `result` with `ok` or the stable refusal code.
Across the eighteen cases preserve duplicate keys until validation.
A missing predicate is invalid. An explicit null is valid.
The case `id` identifies the check. No tag algorithm is specified.

For `scan-unit-checks-v1.json`, apply each pair in `replace`
in order to a fresh copy of the same seed text. Require one match
per pair. Accept the tag for `reader-a`. Use the seed's original
table, pin, metadata witness, inventory digest and three tasks as
trusted facts. The `evidence` value names a top-level hex digest
in the seed file or is null for none. Check evidence before the
inventory. Feed synthetic `ends` from task zero and compare both
`result` and the number `consumed`.

For the next two examples, run the contracts tests on their own
from the unpacked workspace's `src/backend/access/lakehouse/core`
directory. They use the recorded ends in `tiles`. Then repeat
the checks with ends computed by the planner in the core test.

```sh
cargo test --locked -p anvai-io-contracts
cargo test --locked -p pgdatalake-core --test scan_unit_tiles
```

For `scan-unit-dispatch-v1.json`, start each assignment from
`tiles.unit` in the seed file. For each of the twelve sets, use
canonical unsigned 64-bit decimal strings for partition, start,
end and any explicit epoch. Only an omitted epoch inherits the
seed. Reject nulls, signs and redundant leading zeros. Compare `coverage`
without tile checks, then `tiled` with the 14-file inventory and
its planner ends. Check how many ends the latter reads against
`ends_read`.

For `scan-unit-statement-v1.json`, use the same assignment format
and `tiles.unit` for both scans of a self-join. Keep field IDs
[7, 3] for `first` and reverse them to [3, 7] for `second`. Use
the same epoch and inventory. Check tile coverage separately for
each scan. A single check on their first units together must give
`mixed_units`. In the synthetic host require distinct partition IDs
across the statement and finish all checks before sending any unit.

1. Both scans cover the inventory. Expect `duplicate_partition`
   across scans and no sends.
2. Replace only the final partition ID of `second` with
   `repaired_partition`. Expect four sends in listed order,
   with IDs 18446744073709551615, 0, 7 and 18446744073709551614.
3. Keep the repair. Set the first end and last start in `second`
   to `invalid_cut`. Expect `misaligned_interval` and no sends.

For `scan-unit-versions-v1.json`, compare the requested profile by
all ten fields and the exact version against each list of pairs.
Also compare the loaded generation with the pinned one. Every
unsupported combination has an empty event trace. In admitted
examples open the unchanged v1 seed from `scan-unit-v1.json`.
The tag decision precedes comparison with the authenticated version.
Only a matching version reaches the simulated grant. A revoked grant
blocks resolution. The successful trace uses recorded inventory facts.

The examples use illustrative generation labels, versions and event
names. Dispatch, grant, resolution and origin events are simulated.
They define no manifest format and qualify no new version.

For `support-record-v1.json`, decode each `record` from its exact text.
Every record under `accepted` must be read, and written again as the
same bytes. Every record under `refused` must fail with its `code`.
Another record version is refused before its other members are read.
Compare the two records of each `admission` case and expect its
`outcome`. The build must match in both the commit and the settings.
To run the version cases with it, turn `qualified` and `loaded` into one
record each. Give the first the build that `pinned_generation` stands
for and the second the build of `generation`.

For `scan-unit-host-v1.json`, use the workspace test
`replay_assignment_before_delete_loading`. It mints the first
of two one-file assignments for statement `read`, attempt 1,
generation 1 and expiry 1 ms. The test host remembers the exact
message for tag byte 1. The case ID selects an edit when present.
Widen the end to two, append field 11 to projection 17 or change
the tag byte to two. Supply the case's enrollment, current epoch,
clock in milliseconds, grant state and generation. Compare the
refusal code or `ok` and the number of live checks after opening.
Use the loopback recorder and compare `first_keys` on two fresh
plans. The test host supplies these decisions only for the fixture.

For the `retry` table in the same file, use a fresh recorded plan
for each admitted attempt. The original uses epoch 1 and the renewal
uses epoch 2. Pair each with the other epoch and pair the renewed
bytes with the old approval. Use epoch 1 for the other enrollment
and revoked grant. Independently approve the three modified epoch 2
assignments. Request unbound field 19, change the second file's
sequence from 2 to 1, or raise the file limit to two while retaining
the cut after one file.

Compare the result, live callback count and every tile end consumed.
For `none` expect no requests. For `plan` expect exactly the five
`planned_reads`. For `tile` expect those reads followed by
`payload_order`. Collapse adjacent requests for the same payload
file only, since the Reader can request more than one range per file.
The equality delete precedes the first data file on this test host.

For the `handoff` table in the same file, take the table and its two
units from `scan-unit-table-v1.json`. Answer a GET of `catalog.path`
with a JSON object whose member `metadata-location` is
`catalog.metadata_location`. `objects` holds every file of the table with
its digest. Serve those bytes at `location`. Each string in `units` is
the exact text that the approval covers, one unit per tile. The test tag
is the byte 1. Approve both once. Send the same bytes to two hosts in
the order `hosts` gives, naming each unit by its start. Each host makes
its own checks, plan and read, with its own request record. Use the facts
of the `current` host case: audience `reader-a`, epoch 1, a live grant of
generation 1 and a clock that reads 0. The units expire at 1 ms, so a
host on the real clock must refuse them.

Compare `rows` in order, including the repeated 20 and the NULL, and
`payload_order` as above. Both tiles together must equal one ordinary
read of the pin. Both hosts run in one test process, so this replay
qualifies no executor.

`scan_unit_table.py` wrote the table and the units without the Rust
crates. Run it from the unpacked kit to read the bytes again. It decodes
the manifests, computes the inventory digest as `scan_unit_v1.py` does,
rebuilds both units and applies the equality delete by sequence number.
The rows must match `handoff`. Its `write` action makes a new table in a
repository checkout. Avro markers are random, so every digest changes.

```sh
python3 kit/src/test/lakehouse/fixtures/scan_unit_table.py
```

For `reader-f5-v1.json`, give a host pool of `capacity_bytes` to one
Reader owner with two output slots. Reserve the output, execution and
retention bytes, which fill the pool. Refuse another 30 bytes of output
without changing any balance or the output peak. Drop the retention
credit and repeat the request, which must now succeed while the
execution credit stays. Output peaks at `peak_output_bytes`. Release
everything and reserve the whole pool again.

The recorded cases `reader-f6-v1.json`, `reader-f6-nested-v1.json`,
`reader-f5-f6-v1.json` and `reader-f5-f6-delivery-v1.json` read the table
in `scan-unit-table-v1.json`. Its UUID and pin are the ones they name,
`first.parquet` is the first file and `later.parquet` the second. The
direct binding starts at the metadata location, and the REST binding asks
the catalog first. Allow one batch at a time unless the case says more.

Serve each object with a strong ETag. Give the Reader the ETags of both
data files as trusted validators for this pin, whose witness is the
SHA-256 of `list.avro`. Start each binding with an empty range cache and
a range limit of two requests and 1 MiB. Without the validators the first
range of each file carries no condition. With a warm cache the only
request for a file is a one-byte probe, which exercises no fill.

For `reader-f6-v1.json`, hold the reply to the first conditional range
of the first file that is longer than one byte. Cancel while the stream
and the range are charged. The pull must end with the cancellation
error, and so must a second one, with no completion and no further
request. The stream slot and the range bytes must be free before the
reply is sent. Send it, then read again with a fresh token and expect
all five `retry_keys`. Do this on both bindings.

For `reader-f5-f6-v1.json`, allow two batches. Take the first one,
expect `first_keys` and keep only the row at `slice_index`. Then hold
the first conditional range of the second file that is longer than one
byte, cancel and check as above. The slice must still read as 12 and
keep the charge of its whole batch until it is dropped. Afterwards no
charge remains, and a fresh read returns all five keys.

For `reader-f5-output-v1.json`, run the two cases separately.

- **Sort.** Make one batch per key with the indicated original
  capacity. Retain all 16 batches and reserve the same capacities
  again for the host sort without copying. Compare the ascending
  keys. Expect a Reader peak of 4,352 bytes and host charges of
  8,704 bytes. Refuse one more byte. Release all charges and check
  the saved Reader peak again.
- **Copy.** Keep the indicated one-key slice of the first 16-byte
  input and release its wrapper. A second input fills the 32-byte
  host pool. Refuse both a third input and a copy reservation.
  Drop the second input and reserve 16 bytes before copying the
  key. Release the slice on another thread. Check that key 42
  survives with only the copy reservation charged. Drop the copy
  and release the reservation. The Reader peak stays at 32 bytes.

For `reader-f6-nested-v1.json`, use the direct and REST bindings,
pin and projection from `reader-f6-v1.json`. Refuse a nested open
before requesting a grant. Open outside Tokio, pull twice inside
Tokio and once after leaving. Expect the same unsupported error
on each pull, no completion observation, no additional grants
or requests and no outstanding stream, range or output charges.
Reopen outside Tokio and compare all five `retry_keys`.

**2026-12-31 · Host cases.** The following examples use
Rust host integration in the workspace. They use local test
owners and recorded or scripted reads. They do not start a
PostgreSQL server or qualify any deployment.

For `scan-unit-bindings-v1.json`, use the same two files and
`current` host case as in `scan-unit-host-v1.json`. Pin schema 0
and add field 19 named `extra` only to schema 1. Mint the interval
from zero up to but excluding one. Use the supplied field IDs,
file limit and second data sequence. Use the manifest list
witness unless the case supplies a replacement. Digest the exact
UTF-8 bytes of `predicate` when present. Approve each resulting
message independently. Check `evidence` against that digest
and bind it and the projection on schema 0. Compare `result`
and the planner `ends` consumed. All seven binding cases stop
before delete and data reads. The original assignment without
a predicate reads its tile in a separate control.

For the late-filter test, use `matching_evidence` for field 17
equal to 12 and give the two data files their key bounds of
10 through 12 and 20 through 22. Mint a one-file assignment
for each with a two-file limit. Use one recorded plan per
attempt. Check the witness and compare the selected inventory
and its tile end before loading deletes. The second file's
assignment must fail before an end. The first must consume
end 1. Prepare the original plan with the integer offer and
read only the equality delete and first data file after
planning. Expect keys 11 and 12. The host applies the residual
filter.

Repeat the late-filter case with field 17 equal to 21. Change
the evidence and its digest together. The second file now
occupies ordinal zero. Its keys are 20, 21 and 22 because the
delete and data file have the same sequence number. With
field 17 equal to 15, both assignments are stale. Dispatch
no units. Neither refusal may trigger a delete or data read.

On Linux run the three owner fixtures.

- For `reader-f5-ledger-v1.json`, fill a 1 MiB ledger with
  execution credit. Refuse one more byte. Retain a 64-byte
  array with keys 11 and 22. Keep a slice of 22, drop the
  wrapper and release the last slice on another thread.
  The output charge must fall from 64 to zero without affecting
  ledger status. Repeat with the ledger idle and verify that
  the original one-byte request now succeeds.
- For `reader-f5-helper-v1.json`, use one worker, one batch
  and a 64-byte queue. Require one 72-byte execution grant
  before spawn. The worker must decline direct owner calls.
  Spend 40 locally, refuse 33, spend 32 and release and reuse
  40. Require one pending release after join. Flush it on the
  caller and reacquire all 128 bytes. With 71 bytes refuse
  startup before dispatch.

- For `reader-f5-helper-terminal-v1.json`, use one worker and
  one 28-byte queue slot with a 56-byte grant. Send three
  Int64 values 1, 2 and 3 with live index 1. Keep the slice
  of 2. Queue another such batch before returning a denial,
  panicking or cancelling on the caller. Require the named
  error once and then end of stream. The slice keeps the
  grant across join and flush. Drop it on another thread.
  Only then should one receipt be pending. Flush it on the
  caller and reacquire all 56 bytes.

For `reader-f6-probe-v1.json`, read the table in
`scan-unit-table-v1.json`, project `score` and hold the first range of
`first.parquet`. Interrupt on the caller's second poll while the read is
held. Require zero probe calls on helper threads. Two subsequent pulls
and cell reads must repeat the cancellation without further reads. Stop
the handle and refuse a new one while still interrupted.

The two cases below read a table of four files that exists only in the
Rust tests of the workspace archive.

For `reader-f6-refund-v1.json`, start four workers with one
range slot and keep the first batch. Grant one of the three
pending opens. Cancel with a range on the second file still
waiting. Reacquire the full 1 MiB before releasing the reply.
Retry all four files and compare the file and live row count
pairs with `retry_file_rows`. Check the first batch's live
positions and require both scores to be non-null and equal to
20 after the cancelled pool is gone.

For `reader-f6-failed-open-v1.json`, reuse the refund setup.
Deny the single range GET on `later.parquet` with HTTP 403
instead of holding it. Expect `ReadDenied`, attributed to
file 1 before open. Check that no later file opens, refuse a
stale grant and require end of stream. Reacquire the whole
range allowance. Retry with the denial removed on the same
owner and verify the retained output as above.

For `reader-f5-f6-delivery-v1.json`, take both bindings and
the retry keys from `reader-f6-v1.json`. Use the slots,
first keys and slice index from `reader-f5-f6-v1.json`.
Keep the slice. When the grant callback sees two funded
batches, cancel and return a valid grant. Expect interruption
without delivery or completion. Repeat the pull twice within
the host runtime. No more grants or requests may occur.
Require the stream, ranges and second lease back while the
slice still holds the first lease. Release it and retry with
a fresh token.

**2026-12-31 · Archive consistency.** Before writing a
candidate, the producer compares the four wire examples and
all registered portable Reader inputs with the crate copies in
both the workspace and PostgreSQL source ZIPs. Even a difference
in whitespace fails this check. This verifies consistency within
one build. Obtain the trusted manifest digest separately.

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
python3 -I -B -m unittest discover -s kit/scripts/qualification -p test_governed_read.py -v
python3 kit/src/test/lakehouse/fixtures/embedded-reader-physical-check.py
```

The physical checker runs all four row cases at both v2 pins.
It checks raw rows in position order, including rows that deletes
will hide. At the second pin the older score changes from 12 to
120. The newer 12 must survive. At each pin expect six scores,
four rows after the score filter, five after the customer filter
and six rows with no projected columns.

The governed-read replay uses only the standard library. It compares
18 synthetic attempts against `governed-read-v1.json` in the Reader
ZIP and checks that the CLI rejects ambiguous observations. This
fixture is separate from the twenty-three portable JSON inputs. It
cannot establish provider authorization or qualify a live deployment.

The wire checks use `jsonschema[format-nongpl]==4.23.0`. The physical and
native Arrow runner checks use `pyarrow==27.0.0`, the wheel and Glue checks
`pyarrow==20.0.0`, all with `avro-python3==1.10.2` on Python 3.12. The
independent materializer and scanner need no live catalog.
With a separately built and installed matching Python wheel run
`python3 kit/src/test/lakehouse/fixtures/embedded-package-check.py`.
For native Glue use `glue-emulator-read-check.py /path/to/aws-emulator`
from the same directory with boto3 1.41.5 and AWS Emulator 1.0.580.
The example native Arrow runner `local-run-arrow-check.py` takes the path
to the matching local_run_arrow_fixture shared library and needs libseccomp.
For ProximaDB pass the absolute kit directory as the explicit source argument
to its adapter's `tests/fixture.py` with `--catalog-cache`. The host supplies
its own dependencies and runner. No producer server or dispatch claim follows.

**2026-12-16 · Workspace source is the Rust distribution unit.**
Keep the unpacked core directory intact. The core depends on its private
siblings anvai-io-contracts and anvai-io-plan. Copying pgdatalake-core
alone or running cargo package on it loses them. A pinned Git checkout can
resolve the siblings. A registry install cannot. The kit producer still supports
Python 3.10. Run the repository distribution tests on Python 3.12.

To build the combined workspace independently, use the pinned Rust toolchain
and a Python environment with Maturin 1.16.0. No PostgreSQL install is needed.

```sh
cd io/src/backend/access/lakehouse/core
cargo test --locked --workspace
cargo test --locked -p pgdatalake-core --no-default-features --test local_run --test run_input
maturin build --release --locked -m pgdatalake-python/Cargo.toml
```

## Recorded stream failures · 2026-12-15

The Glue check exercises the installed Python callback. For the full
two-group gate also pass the Rust example from the matching workspace.
From the directory containing the verified kit and io directories, run

```sh
export CARGO_TARGET_DIR="$PWD/reader-target"
(cd io/src/backend/access/lakehouse/core &&
 cargo build --locked -p pgdatalake-core --no-default-features --example recorded_stream_fixture)
python3 kit/src/test/lakehouse/fixtures/glue-emulator-read-check.py \
  /path/to/aws-emulator "$CARGO_TARGET_DIR/debug/examples/recorded_stream_fixture"
```

Require both `terminal_checks.python` and `terminal_checks.rust` in the
last JSON line. The emulator supplies Glue. A separate loopback object
origin holds or damages group one after group zero. Require failure,
cancellation while held and a complete fresh attempt on each route.
Only Rust exposes repeat pulls. Each source pull requires a grant check,
so zero new checks on the repeat bound the number of new pulls at zero.
The request meter independently counts new storage attempts.

## Python wheel boundary · 2026-12-14

Build the Linux wheel separately after the combined workspace check.
From the extracted Rust workspace verify the resolved dependency graph
before Maturin packaging. Use the locked workspace and the same target.

```sh
cargo tree --locked -p pgdatalake-python --edges normal --prefix none --format '{lib}|{f}' | grep '^pgdatalake_core|'
```

Require one `pgdatalake_core|` line with no features. Selecting the default
feature imports the PostgreSQL integration, including publication and
mutation functions. Even when their output rows match, reject a wheel
with a combined core. The installed Linux check uses GNU `nm` from
binutils on the loaded native module, requires the Python initializer
and rejects exported `pg_datalake_*` symbols. Record its SHA-256 and the
fixture digest with the case results. Neither the graph nor the symbol
check alone establishes package provenance or enforces a runtime grant.

## Reader dependency check · 2026-12-14

Run separately from the combined workspace tests. Use the unmodified
workspace extraction above. A workspace invocation can select the default
feature via a dependent. Run the following from the extracted Rust
workspace. Use the same Cargo target and toolchain throughout.

```sh
cargo clippy --locked -p pgdatalake-core --no-default-features --all-targets -- -D warnings
cargo test --locked --release -p pgdatalake-core --no-default-features --lib --tests
cargo test --locked --release -p pgdatalake-core --no-default-features --doc
```

For the Linux Arrow check set `KIT` to the absolute path of the extracted
reader kit and `CARGO_TARGET_DIR` to an absolute build directory. From
the same workspace run

```sh
set -e
cargo build --locked --release -p pgdatalake-core --no-default-features --example local_run_arrow_fixture --message-format=json > reader-build.jsonl
python3 - <<'PYTHON'
import json
from pathlib import Path
records = map(json.loads, Path("reader-build.jsonl").read_text().splitlines())
core = [r for r in records if r.get("reason") == "compiler-artifact"
        and r["target"]["name"] == "pgdatalake_core"]
if len(core) != 1 or core[0]["features"]:
    raise SystemExit("expected one Reader build with no features")
PYTHON
python3 "$KIT/src/test/lakehouse/fixtures/local-run-arrow-check.py" \
  "$CARGO_TARGET_DIR/release/examples/liblocal_run_arrow_fixture.so"
```

For each adopting host inspect the compiler artifacts from its own
build. Verify the resolved source and lockfile, require the selected core
feature set, and record the final binary digest with the fixture digest.
The combined default and the isolated Reader can return identical rows.
Reject an unexpected build even if the Arrow fixture passes. The source
checkout at the manifest commit contains the full adoption criteria in
`specs/lakehouse/modules/06e-lake-io-transition.md`.

External consumers exercise the public assignment and Linux attachment
contracts. The doctests require the owned cache and cancellation API and
reject imports of host and mutation APIs. Fixtures that manufacture files
with the Writer, simulate backend callbacks or exercise SQL policy run in
the combined suite. Run both suites. The source archive contains both
profiles. A successful build alone does not certify a release.

## Stock integration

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

## Superseded

2026-12-16 · The single-crate packaging rehearsal in the repository's
`fixtures/reader-conformance/README.md` applies only to the recorded
revision. Module 06f replaces it with detached workspace checks
because the planner has no registry release. Keep the original
result for historical comparisons.

2026-12-14 · Cargo now selects the Reader without editing source.
The old probe below describes the earlier receipt at #335 only.

A second disposable workspace tests the direction of production imports.
Use the same candidate as the combined build above. Start in the directory
containing `candidate`. Only replace the crate root of this fresh extraction.
Use a fresh target directory to avoid reusing a combined binary.
Keep the tests as external consumers so Cargo builds the library without
its unit-test helpers, which use writers to construct fixtures.

```sh
python3 scripts/reader_conformance.py unpack candidate workspace reader-probe --sha256 "$PIN"
cd reader-probe/src/backend/access/lakehouse/core
export CARGO_TARGET_DIR="$(mktemp -d)"
cp pgdatalake-core/tests/fixtures/reader-root.rs pgdatalake-core/src/lib.rs
cargo test --locked --release --message-format=short -p pgdatalake-core --test run_input --test local_run
```

The probe omits the Rust FFI, SQL statistics, writer, publication worker,
managed mutation and catalog session modules. A reverse import fails at
compile time. On Linux it exercises the public assignment, wire and grant
checks. The probe emits unused code and import warnings where adapter entry
points have no callers. Keep warnings fatal for the actual workspace in
Clippy. This temporary root has no distribution or compatibility promise.
The catalog and storage modules still contain mutation helpers and the
range module still contains instance IPC. A production Reader package
needs a dedicated public surface, removal of host-only policy and clean
standalone lints. Retire this probe when that build enforces the boundary.
