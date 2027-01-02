# Embedded Iceberg reader for Python on Linux

A job can reopen a committed input as PyArrow record batches using its own directory grant or a regional Glue client and S3 grant. The wheel wraps the public Rust reader. The same planner resolves Iceberg field IDs, applies deletes, and accounts for retained output in both profiles. The fixture uses Python 3.12, PyArrow 20 and Linux with openat2 support.

## Build and exercise

Build this wheel separately so Cargo selects the Reader without PostgreSQL
host integration. A combined workspace build enables extra features through
feature unification. The installed fixture checks the loaded library's
exports with GNU `nm` and reports SHA-256 for both module and input vector.

From the repository root, with the workspace Rust toolchain, Python 3.12,
a C linker, binutils and cbindgen available, run

```sh
python3.12 -m venv .venv-reader
. .venv-reader/bin/activate
python -m pip install maturin==1.16.0 pyarrow==20.0.0 avro-python3==1.10.2
core=src/backend/access/lakehouse/core
(cd "$core" && maturin build --release --locked -m pgdatalake-python/Cargo.toml)
python -m pip install "$core"/target/wheels/pgdatalake_embedded-*.whl
python src/test/lakehouse/fixtures/embedded-package-check.py
```

The supervisor supplies the approved binding, original request bytes, winning record bytes, assigned run ID and alias. It obtains the effective principal's current grant independently. Restoring a run must reuse the original bytes. The host can use `RecordedRun.exact` to construct a new single-input assignment from publisher-approved values. Persist that assignment before dispatch when retries must retain the winner.

```python
from pgdatalake_embedded import Enrollment, RecordedRun, scan_local

host = Enrollment(**enrolled_binding)
run = RecordedRun(run_id, "orders", original_request_bytes, committed_record_bytes)
scan_local(host, run, directory=directory_granted_to_worker,
           published_root="file:///published/orders", metadata_uri=approved_metadata_uri,
           metadata_sha256=approved_metadata_digest, authorize=current_grant_generation,
           on_batch=consume_arrow_batch)
```

Both `scan_local` and `scan_glue` take `decode_batch_rows` inside `ReadPreferences`.
Omit it or use `None` for the shared default of 1,024 rows. The Rust reader
accepts integers from 1,024 through 131,072. Try `decode_batch_rows=65536`
on a full scan of narrow primitive columns to reduce Python callbacks.
Keep the default for short scans or frequent cancellation checks. The
reader limits growth with an 8 MiB estimate and falls back to 1,024 for
variable-width, nested or missing fields. Expect smaller batches at file
tails and after filtering. Retained-byte limits still apply. Measure S3
requests separately because larger pulls can increase range traffic.

Set `window_growth` on the same profile. Omit it or pass `None` to inherit the
shared reader default, currently `budgeted`. Pass `off`, `on`, `auto`,
`budgeted` or `bulk` to override one call. The policy is independent of
`decode_batch_rows`: the first controls bounded Parquet range growth, while
the second controls Arrow delivery. Keep `off` for reproducing an historical
baseline. Use `bulk` only when the caller expects to consume the whole input.
Authorization, snapshot identity, byte admission and cancellation still apply
to every policy. Growth-window retention is separate from `max_bytes` and
`ReaderAdmission` owned-output accounting. It can add up to 4 MiB per open
file, so size host memory for both budgets. The PostgreSQL memory-budget
admission policy is separate.

The directory grant covers an immutable Iceberg graph. The host obtains its metadata SHA-256 from the publisher before the job. A generation callback returns the currently authorized integer or `None`. Each pull checks the grant. A callback exception stops delivery. The worker owns its sink policy if a later pull fails after a successful batch.

## Share a scan profile

Use the same optional `read_preferences` keyword on `scan_local` and
`scan_glue`. Inspect the installed reader before choosing overrides.

```python
from pgdatalake_embedded import ReadPreferences, read_capabilities

caps = read_capabilities()
print(caps["fields"], caps["defaults"])
hints = ReadPreferences(window_growth="bulk", coalescing=False,
                        range_prefetch_concurrency=2, group_gap_bytes=0,
                        decode_batch_rows=2048)
print(hints.resolved())
# scan_local(..., read_preferences=hints)
# scan_glue(..., read_preferences=hints)
```

Omit a field or use `None` to inherit. Explicit zero and false survive.
Use `read_preferences` for all seven hints. The pre-release standalone
keywords `read_window_growth` and `decode_batch_rows` have been removed.
Preview assumes
interruptible reads. It does no I/O. A width of two applies to eligible
prefetch within one file. Separate small-range and host admission limits
still apply.

## Measuring candidate rows

Both `scan_local` and `scan_glue` accept up to 64 conditions as a list
or tuple. Use the logical Iceberg field ID and one of `eq`, `lt`, `le`,
`gt` or `ge` with a signed 64-bit literal. Every term must be necessary
for the result. Use only predicates that are valid at this scan. For
example, with a projection containing only field 7, retain the full
`score > 20` filter even when statistics let the Reader skip a group.
The Reader also leaves out the rows that fail a condition on a projected
field. Rows with NULL there can still come, so the host's filter stays necessary.
Files without a matching row give no batch. The Reader calls the generation
callback in between, up to once for each batch or opened file without a matching
row. A file with many row groups can ask several times, so keep the callback
cheap. Use the cancellation token to stop a scan during that time.
The report does not count these rows. For a row count or a digest of the batches
as a receipt, read without `integer_pruning`.

```python
import pyarrow.compute as pc
from pgdatalake_embedded import IntegerComparison, scan_local

def consume(batch):
    consume_arrow_batch(batch.filter(pc.greater(batch.column(0), 20)))

report = scan_local(host, run, **route, authorize=current_grant_generation,
                    on_batch=consume, integer_pruning=[IntegerComparison(7, "gt", 20)],
                    observe=True)
print(report["filter"], report["scan"]["groups"])
```

### Sparse integer lists

Use `IntegerIn` when the exact filter requires membership in a list of
keys. For a nullable Iceberg long at field ID 7 in the first output column,
this example offers two keys and checks the full filter in PyArrow.

```python
import pyarrow as pa
import pyarrow.compute as pc
from pgdatalake_embedded import IntegerIn, scan_local

term = IntegerIn(7, [10, 90])
keys = pa.array(term.values, type=pa.int64())

def consume(batch):
    keep = pc.is_in(batch.column(0), value_set=keys, skip_nulls=True)
    consume_arrow_batch(batch.filter(keep))

report = scan_local(host, run, **route, authorize=current_grant_generation,
                    on_batch=consume, integer_pruning=[term], observe=True)
```

Each list or tuple must contain 1 to 64 signed 64-bit integers, counting
duplicates. The term takes a snapshot of the keys. It counts as one
condition and combines with other conditions using AND. Omit the hint for
longer lists, lists containing NULLs, negation or a single branch of OR.
Truncating a list can lose matching rows. Files spanning the key range
can still be read in full.

### Checking coverage

The return value defaults to `None`. With `observe=True`, a successful
return gives counters for this invocation, including an empty result.
No offer gives `filter=None`. An incompatible field declines the entire
offer (`bound=False`). Compare `files_considered` and `files_selected`
separately from `examined` and `pruned` groups within selected files.
These counters describe coverage before your filter. Measure actual
storage requests and bytes separately. Failed attempts raise even if
your callback already received a batch.

## Leaving out rows during a scan

`integer_pruning` is fixed when the scan opens. A caller often learns later
which rows still matter: the keys of a finished join build, a tighter range, or
the worst of the ten best rows so far. Tell the scan through one `LateFilters`
object, on `scan_local` or `scan_glue`. This example returns the ten newest
orders of some customers. Field 7 is the customer and field 9 the order number.

```python
import pyarrow as pa
import pyarrow.compute as pc
from pgdatalake_embedded import LateFilters, scan_local

schema = pa.schema([("customer", pa.int64()), ("order", pa.int64())])
customers = pa.array(finished_build_keys, pa.int64())
late = LateFilters()                     # one object for one scan
late.narrow_to_keys(7, customers)        # holds from the start
late.start_top(9, 10, descending=True, nulls_first=False)
kept = []

def consume(batch):
    # The scan still returns rows that do not match. Apply every condition.
    mine = batch.filter(pc.is_in(batch.column("customer"), value_set=customers))
    kept.append(mine)
    late.offer_top(mine.column("order"))  # the rows kept, each once

report = scan_local(host, run, **route, authorize=current_grant_generation,
                    on_batch=consume, late_filters=late, observe=True)
# No batch arrives if no file can match, so name the schema.
newest = pa.Table.from_batches(kept, schema).sort_by([("order", "descending")]).slice(0, 10)
print(report["late"])   # {'files_skipped': ..., 'rows_skipped': ...}
```

| Call | Says | When |
| --- | --- | --- |
| `narrow_to_keys(field_id, keys)` | Only rows with an int or long field equal to one of these keys matter | Before the scan or in `on_batch` |
| `narrow_to_range(field_id, lo, hi)` | Only rows with an int, long or date field from `lo` to `hi` matter. A date counts in days since 1970-01-01 | Before the scan or in `on_batch` |
| `start_top(field_id, count, descending=, nulls_first=)` | You want the `count` best rows by an int, long or date field, 1 to 10,000 | Before the scan |
| `offer_top(keys)` | The sort keys of the rows you keep from this batch, one value for each row, NULL included | In `on_batch`, after `start_top` |

All conditions add up. What you say in `on_batch` holds from the next batch on.
Keys are a PyArrow integer array, which comes over in one piece, or any iterable
of `int`, which is read one by one. Raw bytes are refused. `offer_top` takes date
arrays too. Name only fields that the run returns, because you have to check
them yourself.

**A wrong offer loses rows of the result without an error.** So:

- Offer a row only if it passed *every* condition of your query, joins and ranges
  included. Finish each join build before the first offer.
- Offer a row once. Never offer the rows of an earlier attempt or of another scan.
- State `descending` and `nulls_first` as your own sort has them.
- Do not narrow after an offer. The scan raises `RuntimeError`, because the
  offered rows were counted without that condition. Discard its output.

Leaving out an offer is safe. The scan then only reads more.

**What you get.** Rows outside a range, a key set or the top N can still come.
Keep your own filter, join and sort. A scan can also end without a single batch,
so `on_batch` may never run. With `start_top` the files with the best keys come
first, so batches arrive in another order. A row that is left out raises no
error either. Do not use late filters where you have to see one.

**Misuse raises.** `TypeError` names a wrong type, `ValueError` a value or field
that cannot be used, and `RuntimeError` a call at the wrong moment: on another
thread, outside `on_batch` during a scan, after the scan, or with an object that
served another scan. Types, values and field IDs outside the run are refused
before authorization. Whether a field has a fitting type is known once the
table metadata is read, and is refused before any row. For a date field, an
offered key outside 32 bits raises once that `on_batch` call returns. If a scan
raises, discard what `on_batch` has received.

**Retries and recorded runs.** Late filters are no part of the run record, and no
cache key depends on them. Each attempt reads the same pin from its beginning
with a new `LateFilters` object, without the offers of the last one. The rows that
arrive depend on what you said and when. So never take a row count or a digest of
the batches of such a scan as a receipt for the pin. The same holds for
`integer_pruning` and for a [reduction](#finding-keys-with-more-than-one-value).
`report["late"]` is `None` only if the scan took no late filter.

`files_skipped` counts files of which no row was read, and `rows_skipped` rows
that the top N left out of the batches of other files. A file can also be opened
and have its row groups left out. Those count as `pruned` under
`report["scan"]["groups"]`. `report["filter"]["files_selected"]` still counts the
files before any late filter. Skipped files are not requested, so an enrolled S3
validator of such a file is not checked against the object.

### Finding keys with more than one value

Some queries only ask which keys have more than one distinct value, as in
`GROUP BY customer HAVING count(DISTINCT region) > 1`. Most rows then repeat what
another row has said. Call `reduce_membership(key_field, value_field)` before the
scan, and the reader may leave such rows out of each batch. It is off unless you
ask. Field 7 is the customer and field 12 the region, both `long`.

```python
import pyarrow as pa
import pyarrow.compute as pc
from pgdatalake_embedded import LateFilters, scan_local

schema = pa.schema([("customer", pa.int64()), ("region", pa.int64())])
late = LateFilters()
late.reduce_membership(7, 12)            # the two fields of the run, key first
kept = []

report = scan_local(host, run, **route, authorize=current_grant_generation,
                    on_batch=kept.append, late_filters=late, observe=True)
regions = pa.Table.from_batches(kept, schema).group_by("customer").aggregate(
    [("region", "count_distinct", pc.CountOptions(mode="only_valid"))])
moved = regions.filter(pc.greater(regions["region_count_distinct"], 1))["customer"]
print(report["membership"])   # {'refused': None, 'live': ..., 'emitted': ..., ...}
```

The keys with two values are the same as over all rows. **Everything else you
compute from these rows is wrong, without an error**: a count of rows, a sum, or
*how many* values a key has. So you answer for this:

- You ask only for keys with more than one value, and compare the count with 1.
- NULL values do not count.
- You filter and join on nothing but the key. A join on the value drops rows too.
- You hide or add no rows of your own, such as your own deletes.

One scan answers one question. If you also ask for the regions with more than one
customer, `reduce_membership(12, 7)`, the scan reduces for neither. Scan once for each
instead.

Tell the scan about a filter on the value, in `integer_pruning` or `LateFilters`.
Told before the scan, it switches the reduction off. Told in `on_batch`, it comes
too late, and the scan raises `ValueError`. The scan cannot know of a filter that
you keep to yourself, or of one whose call raised. So do not go on after such an
error.

The run has to return exactly these two fields, each an `int` or a `long`. Only the
open table shows whether that holds, so the call returns nothing. If the reader
refuses, it leaves out no row for this, and your result is the same. With
`observe=True` the report tells the three cases apart:

| `report["membership"]` | Case |
| --- | --- |
| `None` | You did not ask |
| `{'refused': reason}` | You asked, and the reduction left out no row. Your filters still can. `fields`: the run does not return exactly these two fields, or the reader cannot tell one of them for certain in every file. `field_type`: one is not an `int` or a `long`. `filter`: the scan has a filter or a top N on another field than the key, told before or after you asked. `second_pair`: you asked for both directions |
| `{'refused': None, 'live': ..., ...}` | Accepted. The counts below say what it did. If `live` equals `emitted`, no row was left out, and `first_decline` says why |

| Count | Meaning |
| --- | --- |
| `live`, `emitted` | Rows before and after the reduction, over all batches |
| `batches_reduced`, `batches_declined` | Batches with rows left out, and batches that came whole |
| `first_decline` | Why the first of those came whole, or `none` |
| `peak_scratch_bytes` | The most extra memory that one batch took |

A batch comes whole if it has a NULL (`null_key`, `null_value`), fewer than 128 rows
(`few_rows`), or a filter or delete took rows from its middle (`gaps`). The other
reasons are too little to gain (`no_saving`), for example because equal keys do not
stand together or the keys run neither only up nor only down,
a file that stores a column in another type (`column_type`), and too little memory
(`no_memory`).

With `start_top` on the key, offer a key once, when you have seen two of its values.

## Sharing a process budget

Create one owner per scheduling pool. Pass the same object to `scan_local`
and `scan_glue`. Existing per-call limits still apply.

```python
from pgdatalake_embedded import ReaderAdmission, ReadCancellation, scan_local

pool = ReaderAdmission(max_streams=4, max_batches=32, max_bytes=256 << 20)
stop = ReadCancellation()  # one per attempt
scan_local(enrollment, run, **route, authorize=grant, on_batch=consume,
           admission=pool, cancellation=stop)
```

A supervisor can call `stop.cancel()` from another thread. Cancellation
takes effect at a Reader checkpoint. Capacity refusal and interruption raise
`RuntimeError`. Discard partial results before retrying with a new token.
Inspect `pool.active_streams`, `pool.retained_batches` and `pool.retained_bytes`
individually. Keeping an Arrow slice can keep a whole batch charged after
return. The cap excludes decoding, cache storage and host copies.

### Bound active range reads

Share one owner among concurrent jobs in a process. Supply both
range limits or omit both. Omission leaves range scheduling unchanged.

```python
pool = ReaderAdmission(max_streams=4, max_batches=32, max_bytes=256 << 20,
                       max_range_requests=4, max_range_bytes=8 << 20)
# Pass admission=pool to each scan_local or scan_glue call.
print(pool.range_requests_admitted, pool.peak_range_requests, pool.peak_range_bytes)
```

These illustrative limits allow four simultaneous range operations
and 8 MiB of combined requested bodies. Both limits must be positive.
Bytes must fit one weighted permit (at most 4 GiB minus one byte on
64-bit hosts). A single mandatory miss above the byte cap fails.
Allow space for the largest required page, dictionary and metadata
request. Tight caps can increase GETs by breaking up optional windows.

The three counters cover admitted data range operations, including
errors, after preparing a plan. They return `None` without an owner
range limit. A cache hit takes no permit. Validation may issue its own
request. Use provider metrics for actual attempts, including retries.
Catalog reads, whole objects, stored output and decoder memory have
separate limits.

## Glue and S3 on the official AWS Emulator

`GlueTable(client, catalog_id, database, name).describe()` returns the regional Glue definition. `scan_glue` accepts an exact catalog assignment with a `manifest_list_sha256` witness, the enrolled S3 root and endpoint, and explicit signing credentials. Glue selects the metadata pointer. The reader confines object access to that root and verifies UUID, schema, pin and manifest witness. The current direct profile covers external Iceberg tables with whole-table access and explicit S3 access-key/secret credentials. Session credentials, Lake Formation grants and hosted IAM require separate qualification.

To reuse Parquet data across opens, create a cache per authorized principal in the worker and pass it to each call. A separate budget limits retained Arrow output.

```python
from pgdatalake_embedded import ReaderCache
from pgdatalake_embedded.glue import scan_glue

cache = ReaderCache(memory_bytes=64 * 1024 * 1024, disk_bytes=0)
for run in assigned_runs:
    scan_glue(host, run, **storage_options, table=table, reader_cache=cache,
              authorize=current_grant_generation, on_batch=consume_arrow_batch)
```

Each open repeats the Glue lookup, checks the manifest witness and loads deletes. Before serving a cached file the reader issues a signed conditional S3 request and checks the object length. A denial or changed object fails that read. Omitting `reader_cache` leaves cross-open reuse disabled. Local scans use the operating system page cache.

For a single-authority workload study, construct the cache with
`validation_age_shadow=True` and difference `cache.validation_age_stats()`
around scans. The `hits_300s` and `hits_600s` fields count successful probes
that would fall inside each fixed window. A view with the shadow study enabled
issues every ordinary validation probe, even with a serving grant attached.
A cache created with the default returns `None` for this diagnostic.

For recorded S3 data with a trusted per-file validator map, a host can
pass a cache view scoped to an expiring grant. Issue a separate grant after
authorizing each principal and grant generation. Forward early revocations
to `grant.revoke()`. Supply the grant's **remaining** lifetime at issuance.
The stream's live authorization callback still runs. A denial or changed
generation retires the grant across views.

```python
from pgdatalake_embedded import ReaderCache, ValidationGrant

cache = ReaderCache(memory_bytes=64 << 20)  # shared fallback: 300 seconds
grant = ValidationGrant(remaining_seconds=remaining_authorized_seconds)
view = cache.with_validation_grant(grant).with_validation_max_age(60)
```

A host can set its default using the `validation_max_age` keyword on
`ReaderCache`. Zero refreshes on each independent opening. Views share the
data budget, and changing an invocation's preference leaves sibling views
alone. A cache hit never renews a lease. Without a grant the reader checks
the provider at every independent opening as before.

The default checks one byte. On a connection where tiny responses are measurably slow, construct the cache with `range_validation_prefix=True` to check 2 KiB on eligible files larger than 2 KiB. This transfers 2047 more bytes per such validation for the same request count. The proof body is discarded. Metadata and grant checks are unchanged.

On Linux amd64, fetch the version used in CI into a fresh temporary directory. All accounts, credentials, buckets and requests used by the smoke belong to a disposable emulator process.

```sh
python -m pip install boto3==1.41.5
work=$(mktemp -d)
pkg=aws-emulator_1.0.580-1_amd64.deb
curl -fsSL "https://downloads.aws.com/aws-emulator/packages/aws-emulator/LTS/$pkg" -o "$work/$pkg"
(cd "$work" && echo "2c9d084856f689cf69bfcbee0972c6927da24da91a1a4fe9a8312e0e9c4daa97  $pkg" | sha256sum -c -)
dpkg-deb -x "$work/$pkg" "$work/root"
python src/test/lakehouse/fixtures/glue-emulator-read-check.py "$work/root/opt/aws-emulator/bin/aws-emulator"
```

The worker uses the emulator's generated CA for SDK and native S3 calls. The successful receipt includes snapshot `9007199254740993`, field 7 and six rows. The same run exercises a missing table, a regular external table, an out-of-scope metadata pointer and grants revoked before lookup and between Glue and S3. [Glue smoke and full call example](../../../../../test/lakehouse/fixtures/glue-emulator-read-check.py) · [AWS Emulator](https://docs.aws.amazon.com/emulator/latest/userguide/)

## Restoring S3 validators for Glue

If enrolled data objects can be replaced, recover the original assignment
and a 32-byte SHA-256 from your trusted store on each attempt. Persist
the [v1 sidecar](../../../../../../specs/lakehouse/23-reader-reuse.md#recovering-recorded-s3-evidence--2026-12-14)
before committing its digest with the winner. Bind the winner to the
principal, installation, route, generation, run ID and alias. Fence
rollback and rotate the generation on grant or route changes. Never
compute the expected digest from the bytes being restored.

```python
from dataclasses import replace
from pgdatalake_embedded import S3DataValidatorLimits
from pgdatalake_embedded.glue import scan_glue

policy = S3DataValidatorLimits(enrolled_file_cap, enrolled_string_budget)
host = replace(enrollment, validator_limits=policy)
run = replace(original_run, validator_sha256=winner_digest)
limit = policy.max_sidecar_bytes()
with open(sidecar_path, "rb") as source:
    payload = source.read(limit + 1)
if len(payload) > limit:
    raise ValueError("oversized validator evidence")
scan_glue(host, run, validator_sidecar=payload, **grant_and_route_options)
```

The example uses a regular file. For remote storage enforce timeouts,
bound the transport and check EOF. Budget both the wire buffer and the
owned proof for every active scan. The policy counts files and UTF-8
capacities, including identity fields. A partial configuration fails
even on a warm read. The directory API refuses this S3 contract. Retain
the immutable-key guarantee for metadata and delete files, and for all
objects if you omit this policy. Hosts must still authenticate the
publication and supply a live direct grant.

### Single-host Glue jobs with SQLite

Use the optional adapter for one exact or current input on main. Provision
`SQLiteGlueRuns(path).initialize()` once in a protected local directory.
Allow coordinator writes only. Give workers read-only access. Keep the
database available and protected against replacement through the entire
retry horizon. Retain immutable metadata and delete files.

```python
from pgdatalake_embedded.run_store import GlueRunScope, SQLiteGlueRuns

scope = GlueRunScope(host, principal_id, run_id, alias, original_request_bytes,
                     table.identity(), published_root, storage_endpoint, region)
store = SQLiteGlueRuns(path)

# Coordinator before the first dispatch. The resolver authenticates
# the complete publication and returns (record_bytes, digest, sidecar).
receipt = store.select_once(scope, resolve_verified_publication)
scheduler.save_once_or_compare(scope, receipt)

# Worker on each attempt. Reconstruct scope from trusted job inputs.
pin = scheduler.original_receipt(scope)
run, payload = store.recover(scope, pin)
scan_glue(host, run, table=table, published_root=published_root,
          storage_endpoint=storage_endpoint, region=region,
          validator_sidecar=payload, **grant_and_sink_options)
```

The scheduler methods illustrate hooks the host supplies. Authenticate
dispatch independently of SQLite. Never reset a dispatched pin from a
new lookup. A lost commit reply before first dispatch can retry selection
against the same authoritative database. A missing database, changed scope
or failed recovery must stop execution. The receipt cannot detect rollback
of both stores. Check current grants and keep credentials outside the
assignment. Limit each JSON input to 1 MiB and the inline sidecar to the
smaller of 16 MiB and the enrolled wire budget. Budget additional memory
for SQLite, deserialization and concurrent attempts.

## Checking a signed named release

Use `ReleasePin` for an explicitly approved revision with an independently
enrolled publisher key and manifest digest. This is the shared Rust
[offline admission check](../../../../../../specs/lakehouse/modules/01e-catalog-run-design.md#signed-release-v1--2026-12-14).
It makes no catalog calls and manages no storage.

```python
from pgdatalake_embedded import ReleasePin

pin = ReleasePin(publisher, name, revision, public_key_bytes, approved_manifest_sha256)
pin.check_request(original_request_bytes)
# The host obtains a candidate or reads the original group from its run store.
pin.verify(installation, run_id, original_request_bytes, record_bytes,
           manifest_bytes, detached_signature)
```

Supply raw bytes for the 32-byte key, 32-byte digest and 64-byte signature.
Bound each JSON body at 1 MiB before buffering. Stop on any exception.
Check the original intent before contacting the resolver. Commit only a
verified group and retain its evidence. On conflict and recovery, verify
the actual winner under current trusted configuration and check the
independent dispatch receipt. Obtain live grants and any required object
validators separately. The SQLite Glue adapter still accepts only one
exact or current input. The installed example uses separate fixture storage.

### Opt-in S3 assignment storage

For the [conditional assignment profile](../../../../../../specs/lakehouse/modules/01e-catalog-run-design.md#conditional-s3-assignment--2026-12-14),
install boto3 (the fixture uses 1.41.5). Supply clients scoped to a private,
independently enrolled assignment bucket with bounded retries and timeouts.
Require create-only writes and protect existing objects against deletion
or expiry during the retry window. The scope ID must bind the principal,
routes and policy generation. Use opaque identifiers and keep credentials
out of all job fields.

```python
from pgdatalake_embedded.release_store import ReleaseJob, S3ReleaseRuns

job = ReleaseJob(installation, run_id, scope_id, original_request_bytes, pin)
coordinator = S3ReleaseRuns(coordinator_client, bucket)
# The resolver returns three bytes objects for record, manifest and signature.
receipt = coordinator.select_once(job, resolve_verified_group)
scheduler.save_once_or_compare(job, receipt)

# On every worker attempt, reconstruct job from trusted dispatch inputs.
worker = S3ReleaseRuns(read_only_client, bucket)
record_bytes = worker.recover(job, scheduler.original_receipt(job))
```

The scheduler calls represent host hooks. The host must protect the first
receipt outside S3. On an uncertain write, stop and retry selection against
the same authoritative bucket before dispatch. Once dispatched, always
recover with the original receipt. The adapter requires a definitive
NoSuchKey response on first use. An access denial is terminal for that
attempt. A worker needs no ability to resolve or write a winner. This
profile has local emulator coverage only.

## Reuse a pinned Glue inventory

Create an owner once within an authorization domain and pass it to
`scan_glue(..., inventory_cache=owner)` on each read. The native reader
uses its default 10-second lifetime and 32 MiB payload budget when
options are omitted. For example, to shorten retention for a job

```python
from pgdatalake_embedded import InventoryCache

owner = InventoryCache(ttl_ms=2000)
```

Set `enabled=False`, `ttl_ms=0` or `max_bytes=0` to bypass retention.
Replace the owner when changing settings. Inspect `owner.enabled`,
`owner.hits` and `owner.fills`. Each opening still resolves Glue and
validates the metadata and manifests under the live grant. Parquet data
ranges use the separate `ReaderCache`. Local directories have no enrolled
catalog identity and do not accept this option.

To layer preferences and then apply a mandatory ceiling, use the native
policy. Omitted fields of a new policy inherit the I/O defaults, including
on a ceiling. Use `with_overrides` to inherit from a different profile.

```python
from pgdatalake_embedded import InventoryPolicy

caller = InventoryPolicy(ttl_ms=30000)
session = caller.with_overrides(max_bytes=8 << 20)
server_limit = InventoryPolicy(ttl_ms=15000, max_bytes=16 << 20)
owner = InventoryCache(defaults=session, ceiling=server_limit)
assert (owner.policy.ttl_ms, owner.policy.max_bytes) == (15000, 8 << 20)
```
