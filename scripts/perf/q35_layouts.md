# Matched SF10 Q35 file-count measurements

Use this runner to compare two file counts **at each fixed width**. It reads
existing inputs and never publishes or attaches tables. The default command
only verifies local files. A live pass needs four already published layouts,
immutable Parquet copies and previously attached, bound foreign tables.

## Prepare the inputs

Use the SF10 `catalog_sales` corpus of 14,401,261 rows. Keep the input order
and row-group boundaries. For each width, pack the same groups into many
files and fewer files with the same encoder and settings. Use identical
packing at both widths. The narrow copy has `cs_ext_discount_amt`,
`cs_item_sk` and `cs_sold_date_sk`. The wide copy has all 34 columns of
[tpcds/ddl.sql](tpcds/ddl.sql). Keep a writer receipt with the policy, build,
manifest, data-file hashes, input order and posting times separately.

Create a **private** JSON manifest with keys `narrow_many`, `narrow_few`,
`wide_many` and `wide_few`. Each value follows this shape.

```json
{
  "schema": "matched_wide_many",
  "oracle": "oracles/wide_many.json",
  "files": ["wide/many/a.parquet", "wide/many/b.parquet"]
}
```

Use paths relative to the manifest, with all files in input order and their
original object basenames. Each oracle follows the v1 single-query format
of [pinned_receipt.py](pinned_receipt.py). Copy the shipped SF10 reference's
`queries.query35` unchanged and supply the real bound table locators, exact
snapshot IDs and server options for that schema. Keep `item` and `date_dim`
at the shipped SF10 table identities and pins. Use the same four distinct fact UUIDs, pins and immutable
objects for both hosts. Never put credentials into the manifest or oracles.

Run with Python 3.11+ and PyArrow 20. Live passes also need psycopg2, a
host-local Unix socket, a preconfigured libpq environment, and a role that can
read the fixtures, the origin and cache counters and `lakehouse.data_files`
on these tables. Use a fresh receipt filename each time.

```sh
python3 scripts/perf/q35_layouts.py /private/fixtures.json offline.json
python3 scripts/perf/q35_layouts.py /private/fixtures.json lan.json \
  --run lan --source-sha "$BUILD_COMMIT" --package "$INSTALLED_LAKEHOUSE_SO"
```

Run the second command separately on dataserver3 using `--run dataserver3`
and a different receipt filename. The package hash describes the supplied
library. Verify the operator-supplied build and host labels against the
deployment record. Preserve host profile, rig snapshots and concurrent-load
observations with each receipt. A nonzero exit leaves an incomplete receipt.
Check its phase and SQLSTATE locally. Diagnostics omit endpoint text.

## What the runner checks

- Local checks compare all values, including order, and require the narrow
  projection to match the wide data. They also compare group boundaries,
  codec and compressed bytes per group within each width. A manifest check
  compares live pins, basename hashes, record counts and sizes to local
  files. This cannot authenticate remote bytes. Keep immutable object hashes
  or equivalent independent evidence with the receipts.
- Live passes use one read-only repeatable-read transaction and backend.
  Check exact sales column order, PostgreSQL types and numeric typmods
  against the shipped DDL at source and destination. Use the emitted
  column order in each attachment. The runner checks the grouped AVG on
  the main row path, refuses SubPlans, and requires one loop per analyzed
  scan. It records the gap and whole-group thresholds, join pruning and
  PostgreSQL join methods alongside the other effective settings.
  The runner checks each attachment, records statistics and holds the
  original reader settings, aggregate pull-up and zero parallel workers.
  For each width it runs one warmup per arm and three alternating timed
  pairs (RULES §10; receipts from 2026-12-13 recorded five). The first timed pair starts with many files. Every attempt must
  match the shipped SQL and SF10 result digest. A separate analyzed plan
  records planning and execution times, task counts and pruning.
- Elapsed time includes result transfer. Cache deltas and logical origin
  GETs and bytes cover each query, including both fact scans and dimensions.
  They cannot attribute requests to individual scans or count wire retries.
  Plans are separate executions. The final all-column check sorts SHA-256
  hashes of the PostgreSQL binary records and streams the binary COPY output
  into SHA-256. It preserves multiplicities and can spill to disk. Compare
  this digest within the same PostgreSQL type layout.
- Compare counts within a width and host only after the complete receipt
  says `PASS`. Cross-check pins, file hashes, query digest and settings on
  both hosts. Interference makes latency provisional. Varying the codec,
  group cap, binding, parallelism or reader policy needs separate controls.
  This procedure does not measure publication, upload, commit or recovery.

Run the focused tests from `scripts/perf` with
`python3 -m unittest -v test_q35_layouts`. They use local files, fake
cursors and previously checked-in plan examples.

## Preparing fresh layouts with the staged writer

[q35_emit.py](q35_emit.py) targets a **private database** on the updated
fork. It is a preparation tool. Running it with no arguments prints a new
database name and makes no connection.

```sh
private_db=$(python3 scripts/perf/q35_emit.py)
```

Provision that exact database on a dedicated instance with enough space
for the unlogged input copy, index, all retained ledger entries, temporary
files, WAL and the Parquet spool. Use a local Unix socket and a dedicated
role. The database needs the updated extension, four writer options, the
owner inventory functions and the following setup.

- Attach `q35_sf10.catalog_sales` with all 34 columns in the order used by
  [tpcds/ddl.sql](tpcds/ddl.sql). Also attach `item` and `date_dim`.
  All three must agree with the local bound v1 source oracle and the
  shipped SF10 table UUIDs and pins.
- Supply a separate authorized unbound `rig_server` with exactly the same
  endpoint, warehouse and S3 endpoint as that source. Provision a direct
  user mapping for the writer role through the normal private setup.
  The writer must be able to create fresh namespaces and tables on the
  destination. A bound source grants no write authority.
- Give the role local schema creation, source read, extension attachment
  and publication rights in this private database. Keep background
  publication off. Record the build hash, capacity check and approved
  storage profile independently before a live run.

Use a trusted writer in a disposable, single-purpose database. The
attachment functions and staged commit use the invoking role's table
privileges. These grants allow changes to the database's internal
attachment and ledger records. Never give them to an ordinary application
role or apply this setup to a shared database. In the private database
the extension owner can provision a dedicated `q35_writer` as follows.

```sql
GRANT USAGE ON SCHEMA lakehouse TO q35_writer;
GRANT SELECT, INSERT, UPDATE ON TABLE lakehouse.managed_tables,
    lakehouse.managed_table_attachments, lakehouse.lakehouse_delta_segments
    TO q35_writer;
GRANT EXECUTE ON FUNCTION lakehouse.data_files(regclass,bigint),
    lakehouse.publish_staged(regclass), lakehouse.create_remote(regclass),
    lakehouse.attach_table(regclass,text,text) TO q35_writer;
```

The writer checks these grants before reading the input or creating
tables. Local grants do not establish access to the remote catalog.

The next command **creates new remote data**. Run it only in an approved
preparation window. It writes one line per attempted creation or completed
marker to a new JSONL file.

```sh
python3 scripts/perf/q35_emit.py --create "$private_db" \
  --oracle /private/oracle-sf10.json --receipt emit.jsonl
```

Each invocation requires a fresh UUID-based database name. The script
creates a matching private schema, materializes the pinned source once,
indexes it, runs ANALYZE and commits the local copy. Only then does it
attempt remote creation. A catalog conflict can therefore occur after
the full local copy. It uses that single ordinal sequence for both widths. The narrow input projects three columns from the same rows.
It never takes the head of an unpinned source. The ordinal order is
specific to this materialization. Use the **same emitted snapshots** on both
hosts instead of re-emitting there.

A committed member holds up to 16,384 rows. Each manual publication covers
one group of 262,144 rows or eight such groups, up to 128 committed members.
The v1 control uses Zstd, a 128 MiB group budget and a 4 GiB soft file
target to keep publication boundaries in control. The intended counts are
55 and 7 files at each width. The writer can cut a group or file earlier.
The script requires one new file per publication and preserves the
previous inventory. The offline footer and value checks above determine
whether the resulting controls really match.

A create conflict or failed verification stops the run. Earlier table
creations and publications can persist. There is no automatic cleanup or
retry. Preserve partial receipts for reconciliation. Keep private file
locators out of published evidence. Resolve each receipt's basename hash
against the final live manifest in that namespace and obtain unchanged
copies through the approved data path, in receipt order. Attach each fact
at its **last** snapshot alongside the original dimension pins. Create the
four private oracle files from those exact bindings and run the offline
checks before timing. Publish and local commit durations in the emission
receipt are separate from query timing. They do not isolate upload cost.

## Verify the two receipts together

Run the offline comparison after the reader runs and the writer run
have all succeeded.

```sh
python3 scripts/perf/q35_compare.py emit.jsonl lan.json dataserver3.json
```

Each receipt must independently supply valid file, wide-result and build
hashes, all required settings, dimension pins, fact identities, plan
summaries, cache deltas and publication durations. This checks the writer source pin, settings, publication order, member
counts, basename hashes, bytes, group cuts and final pins against the
reader receipts. Both hosts must use identical file hashes, columns,
pins, codec, reader settings, source commit and wide digest. The
comparison checks the warmup and every timed result per arm again,
at the sample count each receipt recorded (three, or five before RULES §10).
Each host must use one backend and timestamp each attempt in the prescribed
alternating order. Both sales scans must run once and examine exactly the
recorded number of files and groups, with no groups pruned. A publication
cannot reuse an earlier snapshot ID for the same target.

The comparison prints all seven integer counters in sample order, covering
logical range, whole-object and stream counts and bytes plus HEAD counts. The median excludes warmup. Timings remain
provisional. Record the load and host profile independently. The
receipts are evidence under the immutable input assumption and require
the operator to verify the installed build and physical file provenance.

Run both focused test files with
`python3 -m unittest test_q35_emit test_q35_layouts` from this directory.
No catalog or database is needed. To smoke-test publication itself use
`python3 src/test/lakehouse/fixtures/q35-layout-check.py` from the
repository root with the isolated fork and the loopback smoke stack.
The fixture uses synthetic data, a private database and a disposable
namespace. It creates and removes only its own tables. Its reduced
settings verify the process and do not qualify SF10 results.

### Matching the physical plan

Within a width on each host, require the same operators, tree structure,
join types, aggregate strategies and ordered scan identities in both
plans before timing. Check both analyzed plans against that shape after
timing. Regenerate matching statistics and rerun if the plans differ.
Group rows must match the per-file sequence. Each monotonic SQL duration
must fit in its enclosing UTC interval with 1 ms of clock tolerance.
Discard runs affected by clock jumps. Bytes require at least one
corresponding range, whole-object or stream request.

Before every plan and sample, read the effective settings again outside
the timed interval. Reject a changed profile. The offline check repeats
the grouped AVG and scan checks over the retained plan tree and enforces
the default reuse predicate on every attempt. It requires at least two
footer ranges and no file HEADs.

Require positive range bytes, zero rescans and the Q35 projection on
each analyzed relation, independent of its physical column order. Every
scan must return rows and leave at least one group after pruning. Each
unfiltered sales scan must return exactly 14,401,261 rows. The separate
all-column digest remains outside the timed Q35 samples.

Hold the full analyzed dimension scan counters fixed within a width.
The file length bounds the sum of its compressed group bytes. Require
ordered UTC writer events. Staging, publication and local commit together
must fit between the preceding event and the publication receipt, allowing
the same 1 ms clock tolerance as reader timing.

Synchronize the hosts to UTC before collecting receipts. The final writer
event must precede each reader run. Allow at most one second for clock
skew between machines, and discard the experiment if synchronization
cannot be established. Within one host, every warmup and timed attempt
must lie inside the recorded run with no overlap.

After the last timed sample of each width, both serial EXPLAIN ANALYZE
calls must fit before the first warmup of the next width or the end of
the run. Sum planning and execution for both arms with 1 ms tolerance.

### Serial IO checks · 2026-12-13 UTC

The live collector and the offline comparator use the same necessary
consistency checks for each attempt. The ledger counters must fit
nonnegative SQL bigint values. Use the matched writer and pinned profile
only. A different reader path or layout needs separate qualification.

* With F sales files, the writer emitted F distinct manifests. Even
  allowing reuse, the two dimensions need at least two more manifests.
  This SQL path also reads each table's manifest list as a whole
  object. Require at least F + 5 whole objects and five streams for
  the bound scans. Each category returns at least one byte per request.
* Allow at least one tail and one projected data request per file,
  including both dimensions. The first file of each table also reads
  footer metadata separately. Require at least 2 × (F + 2) + 3 range
  GETs. Account for an eight-byte tail per distinct file and at least
  one byte per remaining GET. Conditional validation is disabled.
* Also check the measured sales byte floor. Each file contributes
  its serialized Parquet metadata, eight-byte tail and the compressed
  chunks of the three Q35 columns in every group. Count this once even
  for repeated scans. For each dimension allow at least eight bytes of
  tail and one byte each of metadata and projected data. The pinned item
  and date scans must each examine one file, one task and one unpruned
  group and return 28 and 91 rows respectively. Require the same
  projected byte total across layouts at each width. The narrow
  projection includes every column.
* With serial file opens and the block cache enabled, misses must match
  whole plus range GETs, and fetched bytes must match their byte sum.
  Streamed metadata bypasses the block cache.

These checks do not independently verify traffic. Retain raw receipts
for comparison with storage logs.

## Reconcile one validated warm sample offline

The optional `q35-validated-ranges-v1` profile checks the **data range**
portion of one serial, ordered SF10 sample. Keep the original layout
experiment and its `valid_io` checks unchanged. This profile needs extra
instrumentation. The aggregate sweep CSV alone cannot supply these records.
Use the [small synthetic example](test_pinned_receipt.py) in
`Q35DeliveryEvidence` for field names, units and mutation controls.

1. Before sampling, select the profile and freeze a private plan. Give the
   run a fresh opaque ID. Identify the owner incarnation and the frozen
   configuration with SHA-256 digests. Include the build, host, table pins,
   statistics, effective settings, worker budget and SQL in the configuration
   identity. Use only lower-case 64-digit hex identifiers. Exclude credentials
   and grant material. Preserve the plan's file hash outside the run.
2. Populate `opens` from an independent reference demand capture and prewarm
   inventory. Each entry is a handle and object pair in open order, including
   repeated opens of one object. Record the framed scoped object fingerprint,
   generation fingerprint, byte length, demanded `spans` in order and
   `retained` coverage at admission. Both lists contain [offset, byte count]
   pairs. Coalesce retained extents and sort them by offset. The profile
   assumes stable prewarm coverage, conditional origins for every miss and
   no extra overlap hits on newly fetched spans. Reject changed demand or
   coverage and rerun the control.
3. Collect the observed open-by-open tier trace from the requester in
   `sample.observed` with object, generation, length and actual ordered
   spans for each open. Never substitute planned spans. Record a parallel
   list of tier lists in `sample.tiers`. Use exactly one of memory, disk or origin per span.
   A disk promotion counts only as disk on that delivery. Record actual SQL
   hash, result bag digest and row count in `result`. Supply the eight
   server delivery deltas from `execution.delivery_v1` and the server's
   range count and byte delta in `origin`. Each delivery field must fit
   uint64 and each origin field must fit a nonnegative SQL bigint. Isolate the server and require
   zero handle hits and no unrelated ranges in this profile.
4. Independently record all data range attempts in order at the provider.
   Correlate the zero-based open index without reordering attempts. Record
   method, hashed object, conditional generation and returned generation,
   status, returned start and size, total object length and actual body
   bytes. A retained object requires one conditional byte at offset zero
   on each open. Include failures and retries. Only a clean positive control
   passes. Keep separate denial and retry evidence and the full metadata
   ledger for the cost analysis.

```sh
python3 scripts/perf/q35_delivery.py --profile q35-validated-ranges-v1 \
  --plan-sha256 "$FROZEN_PLAN_SHA256" plan.json sample.json provider.json
```

This checks consistency against independent inputs. It cannot attest their
provenance, detect omitted wire activity in a recorder, or authorize reuse.
Retain the raw captures. Compare the disabled, cold and warm runs separately
under [spec 23](../../specs/lakehouse/23-reader-reuse.md#scoped-range-admission).
A successful offline check alone does not qualify a scoped reader.
