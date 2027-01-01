# Preference-driven Parquet read windows

**2026-12-21 · Proposed [Parquet fetch planning](02h-parquet-fetch-planning.md).**
The shared selector generates legal page, column, group and file alternatives.

## PostgreSQL default and measurement evidence

PostgreSQL packages built from `lakehouse-dev` default to `lakehouse.read_window_growth=budgeted`. The earlier tagged reader prerelease predates that change. The Rust reader grows eligible windows after the consumer requests another physical batch. It limits retained growth-window payloads to 4 MiB per open file. `ReadWindowGrowth::default()` in the shared pgdatalake reader owns the inherited policy and is `Budgeted` at this revision. Direct Rust requests, recorded runs, Python calls that omit the option or pass `None`, and PostgreSQL boot and RESET values all use it. Work on a preference-driven selector builds on this policy. [PostgreSQL setting](../../../src/backend/access/lakehouse/fdw_plan.c) · [Embedded request](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader.rs)

With `lakehouse.memory_budget=on`, growth uses a separate
[admission policy](21a-instance-ranges.md#memory-budget--2026-12-15).
Only a continued file can grow a single funded range covering its entire
projection. Multiple chunks must touch and require `read_coalescing=on`.
The range and its tier byte must fit both 256 KiB and the mode's
per-slot limit. The first file always starts and stays on demand reads.
Setting `read_window_growth=off` disables growth while preserving
reuse of header bytes already read. Other adaptive paths remain disabled
under admission. The measurements below describe the ordinary reader.

The December 7 serial Garage/Lakekeeper sweep archives **10 configurations with 102 query IDs each**, one timing per ID per configuration. Across the standalone `off`, `auto` and `budgeted` cells, 98 IDs have identical recorded SHA-256 result digests. The following sums use those same 98 IDs in each column. Compute the illustrative request charge by applying the receipt's recorded rate of $0.00043 per 1,000 GETs to range and whole GETs together. All three cells report zero HEADs. The matrix omits transferred bytes, LIST counts and an independent result oracle. [Per-query flag-matrix receipt](fixtures/flag-matrix-receipts.json)

| Matched cohort | Off | Auto | Budgeted |
|---|---:|---:|---:|
| Range GETs | 118,107 | 58,666 | 26,149 |
| Whole GETs | 1,676 | 1,676 | 1,676 |
| Estimated charge for recorded GETs, USD | 0.05151 | 0.02595 | 0.01196 |
| Sum of query wall times, s | 2,130.80 | 1,342.51 | 977.10 |

Against AUTO, budgeted used **53.9% fewer total GETs** and **27.2% less aggregate wall time**. The median *per-query* wall-time change was −2.4%. Of the 98 matched queries, 71 ran faster, 21 slower and six tied at the receipt's precision. Exclude q13, q30, q71 and q93 from the comparison because their AUTO and budgeted digests differ. The receipt does not establish why. Requalify those four with exact pins, repeated executions and a typed native PostgreSQL result before crediting them. The archive excludes q89 after a spill-space failure.

The signed runs give independent checks on the policy's mechanism and results.

- On pinned SF1, three completed trials per mode matched native PostgreSQL and the signed request recorder. For q7, AUTO → budgeted moved from 2,241 to 489 requests and 30.18 to 10.61 s median. For q18 it moved from 1,619 to 499 and 22.71 to 10.09 s. For q28 it moved from 1,663 to 550 and 26.29 to 13.65 s. All three transferred fewer body bytes. q9 and q35 had identical request and byte counts across these modes. [q7 and q18 trials](fixtures/tpcds-join-cardinality/ranked-read-window-screen.zip) · [q28 and controls](fixtures/tpcds-join-cardinality/read-window-rollout-diagnostic.zip)
- The signed six-field aggregate reduced range GETs from 1,267 to 279 on SF1 and 12,530 to 2,555 on SF10. Within each scale the two completed arms had identical typed digests and examined the same row groups. Each scale's `LIMIT 1` pair also matched on requests and bytes. [Signed first-pull and full-drain pairs](fixtures/tpcds-join-cardinality/budgeted-window-qualification.json)
- SF10 q7 completed under budgeted with native parity. SF10 q28 matched native on a separate budgeted retry after the first attempt returned `08000` before any object request. Both extended AUTO runs reached the 240-second cap. Use the observed prefix for cost through cancellation and leave AUTO's completion cost unknown. The ranked trials used the earlier 5–8-leaf budgeted policy. The 9–64-leaf extension, concurrent service and other hosts have separate qualification scopes. [SF10 q7](fixtures/tpcds-join-cardinality/ranked-read-window-screen.zip) · [SF10 q28](fixtures/tpcds-join-cardinality/read-window-rollout-diagnostic.zip)

## Physical read preferences (2026-12-21)

[Anvai Lake I/O](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_policy.rs)
resolves the same seven preferences for a prepared PostgreSQL scan, a
direct Rust plan and a recorded run, including Python local and Glue reads.
These are per-file settings. They grant neither memory nor permission to
open files.

```text
PostgreSQL GUC snapshot       Direct plan       Recorded run / Python
         |                         |                     |
         +-------------------------+---------------------+
                                   |
                        ReadPreferences (intent)
                                   |
          actual interrupt path -> resolve at each file open
                                   |
                 ReadPolicy -> footer and data readers
                                   |
       demand, projection, admission and outstanding request limits
```

| Setting | Reader default | PostgreSQL after registration |
|---|---|---|
| Window growth | Budgeted | Inherit |
| Decode target | 1,024 rows | Inherit |
| Coalesce touching ranges | Bulk mode only | On |
| Parallel small ranges | Off | Off |
| Range prefetch width per file | 1 | 4 |
| Continued group gap | 0 bytes | 16 KiB |
| Whole group threshold | 10,000 basis points (disabled) | Inherit |

Apply [the shared override order](06e-lake-io-transition.md#control-ownership-across-hosts)
with `ReadPreferences::with_overrides`. Omitted fields inherit. Resolve
implicit coalescing from the final window mode. Explicit false, zero and
`Off` override an earlier preference. The last builder for a field wins.
`PublishedReadPlan` and `RunReadOptions` accept `with_read_preferences`
and expose `read_policy()` for an interruptible open. The request in this
preview reflects the typed input, including values already supplied by
a constructor or host. Stream setters still apply to subsequent tasks.

Compare requested and effective fields to explain a limit. Width clamps
to 1–16. A gap outside 0–65,536 bytes falls back to zero. A threshold
outside 0–10,000 disables whole-group reads. Without an interrupt path,
`interruptible` is false. Growth, coalescing, overlap and group expansion
are disabled and width is one. The decode target survives, subject to
the existing schema and byte limits. Actual work still depends on demand,
including whether the scan has delivered a batch. Lookahead alone never
establishes that fact.

PostgreSQL resolves GUC permissions, scope and rollback before taking a
scan snapshot. The adapter supplies its compatibility defaults to both
packages through the generated header. Helper tasks share that snapshot.
The per-file width also bounds the existing shared helper request pool,
whose permits remain independent of file-open scheduling. This change
leaves SQL helper activation, budgeted plan eligibility and recorded
benchmark pins unchanged.

### Resolver regression matrix

The [reader policy tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_policy_tests.rs)
run in the workspace and standalone Reader builds. Run
`cargo test -p pgdatalake-core --no-default-features --lib read_policy_matrix`
from the Rust workspace to reproduce the 16,200 combinations in the
[review of #475](https://github.com/anvai-labs/pgdatalake/pull/475#pullrequestreview-6436031555).

| Input | Cases |
|---|---|
| Window override | Off, On, Auto, Budgeted, Bulk |
| Coalescing and parallel small ranges, independently | Inherit, false, true |
| Range width | 0, 1, 2, 16, 17, maximum `usize` |
| Gap in bytes | −1, 0, 1, 65,536, 65,537 |
| Coverage in basis points | −1, 0, 1, 9,999, 10,000, 10,001 |
| Interrupt path | Available, unavailable |

The matrix overrides a Bulk profile and inherits its 8,192-row target.
It checks requested and effective values. Separate tests exercise omitted
window growth, schema limits and physical requests.

## Shared default and caller overrides (2026-12-17)

`ReadWindowGrowth::DEFAULT` is the sole host-facing policy default. It is
`Budgeted` at this revision, so first-pull behavior remains conservative and
later continuation can use bounded growth. Only public host requests inherit
that value. `StorageIo` keeps `Off` for raw internal handles, including
copy-on-write and `rewrite_data_files`. Those paths do not consume the
PostgreSQL scan GUC and need separate interrupt, memory and I/O qualification
before enabling growth. A read without a cancellation or interrupt hook still
forces `Off` before speculative I/O. An invalid C policy code fails closed
to `Off`.

| Caller | Inherited default | Explicit override |
|---|---|---|
| Direct visible Rust request or recorded run | `ReadWindowGrowth::default()` | `VisibleScanRequest::read_window_growth` or `RunReadOptions::with_read_window_growth` |
| Embedded Python local and Glue | Omit `read_preferences` or its `window_growth` field | Set `ReadPreferences(window_growth=mode)` with `off`, `on`, `auto`, `budgeted` or `bulk` |
| Stock FDW and fork PostgreSQL | Boot value from the shared C function | `lakehouse.read_window_growth`, including `SET LOCAL` and `RESET` |
| ProximaDB native adapter | Omit the adapter preference | `AnvaiReaderScan::with_read_window_growth` before execution |
| Raw StorageIo, copy-on-write and rewrite | Internal `Off`, outside the PostgreSQL scan GUC | Host builder only after separate interrupt, memory and I/O qualification |

The qualification host's `PROXIMADB_ANVAI_WINDOW_GROWTH` is an enrollment
boundary for that executable, not a new SQL session setting. A pin made before
this section has its historical `Off` default and needs a deliberate reader pin
update. Policy names share semantics only where the pinned reader is shared;
file layout, projection, concurrency, coalescing and validation still determine
requests and bytes. Growth-window retention is separate from owned-output
`max_bytes` and `ReaderAdmission`; it can add up to 4 MiB per open file.
Size host memory for both budgets. `lakehouse.memory_budget` is a separate
admission policy.

## Explicit bulk consumption (2026-12-13)

A task queue describes available files. An atomic claim can give a participant
one file, many files or none. A cursor, LIMIT, join or cancellation can stop
before the second batch even with thousands of tasks. A worker starts a fresh
scan session on import. It has no evidence that a sibling reached visible EOF.
Keep the existing participant policy and first-pull guarantee for budgeted
and auto. A host expecting to consume the full input can choose `bulk` per
attempt. Choosing it accepts possible overread on early exit. It has no effect
on the run identity, grant, projection, snapshot, predicate or result.

```text
PG session / worker         Rust visible stream        recorded run (local, S3)
         |                          |                            |
         +--------------------------+----------------------------+
                         interruptible task open
                                   |
                     Parquet window policy per file
                    /              |                \
       validated footer      projected chunks       existing 4 MiB budget
                    \              |                /
                     handle-local signed range reads
```

* Use the budgeted slot calculation, including hidden leaves. Bulk permits a
  suffix on the first declared file under the same 128 KiB minimum and 16 KiB
  tail cap. Direct and queued opens use one decision. The tail can include
  extra bytes and precedes knowledge of the row groups. Validate object length
  and fetch only missing metadata. Unknown lengths retain the HEAD path.
* Admit immediate data filling and touching runs on the first bulk file only
  under the existing single-group, delete-free rules. Preserve the page-index, geometry, coalescing switch and total
  retention checks. Otherwise follow budgeted demand. The existing explicit
  on mode has narrow windows and no first-file touching run. Bulk also covers
  5–64 projected leaves. Wider or ambiguous projections retain the decoder
  fallback. Cap applies per file, independently of concurrency.
* Embedded streams with a growth policy carry visible completion between
  files. A file that gave rows up to EOF qualifies, also if deletes or
  conditions left none of them. The PostgreSQL cursor has counted this way
  since 2026-12-24, streams since 2027-01-01. Before that, a stream asked for a
  nonempty delivered batch. Opening, a file without rows, early close, cancellation and
  rewind cannot manufacture it. A prepared footer can retain the policy at
  preparation. Never pass a completion flag, handle or cached bytes via DSM.
* PostgreSQL uses `SET LOCAL lakehouse.read_window_growth = bulk` (ABI 4).
  Rust uses `ReadWindowGrowth::Bulk` on a visible request or recorded-run
  options. Python local and Glue callbacks can set `read_preferences=ReadPreferences(window_growth="bulk")`.
  All hosts inherit the shared default unless the caller selects a policy.
  A host with unknown demand keeps that adaptive default. `off` remains an
  explicit request to disable growth.
  Grant checks, cancellation, file queue width and per-handle eviction remain
  independent. A non-interruptible open cannot enable speculative reads.

### Operation accounting

Separate planning from execution and count the server origin once. The leader
and beyond-backend counters are components. Manifest lists are named objects
read with GET. The reader follows snapshot references and does no bucket walk.
Catalog LIST is a REST operation. Missing S3 LIST instrumentation cannot prove a
zero. HEAD suppression already uses the declared length and checks the range
response (spec 23 §5), including the Puffin trailer. Keep explicit stat checks
for unknown lengths and rewrite validation. Avoid generalizing statement and
pin scoped metadata reuse to other grants. Unchanged whole GET counts leave
metadata deduplication a separate experiment.

## Deterministic auto mode

PostgreSQL exposes `lakehouse.read_window_growth` with `off`, `on`, `auto`, `budgeted` and `bulk`. The PostgreSQL packages default to `budgeted` with `lakehouse.read_coalescing=on`. The generated C function `pg_datalake_core_read_window_growth_default()` supplies their boot and RESET value from the same reader constant. Python omission and new direct or recorded Rust requests inherit it too. Explicit `on` allows bounded growth immediately on observed continuation within an eligible projected chunk. Explicit `auto` starts each file with the ordinary reader. A request for another physical batch after a successful first physical batch can enable the same bounded growth for that file. A new file or new open starts over. The row and batch consumers share this decision in the Rust decoder. The PostgreSQL adapter snapshots the mode once per scan session and requires its existing interrupt callback for speculative IO.

The `budgeted` mode uses the same continuation signal. For five through
eight projected physical leaves, including hidden columns, the leaf count
sets the number of 512 KiB window slots. For nine through sixty-four
projected physical leaves, the same 4 MiB per-open-file retained budget is
split across one slot per leaf, rounded down to an 8 KiB multiple (from
448 KiB at nine leaves down to the 64 KiB growth-probe floor at sixty-four
leaves). Each slot tracks one active column chunk. Narrow projections use
the ordinary growth budget. It declines projections wider than sixty-four
leaves or ambiguous chunk extents and caps retained growth-window payloads
at 4 MiB per open file. Projected chunks bound every grown read.
Legacy header buffers, exact page reads, temporary decode buffers, retained
output batches and simultaneous readers have separate resource requirements.
In a single-group scan without deletes, with or without reader predicates,
both narrow (`1..=4` leaves, 1 MiB
slots, `auto` and `budgeted`) and wide (`5..=64` leaves, `budgeted`) paths fill
an existing slot in one request on a header or boundary miss once continuation
is observed — after the second physical pull on file 1, and immediately at open
on later demanded files (`continued_file`, after an earlier file gave rows up
to its EOF, whether or not a condition dropped them). On later files with declared length `>= 128 KiB`, `read_footer`
fetches a 16 KiB suffix tail so ordinary footers complete in one range GET
(fetching only the missing non-overlapping prefix if metadata exceeds 16 KiB). The request
stays inside its own projected chunk. The header stream sees only its ordinary
small prefix, and an obsolete window is released before a refill. File 1's first
pull and byte validation follow the ordinary path. The adapter records the
requested mode for qualification. A later requested file can also merge
contiguous runs of two or more validated touching projected chunks into one
retained read. PostgreSQL admits this only after a file that gave rows
reaches EOF. Each run is at most 2 MiB and shares the
existing 4 MiB per-file budget with ordinary windows.
[Later-file merge](02c-parquet-range-delivery.md#touching-columns-in-a-later-file) [Wide projection
and cost evidence](08e-iceberg-join-tiles.md#qualification-of-budgeted-read-windows)

Growth and later-file pairing preserve the ordinary first-pull prefix for the eligible wide scan. Small-batch coalescing has its own admission rule. Within-scan concurrent range-window prefetch (`lakehouse.range_prefetch_concurrency`, PostgreSQL default `4`, embedded Rust default `1`, range `1..=16`) composes with promoted `on`, `auto`, and `budgeted` windows inside the same 4 MiB per-open-file retained budget without prefetching on the first physical batch of the scan's first file under `auto` or `budgeted`. The `on` mode sets growth at open, so a scan explicitly pinned to `on` with prefetch > 1 MAY prefetch on its first physical batch when the small coalescer is ineligible (disjoint projected columns); this is deliberate — `on` is the operator's explicit opt-out of the demand-gated default modes. A selective predicate or deletes can require two physical batches before producing a single visible row. The default, explicit modes, error handling and early-close behavior need to be compared through real cursor consumption. The transition assumes neither a query template nor a reliable SQL LIMIT. The decision reads state already in memory and issues zero provider requests of its own.

| Contract boundary | State and operation | Independent qualification |
|---|---|---|
| Host adapter → read session | Capture a requested mode at open. A prepared plan carries identifiers and hints. The provider grant and exact Iceberg pin are re-established under the current caller. | Vary the setting across `SET LOCAL` and rollback. Exercise physical row and batch consumers, cancellation during a grown response and safe retry at the same pin. |
| Session → physical decoder | Module 02 owns eligibility, active per-file state and the bounded windows. The storage handle owns signing, cache scope, byte validation, and terminal IO errors. | Compare ordered first-pull bytes for `auto` and `off`; then consume to EOF in all modes. Include an empty first candidate mask, deletes, oversized pages and wide projections. |
| Measurement → offline selection | Retain context, exact query/package identities, both table pins, output multiplicity and digest, arm and pair, elapsed time, successful signed requests and bytes. Group candidates only within one fixed layout and environment. | Replay all three arms against the independent result oracle. Score cost-only, balanced and latency-only preferences. Keep training/holdout partitions separate from this qualification. |

The current SQL choices are execution policies. Cost preference is an offline experiment parameter. A fitted estimator would predict an outcome for each eligible action. Host cancellation, storage admission, snapshot identity, visibility, and memory limits remain deterministic prerequisites at every preference. An embedded API can pass the same enum into an admitted Rust stream once its capability, ownership and cancellation contracts pass E3. No PostgreSQL configuration state is required inside that policy.

### PostgreSQL execution memory and cost attribution

The guarded-q9 read experiment holds `work_mem=4MB` with zero parallel workers across its arms. PostgreSQL uses this setting as a base budget for each memory-sensitive operator. Hash tables multiply it by `hash_mem_multiplier`. Module 02 has a separate bounded read window. Increasing PostgreSQL execution memory can change the plan, number of remote scans, spill, runtime or safe reader concurrency. Log it as a host context feature. A Rust or ProximaDB host supplies its own operator and admission budgets.

For a memory qualification, vary only the session setting at fixed growth mode, SQL, pins, layout and hardware. Record the actual plan shape, root temporary blocks read/written (per-node totals include children), disk sort method and hash batches when present, signed calls and bytes, result digest, and client latency. At service concurrency, also measure completions per node-hour and peak resident memory against the admission limit. A request-count improvement and a total cost improvement have different evidence requirements. Use paid node-hours per successful completion, chargeable temporary I/O where applicable and applicable object charges, without double-counting temporary I/O already included in the instance price. The service uses measured concurrency before raising tenant defaults. [PostgreSQL resource consumption](https://www.postgresql.org/docs/19/runtime-config-resource.html#GUC-WORK-MEM)

### Dense row-group reads

**Opt-in candidate.** Today's AUTO and `budgeted` modes grow
windows inside individual projected chunks. Whole-group fetch is a
separately gated action in the shared Rust reader, with the same authorization,
continuation and cancellation contract. After the consumer requests another
physical batch in the same file, evaluate each later group as execution
reaches it and before fetching any of its column data. A file whose first
row group cannot hold a full ordinary batch keeps the ordinary reader. Fetch only the admitted
group. Suffix reads in a group already in progress need their own evidence for
resident bytes and duplicate fetches.

#### Deployment threshold

**Setting** `lakehouse.parquet_whole_group_threshold_bps`, a
reloadable PostgreSQL integer (`PGC_SUSET`) in `[0, 10000]`. The built-in
default `10000` disables the action. `9500` admits coverage strictly above
95% and is the first qualification arm. `0` admits positive coverage to
the same eligibility checks and cost comparison. The threshold controls
whether the action can compete. Authorization, in-flight and retained
memory, extra-byte limits, and the cost–latency choice apply at every value.

Configure each PostgreSQL instance through `postgresql.conf` (or its
deployment-managed include) and reload. For a fleet, distribute the same
profile through deployment configuration and verify the effective value on
each reader. PostgreSQL may also accept a privileged session or transaction
override for qualification. Each read session samples the effective
threshold at its creation. Ordinary FDW creates that session at executor
start, including `DECLARE` before the first `FETCH`. The managed published cut
and FDW COUNT fallback can create the session at first demand. Once created,
the same session retains the sampled settings across later pulls and
same-session rescans. A new prepared execution samples the current value.
Embedded hosts set the equivalent profile on the admitted read plan before
opening a stream. Its default uses gap 0 and threshold 10000. Record the
effective threshold alongside pinned
scan geometry and the chosen action in qualification receipts.
[PostgreSQL setting scope](https://www.postgresql.org/docs/19/config-setting.html)

The `lakehouse.parquet_range_gap_bytes` setting applies to decoder-demanded
range unions, from 0 to 65,536 bytes. The PostgreSQL default is 16,384
bytes. A positive value enables continued-group unions for eligible files.
The continued-group reader allows at most 64 KiB of extra bytes per group
and a 1 MiB retained delivery budget. The separate 2 MiB later-file
touching-pair action admits a zero-byte gap. With a zero
value, `lakehouse.read_coalescing` can opt into adjacent range unions. Both
settings follow the same capture and override rules as the coverage
threshold.
The whole-group action accounts for skipped bytes across the entire span.
A zero pairwise gap still allows a separately enabled whole-group action
to read interior gaps when the coverage, extra-byte and cost checks pass.

Compute coverage as the sum of distinct required compressed column-chunk
bytes divided by the span
from the first to the last chunk across all columns of the row group. Use
validated footer offsets, include the dictionary in its chunk, and count
interior gaps in the span. Use the effective physical projection, including
any required hidden fields. Compare `required_bytes * 10000` with
`span_bytes * threshold_bps` using widened integer arithmetic and require
the former to be larger. Admission also requires a surviving group, exact
same-object extents, established authorization for every fetched byte and a simultaneous
fetch and retention reservation within existing reader limits. A zero or
ambiguous span, overlap with another group or footer metadata, or unproved
extent selects the ordinary path. Start with delete-free groups
and ordinary full-chunk decoding. A filtered scan plans the groups its
statistics leave *(since 2026-12-24)*. Delete-bearing and page-index selective
scans use their existing paths. [DuckDB coverage rule](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/parquet_reader.cpp#L1240-L1258) · [DuckDB threshold](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/include/parquet_reader.hpp#L40-L43)

For each eligible group, compare one range GET for the entire span with
the currently feasible decoder-demanded ranges. Charge extra bytes against
both the provider cost model and the in-flight and retained memory budgets.
The serial candidate selects whole-group read only when it saves an
additional call over feasible unions. A single union wins a request-count
tie because it covers the required bytes with the smallest span. The current
candidate caps added bytes at 64 KiB and the fetched data for one group at
1 MiB. It uses the footer bytes already observed by a serial open or an
admitted footer lookahead to validate the data boundary. Keep a single buffer owner and the
existing byte validation. Return the ordinary projection and preserve row
order, multiplicity and file-absolute positions. Authorization denial and
cancellation after dispatch follow the reader's normal error contract.
[Implementation and qualification](02c-parquet-range-delivery.md#dense-row-group-experiment)

#### Initial ds3 qualification

The four gap and coverage combinations kept the same exact results and
object traffic for the live Garage/Lakekeeper q35, q85, and six-column
`LIMIT 1` queries. There were three matched samples per arm. A separate
three-group signed fixture on ds3 exposed the intended layout. On that
fixture, 32 KiB / 95% used 12 requests and 2,261,632 bytes versus 18
requests and 2,224,720 bytes at the disabled baseline. At the same
request count, 16 KiB / 90% fetched 24,600 additional bytes. The 32 KiB /
90% arm had the same traffic as 32 KiB / 95%.

Use 16 KiB / 95% as the starting opt-in canary. Set
`lakehouse.parquet_range_gap_bytes` to `16384`,
`lakehouse.parquet_whole_group_threshold_bps` to `9500`, and
`lakehouse.read_coalescing` to `on` for the canary session.
DuckDB v1.4.4 uses a 16 KiB merge gap and prefetches a whole row group
above 95% projected compressed-byte coverage on its unfiltered prefetch
path. These values align the comparison. Anvai Lake also requires
observed continuation, range admission, and its memory and extra-byte
limits. [DuckDB merge gap](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/include/thrift_tools.hpp#L36-L48) ·
[DuckDB coverage threshold](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/include/parquet_reader.hpp#L40-L43) ·
[DuckDB prefetch decision](https://github.com/duckdb/duckdb/blob/v1.4.4/extension/parquet/parquet_reader.cpp#L1239-L1258)

This experiment used gap zero and threshold 10000 as its control. The
32 KiB / 95% arm is the historical wider-gap comparison. The live workload did not establish
request or latency gains. Stock PG19 passed the same object geometry,
cancellation, held cursor, prepared execution, and reload checks. The local managed
published arm kept the additional staged row and cut 27 range GETs to 13
with identical body bytes on the controlled fixture. Workload coverage for
choosing a deployment default remains open.
[Qualification receipt](fixtures/parquet-group-policy-qualification.json)

#### SF10 ranked workload and eligible projection

The ds3 pass measured the twenty completed historical SF1 baseline
statements with the highest equal-weight combined latency and GET/HEAD
rank, using the repository TPC-DS SQL on the pinned SF10 inputs with the
32 KiB / 95% arm. This frozen cohort is separate from a fresh full-SF10
ranking. Two statements completed under a 45-second per-query cap and
18 were censored. Censored request and byte counts are lower bounds.
Fourteen statements had only single-group files in their input
inventories. The sole multi-group file serves six queries that require
a 1,351,107-byte compressed demographics key in its later row group.
The continued action is ineligible for all twenty statements on these
pins, independent of the configured density cutoff.

A separate projection over the same SF10 demographics table omitted that
key and had a 22,956-byte gap between two required chunks of the later
group. Across three rotated samples per configuration, both 32 KiB arms
used 16 object GET/HEAD calls and 65,821 bytes. The two 16 KiB arms used
17 calls and 42,865 bytes, matching the disabled baseline. The exact
aggregate result and early-stop I/O matched across all arms. The latency
ranges overlapped. This establishes the gap boundary on a real SF10
object. This experiment preceded the 16 KiB default. Whole-group reads
remain opt-in.
[SF10 evidence and pin inventory](fixtures/parquet-group-policy-sf10.json)

### 16 KiB default on top of 2 MiB prefetch

The rebuilt fork compared the new PostgreSQL default with the exact
`e3004cdf57f` zero-gap build on the same pins. Both used budgeted growth,
2 MiB touching-pair prefetch, cache off and a whole-group threshold of
10000. Synthetic and SF10 demographics have three samples per gap. The
wide scans have one sample per build and scale. The 32 KiB setting was
an explicit override in the two multi-group cases.

| Workload | Gap | GET + HEAD | Object response bytes | Coalesced body bytes | Extra Parquet byte coverage vs zero | Seconds |
|---|---:|---:|---:|---:|---:|---:|
| Controlled multi-group | 0 | 18 | 2,224,720 | 0 | 0 | 0.074 |
| Controlled multi-group | 16 KiB | 15 | 2,237,032 | 888,904 | 12,312 | 0.074 |
| Controlled multi-group | 32 KiB | 12 | 2,261,632 | 1,380,496 | 36,912 | 0.070 |
| SF10 demographics | 0 | 17 | 42,865 | 0 | 0 | 1.543 |
| SF10 demographics | 16 KiB | 17 | 42,865 | 0 | 0 | 1.583 |
| SF10 demographics | 32 KiB | 16 | 65,821 | 31,022 | 22,956 | 1.579 |
| SF10 wide | 0 → 16 KiB | 1,401 | 231,800,705 | 97,031,917 | 0 | 138.860 → 139.231 |
| SF1 wide | 0 → 16 KiB | 164 | 20,539,905 | 6,168,324 | 0 | 14.447 → 12.927 |

The signed recorder confirmed equal typed results, identical first-row
request sequences and zero whole Parquet GETs. The SF10 wide scan kept
its exact byte coverage and all 72 touching-pair GETs. The 16 KiB default
bridged one 12,312-byte gap in the controlled layout. The 32 KiB arm also
bridged the 24,600-byte gap there and the 22,956-byte gap in SF10
demographics. Coalesced body bytes include requested columns. Extra byte
coverage counts only offsets outside the zero-gap union. The timing
samples are descriptive.

The rate of $0.0004 per 1,000 S3 Standard GETs and HEADs projects the
wide SF10 scan at $0.5604 per 1,000 executions for either gap. On the
controlled layout, the request-only estimate is $0.0072, $0.0060 and
$0.0048 per 1,000 for the three gaps. Apply transfer charges separately.
[Measured request and byte receipt](fixtures/parquet-gap-default.json) ·
[AWS S3 pricing](https://aws.amazon.com/s3/pricing/)

Growth-only comparison scripts pin both group settings where the server
registers them and record absent settings on older builds. The read-only
q9 receipt tool records required and observed settings separately. It
refuses a positive gap or enabled whole-group mode before measuring.

A separate [same-binary comparison](fixtures/parquet-gap-0-vs-16-kib.md)
ran 0 and 16 KiB on the banked 2 MiB module. It records three SF1 pairs
and one SF10 run per arm. Each comparison matched exact signed object
traces, Parquet byte coverage and result digests.

## Shared decision and ownership

The [kernel tile selector](02d-embedded-published-reader.md#physical-tile-selection)
owns this policy for the files and groups that survive pruning. The host
can ask for estimated cost and latency while comparing relational paths.
The physical reader chooses actual ranges from decoder demand and scoped
resources at execution.

| Time | Owner and inputs | Decision |
|---|---|---|
| Plan or construct a scan | FDW 06, or a host adapter, supplies projected fields, predicate dependencies, expected consumption and whether latency means first visible batch or completion. Optional hints include estimated rows, a stop hint and scoped historical aggregates with their age. PostgreSQL uses local statistics. Plain EXPLAIN and default planning issue zero origin requests. | Carry a versioned preference and resource limits with the scan. A planner estimate or SQL LIMIT is a hint about demand. Filters, joins and the managed overlay can change how many physical rows a consumer must pull. |
| Open the authorized file | Module 01 admits the task. Module 02 reads its required footer, reconciles field IDs, includes hidden delete keys, and applies existing row-group pruning rules. Record selected compressed bytes, extents and gaps, group rows, physical types, encodings and available indexes. NDV, row counts and predicate density can refine estimates when their scope and provenance are known. Missing statistics stay unknown. | Build the eligible action set for the file or surviving group. In managed PostgreSQL this applies to the pinned published arm. Module 03 owns overlay visibility. A governed scan can use only the provider-approved output and scope. |
| Pull a batch or continue a page | The decoder supplies currently due intervals, resident bytes and same-chunk continuation. The reader checks range bounds, scope, cancellation, projected leaves, retained memory and allowed speculative bytes. | Rank ordinary reads and bounded within-chunk growth, the small first-batch zero-gap action, and the continued-group actions when their preconditions hold. For a later group compare bounded unions of currently demanded ranges and one dense whole span. Prefer the smaller span at equal request count. The first-batch coalescer requires a selected group of at most 1,024 rows, matching demand and at most 64 KiB of compressed data. |

The proposed Rust API is `choose(eligible_actions, predicted_outcomes, preference, remaining_budgets) -> (action_id, reason)`. The result refers to a reader-constructed candidate. The reader owns byte ranges, the current grant, retry and terminal errors. Unknown profiles, insufficient evidence and invalid scores select the conservative feasible action. For equally ranked feasible actions prefer the conservative baseline, then stable action ID. Exhausted hard limits follow the reader's resource or cancellation contract. Host adapters can omit unknown inputs. Future Rust, Python and ProximaDB consumers need per-stream options and host-specific qualification. Python early close and native engine backpressure are observable demand signals. [Embedded reader contract](02d-embedded-published-reader.md) · [PostgreSQL and scoped handoff](06b-scoped-read-handoff.md)

## Objective and thought experiments

Remove actions that violate hard byte, retained-memory, concurrency or service limits. Among the remaining actions retain the Pareto frontier in estimated charge and the chosen latency metric. Let `p` range from −1 (least charge) through 0 (balanced) to +1 (least latency). Minimize `(1-p)/2 × C/Cref + (1+p)/2 × T/Tref`. Use positive, versioned profile reference units shared by all candidates. The midpoint gives equal weight to a one-reference-unit change on either axis. Charge includes billed operations, retrieval and transfer by profile. Report raw currency, bytes and milliseconds alongside the score. A latency target estimated from samples needs a qualification margin and separate observed violation reporting. [Billing and resource gates](08b-io-cost.md)

- On a cold, narrow LIMIT pull, a large first window can buy unread bytes. A scan that continues through the same chunk can amortize a larger window over subsequent pages. A selective residual predicate can still consume the whole chunk.
- For two due ranges in one surviving group separated by an authorized gap of `g` bytes, a union can save one GET at an extra transfer time of roughly `g / effective_bytes_per_second`. With one permit, the latency saving can approach a request round trip. With two permits, separate requests may finish in the same wave and the latency saving can disappear. Compare the critical path at the granted width and the provider charge for each choice. The 42 KiB q35 median describes one workload. [q35 receipt](fixtures/q35-duckdb-comparison.json)
- Internal SF1 q9 reads eight large, single-group fact files. The projected quantity/price and quantity/profit pairs have zero touching edges. Across the cache-off arms, zero-gap coalescing held at 4,628 successful logical range reads while within-chunk growth used 513 at the same 85,781,225 bytes. There was one timing sample per cell. This qualifies the geometry and that observation for the recorded pin and SQL. [Pinned q9 receipts](../21-cache-performance-plan.md#524-large-group-handoff-review-and-decision)
- Compaction changes future file geometry. An offline layout experiment should compare one-time read/write, compute, retained-version and maintenance charges with expected eligible reads over the layout's useful life. For positive savings per read, break-even reads equal incremental rewrite cost divided by savings per read. Qualify latency and pin retention independently. The scan selector has no publication or rewrite authority. [Publication cost](08b-io-cost.md#publication-by-size-or-age)

The [offline selector](../../../scripts/perf/read_policy_preference.py) implements the signed preference over completed measurements, unit checks, hard cost and latency caps, explicit tariffs and rewrite amortization. It applies hard budgets before normalization and ranks the two endpoints by their raw objective. Interior scores use exact ratios of the supplied inputs for comparison. The returned scores and ratios are rounded for reporting. It requires a positive reference for each reported ratio. The proposed runtime Rust API above also owns admission and telemetry. The [measured frontiers](fixtures/tpcds-read-frontier.svg) show growth on at all three preference settings for the measured cells. Treat these as three workload-specific observations.

### Observations for a future estimator

Run `python3 scripts/perf/auto_growth_receipt.py RUN.ndjson` on one matched stock PG19 guarded-q9 run. The exporter labels each observed mode at the same physical layout, pins, result and installation with elapsed seconds, actual GET/HEAD attempts, Parquet ranges, and delivered Parquet bytes. An arm sampled in one layout has no counterfactual label for a different layout. File and row counts describe the enrollment; snapshot IDs, source hashes and query family belong to provenance and fold grouping. Data observed after a pull cannot train a predictor that runs before that pull.

For request-only budgeting, if the comparable GET/HEAD rate is *r* dollars per thousand, saving *n* requests per execution saves *n × r* dollars on that line across one thousand executions. Apply the actual region, provider, byte, compute and rewrite charges before claiming customer dollar savings. A tariff or explicit zero is required for each used charge category. Report sample counts before quoting any tail metric. Use both budget-constrained and weighted selection if a weighted sum skips a feasible nondominated candidate.

Fit separate outcome estimates for request counts, bytes and latency offline; estimate first-visible-batch and completion separately. The caller can apply cost-only, latency-only, or blended preferences to the same predictions. Preserve an abstention path when a feature is missing, a candidate violates a bound, or a workload/provider falls outside the qualified profiles. The concrete checkpoint exports supervised outcomes and a deterministic baseline. Learned execution and the E3 owned-stream adapter each require a separate qualification.

## Evidence required for promotion

1. Record feasible actions and decline reasons, selected action, feature provenance, policy version, first visible batch, finish or early close, requests including retries, charged and useful bytes, and peak retained memory. Associate observations with scan, pull, pin, projection, host and profile under the existing telemetry policy. A LIMIT or cancelled stream supplies a measured prefix and censored remaining demand. Only completed observations label full traversal. An unchosen action has no observed outcome.
2. Run randomized, paired release-build arms at the same pins against an independent row/multiplicity oracle and wire trace. Include sparse and dense projections, different types and encodings, selective residuals, deletes, multi-group layouts, early close, cache states, network profiles and concurrency. Measure tail distributions with timeouts and paired uncertainty. Test compaction separately on equivalent contents with a new layout and pin.
3. Fit per-action outcomes offline. Training weights represent workload frequency or deliberate coverage of rare cases. Apply the current preference and tariff at selection time. Use train-only scaling, PCA loadings and clustering to choose representative **scan shapes** and inspect gaps. Hold out entire template families, runs and seeds, then test unseen scales, layout/pin families and hosts. Only prior telemetry available at decision time can enter a feature. Compare with the conservative rule and best feasible measured arm using held-out regret, budget violations and per-class results.
4. Start with measured rules. A proposed initial p99 budget is 10 µs for an in-memory file/group decision, with a cached action and constant-time guard at continuation. Measure overhead on each target host and against end-to-end scan time. Advance to a fitted selector only if paired held-out results improve on the rule within that budget. Suite-wide TPC-DS and TPC-H qualification, compaction/layout trials and downstream host receipts are pending. The q9 canary alone cannot select a default. [Cost-model ladder](../19-query-shape-taxonomy-and-cost-model.md#6-the-cost-model-ladder)

### Qualify an object-store default

Use the [rollout runner](../../../scripts/perf/read_window_rollout.py) with
a bound Lakekeeper namespace and its signed object fixture. Its default
cohort is the frozen union of the historical LAN latency and request top 20.
A named subset supplies a diagnostic, with the complete ranking and the
selected IDs recorded. Run each scale independently, rotate the order of
`off`, `auto` and `budgeted` over repeated trials, and apply the same
statement cap to every arm. The fixture uses one backend at a time with
cache and parallel file opens off. Each execution gets its own recorders.
Use `--modes auto budgeted` for an incremental diagnostic if the baseline
is censored and both growth candidates need a longer equal cap. Give a
single-mode retry a distinct `--out` path to retain the original attempt.

The receipt includes table UUIDs, snapshot IDs, attested catalog metadata
pointers, original SQL hashes, a plain EXPLAIN, typed result digests and
multiplicity. The first-row timer measures delivery to the streaming libpq
client, including server-output buffering. Empty completed results have no
first-row time. Measure the physical first-pull prefix separately with
early-close and selective cases. The Linux backend RSS high-water mark
includes executor and transport memory. Measure retained window memory and
shared in-flight bytes separately for concurrency qualification.
The server file-open grant covers opening and releases when the reader
returns its file handle. A later pull can retain window buffers after that
grant is released. Service qualification needs window-byte coverage across
the lifetime of the active handles. [File-open admission](../../../src/backend/access/lakehouse/reader_admission.c)

Each arm records operations and response outcomes independently of the
statement's `lakehouse.query_stats.reader_event`. Enable `lakehouse.telemetry`
and `lakehouse.telemetry_storage_attempts` for this comparison. Check the
recorded operations against complete backend telemetry for serial successes
and keep execution geometry with the raw events. The recorder counts bytes
from complete upstream response bodies. A canceled backend may consume fewer
bytes, and a failed upstream body read leaves some bytes unknown. Drain
outstanding upstream calls before beginning the next arm. Preserve censored
observations with unknown completion costs.

Compare the exact SQL and pinned inputs to independent native PostgreSQL
results. The built-in Lakekeeper references cover SF1 q22 and SF10 q35.
Supply a `--native-references` directory with completed per-query references
in the same format as the [checked-in audit](fixtures/tpcds-hotspots/result-audit/)
to extend coverage. The reference must bind each input named by the plan or
attested at execution. A foreign scan whose input EXPLAIN cannot identify
keeps the comparison at arm parity. Keep missing or mismatched reference
bindings and parity between window modes visible as separate statuses.

Use the [native reference generator](../../../scripts/perf/read_window_native_reference.py)
on a rollout receipt to verify its completed queries without repeating their
timed arms. PostgreSQL resolves the original SQL against the enrolled schema
and records the source relations of its parsed view. The independent
Iceberg reader materializes full source rows at the captured metadata
locations and snapshot IDs so whole-row expressions retain their values.
It reads through the signed fixture's enrolled roots. The loader checks
the catalog and object snapshot metadata, records the metadata hash, and
reconciles the extracted and heap row counts with the snapshot summary.
PostgreSQL then evaluates the original SQL over local heaps with no
Lakehouse library preloaded. Use trusted S3-compatible test fixtures with
immutable snapshot objects and selected snapshots free of delete files.
New rollout receipts record a fingerprint of the catalog endpoint, object
endpoint and region. The generator checks that fingerprint when present.

`--plan-only` inventories the source tables without opening object
data. In a materialization run, give each receipt its own `--out` directory.
The per-query files can serve as `--native-references` on a later replay.
The comparison file binds to the original receipt hash and records each
arm's native result and telemetry checks. A capped independent query and
a capped timed arm retain their separate outcomes.
Use a separate output directory for an independent retry with
`--discourage-nested-loops` when the ordinary heap plan reaches its cap.
This changes the native plan used for the result check. Timing comparisons
use only the signed FDW arms.

Use explicit `off` to reproduce the historical baseline and `auto` to isolate the incremental effect of budgeted growth. Compare future candidates with the `budgeted` default on `lakehouse-dev`. For the eligible object-store cohort,
require native result parity, lower completion latency and lower projected
request charges within first-row, byte and memory limits. Price classified
operations under the deployment tariff. Collect enough repeated samples
before using tail thresholds. Collect separate receipts for held-out layouts, concurrent service, managed cuts and each host before extending the performance claim. The
adaptive selector should use the host's transport, demand and remaining
grants at the existing per-file gate. Unknown scope and ineligible geometry
start with the ordinary reader.
[Cohort selection](08d-join-cardinality.md#historical-lan-rankings-and-qualification) ·
[Provider request pricing](08b-io-cost.md#provider-pricing-catalog-and-lifecycle)

#### Signed LAN diagnostic on SF1 and SF10

The `f3c874a965e` release build ran q9 and q28 from the ranked cohort, plus
q1 and q35 controls, against pinned Lakekeeper and Garage inputs. Each
query and mode had three trials at a 30-second cap. Cells show median
completion seconds and object requests for three completing trials.
[Plans, raw query events, wire counts and native comparisons](fixtures/tpcds-join-cardinality/read-window-rollout-diagnostic.zip)

| Scale and query | `off` | `auto` | `budgeted` |
|---|---:|---:|---:|
| SF1 q1 | 3.06 s / 187 | 1.22 s / 68 | 1.22 s / 68 |
| SF1 q9 | Censored | 16.35 s / 977 | 16.29 s / 977 |
| SF1 q28 | Censored | 26.29 s / 1,663 | 13.65 s / 550 |
| SF1 q35 | 14.03 s / 910 | 5.63 s / 278 | 5.68 s / 278 |
| SF10 q1 | 19.27 s / 1,355 | 5.70 s / 207 | 5.72 s / 207 |
| SF10 q9 | Censored | Censored | Censored |
| SF10 q28 | Censored | Censored | Censored |
| SF10 q35 | Censored | Censored | Censored |

SF1 q28 had scans with five and six projected fields. `budgeted` reduced
the completed `auto` request count by 67% and median latency by 48%. The
change was in range GETs (1,626 to 513). The 17 whole GETs and 20 HEADs were
constant, and object bodies fell from 37.41 MB to 35.78 MB. At the bundled
US East S3 Standard gateway tariff, the same completed request mix would
project $665.20 to $220.00 per million executions in API charges. This
prices the observed operations under that profile. The LAN emulator has no
AWS request bill. SF10 q1 cut requests by 85% with the narrow growth path.
Its object bytes stayed near 24.9 MB, and `budgeted` shared `auto`'s request
counts. Compare the wider continuation against `auto` inside the physical
scan. Use projected leaves and continuation alongside query-level latency
rank to identify eligible scans.

The separate SF10 q28 diagnostic used a 240-second cap. The first
`budgeted` attempt returned connection error `08000` before making an object
request. Its retry at the same pins completed in 123.58 seconds with 4,345
requests and 390.69 MB. `auto` reached the cap after 15,075 requests and
361.56 MB of observed body data. The AUTO totals cover the measured prefix.
The retry's typed result matches native PostgreSQL run against independently
materialized heaps at the same pins. The retry supplies one completing
sample. Full AUTO latency, requests and bytes remain unknown.

Every completed arm's scoped request telemetry matched the signed recorder.
All completed SF1 runs matched native PostgreSQL. SF10 q1 matched across
modes and its independent heap oracle reached the 180-second cap. The ranked runs characterize the prior default-off build. Service-wide
resource limits and the remaining cohort still need qualification. The tested SF10 namespace also needs `inventory` and
`ship_mode` for queries that reference those tables.

The q9 plan contains 15 aggregate InitPlans over one fact relation. The
completed SF1 arms used 977 requests in both growth modes. Test shared
fact access or conditional aggregation for these plans. Compare a single
admitted projection against a count-first path that reads only the chosen
measure columns. Retain exact PostgreSQL numeric behavior and prove when
aggregates may be evaluated before the original CASE branch is chosen.

#### Ten-query ranked screen

The next batch screened q4, q7, q10, q13, q18, q22, q23, q24, q25 and q31
on both scales, with one trial per mode at a 30-second cap. It reused the
`f3c874a965e` engine build because `360af6b61c8` changed the benchmark and
specs. In SF10, all 24 executed arms reached the cap. The pinned namespace
lacked `inventory`, which blocked q22 and q23 at EXPLAIN.
[Signed plans, request counters, query events and native controls](fixtures/tpcds-join-cardinality/ranked-read-window-screen.zip)

| SF1 query | `off` | `auto` | `budgeted` |
|---|---:|---:|---:|
| q4 | Censored | Censored | 23.88 s / 872 requests |
| q7 | Censored | 29.61 s / 2,241 requests | 10.60 s / 489 requests |
| q18 | 28.38 s / 2,066 requests | 23.06 s / 1,619 requests | 10.23 s / 499 requests |
| q24 | Censored | Censored | 21.43 s / 839 requests |
| q25 | Censored | Censored | 22.17 s / 875 requests |

The completing growth arms of SF1 q10, q22, q23 and q31 used identical
request counts by mode. SF1 q13 reached the cap in every mode. q7 examined
the same 14 row groups in both completing arms, including an eight-field
projection over eight fact files. q18 examined the same 20 groups, with
five- and six-field scan projections. The lower request counts on these
two queries came from range delivery at the same row-group coverage.

Three alternating SF1 repetitions compared `auto` and `budgeted` at a
45-second cap. Both modes completed all repeats and agreed on each query's
typed result and matched native PostgreSQL. All request counts were
constant within each mode. The ordinary q18 heap plan reached its cap.
Its independent retry used the same SQL and pins with nested loops
discouraged and returned the same empty result. The completed SF1 q4 arm
also matched a native retry with nested loops discouraged. The completed
SF1 q24 and q25 arms matched ordinary native PostgreSQL.

| Query | Median seconds, AUTO → budgeted | Requests, AUTO → budgeted | Object MB, AUTO → budgeted |
|---|---:|---:|---:|
| q7 | 30.18 → 10.61 | 2,241 → 489 | 33.24 → 32.77 |
| q18 | 22.71 → 10.09 | 1,619 → 499 | 23.69 → 22.07 |

Under the bundled S3 Standard gateway request tariff, these q7 counts
project $896.40 to $195.60 per million executions. q18 projects $647.60 to
$199.60. These are estimates for the observed GET and HEAD operations under
that tariff. [Provider request pricing](08b-io-cost.md#provider-pricing-catalog-and-lifecycle)

The extended SF10 q7 comparison kept the original pins and used a
240-second cap. `budgeted` completed in 91.88 seconds with 3,880 requests
and 318.33 MB in one run. The result matched native PostgreSQL.
`auto` reached the cap after 19,008 requests and 281.67 MB. Those AUTO
figures cover the measured prefix. Full AUTO latency, requests and bytes
remain unknown.

A shared-admission diagnostic ran two SF1 q7 clients together with one
server-wide file-open permit. The `budgeted` wave ran first. Both waves
recorded admission waits, and all four results matched native PostgreSQL.
The two-query wave took 31.92 seconds and 4,482 requests under `auto`,
versus 11.26 seconds and 978 requests under `budgeted`. The sum of sampled
backend RSS peaked at 118,396 KiB and 110,588 KiB respectively. This RSS
includes executor memory and shared pages. The smoke measures one point
under file-open contention. A service default still needs lifetime window
memory and in-flight-byte coverage over repeated workloads.

Across the two batches, 12 of the 22 ranked IDs were screened. Ten had
executable arms at both scales. These runs hold the historical
`off` setting as their matched baseline.

## Superseded

2026-12-21 · Python callers could pass `read_window_growth` and
`decode_batch_rows` as standalone keywords. A single `read_preferences`
object now carries both fields and the other five hints. This removes
duplicate validation and conflicting sources before release.
PostgreSQL workers formerly sampled
their process defaults on import. Transferring the complete leader
snapshot prevents drift when the host and worker defaults differ.

2026-12-17 · Host-facing embedded Rust and Python requests moved their
inherited default from `Off` to `ReadWindowGrowth::DEFAULT` (`Budgeted`) to
align direct, recorded, local Python, Glue, stock/fork PostgreSQL and the
downstream ProximaDB adapter. PostgreSQL's existing `budgeted` GUC is
unchanged; its boot and RESET values now come from the shared C function.
Python omission and `None` inherit the same policy. Raw `StorageIo`,
`ReadTaskOptions`, copy-on-write, rewrite and non-interruptible paths remain
`Off`. The recorded terminal fixture explicitly keeps its historical `Off`
policy so its cancellation proof stays unchanged. Historical tables above
retain their original pinned settings.

PR #169 merged on 2026-12-06 and changed the PostgreSQL packages’ built-in growth
default from `off` to `budgeted` and enabled zero-gap coalescing. The
[bounded range contract](02c-parquet-range-delivery.md#touching-columns-in-a-later-file)
owns the 2 MiB later-file cap and exact retained payload charge. The
whole-group action still requires a threshold below 10000. This first
rollout used zero as the default gap. The follow-up sets PostgreSQL to a
16 KiB continued-group gap with 32 KiB reserved for comparison.

On 2026-12-08, the prior 8-leaf ceiling on `budgeted` read windows (which
declined projections wider than eight physical leaves and fell back to the
8 KiB read-ahead path, causing wide TPC-DS projections such as 9-column
`store_sales` scans to see zero window-growth reduction) was superseded by
splitting the same 4 MiB per-open-file retained budget across 9–64 leaves
(448 KiB down to the 64 KiB growth-probe floor, aligned to 8 KiB multiples);
only projections wider than 64 leaves are now declined.

## Which control wins (2026-12-21)

Use the [seven physical preferences](#physical-read-preferences-2026-12-21)
and [portable group selection](06f-portable-planning.md#continued-group-planning-2026-12-21)
for [adaptive planning](02h-parquet-fetch-planning.md#control-precedence-and-the-first-implementation-2026-12-21).
The names below omit the PostgreSQL `lakehouse.` prefix. PostgreSQL
owns permissions and SQL semantics. Anvai Lake I/O owns the decision at
open and delivery. Keep the existing override order within a preference.
Across preferences apply intersecting constraints before comparing costs.

```text
        caller intent and host limits
                       |
      authorize, pin, map physical leaves
                       |
          prove exclusions or keep rows     <- predicate evidence
                       |
          observe actual demand             <- first pull / continued
                       |
      +----------------+----------------+
      |                |                |
  exact / funded   bounded unions   growing windows
      |                |                |
      +----------------+----------------+
                       |
        schedule within granted limits      <- width, byte credits
                       |
          validate and deliver              <- current grant
                       |
             optional reuse                 <- cache policy
```

### Independent controls

| Question | Controls and defaults | Intersection |
|---|---|---|
| Which rows can disappear? | `rowgroup_pruning` on, `join_key_pruning` on for eligible builds. Rust typed filters and Python `integer_pruning` supply evidence. | [02g](02g-predicate-evidence.md) keeps unknowns, delete inputs, original positions and exact residual evaluation. Optional Bloom evidence has no separate switch. A completed build can contribute runtime evidence. An incomplete build cannot. |
| How far ahead? | `read_window_growth` defaults to budgeted. Off disables growth. On permits narrow growth at open. Auto promotes on continuation. Budgeted also splits the allowance across wider projections. Bulk allows earlier eligible work. | Ordinary growth uses up to four 1 MiB slots. Budgeted and bulk can divide 4 MiB among up to 64 leaves. No ordinary growth past the qualified width. A queued file or another worker does not prove consumption. |
| How many rows? | `decode_batch_rows` defaults to 1,024 and accepts up to 131,072. | Byte and schema caps still apply. A short first group must not force an early boundary. More rows grant no extra I/O. |
| Which spans may join? | `read_coalescing` enables touching runs. `parquet_range_gap_bytes` independently permits up to 65,536 bytes per gap on continued groups. `parquet_whole_group_threshold_bps` independently permits a whole span above the threshold. | Zero gap still allows touching if enabled. Exact threshold equality declines. A value of 10,000 disables whole-group expansion. The 64 KiB cumulative extra and 1 MiB group limits both apply. |
| How many concurrent requests? | `range_prefetch_concurrency` is 1 to 16 per open file for continued groups, touching runs and window prefetch. `parallel_small_ranges` defaults off. | The separate small-batch opt-in can overlap at most four windows for a single selected group of at most 1,024 rows and 64 KiB projected bytes. It requires matching decoder demand and can combine touching chunks even when ordinary coalescing is off. |
| What can be retained? | `cache_max_bytes_kb`, `range_cache_memory_kb`, `range_cache_disk_kb`, `instance_cache`, `instance_cache_memory_kb`, `instance_cache_dirs` | Zero block capacity bypasses validated ranges. Handle-local, private reusable and [instance](21a-instance-ranges.md) budgets are separate. A hit never grants access. Retention does not expand the scan horizon. |
| Can a call be avoided? | `skip_file_head` on, `reuse_metadata` auto, `manifest_validation_concurrency` one, `range_validation_prefix` off, `metadata_validation_ttl_sec` 300 seconds, `parquet_validation_ttl_sec` zero | [23](../23-reader-reuse.md) governs trusted sizes and validation. The metadata age covers eligible UUID-named metadata and manifests. The privileged data age covers eligible instance-cache checks. Zero requires independent validation. `validation_age_shadow` observes. `reuse_scope` and `reuse_max_bytes` bound separate metadata reuse. |
| Which catalog information persists? | `catalog_config_ttl_sec` governs REST configuration. `transport_pool` concerns connections. | Neither a cached configuration nor an open connection proves table freshness. A pinned direct inventory needs no name lookup. Keep table and inventory validation separate. |
| How much work may run? | `scan_parallelism`, `scan_helpers`, `scan_helper_server_limit`, `file_open_concurrency` and `file_open_server_limit` govern participants, helpers and opens. `memory_budget`, `memory_total_kb` and `memory_execution_reserve` govern tracked memory. | File-open width defaults to one, instance open limit to four. A per-file width is no global allocation. An attached read budget excludes ordinary speculative paths and may fund a single charged window. Growth mode Budgeted alone does not attach that ledger. |

PostgreSQL's `grouped_membership`, `cte_predicate_pushdown`, planner
statistics and estimates affect the plan or evidence offered to the
reader. Keep those decisions in the host. Do not infer permission for
physical I/O from a plan estimate. `read_profile` measures paths. It must
never determine the number of futures in flight.

### Conflict checks

* **Off plus a positive gap.** Growth stops. A later demanded group can
  still merge under its independent gap policy. To disable optional range
  expansion and overlap together, use Off, coalescing false, small ranges
  false, gap zero, threshold 10,000 and width one. Keep pruning enabled
  when testing delivery. This leaves ordinary decoder and validation
  traffic intact. Registered PostgreSQL gap and threshold changes require
  the applicable administrator privileges.
* **Bulk plus missing cancellation.** Resolve growth to Off, overlap and
  coalescing to false, width to one and continued-group expansion to
  disabled. The decode target survives. No caller can override admission
  through a later bulk hint.
* **Many disjoint windows plus width two.** The continued-group queue
  admits at most two at once. A metric category shared with a first
  batch cannot widen it. Preserve order and cancellation. Width one is
  serial on these paths. The explicitly enabled small first batch has
  its own bound.
* **Narrow predicate plus a dense file.** Prove surviving groups first.
  The continued-group path then reads the groups that are left, the first of
  them ordinarily. It declines deletes. *(Superseded 2026-12-24: it declined
  a predicate too.)*
  Preserve the ordinary eligible reader. Quoting its hypothetical
  replacement cannot issue a GET. Digest-only standalone input still
  needs whole-object verification.
* **Cached data plus a changed grant.** Validate before reuse. An
  unexpired catalog configuration or a hot file cannot restore a
  revoked grant. A new version needs its own verified coverage.

### Caller parity and evidence

The two Rust builders accept all seven physical fields. The PostgreSQL
adapter snapshots them once per prepared scan and passes all seven
to parallel workers. The local and Glue Python hosts expose the
[checked profile](06l-scan-controls.md#first-boundary--physical-preferences-v1)
alongside integer pruning and admission. Only Glue takes the optional
reader and inventory cache owners.
ProximaDB's pinned adapter can pass growth and decode rows, a scan filter,
admission and reusable state. Neither wrapper gets a copy of the range
algorithm. Qualify additional settings by forwarding typed partial
preferences and testing omission, explicit false and zero at the pinned
dependency. Never imply a new library revision is running in an older
binary. Keep observation of logical quotes separate from actual signed
origin requests and validated reuse.

The [Parquet page index](https://parquet.apache.org/docs/file-format/pageindex/)
separates page statistics from offsets. [Arrow's range example](https://arrow.apache.org/blog/2022/12/26/querying-parquet-with-millisecond-latency/)
illustrates selective decoding. [Polars' cloud read study](https://pola.rs/posts/fast-object-store-reads/)
motivates measuring delivered throughput and bytes in flight under
backpressure. [LayoutBench](https://arxiv.org/abs/2607.28880) supplies
a contrasting multimedia workload. Use these as test design inputs.
They establish no transferable cutover, window width or speedup.
