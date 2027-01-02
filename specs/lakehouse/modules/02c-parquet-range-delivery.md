# Parquet range delivery

This is the execution plan for the native Parquet reader. Start
with one work package below. Read [spec 21](../21-cache-performance-plan.md#parquet-range-attribution)
for benchmark history and [module 02](02-iceberg-reader.md) for Iceberg
scan semantics. The shared Rust reader owns byte scheduling. PostgreSQL
owns snapshot and SQL execution. Module 08 owns the benchmark oracle and
wire recorder. Each change has one code owner and one measurement owner.

## Current decision

The default-off four-slot reader reached the local 1,000-request gate on
SF10 guarded q9. The first bounded continuation finishes a projected chunk
when its remaining tail fits the 256 KiB and 1 MiB limits. This saved 110
further requests against the 64 KiB prototype, with the same bytes on
both the full q9 and short LIMIT control. Independent phase measurements point to PostgreSQL row materialization for
full-coverage scans. R4 owns that work (landed 2026-12-12, Gap 2c): the typed
batch ABI adds `BatchKind::Decimal64 = 9`, an `int64` unscaled value per row
with the column's `decimal_scale >= 0`, delivered when every non-null value in
the batch's live rows, those the reader's row filter and the deletes leave,
fits in `int64`. The scan turns such a column into a `numeric`
through `int64_div_fast_to_numeric` when the attribute is an unconstrained
`numeric`, or a declared `numeric(P,S)` with `1 <= P <= 18`, `S` equal to the
column's scale and every value in the live rows below `10^P` in absolute value;
anything else (a value outside `int64`, a declared precision above 18, another
scale, a value the precision excludes) is rendered and goes through
`numeric_in`, so rounding and the `22003` error stay those of the text path.
*(Superseded 2026-12-23: every row of the batch counted, live or not.)*
*(Superseded 2027-01-01: a value outside `int64` or a precision above 18
[no longer needs text](../23-reader-reuse.md#uuid-time-and-wide-decimals-as-values).)*
Row, batch and equality-delete readers use the
[Parquet type policy](02-iceberg-reader.md#physical-field-binding).
A Parquet `DATE` stays in days even with a `Date64` hint. An unannotated
INT64 stays an integer, including when a writer stored milliseconds in it.
An embedded hint cannot bind that integer to an Iceberg date by field ID.
The reader truncates the full signed INT96 instant toward zero to obtain
microseconds, including before 1970.

When the projection or an equality delete needs a scalar INT96 column,
keep file and group pruning. Leave that column out of the ordinary Arrow
mask. A cursor over the same permitted chunks decodes it once with the
Parquet page and dictionary readers. The ordinary batch supplies the row
count even if its mask is empty. Advance each cursor by that count,
including nulls, and restore physical column order before filtering and
delete matching. Retain the existing guards and charge the kept-group
copy, cursor storage and reusable value and level scratch. This path
bypasses optional page selection, filter-first, coalesced first batches
and continued-group decoders that would apply different rounding.
Projecting only other types keeps those optimizations available.

The reader hoists Arrow array downcasts out of per-row loops, and the scan
fills its slot with `ExecStoreVirtualTuple` over the compact list of the columns
read, in memory that holds one row (`row_builder.c`), instead of forming a heap
tuple across all table attributes. Datums live until the executor's next
fetch, as they did before. Two things a virtual slot changes for a lakehouse
foreign table: reading a transaction system column (`xmin`, `cmin`, `xmax`,
`cmax`) now fails with `0A000`, `ctid` resolves to the invalid tid
`(4294967295,0)` and `tableoid` still resolves — matching `file_fdw` for all
of them — where the heap slot returned meaningless transaction-ID values; and
`pg_column_size` reports the in-memory datum (a 4-byte header), not the short
header a stored tuple would use, three bytes more per packable (short-able,
≤127-byte) varlena value. On selective joins like q35, a
complete date-key bound removes most scan and slot work before byte scheduling.
R5 owns that path.
Sequence production batch-consumer changes after [E1](02d-embedded-published-reader.md#work-packages-and-integration-order) so both changes preserve empty selections and interrupts. [Evidence and scope](../21-cache-performance-plan.md#finishing-a-nearly-consumed-projected-chunk)

```mermaid
flowchart LR
  A["R0 · qualify attribution parent"] --> B["R1 · bank bounded serial candidate"]
  B --> C["R2 · 995 ranged requests"]
  B --> D["R3 · 7.14 s filling 28.8M slots"]
  C --> E["R4 · test slot materialization"]
  D --> E
  F["R5 · seal build domain"] --> G["Prune files and row groups"]
  G --> H["Compare ranges on identical surviving groups"]
  H --> I["Compare decode and slots at fixed I/O"]
```

R2 and R3 can run independently after R1. Use separate worktrees. Run
timed trials serially on a shared testbed. R2 owns range sizing and R3
owns measurement. Changes to public SQL, reader authority, remote byte
validation, planner cost, and decoder ABI remain separate work.

For every work package, hand back the source and package SHAs, the red
test and observed failure, the verification command and result, and
the receipt location. Label each item as measured, proposed, or pending.
Include the first unmet stop condition when handing off a blocked package.

## Within-scan range prefetch

**2026-12-21.** The [control precedence](02e-read-window-policy.md#which-control-wins-2026-12-21)
applies at dispatch. Earlier code let a shared profiling label admit
every coalesced window together on a continued group when width exceeded
one. Bound those requests by the resolved width. Preserve the separately
admitted small first batch and its independent maximum of four windows.

The shared Rust Parquet reader can overlap bounded range-window GETs inside a
single open file once continuation is observed (`lakehouse.range_prefetch_concurrency` (the gap-closure program previously called this `range_prefetch_depth`; the shipped name is authoritative),
`PGC_USERSET`, range `1..=16`, PostgreSQL default `4`, embedded Rust default `1`; embedded callers configure the same
bound via `VisibleBatchStream::with_range_prefetch_concurrency`).

Setting `1` restores the serial range path. With the PostgreSQL default `4` (or
any value `> 1`), once `read_window_growth` has promoted past the first physical
batch (or immediately at open on a continued file, or on continued
multi-row-group delivery and later-file touching runs),
a window miss issues up to `N` concurrent ranged GETs on the existing
single-thread Tokio runtime before returning:

1. the demanded column chunk's next budgeted window,
2. sibling projected chunks in the same active row group whose slots are empty,
   spent, or at least half consumed (stitching suffixes onto unread tails so no
   bytes are discarded or re-fetched), and
3. when spare concurrency and spare per-file window budget remain (e.g. narrow
   or skewed column scans), contiguous lookahead windows within active chunks of
   the same row group.

Every concurrent GET uses the authorized task's `StorageIo` handle, per-handle
cache scope, and `wait_for_read` cancellation probe. All in-flight futures end
before `next_batch` returns (paused portals hold zero in-flight requests and
zero admission permits). Retained window payloads across primary slots, queued
lookahead windows, and touching pairs stay strictly within the existing 4 MiB
per-open-file budget. First-pull (`LIMIT 1`) wire parity is preserved under
`auto` and `budgeted` modes, and revocation (`401`/`403`) or cancellation
(`57014`) fails closed across the entire wave.

**Measured on the shipped q35 (2026-12-12).** With 4 the default, 1 was
slower on all four cells on dataserver3: by 7.7% to 8.7% on three, with no
overlap between the five samples' ranges (the bound SF10 statement 46.5 s
against 50.2 s), and by 4.2% on the unbound SF10 statement, with overlap;
16 was within 1.6% of 4 on every cell ([matrix record](fixtures/q35-request-geometry-matrix.json)). At the earlier commit
`19e99e08f5d`, where 1 was the default, 4 cut the bound SF10 median by
29.7% and the range GETs by 22% at the same bytes.

## Bounded range overlap

The shared Rust task opener can opt into overlapping disjoint byte windows
for an interruptible Parquet read. The decoder must request the projected
ranges for the same batch before the reader schedules them. The policy
admits one row group of up to 1,024 rows and at most four windows totaling
64 KiB of compressed bytes. Adjacent ranges share a window. Each window
must fit between the leading Parquet magic and the observed footer. Reads
use the authorized task's storage handle,
cache identity and cancellation. The host bounds active readers.

The fork and stock FDW sample `lakehouse.parallel_small_ranges` at scan
open. Embedded callers select the same default-off policy before pulling
from E3. The signed wire fixture held the first response while observing
the second request, then canceled the batch and checked exact projected
ranges and sticky cancellation. Qualify end-to-end latency and resource
bounds on representative layouts before promoting the policy. For
attribution, hold the planner variant, pin and window-growth settings fixed.
[Embedded stream contract](02d-embedded-published-reader.md#owned-visible-batches-in-rust) ·
[Signed overlap test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)

## Dense row-group experiment

Reader owns eligibility and buffer lifetime. Qualification owns a signed
HTTP trace and a pinned independent result oracle. The zero-gap wire
control is the Rust test experimental_ranges_fetch_only_the_continued_group.
It proves one request for the second group's adjacent decoder demands
and wire parity when the first pull satisfies the consumer. Compare existing AUTO and `budgeted`,
decoder-driven zero gap, and the whole-span candidate at the same pin.
Use the existing 1 MiB per-window limit and charge the group allocation to
the same per-file memory budget as any retained chunk windows. Measure
response and decoder allocations separately under the host's admission
limit. [Coverage and eligibility](02e-read-window-policy.md#dense-row-group-reads)

1. Build a multi-group fixture with controlled compressed offsets, an
   unprojected interior chunk, and cases just below, exactly at, and just
   above 95%. The first failing assertion is one GET with the exact second
   group's byte span for the above-threshold case after a qualifying pull.
   Track the first group's ordinary prefix. For admitted files, assert zero
   later-group requests when consumption ends within the first physical
   batch. Require the first row group to hold a complete ordinary batch.
   The short-group control compares the exact ordinary first-pull trace.
   A contiguous projection supplies the zero-gap control.
2. Check decline cases for a span over budget, ambiguous offsets, chunks
   overlapping the validated footer boundary, selective predicates or
   page-index reads, and a delete-bearing group. The pruned-intermediate
   regression keeps groups 0 and 2 and asserts no range intersects group
   1. Compare exact rows and multiplicity, including absolute position
   deletes and v3 deletion vectors in the fallback. Hold a qualified response mid-body,
   cancel, and require the ordinary interrupt result and a clean same-pin
   retry. Retain a batch across buffer replacement to check ownership.
3. Ship the threshold with the working reader action. On a fixed 96%-coverage
   fixture, verify the built-in `10000` keeps ordinary reads, `9500` admits
   the action, and `9700` declines it, with all other inputs held constant.
   Test configuration reload across two connections. For ordinary FDW,
   `DECLARE` opens the read session, so verify unchanged policy even after
   a setting change before the first `FETCH`. Separately test paths that
   open their read session on demand. Verify a new prepared execution
   samples the new threshold, `SET LOCAL` reverts on
   rollback, and out-of-range settings fail. Run the same pinned case with
   the stock FDW, the managed published arm, and the equivalent Rust profile.
4. In pinned SF1 and SF10 scans, log the effective threshold, eligible
   group count, decline reasons, wire attempts, useful and extra bytes, peak retained
   and in-flight memory, and latency to first row and completion. Count
   added bytes from early termination separately. Keep the arm opt-in
   until it improves measured cost or latency on the eligible dense cohort
   within the budgets, including under concurrent scans. The dense cohort
   contains authorized, unfiltered, delete-free scans that continue to a
   later group with at least two decoder-demanded chunks, coverage above
   the tested threshold, a full span of at most 1 MiB, and at most 64 KiB
   of extra bytes. A single-group file or a group over a hard limit is a
   decline control. Record expected eligibility before timing.

## Fixed contracts

| Boundary | Required behavior |
|---|---|
| Admission | Resolve and authorize the selected catalog pin and object root before opening a task. Use the existing per-handle cache namespace. The PostgreSQL adapter defaults to `budgeted` growth and bounded coalescing on authorized, interruptible reads. The continued-group gap defaults to 16 KiB. Embedded hosts choose their own policy. |
| Physical range | Growth requires half-open offsets within one projected chunk proved to lie between the leading magic bytes and the observed footer. The ordinary reader handles an unproved footer or invalid chunk bounds. The small first-batch coalescer can span touching projected chunks between the leading magic bytes and the observed footer. The continued-group action merges simultaneously due ranges across gaps of at most 16 KiB by default. Whole-group reads require separate configuration. Continued-group reads retain their 1 MiB cap and 64 KiB extra-byte limit. The separate later-file touching-pair action has a 2 MiB cap per GET. The ordinary reader handles the first group of a continued scan and ineligible layouts. Include hidden equality-delete leaves for ordinary growth admission. |
| Output | Same SQL rows and multiplicity at the same pins with the same residual predicate, deletion applicability, and absolute positions. Keep Arrow outputs independent of retired speculative payloads. |
| Memory | At most 4 MiB of retained window payloads per open file. The ordinary budget uses up to four 1 MiB slots; `budgeted` mode uses up to eight 512 KiB slots for 5–8 projected leaves, or one slot per leaf down to 64 KiB (rounded down to an 8 KiB multiple) for 9–64 projected leaves, staying within the same 4 MiB cap. Charge exact retained touching-pair bytes and queued within-scan prefetch lookahead windows to that same 4 MiB file budget. A continued group retires ordinary windows before fetching at most 1 MiB. Measure the live response, its exact decoder slices, page bodies, the block cache and Arrow state separately. Each live page-header stream owns at most 8 KiB of lookahead and releases its reference to the window before a page body can replace that window. |
| Cancellation | Use the existing PostgreSQL probe on the object wait. Hold a range body after headers; cancellation returns `57014` before the relay releases it. No rows returned by the cancelled query. Same backend, new execution and same pin return the oracle rows. A provider may finish servicing an already-issued request. |
| Measurement | Count wire attempts and response body bytes independently. A backend-local logical counter covers only successfully served Parquet ranges and may include cache hits. Record JSON metadata ranges separately. |

References for code review. The file-local reader and its HTTP fixtures are
in [parquet.rs](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs).
The [FDW GUC](../../../src/backend/access/lakehouse/fdw_plan.c) is captured
by [the existing FFI session](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs).
The [storage wait](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage.rs)
owns cancellation and response handling. [The stock smoke](../../../src/test/lakehouse/fixtures/stock-fdw-check.py)
shows how to bind the temporary profiler.

## R0. Qualify the attribution parent

**Owner and files.** Native qualification, PR #118, `datalake-ci`,
and `src/test/lakehouse/fixtures/stock-scoped-tls.sh` if needed.
Merged at `a68b9713635` after both hosted native lanes passed and the
independent review approved head `f1a3ea0164c`. The diagnostic checks
the SQL binding before it resets counters.

The first hosted failure reached both stock SQL smokes, then the separate
TCP TLS fixture failed to bind IPv4 port 52594.

1. Read the failed job step and confirm `Address already in use` at the
   fixture start. Check its paired run before attributing the failure.
2. If a runner retry reproduces it, fix the TLS fixture in a separate
   CI-only change. Keep a real localhost TLS connection. Honor an explicit
   `SCOPED_TLS_PORT`. For default allocation, use a fresh loopback port
   and a bounded retry only for an address collision, or an equivalent
   race-safe isolated runner setup. Preserve the first server failure log
   for all other failures. The red test must occupy the candidate port.
3. Recheck exact-head hosted Rust and native jobs and the independent
   review verdict. Record the merged tree before promoting R1. Do not
   count a passing SQL substep as a green native job.

**Produces.** Merged attribution SHA, workflow run and review verdict.
**Stop.** A native assertion, unexpected server failure or stale head
requires diagnosis before promotion. Rebase an unpublished R1 worktree
against the merged tree, or publish a new branch for a changed parent.

## R1. Qualify and bank the bounded serial candidate

**Owner and files.** Reader, with the qualifier owning the receipt.
Touch `parquet.rs`, the existing FDW session setting and the corresponding
tests for this experiment. Preserve the existing coalescer admission.

1. Run the single-chunk red test and the interleaved red test. The former
   expected three grown reads and saw ten. The latter expected four and
   saw twelve with a shared slot. The chunk-finish rule subsequently reduced the single-chunk
   fixture to two grown reads. Keep both tests green.
2. Run the hidden equality-key and absolute-position delete fixture.
   It uses 4,096 input rows and excludes positions 1, 3 and 2,048.
   The first batch must not open later-group ranges. The five-leaf
   fixture requires exact gate-off HTTP ranges, even with growth enabled.
3. Run signed HTTP body cancellation, same-backend retry, and `LIMIT 0/1`
   with cache off/on. `LIMIT 0` must send zero object HEAD or Parquet range
   requests. For `LIMIT 1` record the fetched-byte delta and verify its
   result on the same pin. Keep the no-later-group assertion in the
   controlled fixture.
4. Reconcile the range profile with the recorder and save the result
   digest, module digest, active pins, flags, PID, request/status counts,
   bytes, sample count, median and min/max. Use three alternating pairs
   per query ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)) and a consistent cache and profiler mode. Don't compute
   p95 or p99 from this sample count.

Run from a configured clean worktree:

```sh
cd src/backend/access/lakehouse/core
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --release
```

The HTTP tests need loopback. Then build the existing stock package
through PGXS and run the shared-source guard and native CI. Install into
a disposable PG19 prefix before starting that cluster. Benchmark a
serial backend with 8 CPUs, a 16 GiB cap, and 4 MiB `work_mem`. Disable
transport pooling, coalescing and the block cache for the paired workload.
Record whether the provider was restarted and whether its caches were
cleared. Use the existing pinned fixture rather than generating a new
layout during the same comparison. [Stock build](../../../src/backend/access/lakehouse/stock/README.md)
· [Qualification](08-qualification.md)

**Produces.** One default-off candidate, with controls from both pinned
queries and cancellation evidence. **Stop.** Any result, pin, scope,
gate-off parity, cancellation, or delete mismatch blocks the slice.
The 1,000-range target and release promotion remain separate gates.

## R2. Reduce the request floor within the byte budget

**Owner and files.** Reader and wire-recorder owners. Begin with fixture
geometry and a trace. Keep the C scan ABI and PostgreSQL planner out of
this work package.

1. Explain the observed 1,105 attempts as 991 window ranges, 112
   footer ranges, and two JSON metadata ranges. Exact body GETs were
   zero with growth enabled. Separate the fixed footprint from the
   continuation choices in the per-file trace. Record chunk-relative
   offsets and requested end, fetched end, cap, and discarded bytes.
   Keep raw object keys and credentials out of receipts.
2. Compare the current initial 8 KiB read and 64 KiB continuation probe
   with 128 and 256 KiB probe candidates. Start with replay on the
   actual decoder-demand trace. A footer-only census can predict
   coverage, but cannot prove the decoder will consume a tail. Count
   early-stop overfetch separately. Retain the 1 MiB window and four
   slot caps, and make one policy change per patch.
3. Give a changed policy a red test showing fewer range attempts on
   the relevant shape. Run the R1 controls with the candidate on/off
   using the same pins and module. Require `<= 1,000` total ranged
   attempts and `<= 1.05x` total ranged bytes on SF10 q9, identical
   digests, and a lower three-sample median ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)). Keep SF1 q1 full-scan bytes
   at or below baseline and report the cold `LIMIT 1` byte delta.
   A first continuation may fetch at most its explicit tail budget.
4. If no candidate passes, retain the 64 KiB default-off prototype and
   write down the observed request floor. Separate footer-read tuning
   from body sizing. Require its own red test and its own early-stop and
   byte proof. Seek agreement on a revised threshold before promoting.

The six-column SF1 full scan provides a separate wide control. A pinned
footer census reconciled both engines to the same unique Parquet byte
coverage across eight single-row-group files. Earlier PostgreSQL budgeted
samples took 278 Parquet ranges and DuckDB took 48, including footer ranges.
No interspan gap fit the 16 KiB allowance. The thin projected footprint did
not qualify for a whole-group fetch. A zero-gap replay with a 512 KiB
per-request cap modeled 65 data requests under full consumption. These
are layout results. A live reader still needs to preserve the first-pull
prefix and prove continuation before filling retained slots. Qualify the
wide refill at fixed projection and memory separately from the q9 target.

The continuation refill reduced total object calls from 290 to 226 on SF1
and from 2,630 to 2,045 on SF10. Median completion time was 16.461 to
14.764 seconds and 158.845 to 140.416 seconds, respectively, over three
alternating pairs per scale. Each scale matched exact results and unique
Parquet coverage. Response bytes held at 20,553,194 on SF1 and
231,939,706 on SF10. The six-column LIMIT retained its exact object
request sequence. The tests qualified signed range cancellation, retry,
and the existing retained-window cap. This experiment used an opt-in server build.
[Matched qualification receipt](fixtures/parquet-budgeted-continuation.json)

### Touching columns in a later file

**2026-12-13 amendment.** [Bulk](02e-read-window-policy.md#explicit-bulk-consumption-2026-12-13)
can use these runs on the first demanded file. For any eligible touching run,
intersect its validated span with the data prefix of this open's footer tail.
Only bytes inside that run survive admission. Fetch its missing prefix once,
or skip the GET when fully covered. Charge the entire run to the existing
window budget. A queued tail occupies its original footer slot until parsing.
Never take bytes from a different open, bridge gaps or retain unrelated
payloads. A cold default first pull still gets the exact footer.

The initial batch of a wide scan already reads prefixes of the projected
chunks. Joining their full spans after that batch can download the prefixes
again. Qualify the exact merge at the opening of a later requested file,
after the Rust reader read rows of an earlier file and observed its EOF.
The reader's own conditions, its deletes and PostgreSQL residual filters can
discard all of those rows: a scan that went through a whole file without a
match needs the next one. An abandoned file or one without rows supplies no
continuation. *(Superseded 2026-12-24: a file whose rows the reader dropped
supplied none, so a condition the reader knew cost more requests than one it
did not.)* Rewind
creates a fresh admission state. This does not authorize data reads on
speculative footer lookahead.

The PostgreSQL defaults are `lakehouse.read_window_growth=budgeted` and
`lakehouse.read_coalescing=on`. On any later requested file (`continued_file`,
after an earlier file gave rows up to its EOF), the reader also promotes its
`WindowBudget` immediately at open (eliminating the cold Batch-0 ramp-up while
keeping file 1's `LIMIT 1` prefix unchanged) and, when `skip_file_head`
provides a declared length `>= 128 KiB`, reads the last `16 KiB` in one
speculative suffix GET (fetching only the missing non-overlapping prefix if
metadata exceeds 16 KiB). On single-group scans without deletes, with or
without reader predicates, which run on decoded batches (so a scan with one
can fetch more bytes in fewer requests, as one without always could), both narrow
(`1..=4` leaves) and wide (`5..=64` leaves) projections enable full-slot
`fill_on_continued_miss` refills, and a later requested file can merge
contiguous runs of two or more touching projected chunks (up to 2 MiB per run)
before the validated footer. Charge each run's exact length to the existing
4 MiB per-file budget and reserve at least 256 KiB per unpaired ordinary slot.
Six leaves still admit at most 3 MiB of retained window payload. The reader
retains exact-sized allocations. Transient response buffers and decode memory
have separate lifetimes and resource requirements.

A decoder demand in an admitted pair triggers one signed fetch. Header
and page consumers copy their requested bytes from the retained allocation.
A gap, legacy index-page offset, unproved footer or oversized pair keeps the
ordinary path. The reader uses one I/O permit and keeps the first-file
ordinary prefix. An early close inside a later file can leave part of an
admitted pair unused. Setting `lakehouse.read_coalescing=off` disables
later-file pairs and switch-driven zero-gap admission. The gap policy can
still admit continued groups. Configured whole-group or parallel
small-range modes can also batch ranges. To restore the old ordinary reader settings, set coalescing and
window growth to `off`, `lakehouse.parquet_range_gap_bytes=0`,
`lakehouse.parquet_whole_group_threshold_bps=10000`, and
`lakehouse.parallel_small_ranges=off`.

The signed red fixture issues a touching pair once, holds its response,
cancels, and checks the exact pair plan and rows on retry. Its unprojected
column separates the next pair. In pinned full scans compare against the
existing wide refill at width one and reconcile the first LIMIT trace,
typed result bag, actual requests, response bytes and exact per-object
Parquet byte coverage. Wider I/O waves are a separate qualification.

Three serial pairs per scale used the previously qualified refill as their
control. SF1 object calls were 226 to 164 and response bytes were
20,553,194 to 20,539,905. SF10 object calls were 2,045 to 2,037 and
response bytes were 231,939,706 to 231,937,721. Exact aggregate results,
unique Parquet coverage and the first-file LIMIT request sequence matched.
The median elapsed seconds were 14.483 to 14.383 on SF1 and 139.964 to
145.026 on SF10. This does not qualify a latency improvement at either
scale.

A separate first-422,805-row SF1 control stopped just inside the second
file. It matched the aggregate and opened the same two files. Coalescing
sent six fewer requests and returned 766,464 additional bytes against
the earlier refill-only control. These measurements qualified the 1 MiB
opt-in build.
[Full-scan and early-close receipts](fixtures/parquet-touching-chunks.json)

On the pinned SF10 layout, 72 of 73 touching item/customer chunk pairs
exceed 1 MiB. Their median combined span is 1,347,333 bytes. A 2 MiB cap
lets more of those pairs compete without splitting a touching span into
multiple requests. The decoder demand and retained-budget rules still
determine whether each pair is used.

#### Built-in 2 MiB default qualification

The release module rebased onto `c730f521514` was rebuilt after the
retained-allocation fix. On ds3, the PostgreSQL 20devel fork and extension
1.30 read the same Lakekeeper and Garage `store_sales` pins in three
alternating pairs per scale. The 1 MiB control explicitly enabled
coalescing and `budgeted` growth. The candidate used its loaded defaults.
All runs used `work_mem=4MB`, no data cache, no parallel workers or
transport pool, one file-open permit, zero gap and whole groups disabled.

| Scale | Signed range GETs, 1 → 2 MiB | Total GET + HEAD | Object response bytes | Median seconds (observed range) | Estimated S3 request cost per 1,000 |
|---|---:|---:|---:|---|---:|
| SF1 | 153 → 153 | 164 → 164 | 20,539,905 → 20,539,905 | 13.948 (13.833–14.198) → 13.980 (13.932–14.349) | $0.0656 → $0.0656 |
| SF10 | 1,962 → 1,326 | 2,037 → 1,401 | 231,937,721 → 231,800,705 | 143.237 (139.789–143.492) → 140.716 (140.651–141.224) | $0.8148 → $0.5604 |

The six-column aggregates matched the prior typed result digests. The
signed recorder saw the same unique Parquet ranges for each file and
zero whole Parquet GETs. Only the manifest and manifest list were fetched
whole. The first-row `LIMIT` retained the exact object request sequence,
with 24 calls and 955,837 bytes on SF1 and 23 calls and 1,346,224 bytes on
SF10. Three samples per arm establish repeatability of request counts. The
runtime ranges overlapped.

One measured early stop per arm limited the scan to the first row of the
second file. SF1 held 46 requests and 4,627,117 response bytes. SF10 used
51 → 45 requests with 4,978,142 → 5,963,553 response bytes and 2.385 →
2.552 seconds. Each pair matched the result and opened the same two files.
The extra SF10 bytes came from projected chunks. The estimate uses
$0.0004 per 1,000 GETs and HEADs. Paid transfer, compute and catalog
charges are separate. [AWS S3 pricing](https://aws.amazon.com/s3/pricing/)

The old-default SF1 diagnostic took 31.894 seconds, 1,278 requests and
22,181,347 response bytes in one execution. The old-default SF10 sample
reached its 180-second cap after 7,281 observed requests and 142,900,222
response bytes. Those SF10 figures measure the completed prefix. The same
module served the 1 MiB opt-in control and the old-default diagnostic. [Rebuilt module, exact pins,
per-trial counts and digests](fixtures/parquet-prefetch-default.json)

The first-batch footer guard was added after the paired qualification.
The rebuilt module replayed one SF1 wide scan, one SF10 wide scan and
one SF10 cutoff, each with its first-row control. Their typed results and
ordered signed object requests matched the earlier 2 MiB execution
exactly, including response bytes. Full-scan latency in the guard replay
was 14.387 seconds on SF1 and 144.025 seconds on SF10. The 312-test Rust
suite and all 13 native SQL regression groups passed with the guard.

**Produces.** Wire receipt, exact trace and a bounded host policy. A
candidate must preserve coverage and avoid whole-object data downloads.
Measure bandwidth on early close separately from the full scan.

## R3. Explain the latency remaining after request reduction

**Owner and files.** Qualification. Use `read_profile.rs`,
`lakehouse_sql.c`, the existing serial SQL harness and the HTTP
recorder. Keep measurement-only bindings out of the installed SQL API.

1. Measure q9 with the same pins and rebuilt module in both arms.
   Reset phase totals immediately before each query. Record catalog,
   task open, SDK header/body waits, native batch, slot fill, total SQL
   time and temp bytes. Capture first-row latency on a separate simple
   scan. Record the backend and effective `work_mem`.
2. Attribute inclusive timers without summing overlapping intervals.
   Compare an oracle-checked DuckDB execution on the same data and
   labeled thread count when the local comparison environment is
   available. Keep the single-thread comparator separate from
   multi-thread DuckDB and the PostgreSQL burst experiment.
3. Recommend one R4 work package based on the largest remaining
   measured phase. Per-GET waiting points to bounded read concurrency.
   A batch/slot cost points to typed batch materialization. A sort or
   join spill points to the independent planner and spill experiment.

**Produces.** Phase receipt and a single next-work decision.
**Stop.** A read-count reduction alone does not establish which phase
now dominates or justify a planner rewrite.

## R4. Measure PostgreSQL slot materialization

**Owner and boundary.** The FDW executor owner controls tuple materialization
in `fdw_exec.c` and `batch_fill.c`. The qualifier owns SQL, pins, wire
counts and the row oracle. Use serial published stock FDW scans first.
The existing Arrow batch ABI supplies values and live indices.

1. Establish two controls before changing the executor. Bind the phase
   diagnostic only in a disposable build. Check that a plain LIMIT 1
   reports one slot and the guarded q9 reports 28,800,992. In stock
   PG19 the slot-counter flush at EndForeignScan is fork-guarded; enable
   it in the diagnostic build before using slot timing. Record the
   profiling mode and run an unprofiled timing pair for observer cost.
2. Write a failing, allocation-oriented test for a narrow typed scan
   currently forming a heap tuple for every row. Record tuples formed
   and rows returned. First prototype populating a scan slot directly
   for admitted base SELECTs. Respect the executor's slot operations
   and per-tuple lifetime. Demonstrate that a consumer which saves a
   tuple across batch reuse gets an independent copy.
3. Retain the heap path for unproved shapes. Exercise NULL, large
   by-reference values, fallback type input, dropped columns, hidden
   delete keys, qualified predicates, whole-row and system-column
   requests. Test a cursor across suspension, rescan and cancellation.
   Verify stock and fork rows, multiplicities, permissions and digest.
4. Keep storage and planner settings fixed. The proposed go/no-go gate
   is smaller per-row slot work and a lower three-sample q9 median, with
   995 ranged requests, the same byte totals, no added spill and no
   regression in the q1 and LIMIT controls. A failed slot or lifetime
   test keeps the heap path. Repeat at the approved provider and scale
   before changing defaults. Profile batch decode separately if the
   measured saving is too small to justify the extra executor path.

No managed-cut admission follows from the FDW receipt. Cross-execution
reuse retains its separate [provider and revocation gates](../21-cache-performance-plan.md#6-slice-d-step-3-cross-execution-reuse--p0-redesign-from-review).

## R5. Prune with a complete join-key bound

The host owns relational legality, the execution dependency and whole-plan
cost. Implement physical estimates, build-key reduction, exclusion tests and
range selection once in `pgdatalake-core`. A sealed domain is an optional
input to the admitted scan. The matched q35 experiment used literal bounds.
[Physical tile selection and host inputs](02d-embedded-published-reader.md#physical-tile-selection) ·
[Measured q35 case](../21-cache-performance-plan.md#q35-wire-and-operator-comparison-with-duckdb)

### Original-position receipt

The kernel can prune flat Parquet groups on delete-bearing files while retaining
their original row positions. The single-middle-group regression starts at row
1,024. The discontiguous control uses three groups of 257 rows, two projected
integer columns, three position-delete entries and three vector entries. The full
and pruned arms apply the same residual and return the same 510 value/position
tuples. The loopback range recorder measured only data GETs after the footer.

| Coverage | Data GETs | Response bytes |
|---|---:|---:|
| All three groups | 6 | 14,352 |
| Groups 0 and 2 | 4 | 9,568 |

The scoped SQL fixture puts the only `score = 30` row at position 1 in the
second file. PostgreSQL 19.0 examined three groups and pruned two at each of
two pins. The parent returned `[30]` and the child with a deletion vector
returned `[]`. Trino 484 reproduced both results on the same pins.
The Rust wire receipt and the SQL cross-engine receipt measure different
fixtures. Neither establishes an SF1/SF10 latency or billing delta.

The current TPC-DS pins in two Lakekeeper test catalogs report zero delete
files on every inspected table. The local catalog covered 22 SF1 and 26
SF10 tables. The LAN catalog covered 24 SF1 and 26 SF10 tables.
Local `catalog_sales` has one group per file across all six SF1 and 55 SF10
files. Those pins exercise pruning across files. Use a separate delete-bearing,
multi-group fixture to qualify the new ordinal path at scale. The [join planning
receipt](08e-iceberg-join-tiles.md#file-pruning-on-single-group-files) measures the
existing hash adapter and an ordinary merge plan on these local pins.

For workload qualification, select admitted delete-bearing files with multiple
groups at both scales. Record paths by opaque fixture ID, pin, exact result bag,
original positions in the reference fixture, groups considered and retained,
whole-query GET/HEAD/LIST attempts, response bytes, and repeated first-row and
completion latency. Include a full-coverage predicate as a control. Compare
range policies only at equal surviving coverage. Managed overlays with local
deletes need a separate same-cut identity and multiplicity comparison.

### Implementation gates in dependency order

1. **Prove pruning in the kernel.** Use a Rust test producer for a strict
   integer inner equijoin. Put the only matching high key in the last build
   partition. Exercise duplicates, NULLs, empty partitions, out-of-order
   completion, early close, unknown statistics and changed parameters.
   Compare the result bag against an exhaustive scan. Every surviving task
   appears once per scan. Choose ordinary coverage when the host lacks a
   complete producer. Once the host commits to the [partitioned build
   protocol](02d-embedded-published-reader.md#physical-tile-selection), missing
   or repeated completions and late producer failures abort preparation.
   When a file-level predicate reaches the Parquet cursor, use its
   original-position contract for position deletes and deletion vectors. Any
   host path exposing tuple identities still needs its own admission and tests.
2. **Deliver a real build dependency.** Start with one backend on the stock
   and fork FDW. During a deliberately delayed build, observe zero probe
   data-file opens. Check EXPLAIN, LIMIT 0/1, cursor suspension, rescan with
   new parameters, permission denial, security barriers and prepared execution
   under a new role or snapshot. Give two aliases different build filters
   at the same pin and check each against its own result bag. Qualify the
   fork's managed cut separately with an overlay-only build key and duplicate
   matches across probe base and overlay. Pair ordinary and dynamically bounded plans with the literal-bound
   13-of-145 SF1 control. Measure incremental build time, wait, spill, first
   row, completion, groups, wire counts, bytes and memory. Keep full-coverage
   q9, a broad domain and an unclustered fixture as negative controls.
3. **Batch the surviving reads.** A single surviving original group can now use the
   first-batch coalescer in a multi-group file. It validates the projected
   ranges against the file index and the push decoder's demand for that
   group. Caps remain 1,024 rows and 64 KiB. The sparse parallel variant
   admits up to four ranges. Larger or multiple survivors use the ordinary
   bounded reader. Generalizing this requires a new byte-coverage receipt. Match *which* groups the decoder selects per
   scan. Begin with touching demanded ranges in one surviving group of one
   scoped immutable object. Admit a gap only within an authorized extent and
   explicit excess-byte, union-size and total in-flight limits. Never bridge
   a rejected group. Use one read-ahead owner and charge concurrent windows
   to one budget. Vary gap, width and concurrency on loopback and with added
   delay. Trace signed byte intervals, overlaps, unused bytes and groups
   touched on the wire. Exercise short reads, cancellation and early
   close. [Current coalescer](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/coalescing.rs) ·
   [Reader guard](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
4. **Isolate decode and host costs.** Hold pins, projection, selected group
   identities and the wire range trace fixed. Compare first batch, finish,
   slot count, decode time and peak bytes. Replay the same pinned coverage
   and visibility fixture through the owned Arrow interface when qualifying
   ProximaDB and Python. Exercise backpressure, cancellation and retaining
   an earlier batch. Each adapter needs its own pinned integration run.

Use PostgreSQL's typed result and multiplicity as the PG control. Compare
DuckDB cost or latency only on matching results at the same pins. Promote
pruning after shaped SF1 and SF10 runs return identical results with lower
completion time, fewer requests and the same or lower bytes on the selective
case. Report startup and overhead on negative controls. Evaluate range
policies separately under the caller's byte and latency budgets. Record
policy version, eligible and chosen variants, decline reason and requested
and granted concurrency under the telemetry policy. Keep key values and
object identities out of user-facing optimization diagnostics.

## Superseded

2026-12-17 · R1 step 4 used five alternating pairs per query, and the range-delivery and slot-work gates compared five-pair medians. RULES §10 now caps a run at three timed samples per arm.

On 2026-12-04 the physical-range contract that admitted only touching
projected chunks was narrowed to the existing small first-batch coalescer.
The opt-in continued-group action can read a bounded gap or a dense group
span after the ordinary first batch. Its independently proved decoder
demand, validated footer boundary, and strict byte budgets make this
extension testable with the original defaults. The earlier four-slot
memory description remains the narrow-window configuration. The budgeted
mode and whole-group path use the limits in the fixed contracts above.

On 2026-12-04, the PostgreSQL default-on 2 MiB policy superseded the
opt-in 1 MiB later-file pair policy. Exact retained range charge and the
surviving-slot reserve keep the previous per-file payload budget. The
SF10 full scan reduced signed requests at the same byte coverage.
Expanded pairs can transfer additional projected bytes in a partial scan.

## Estimating surviving ranges

After pruning, a shadow caller can price a known group selection from a
previous complete pass whose physical projection and request boundaries
match the reader. This adds each retained group's GETs and bytes to one
footer cost. Calibration and shared metadata have separate charges. The
SF1/SF10 controls qualify group-local reads on both PostgreSQL paths and
identify a managed-cut projection opportunity. Wider or concurrent unions
need their own qualification before a planner can price them this way.
[Forecast contract and scale receipts](08f-shadow-estimates.md#projected-ranges-after-row-group-pruning)
