# Lakehouse progress and release gates

## Grouped membership on managed tables

2027-01-01 · `lakehouse.grouped_membership`, `auto` by default, now rewrites
the repeated self-join for [managed tables](19-query-shape-taxonomy-and-cost-model.md#managed-membership)
as for foreign ones. Answers hold over rows of the own transaction, cached
plans and a publication between two scans, on the fork and on PostgreSQL 19.
No latency was measured.

## Rows a distinct-value test needs

2027-01-01 · `lakehouse.membership_reduction`, on by default, drops rows that
`GROUP BY k HAVING count(DISTINCT v) > 1` does not need before PostgreSQL
converts them. Managed and foreign tables share
[one path](modules/06r-scan-predicates.md#rows-a-distinct-value-test-needs).
A query on warm foreign tables took 67 to 93 percent less time where rows can be
left out, and up to about 2 percent more where none can. Parallel workers do the
same, [if the leader proved the plan](modules/06r-scan-predicates.md#leaving-out-rows-in-workers).

## Support record for scan units

2027-01-01 · A build and a release now use one
[record](modules/06h-lake-io-frame.md#support-record-v1) to say which scan
unit versions they support, and a host compares both. The list of this
build is empty. The [kit](modules/reader-conformance.md) carries 23
portable JSON inputs. Execution and release manifests remain open.

## Portable F2 table and F5 and F6 evidence

2026-12-31 · The [kit](modules/reader-conformance.md) carries 22 portable
JSON inputs. The new one holds the F2 table and two units that Python
wrote and the Rust test hosts replay. [F5 and F6](modules/06h-lake-io-frame.md#f5-evidence-by-clause)
list their evidence by clause. Runs on real hosts remain open.

## Parallel snapshot and F2 evidence

2026-12-31 · [F2 evidence](modules/06h-lake-io-frame.md#f2-evidence-by-clause)
is listed by clause. PostgreSQL workers keep the leader's snapshot when
the catalog moves during a statement. Two synthetic hosts read the same
units. Real executors remain open. *(2027-01-01: the [Arrow host
contract](modules/06o-grouped-controls.md#host-contract) was open too. It is
built, see above.)*

## Portable Reader cases and producer credit

2026-12-31 · The [kit](modules/reader-conformance.md) carries 21
portable JSON inputs. New checks cover exact profile and version
pairs, the F1 delivery oracle and F2 retry order. Actual cross-major
delivery, runtime announcements and execution across hosts remain
open. The [membership test](modules/06o-grouped-controls.md#producer-selection-before-conversion)
holds physical index credit separately from reducer scratch.

## Reader and adapter membership controls

2026-12-31 · The [two PostgreSQL adapters](modules/06o-grouped-controls.md#pinned-postgresql-controls)
agree on the ordered fixture. Separate Reader tests check witness
positions before typed conversion and five-table standalone Parquet
results. Managed automatic grouping stays in observation.

## SIMD for ordered membership

2026-12-31 · [Packed comparisons](modules/06o-grouped-controls.md#simd-for-ordered-membership)
target the ordered path in the Reader test build. The original adaptive
algorithm remains the control. No host serves the experiment.

All [144 timed results](modules/06o-grouped-controls.md#simd-synthetic-result)
matched the oracle. On clustered 8,192-row batches the SIMD candidate
took 17.43% less median time than the adaptive control. This includes
final grouping in Rust. Host conversion and spill remain unmeasured.

## Adaptive Arrow membership

2026-12-31 · The [Reader experiment](modules/06o-grouped-controls.md#adaptive-arrow-membership)
can skip the per-row hash. The original reducer remains a control.
Both require a host proof of positive membership. Neither serves queries.

The [three-arm result](modules/06o-grouped-controls.md#adaptive-synthetic-result)
covers eight synthetic shapes. All 72 samples matched the oracle.
Four shapes benefited from reduction. The [adapter check](modules/06o-grouped-controls.md#adapter-batch-check)
covers the Rust batch boundary. Live executor shadow, conversion costs
and spill measurements remain open.

## Catalog-current membership

2026-12-31 · [PostgreSQL membership](modules/06o-grouped-controls.md#catalog-current-foreign-membership)
can group a single current foreign producer on the fork and loaded stock
FDW. Costing and visibility stay in PostgreSQL. Managed execution and
the wider selector remain gated.

The [shared Arrow reduction](modules/06o-grouped-controls.md#proposed-arrow-reduction-for-positive-membership)
now runs in the Anvai Lake I/O test build only. Direct Parquet and
delete-filtered Arrow batches exercise the same reducer. Today's
PostgreSQL executor still groups the rows. A shared fixture checks keys
and outer identities on the fork and loaded stock FDW.
The [ignored comparison](modules/06o-grouped-controls.md#manual-arrow-membership-comparison)
includes final grouping and requires a separate timing grant.
[First timings](modules/06o-grouped-controls.md#first-synthetic-result)
favored the clustered input alone. No serving change.

## Direct Parquet membership regression

2026-12-31 · The [file regression](modules/02f-file-reader-dispatch.md#current-read-support)
now checks membership and outer row identities for bare and field-ID
Parquet in CI. No new file profile or serving adapter is enabled.

## Isolated range lifetimes

**2027-01-02 UTC · C2ae regression proposal.** After
[#964](https://github.com/anvai-labs/pgdatalake/pull/964) the
[untimed check](modules/21d-payload-tests.md#a9-bounded-regression-proposal)
replays 36 fresh model visits and separately tests synthetic pairs.
The tests caught a repeated third order and tied event marks. Both
Rust profiles preserve the original private preflight. The
[exit inventory](modules/06o-portable-advice.md#c2-exit-checks)
tracks A1–A9 and R1–R6 individually. No accepted numeric bounds,
measurement, C3 shadow or serving changes.

**2027-01-02 UTC · C2ae untimed preflight.** Following
[#962](https://github.com/anvai-labs/pgdatalake/pull/962), four
[A9 controls](modules/21d-payload-tests.md#a9-independent-reader-controls)
compare private operations, conditional GETs and internal status
with group data absent, matching, unrelated and evicted. A common
ledger retains release history even after admission recovers.
The [tracker](modules/06o-portable-advice.md#cache-delivery-tracker)
keeps timing qualification, C3 and serving on hold.

**2027-01-02 UTC · C2ad follow-up.** After [#949](https://github.com/anvai-labs/pgdatalake/pull/949),
four [interruption tests](modules/21d-payload-tests.md#domain-interruptions-and-queue-progress)
cover clean restart in both directions, progress with one owner paused
and private work during cancellation, expiry or roster replacement.
The socket tests and enrollment model remain separate. [A9](modules/06o-portable-advice.md#c2-exit-checks)
is open. Timing, C3 and serving remain on hold.

**2027-01-01 · C2ac and C2ad, test only.** Following
[#946](https://github.com/anvai-labs/pgdatalake/pull/946) and
[#948](https://github.com/anvai-labs/pgdatalake/pull/948), the Linux
fixture [budgets two socket owners](modules/21e-cache-sizing.md#fixed-domain-budgets).
At fixed private credit, group pressure and release preserve private
offers, whole-batch overflow and conditional GETs in the
[replays](modules/21d-payload-tests.md#remaining-cache-checks).
No new timing, serving, settings or adapter change. A9 remains open.
See the [delivery tracker](modules/06o-portable-advice.md#cache-delivery-tracker)
and [forecast](12-roadmap.md#cache-delivery-forecast) for the C2ae hold
and subsequent decisions.

### Earlier isolated controls

2026-12-30 · [C1b through C2c](modules/06o-portable-advice.md#order-of-work-and-stop-conditions)
exercise a flat byte oracle, separate admission receipts and
[exact RAM links](modules/21c-range-payloads.md#isolated-ram-ownership)
in the Anvai Lake I/O test build. Two independently supplied responses
can retain one equal backing with distinct logical debits. Keep the
[remaining tests](modules/21d-payload-tests.md#linked-ram-controls)
and [real capacity work](modules/21e-cache-sizing.md#isolated-receipt-evidence)
open. No policy, live lookup, grant, release or adapter change.

**C2d · 2026-12-30.** The [isolated owner](modules/21c-range-payloads.md#expiry-and-copy-ownership)
checks synthetic grant deadlines at publication and handoff, funds
fragmented copies and retries delayed releases. The
[host table replay](modules/21d-payload-tests.md#host-table-replay)
uses one process. Live aggregate admission, crash recovery and
adapter qualification remain open.

**C2e · 2026-12-30.** The [Reader test owner](modules/21c-range-payloads.md#admission-through-host-records)
now reserves through paired host tables before allocating gap bytes
or copy vectors. A separate [receiver trace](modules/21d-payload-tests.md#receiver-handoff)
rejects duplicate handoff after reattachment and keeps a paused
generation funded on PID reuse. These controls leave serving and
operator settings unchanged. Aggregate costs and live IPC remain open.

**C2f · 2026-12-30.** [Concurrent retirement](modules/21c-range-payloads.md#process-loss-and-pinned-allocations)
now checks two paused copies and an unpublished comparison. Count
[wrapper layouts and held allocations](modules/21e-cache-sizing.md#capacity-through-eviction)
through final release. Separate [Linux socket tests](modules/21d-payload-tests.md#linux-owner-and-peer-exit)
verify that the next epoch removes only the exited generation's
charges. No aliasing on the socket, service change or permission
inference. Remaining [C2 gates](modules/06o-portable-advice.md#order-of-work-and-stop-conditions)
still precede PostgreSQL shadow work.

**C2g · 2026-12-30.** The isolated Reader tests
[missing grants, reissue and cancellation](modules/21c-range-payloads.md#admission-and-cancellation-in-flight).
Separate [Linux interruptions](modules/21d-payload-tests.md#in-flight-owner-loss-and-upload-interruption)
check partial uploads, lost replies and replay across a ledger commit.
The existing socket still serves partitioned bytes. Live authorization,
shared-memory recovery and PostgreSQL shadow work remain open.

**C2h · 2026-12-30.** The isolated Reader checks
[issued handles and cancellation races](modules/21c-range-payloads.md#issued-file-handles-and-terminal-decisions).
[Linux owner processes](modules/21d-payload-tests.md#one-mapping-across-owner-processes)
reuse a sealed memory file across interruption. Keep the standard
tree after [comparing ordered operations](modules/21e-cache-sizing.md#choosing-an-extent-index)
with a fixed vector. Occupied layouts are a lower bound. No change
to serving, operator settings, SQL or adapter qualification.

**C2i · 2026-12-31.** [Per-lease traces](modules/21c-range-payloads.md#requests-per-issued-handle)
preserve each reader's cold requests even when identical payloads
share storage. [Repeated recovery](modules/21d-payload-tests.md#interruption-during-takeover)
resumes only the outstanding cleanup after a second owner exits.
[Requested heap bytes](modules/21e-cache-sizing.md#requested-heap-bytes)
depend on index shape and ledger history. A zero balance can still
leave capacity allocated. C2 stays open for bounded admission,
live authorization and privacy controls. No serving or setting change.

**C2j · 2026-12-31.** The [tree trace](modules/21e-cache-sizing.md#growth-between-steady-states)
shows different node footprints for identical restored keys.
[Replacement and recovery tests](modules/21d-payload-tests.md#capacity-during-replacement-and-recovery)
fund both vector buffers through replacement and hold private host
credit through shrink. Host allowances are test inputs. Bounding
actual growth before allocation remains open. No change to serving,
defaults, the shared Arrow boundary or consumer qualification.

**C2k · 2026-12-31.** The isolated Reader checks
[one funded record vector](modules/21e-cache-sizing.md#bounded-record-checks-before-recovery)
against the existing host and [fixed capacity](modules/21e-cache-sizing.md#fixed-capacity-under-the-same-churn)
against the tree. Two [recovery attempts](modules/21d-payload-tests.md#competing-recovery-grants)
compete for the same budget with distinct tables. The read-only scan
and the fixed index have known requested layouts. Full host recovery
and serving index growth remain open. No adapter or operator changes.

**C2l · 2026-12-31.** In Linux Reader tests, one execution grant
covers the [replay indexes and free queue](modules/21e-cache-sizing.md#persistent-lookups-within-one-grant).
[Host comparisons](modules/21d-payload-tests.md#replay-lookup-and-free-slot-controls)
cover interrupted grants, FIFO reuse and reattachment. The external
ledger retains credit until acknowledgement. Production accounting,
liveness reconciliation and live takeover remain open.

**C2m · 2026-12-31.** The Linux Reader tests keep
[booked balances](modules/21e-cache-sizing.md#balances-and-liveness-within-the-lookup-grant)
beside the indexed records and stage confirmed exits in spare queue
space. [Takeover checks](modules/21d-payload-tests.md#takeover-balances-and-probe-failure)
compare three epochs, interrupted probes and overlapping grants.
The external ledger, real process probes and durable publication
remain outside the measured bound. No change to serving or settings.

**C2n · 2026-12-31.** The Linux test ledger uses
[spare queue capacity](modules/21e-cache-sizing.md#confirmation-flags-in-spare-slots)
for confirmations. [Pressure and freeze checks](modules/21d-payload-tests.md#admission-and-recovery-freezes)
compare fresh decisions with the admission ledger. An
[in-process restart](modules/21d-payload-tests.md#publication-interruptions-and-the-next-identifier)
preserves consumed IDs across interrupted grants and releases. Host
retry, IPC and takeover qualification remain open. No serving change.

**C2o · 2026-12-31.** The Linux Reader tests compare
[retry and drain decisions](modules/21e-cache-sizing.md#host-retry-and-drain-capacity)
with the host. The [transfer trace](modules/21d-payload-tests.md#interrupted-transfer-with-a-paused-receiver)
keeps a paused receiver funded across owner replacement. The new
lease [retains the scan pin](modules/21c-range-payloads.md#resuming-a-pinned-scan-after-owner-loss)
and requires independent authorization. Check reserved-key separation
and live IPC before adoption. Serving and operator settings stay
unchanged.

**C2p · 2026-12-31.** A [Linux receiver](modules/21d-payload-tests.md#paused-reply-across-four-linux-owners)
holds its funded response across two lost replies. A fourth owner
rechecks replacement credit. The [admission model](modules/21e-cache-sizing.md#ordinary-keys-and-drain-replay-after-restart)
refuses ambiguous recovered drains. In the [issued lease tests](modules/21c-range-payloads.md#refusal-during-resume-and-handoff),
verified reads survive optional retention refusal, while cancellation
and revocation stop a waiting delivery. The [C2 exit checks](modules/06o-portable-advice.md#c2-exit-checks)
keep live registration, provider parity, aggregate pressure and privacy
open. No serving or operator change.

**C2q · 2026-12-31.** Separate tests check
[Linux peer identity](modules/21d-payload-tests.md#peer-lifetime-and-a-single-registration),
[conditional requests](modules/21d-payload-tests.md#conditional-http-requests-with-independent-grants),
[competing publishers](modules/21c-range-payloads.md#independent-requests-and-simultaneous-publication)
and a [bounded sweep](modules/21e-cache-sizing.md#evicting-against-both-deficits).
The [remaining Reader checks](modules/06o-portable-advice.md#c2-exit-checks)
include connecting these controls, total capacity and observable
privacy. No serving or operator changes.

**C2r · 2026-12-31.** The Linux [handoff](modules/21d-payload-tests.md#checking-a-paused-send)
checks cancellation before sending. [Nine readers](modules/21d-payload-tests.md#nine-independent-http-readers)
transfer the same bytes across retention modes. A [combined heap sample](modules/21e-cache-sizing.md#both-indexes-during-reattachment)
includes recovery. [Drain settlement](modules/21e-cache-sizing.md#settling-a-drain-without-the-grant-reply)
needs evidence absent from the current protocol. See the [open checks](modules/06o-portable-advice.md#c2-exit-checks).
No serving or operator changes.

**C2s · 2026-12-31.** A [linked send](modules/21d-payload-tests.md#linked-delivery-across-process-loss)
now exercises real process loss and a [truncated probe](modules/21d-payload-tests.md#a-conditional-response-cut-short)
in the test build. The [release model](modules/21e-cache-sizing.md#losing-the-release-reply-too)
waits for confirmation. [Overlapping recovery and delivery](modules/21e-cache-sizing.md#a-copy-during-concurrent-recovery)
produce matching decisions but different internal allocation counts.
[Qualification remains open](modules/06o-portable-advice.md#c2-exit-checks).
No serving or operator changes.

**C2t · 2026-12-31.** [Mapping and bypass controls](modules/21d-payload-tests.md#reader-routes-and-bypass)
preserve independent fills. [Stalled bodies](modules/21d-payload-tests.md#a-stalled-conditional-body)
fail without supplying data or proof. [Concurrent allocations](modules/21e-cache-sizing.md#reconciling-the-two-thread-peaks)
exceed the logical copy debit. [Physical free space](modules/21c-range-payloads.md#status-and-remaining-capacity)
would reveal a match. Preserve logical limits and keep ambiguous
refunds charged. [Timing remains open](modules/06o-portable-advice.md#c2-exit-checks).
No serving, protocol, adapter or setting changes.

**C2u · 2026-12-31.** The [paired dry run](modules/21d-payload-tests.md#paired-visibility-dry-run)
checks denied, cold and warm requests with matching, unrelated, absent
and evicted peers. [Diagnostic bounds](modules/21d-payload-tests.md#diagnostic-bounds)
keep incomplete or invalid samples inconclusive. Only the ignored
[manual pilot](modules/21d-payload-tests.md#manual-pilot) uses elapsed time.
[Timing privacy and host qualification](modules/06o-portable-advice.md#c2-exit-checks)
remain open. No serving or operator changes.

**C2v · 2026-12-31.** A [cold match](modules/21d-payload-tests.md#cold-comparison-and-settlement)
still compares bytes at zero fanout. A
[warm hit](modules/21d-payload-tests.md#warm-copy-at-equal-occupancy)
keeps the reader's own payload wrapper and copy charge when physical
occupancy is equalized. These untimed checks leave
[A9 and C3](modules/06o-portable-advice.md#c2-exit-checks) open.
No serving, protocol or settings changes.

**C2w · 2027-01-01.** [Operation traces](modules/21d-payload-tests.md#operation-traces-by-request)
separate candidate probes, body comparisons and backing swaps. Denied
and warm requests emit none of those events. These untimed descriptions
leave [A9 and C3](modules/06o-portable-advice.md#c2-exit-checks) open.
No serving, protocol, settings or timing-run changes.

**C2x · 2027-01-01.** The owner-directed [mechanism diagnostic](modules/21d-payload-tests.md#c2x-diagnostic-result)
completed with 39 observations and seven comparisons. Cold comparison
and installation are Outside, context and denied controls also flag,
and warm copy is Within. Active work was recorded and no privacy or
linking approval follows. No retry, serving, protocol or settings change.

**C2y · 2027-01-01.** The [test owner](modules/21d-payload-tests.md#bounded-fanout-check)
stops counting attached references once the link decision is certain.
Authorization, byte comparison and synchronous settlement stay intact.
These are untimed work bounds. [A9 and C3](modules/06o-portable-advice.md#c2-exit-checks)
remain open. No serving or settings change.

**C2z · 2027-01-01.** The [synthetic host](modules/21c-range-payloads.md#one-trusted-occupancy-group)
requires explicit enrollment in one group that accepts mutual occupancy
visibility. An [authorized outsider](modules/21d-payload-tests.md#occupancy-enrollment-controls)
gets no group handle. Closing the group fences pending work.
[A9 and C3](modules/06o-portable-advice.md#c2-exit-checks) remain open.
No serving, settings, adapter or timing change.

**C2aa · 2027-01-01.** The [fixed-budget replay](modules/21c-range-payloads.md#independent-demand-under-group-pressure)
keeps one independent reader's grants and cache separate during group
pressure and closure. A [loopback control](modules/21d-payload-tests.md#private-pressure-controls)
checks conditional requests, failures and eviction order.
[A9 and C3](modules/06o-portable-advice.md#c2-exit-checks) remain open.
No serving, adapter, settings or timing change.

**C2ab · 2027-01-01.** At fixed requester demand, a common owner
ledger changes [prefix and exact admission](modules/21c-range-payloads.md#pressure-across-separate-retention-pools).
The [Linux controls](modules/21d-payload-tests.md#partitioned-pressure-controls)
separate resident reclamation from a held private grant. Matching and
unrelated content give the same outcome within each pressure class.
[A9 and C3](modules/06o-portable-advice.md#c2-exit-checks) remain open.
No serving or timing change.

## Shared range accounting

2026-12-30 · [C2a](modules/21c-range-payloads.md#c2a--pricing-a-scoped-fill)
uses one gap calculation in the Anvai Lake I/O Reader for funding and
publication. The [owner checks](modules/21d-payload-tests.md#c2a-partitioned-owner-cases)
reproduce and guard an overflow at the last representable end offset.
The owner still retains files independently. No new sharing domain,
provider behavior, wrapper adoption or configuration change.

## Shared immutable range proposal

2026-12-30 · [C0 design](modules/21c-range-payloads.md) separates
the bytes retained after two authorized fills from a change that could
avoid the second transfer. [C1](modules/06o-portable-advice.md#shared-range-payloads)
has a [test-only model](modules/fixtures/range-payloads/README.md).
It exercises one interval per scope with synthetic grants and compares
independent and linked retention. Owner and adapter gates remain open.
The [capacity audit](modules/21e-cache-sizing.md) traces duplicate
metadata and resize constraints. Five offline cases check headroom
and proposed demand shares. The [file opener design](modules/21c-range-payloads.md#decide-access-at-open-reuse-the-pin-on-reads)
separates SQL and object checks from range lookup. The
[consumer matrix](modules/21c-range-payloads.md#one-implementation-in-anvai-lake-io)
distinguishes shared Reader changes from adoption by each host.
Existing per-mapping cold starts, owner
routing, accounting and release criteria continue to apply.

## PostgreSQL membership observation

2026-12-30 · [Pinned foreign and managed inputs](modules/06o-grouped-controls.md#pinned-membership-in-shadow)
now share the PostgreSQL shape checks and producer cost comparison in
shadow. The fork fixture checks mixed queries and unchanged serving
plans. *(2027-01-01: managed inputs are [served](#grouped-membership-on-managed-tables).)*

## Capture-bound row security

[03c requirements and qualification](modules/03c-managed-rls.md) · 2026-12-29.
Update this table with each accepted fixture or scope change. Record
the tested revision and the evidence before closing a phase.

| Phase | Depends on | State | Exit |
| --- | --- | --- | --- |
| P0 Contract | Managed visibility and capture binding | Reviewed | Review scope, controls, alternatives and heap oracle. |
| P1 Fork opt-in | P0 | Merged, fixture passed | Verify default refusal, both controls, native executor enforcement and counts on the fork. |
| P2 Visibility | P1 | Passed for tested fork shapes | Restricted-role results match heap across staged, mixed and published data and changes of authorization. |
| P3 Operations | P2 | Synthetic recovery and paired canary passed, deployment open | Verify rollback, restart, restore, cost and memory budgets and review deployment boundaries. |
| P4 Rollout decision | P3 and measured need | Local experiments only, rollout deferred | Require [adapter evidence](modules/06o-portable-advice.md#predicate-delivery), cost and recovery results and explicit review of selectivity disclosure. |

[PR #789](https://github.com/anvai-labs/pgdatalake/pull/789) landed as
`6dc394de092e30b274b75879c025e2f7cedebff9`. The merged tree matches
`34fa58e03eaee7165740e4aae48be91050356ab7` from the
[clean review](https://github.com/anvai-labs/pgdatalake/pull/789#pullrequestreview-6551248459)
and [passing PR checks](https://github.com/anvai-labs/pgdatalake/actions/runs/52611128646).
The [post-merge contract smoke](https://github.com/anvai-labs/pgdatalake/actions/runs/52614765036)
passed. P1 covers only the opt-in, direct serial invoker scan and plain
ungrouped aggregate. Both controls still default to off.

[PR #791](https://github.com/anvai-labs/pgdatalake/pull/791) landed as
`973bdf8d4a40bc67cb324dc57027b06886a132f2` with the same tree as
`c1c29eb959cd643268a046e475c02dfcbf0998a3` from the
[clean review](https://github.com/anvai-labs/pgdatalake/pull/791#pullrequestreview-6551633074)
and [passing checks](https://github.com/anvai-labs/pgdatalake/actions/runs/52616584106).
The [publication job](https://github.com/anvai-labs/pgdatalake/actions/runs/52616584106/job/162820230604)
ran the [protected drill](modules/03c-managed-rls.md#publication-drill).
Rows and counts matched the heap at all three held snapshots (0, 1, 2)
after the reply was lost and again after lookup verified the append.
The catalog received one POST. Reused prepared reads returned SQLSTATE
`42501` after SELECT withdrawal and both copies after regrant.
The [post-merge smoke](https://github.com/anvai-labs/pgdatalake/actions/runs/52621444928)
passed.

[PR #794](https://github.com/anvai-labs/pgdatalake/pull/794) landed as
`e4811cc83ad92096ebf21ee898b807741542cb3b` with the same tree as
`3d8c3b376acac856cc5eec15ec26d505081824f5` from the
[clean review](https://github.com/anvai-labs/pgdatalake/pull/794#pullrequestreview-6552311405)
and [passing checks](https://github.com/anvai-labs/pgdatalake/actions/runs/52627603844).
The [reader job](https://github.com/anvai-labs/pgdatalake/actions/runs/52627603844/job/162857736192)
produced 16 [plan records](modules/03c-managed-rls.md#protected-plan-evidence),
including constant denial and invoker changes. The
[publication job](https://github.com/anvai-labs/pgdatalake/actions/runs/52627603844/job/162857736202)
produced 14. Scan cardinalities matched heap-visible counts before
and after lookup (0, 1, 2) and in the new snapshot (2). The
[post-merge smoke](https://github.com/anvai-labs/pgdatalake/actions/runs/52631489438)
passed. P2 covers the tested serial invoker projections and plain counts.
It leaves other query shapes, stock packages and operating limits unqualified.

The 2026-12-29 [fixture](../../src/test/lakehouse/fixtures/managed-rls-check.py)
on the assertion-enabled fork based on `356a22b610c` matched a heap for
published rows, staged rows over an empty snapshot and a mixed cut.
For the mixed cut two invokers saw three and two rows respectively,
including a duplicated value. Cached execution followed policy and
privilege changes. Publication transitions, concurrent snapshots, restore,
performance and stock packages receive no credit from this run.

[PR #798](https://github.com/anvai-labs/pgdatalake/pull/798) landed as
`bb227d927914f8b0ba85369f580de94d671f6ff0` with the same tree as
`5f191915c9db0cef959fbbcdca1e2f2630b2190e` from the
[clean review](https://github.com/anvai-labs/pgdatalake/pull/798#pullrequestreview-6553634027)
and [passing checks](https://github.com/anvai-labs/pgdatalake/actions/runs/52649086127).
The [reader job](https://github.com/anvai-labs/pgdatalake/actions/runs/52649086127/job/162929737185)
verified [clean restart and physical restore](modules/03c-managed-rls.md#restart-and-physical-restore)
with a retained loopback object origin. The policy change reduced three
visible rows to two. The isolated restore brought back the old heap
policy. The fixture explicitly closed managed admission before startup,
reapplied current policy and recovered the same two authorized rows.
All six successful reads used fresh sessions. Each made seven requests
and fetched 717 Parquet payload bytes. The
[post-merge smoke](https://github.com/anvai-labs/pgdatalake/actions/runs/52652503178)
passed.

[PR #805](https://github.com/anvai-labs/pgdatalake/pull/805) landed as
`56f4b4a08deebe5fbe1a8791d443af6ff1369064` with the same tree as
`6783166e12b49e1b9ae4b9e9d76191db0457cf48` from the
[clean review](https://github.com/anvai-labs/pgdatalake/pull/805#pullrequestreview-6554740895)
and [passing checks](https://github.com/anvai-labs/pgdatalake/actions/runs/52668439210).
The [reader job](https://github.com/anvai-labs/pgdatalake/actions/runs/52668439210/job/162993844861)
verified the committed policy and discarded the open insert after
immediate shutdown. In the [file loss drill](modules/03c-managed-rls.md#loss-of-a-published-data-file)
both projection and count returned `LD001`. Exact synthetic replay
restored the two authorized rows at the same pin and overlay.
The [post-merge smoke](https://github.com/anvai-labs/pgdatalake/actions/runs/52671434034)
passed.

In the [untimed preflight](modules/03c-managed-rls.md#untimed-selectivity-preflight)
the narrow and broad policies returned 101 and 9,090 rows respectively.
Each projection and count made 12 requests and fetched 59,348 Parquet
bytes from the same 59,352-byte file. Fewer visible rows did not reduce
those bytes in this layout.

The [catalog entry drill](modules/03c-managed-rls.md#loss-of-a-catalog-entry)
[passed in CI](https://github.com/anvai-labs/pgdatalake/actions/runs/52680604546/job/163033698761).
A missing pointer raised `0A000`, a wrong root raised `42501` and
restoring the trusted entry recovered both authorized rows.
The [same-connection comparison](modules/03c-managed-rls.md#same-connection-comparison)
includes an untimed revocation and policy change check.
Keep P3 open for full catalog rebuild, remote
recovery, declared budgets and deployment review. Use the
[sampler](modules/03c-managed-rls.md#resource-observations) for the
PostgreSQL workload. Trino remains an independent verification fixture.
Synthetic byte counts grant no capacity credit.

[PR #810](https://github.com/anvai-labs/pgdatalake/pull/810) records
the [paired canary](modules/fixtures/memory-budget/protected-reads-20261230.md)
at `33abef39c97e255b1d42a2b439d11884ab7d96cb`. All 24 timed queries
matched the synthetic oracle. Fresh-session managed medians ranged from
104 to 117 ms across the four cases, versus 3 to 17 ms on heap.
Background work remained active. This establishes a baseline only.

The [repeat comparison](modules/fixtures/memory-budget/protected-reuse-20261230.md)
at `ce8a3d108d9ca71480f5964dbe18dd1c54253836` matched all 48 timed
results and passed the separate authorization control. Median paired
savings for managed reads ranged from 43 to 46 ms. Origin traffic
was unchanged. Keep heap as the reference. The [opt-in scan controls](modules/03c-managed-rls.md#typed-scan-hints)
isolate columns, row groups, page indexes and Bloom reads on synthetic data.
See the [predicate evidence guide](modules/03c-managed-rls.md#reading-predicate-evidence)
for local outcomes, runtime conditions and unmeasured work. P3 remains
open. Next compare repeat CPU and origin requests with both settings
on a reserved host. Retain the scale and recovery gates.

## Stock package provenance

The December 27 [unsigned run][plain] at `a6e73563086` passed
the quickstarts and package checks on PostgreSQL 17, 18 and 19.
On 2026-12-28 UTC the [signed run][signed] on `lakehouse-dev` at
`b81ddad925bea7795b64a27240dfc3ff3ac35a82` passed those checks,
signing and verification on all three majors. The workflow checked
the tarball, source archive and checksums against its workflow,
ref and commit. Each verifier also rejected a different workflow,
commit or ref and a modified tarball.

These are run artifacts. The [package guide][guide] distinguishes
their retention from the permanent public signing record. This
build establishes neither provenance for a later commit nor a
published release or container image. Keep the [R1 gate][trains].

[plain]: https://github.com/anvai-labs/pgdatalake/actions/runs/52183812573
[signed]: https://github.com/anvai-labs/pgdatalake/actions/runs/52191898656
[guide]: ../../src/backend/access/lakehouse/stock/README.md#build-provenance
[trains]: 12-roadmap.md#release-trains

## Reader and planner checkpoint

During active planning work, reconcile this tracker, the roadmap,
the planning ledger and affected specs hourly and at merges or scope
changes. Check the current branch, landed changes and receipts.
Distinguish pending work from merged evidence. Update only stale
entries. A check with no drift needs no commit.

2026-12-30 UTC · The [visible Reader][sequence06p] limits temporary
field lookup entries by both projection and schema width. Charging
metadata beyond buffer release remains open.

2026-12-30 UTC · The [F2 contract][sequence06p] checks a full set
of assignments against planner tile ends. This is a Rust record
check. No host dispatches or executes ScanUnits.

2026-12-30 UTC · [Parquet row-group checks][pred06p] borrow
text for a comparison. Compiled filters still need separate bounds.

2026-12-30 UTC · [Scoped helper fixtures][inputs06p] share field
maps in one inventory. Prepared metadata funding remains open.
Real helper eligibility stays unchanged.

2026-12-30 UTC · [Recorded Rust reads][sequence06p] borrow
projection IDs at admission. Arrow metadata funding remains open.

2026-12-30 UTC · [Manifest checks][sequence06p] use the published
tile iterator before delete reads. File sizes beyond a full tile
stay unread during that step. No ScanUnit executor.

2026-12-30 UTC · [Arrow filters][pred06p] group alternatives
during compilation. Funding compiled rules remains open.

2026-12-30 UTC · [Visible compaction][sequence06p] reuses
positions for repeated columns. Scratch funding remains open.

2026-12-30 UTC · [F2 inventory checks][sequence06p] reject a
count mismatch on either list. Valid v1 bytes are unchanged.

2026-12-30 UTC · [Retained buffers](modules/06m-scan-helpers.md)
keep one grant through the last bitmap reference. The pinned Rust
tests check slot reuse on both transfer and detached copy.

2026-12-30 UTC · [Finite stages][ftile06p] return workers
and range permits on cancellation while a retained text slice
keeps its batch charged in the Rust fixture.

2026-12-30 UTC · The [packaged graph](modules/06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22)
checks actual direct package names for contracts and the planner.
The independent Reader graph remains open.

2026-12-30 UTC · The [F2 coverage checks][sequence06p] skip the
reference vector and both sorts for increasing task starts and
partition IDs. The host keeps its dispatch order.

2026-12-30 UTC · [Retained Arrow output](modules/06m-scan-helpers.md)
skips order entries before the first repeated column. Planning
scratch remains outside the buffer grant.

2026-12-30 UTC · [Delivery checks][ftile06p] reject a pending batch
after grant loss on direct and REST reads. An earlier slice
keeps its charge. This covers the Rust test host.

2026-12-30 UTC · The [ScanUnit record][sequence06p] borrows one
message for signing and reopening. The v1 wire stays unchanged.
This adds no executor.

2026-12-30 UTC · [Schema checks][sequence06p] reject a later field
and hint on a pinned snapshot before payload reads. This covers
the Rust host fixture.

2026-12-30 UTC · [Rust admission](modules/06h-lake-io-frame.md#admission-port)
shares eviction snapshots and keeps callbacks outside the lock.
The host still chooses when to evict.

2026-12-30 UTC · [Range tests][ftile06p] drop a queued request
before or after wakeup and verify successor progress, exact peaks
and full return of capacity in both Rust profiles.

2026-12-30 UTC · The [ScanUnit codec][sequence06p] accepts temporary
parser text for decimal and digest fields. The v1 fixture and
tag input stay unchanged.

2026-12-30 UTC · [Rust worker admission](modules/06h-lake-io-frame.md#host-contract)
reserves index space only after checking the full width.
The host still supplies the workers.

2026-12-30 UTC · [Finite Rust stages](modules/06h-lake-io-frame.md#f6-finite-work-in-a-rust-host-2026-12-21)
gather chunks in the first nonempty worker buffer. Ordering and
coverage checks still precede delivery.

2026-12-30 UTC · [Parquet filters][pred06p] grow the conjunction only
for emitted rules. The sparse range test retains two slots for
two comparisons in both profiles.

2026-12-31 UTC · [ScanUnit records][sequence06p] release oversized
tag buffers on receipt and after signing. The bytes passed to
the host stay unchanged.

2026-12-31 UTC · The [F2 host fixture][sequence06p] rejects the
wrong manifest-list witness even with identical data and delete
tasks. The matching record passes before the ordinary read.

2026-12-31 UTC · [Helper filter tests][pred06p] require credit for
projected UTF-8 literals before copying. The debit lasts through
batch discard. Host admission stays closed for budgeted helpers.

2026-12-31 UTC · The [kit check](modules/06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22)
requires the packaged core to depend directly on the checked
local contracts and planning crates.

2026-12-31 UTC · The [F5 test][ftile06p] offers 11 bytes and gets
10 back. All three classes check refusal and recovery while
the worker holds the remaining credit.

2026-12-31 UTC · The [helper transfer test][batch06p] checks both
last-slice orders. An Arrow field outlives the returned payload
credit. Funding that metadata remains open.

2026-12-31 UTC · The [INT96 helper test][batch06p] checks exact
timestamp output credit. Either the last value or validity
slice keeps both buffers charged.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md) ships the
ScanUnit and F5/F6 inputs directly from the same crate fixtures
as the workspace and stock builds.

2026-12-31 UTC · The shared [Arrow filter][pred06p] trims duplicate
integer key storage after sorting. In the test 1,024 alternatives
retain nine distinct keys.

2026-12-31 UTC · A [two-column INT96 test][batch06p] checks full
refund and terminal cursor failure when only the first column
can be funded. Trace byte intervals including reads during open.

2026-12-31 UTC · The [F2 fixture][sequence06p] binds both ranges in
one Puffin file. A changed offset or length refuses before any
payload request. The ordinary v3 read then applies both deletes.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md)
adds twelve portable cases for ScanUnit tag and content checks.
The Rust replay checks the exact message, result and call count.

2026-12-31 UTC · The [lease test](modules/06h-lake-io-frame.md#internal-ports)
keeps required generations per task when optional reuse is
disabled or full. A failed task stays failed through its clone.

2026-12-31 UTC · A [retained projection](modules/06m-scan-helpers.md#sharing-retained-arrow-storage-with-the-reader-s4f)
of one Arrow array repeated across every output uses the schema
width to restore the columns after admission.

2026-12-31 UTC · A [funded batch](modules/06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
can release its credit while cloned Arrow metadata survives.
The same applies to a count-only batch slot.

2026-12-31 UTC · The [Reader vectors](modules/06h-lake-io-frame.md#reader-vectors)
add 21 portable evidence, inventory and interval cases. The replay
checks the first refusal and how many tile ends it reads.

2026-12-31 UTC · Two [F5 scenarios][ftile06p] now specify the input
capacities, key order, output peak and separate host charges. The
Rust replay compares buffer addresses before and after retention.

2026-12-31 UTC · The [private helper queue](modules/06m-scan-helpers.md#transfer-the-projected-batch)
drops its top-level Arrow schema reference when taking the columns.
The host still uses plan names and a separate live index. Real
budgeted helpers remain disabled.

2026-12-31 UTC · Eight [dispatch cases](modules/06h-lake-io-frame.md#reader-vectors)
compare coverage with the planner's tile boundaries. Complete
coverage alone can still split one tile.

2026-12-31 UTC · The [F6 cases][ftile06p] check nested pulls on
both recorded routes. Refusal sticks after leaving Tokio. Neither
route can request more grants or bytes on that stream.

2026-12-31 UTC · The [helper adapter](modules/06m-scan-helpers.md#transfer-the-projected-batch)
checks repeated, reordered and empty projections against a serial
cursor through the last partial batch.

2026-12-31 UTC · A [local F2 host](modules/06h-lake-io-frame.md#reader-vectors)
tests nine refusals against a loopback request recorder. Two fresh
plans read the first authorized tile with deletes applied.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md)
now ships ten portable inputs. Check every file byte for byte
against both source archives.

2026-12-31 UTC · The [detached guide](modules/reader-conformance.md)
includes the sort, copy and nested pull procedures. Consumers
can read the instructions without opening repository-only specs.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md)
checks every registered Reader input against both source archives
before writing a candidate. A one-byte mismatch stops the build.

2026-12-31 UTC · The [Linux local binding][ftile06p] refuses an
entered runtime before the grant or directory callback. A fresh
attempt exercises both callbacks with the original output held.

2026-12-31 UTC · The [F5 Linux control][ftile06p] keeps a padded
output allocation charged through the last slice without changing
the idle or full instance ledger. A real probe checks both states.

2026-12-31 UTC · Seven [F2 binding cases](modules/06h-lake-io-frame.md#reader-vectors)
exercise evidence, pinned schema, inventory, witness and tile
cuts after the test host accepts each message and grant.

2026-12-31 UTC · The [Linux helper test](modules/06m-scan-helpers.md#backend-issued-execution-credit-s4h)
separates its 64-byte queue from a 72-byte execution grant.
A 71-byte owner refuses the pool before spawning a worker.

2026-12-31 UTC · The [FFI fixture](modules/06m-scan-helpers.md#backend-issued-execution-credit-s4h)
counts interrupt probes during a held read, checks the thread
and repeats terminal calls without new fixture requests.

2026-12-31 UTC · The [partial helper grant](modules/06m-scan-helpers.md#file-opens-and-outstanding-helper-requests-s4c)
test reacquires the full range budget before releasing the
held response. It retries the four files with the first output live.

2026-12-31 UTC · The [Linux owner fixture](modules/06m-scan-helpers.md#backend-issued-execution-credit-s4h)
records accepted connections. The tests can detect an extra
owner request even when the ledger balances stay unchanged.

2026-12-31 UTC · The [detached guide](modules/reader-conformance.md)
adds five inputs and the host steps for replaying approved
assignments, output isolation, helper funding and cancellation.

2026-12-31 UTC · The [retained F6 batch](modules/06m-scan-helpers.md#file-opens-and-outstanding-helper-requests-s4c)
check rejects nulls at either live position even when the backing
values still equal the expected scores.

2026-12-31 UTC · The [Reader distribution tests](../../scripts/test_reader_conformance.py)
check relative Markdown links in each packaged guide against
that archive alone. Source checkout files cannot satisfy them.

2026-12-31 UTC · The [Linux worker check](modules/06m-scan-helpers.md#backend-issued-execution-credit-s4h)
counts owner connections in a cache-free task even with budgeting
off. The caller can register but the worker cannot use its client.

2026-12-31 UTC · The [helper handle](modules/06m-scan-helpers.md#backend-issued-execution-credit-s4h)
test interrupts a pending first open on either the next pull or
the open call. Neither path sends a file request.

2026-12-31 UTC · The [F2 planning fixture](modules/06h-lake-io-frame.md#reader-vectors)
checks one pruned file and a retained equality delete. Approving
the other file with the same task count fails before any tile end.

2026-12-31 UTC · The [Linux local admission check][ftile06p] holds one stream
and unrelated output while three inner attempts exercise grant,
cancellation and stream-limit precedence.

2026-12-31 UTC · The [dispatch cases](modules/06h-lake-io-frame.md#reader-vectors)
now cover shuffled assignments, a late duplicate, a final
interior cut and empty coverage over fourteen files.

2026-12-31 UTC · The [portable opening checks](modules/06h-lake-io-frame.md#reader-vectors)
distinguish a missing predicate from null and a duplicate version
from an unsupported version with an extra member.

2026-12-31 UTC · The [pruned plan check](modules/06h-lake-io-frame.md#reader-vectors)
checks the equality delete kind and key separately from the digest.
The two FFI interruption cases clear old diagnostics before probing.

2026-12-31 UTC · The [helper parity check](modules/06m-scan-helpers.md) compares
Linux task IDs to a serial baseline after each timeout and checks
that the backend can start its full grant again.

2026-12-31 UTC · The [F6 helper check](modules/06m-scan-helpers.md) denies a
range on the second file, verifies failure attribution and reuses
all range capacity before dropping the first batch.

2026-12-31 UTC · The [recorded Reader test][ftile06p] cancels in the delivery
grant on both bindings and checks the pending lease separately
from the slice that the caller already owns.

2026-12-31 UTC · The [F5 Linux test](modules/06m-scan-helpers.md) retains an
Arrow slice across denial, panic and cancellation, then checks
the last release and reacquires the entire helper grant.

2026-12-31 UTC · The [F2 test host][ftile06p] checks the pruned file digest
and tile end before reading from the same witness-checked plan.
It keeps the delete and returns both surviving candidate rows.

2026-12-31 UTC · [Reader fixture comparisons][ftile06p] preserve nulls in
ordinary and assigned rows and reject a null key on recorded
retries.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md) carries
18 portable inputs. Its distribution test checks each name in
the packaged guide and compares bytes across all three archives.

2026-12-31 UTC · The [Reader kit](modules/reader-conformance.md) now contains
the governed-read oracle and runs its CLI and negative controls
from the extracted archive alone.

2026-12-31 UTC · The [helper test](modules/06m-scan-helpers.md) prunes file 0,
denies file 1 as the first open and checks that invalid grants
consume no requests or range capacity.

2026-12-31 UTC · The [recorded pruning checks][sequence06p] select only the
second file or neither file. They check ordinal changes, empty
coverage and the absence of data and delete reads on refusal.

2026-12-31 UTC · The [recorded delivery check][ftile06p] cancels during
authorization and verifies the resulting error and conditional
reads through a second view of the same cache.

2026-12-31 UTC · The [contracts crate](modules/06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22)
now runs by itself from the unpacked workspace in Rust CI. This
checks the features available without the rest of the workspace.

2026-12-31 UTC · The [Reader kit][sequence06p] now reproduces the ScanUnit
seed, including both signed snapshot limits, without the Rust workspace.

2026-12-31 UTC · The [statement test][sequence06p] validates both sides of a
self-join before sending a unit. Either a repeated ID or a bad
second cut leaves the dispatch list empty.

2026-12-31 UTC · The [run wire suites](modules/01d-run-input-foundation.md#implementation-order-and-promotion)
require 47 unique cases and count the actual decoder checks. A typo
in a target can no longer silently drop a case.

2026-12-31 UTC · The [recorded retry][sequence06p] requires a new approval
for a new epoch. Changing even the unassigned file's sequence
prevents payload reads.

2026-12-31 UTC · The [kit][sequence06p] carries nineteen portable crate
JSON inputs. Replay the same two scans from each archive.

2026-12-31 UTC · The [run input tests](modules/01d-run-input-foundation.md#implementation-order-and-promotion)
reject a swapped target even when the request and record totals
are unchanged.

2026-12-31 UTC · The [native stream test](modules/06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
keeps a zero-byte batch slot until the last wrapper drops.
It checks both release orders and a fresh read to completion.

2026-12-31 UTC · The [contracts test][sequence06p] runs all twelve dispatch
sets and the two-scan statement against recorded tile ends. Core
replays the same cases with boundaries from the planner.

2026-12-31 UTC · Both [source archives][sequence06p] must contain exactly
one crate fixture for each portable input. The check rejects
stale copies even when their bytes still agree.

2026-12-31 UTC · The [recorded stream](modules/06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
finishes an empty inventory without a batch slot. A zero-column
batch containing rows still needs one.

2026-12-31 UTC · The detached [stream cases](modules/02d-embedded-published-reader.md#portable-oracle-and-handoff)
now have independent checks on their actions and outcomes. Swapping
the faults cannot preserve a passing test.

2026-12-31 UTC · The [physical checker](modules/02d-embedded-published-reader.md#portable-oracle-and-handoff)
now verifies data before deletes and runs the four row cases on
both generations. The older score of 120 must be removed.

2026-12-31 UTC · The [recorded projection](modules/06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
checks a repeated nullable score across direct and REST reads.
Its batch charge lasts through the final array reference.

2026-12-31 UTC · A [recorded F2 check][sequence06p] rejects premature
pruning on a reused name. Two tasks remain in the approved
inventory until file open establishes field identity.

[ftile06p]: modules/06h-lake-io-frame.md#port-fixtures-in-the-workspace

2026-12-30 UTC · [Reader tests][sequence06p] reject impossible
tile prefixes before reading more boundaries. Local helpers share a
selected schema within one admission and reserve [scoped ID scratch](modules/06m-scan-helpers.md#fund-scoped-field-id-lookups)
in funded tests. [Arrow output](modules/06m-scan-helpers.md#sharing-retained-arrow-storage-with-the-reader-s4f)
can reuse exact column slots. No ScanUnit executor or change in real
helper eligibility. Decoder bounds and escaping metadata remain open.

2026-12-30 UTC · [Reader checks][sequence06p] cover bounded
ScanUnit encoding and repeated Arrow field IDs. The [cursor][batch06p]
transfers augmented column vectors on full ordered projections.
PostgreSQL can [extend a hint](modules/06m-scan-helpers.md#borrow-predicates-during-file-open)
while an earlier open keeps its own view. Escaping metadata, plan
and decoder bounds remain open. Real budgeted helpers stay disabled.

2026-12-30 UTC · The [range and memory settings](modules/02j-settings-guide.md#range-and-memory-upgrade)
now name their kB units. The [relative settings audit](modules/02j-settings-guide.md#relative-settings-and-absolute-limits)
covers reserve, sampling, coverage and sizing. The existing limits
remain independent. No change to admission or the preferences wire.

2026-12-30 UTC · The [block cache limit][block06p] now controls
bypass and capacity in kB. Zero drops backend blocks, retains the
counters and bypasses validated ranges and automatic metadata reuse.
The default remains 256 MiB. Update both retired names before upgrade.

[block06p]: modules/02j-settings-guide.md#block-cache-upgrade

2026-12-30 UTC · [Reader helpers][batch06p] reuse exact physical
Arrow batches without an augmented schema and release private arrays
before output waits. The [F2 fixtures][sequence06p] reject changed
data sequences with stable tile boundaries. The same suite of Reader
checks covers stream release on cancelled Linux directory acquisition.
No ScanUnit executor or change to helper admission.

[batch06p]: modules/06m-scan-helpers.md#transfer-the-projected-batch
[sequence06p]: modules/06h-lake-io-frame.md#reader-vectors

2026-12-30 UTC · [Reader helpers][inputs06p] share both prepared
predicates. The private missing field tests check the Arrow field body
and name through cursor drop. The [admission fixture][retry06p]
checks execution retry after cross-thread output release. Escaping
fields, plan and decoder bounds and host qualification remain open.

[inputs06p]: modules/06m-scan-helpers.md#sharing-one-admitted-inventory-with-helpers-s4j
[retry06p]: modules/06h-lake-io-frame.md#port-fixtures-in-the-workspace

2026-12-30 UTC · [Reader file opens][pred06p] now borrow predicate
trees. Helper plans share immutable join hints with the session.
Tests cover replacement, release and guarded pruning. Compiled rules,
plans and decoder storage still need bounds. Real budgeted helpers
remain disabled.

[pred06p]: modules/06m-scan-helpers.md#borrow-predicates-during-file-open

2026-12-30 UTC · [Reader column maps][map06p] now charge funded
helpers for copied names and eligible string defaults together.
Tests include dropped keys, empty output and overlapping Parquet
scratch. Map nodes and escaping fields still need bounds. Real
budgeted helpers remain disabled.

[map06p]: modules/06m-scan-helpers.md#fund-column-map-names

2026-12-30 UTC · [Reader helper tests][abs06p] cover absent field
names, copied defaults and shared delete indices in Parquet.
[Schema checks][refs06p] cover temporary and retained reference
slots. A field can outlive the buffer grant. Escaping metadata,
plans and decoder storage still need bounds before real budgeted
helpers can run.

[refs06p]: modules/06m-scan-helpers.md#fund-augmented-schema-references

[abs06p]: modules/06m-scan-helpers.md#fund-absent-parquet-fields-on-a-helper

2026-12-29 UTC · [Reader helper tests][ids06p] cover Parquet field
IDs and string defaults copied into each file's column map. Remaining
metadata, plan and decoder bounds keep real budgeted helpers off.

[ids06p]: modules/06m-scan-helpers.md#fund-field-ids-and-string-defaults

2026-12-29 UTC · The [Reader helper tests][names06p] account for
the Parquet logical name vector through pruning. Remaining schema,
plan and decoder allocations keep real budgeted helpers disabled.

[names06p]: modules/06m-scan-helpers.md#fund-the-logical-name-vector

2026-12-29 UTC · The [ScanUnit version rule][version] requires
the requested version on both the qualified artifact and the loaded
executor for the same profile. This is a design decision only.
The [helper tests][scope] now cancel a dispatched read and check
cleanup. Budgeted helpers and ScanUnit execution remain disabled.

[version]: modules/06h-lake-io-frame.md#scanunit-execution-versions

2026-12-29 UTC · A [Reader helper test][scope] verifies which thread
retires a shared statement handle when the pool or statement ends
last. This covers idle workers only. Budgeted helpers stay off.

[scope]: modules/06h-lake-io-frame.md#internal-ports

2026-12-30 UTC · The [F2 controls][rv] bind the offset and length of
a Puffin delete range. Inventory mismatches
stop before tile checks. Executor refusal before object access
and host qualification remain open.

2026-12-29 UTC · The [Reader checks][rv] now compare the F2 record
with a planned manifest inventory. Recorded Rust opens reject stale
Arrow projections before delete reads. Cancellation during a delete
returns the stream slot. Executor and host gates remain open.

2026-12-29 UTC · The [recorded Reader][rv] checks the storage
route for a supplied S3 validator map before resolution. Direct
and REST controls cover grant loss between manifest and delete
reads. ScanUnit execution and host qualification remain open.

2026-12-29 UTC · The [Reader vectors][rv] now check ScanUnit
boundaries against the portable file planner. On both recorded Rust
routes, canceling a second file leaves the first Arrow slice charged.
Matched workload baselines, ScanUnit execution, host integration and
extraction remain open.

2026-12-28 UTC · The [Reader delivery tracker][rd] separates storage
proofs, build isolation, binding tests and release. The Python
callback delivers batches. A public pull stream and additional
platforms still need qualification. The owner has since resumed
Reader Groups 3–5. The [first checks][rv] cover signed snapshot
limits and retained batch charges. Port and extraction gates stay open.

[rv]: modules/06h-lake-io-frame.md#reader-vectors

[rd]: modules/06e-lake-io-transition.md#reader-delivery-tracker

2026-12-28 UTC · The [PostgreSQL batch aggregate brief][batch] proposes
a serial foreign scan path. Input profiles, implementation and a
pinned comparison remain open. This work gates no release.

[batch]: modules/06q-postgres-batch-aggregates.md

2026-12-28 UTC · The [stock SF10 repeat][repeat] in #700 covers
103 files on PostgreSQL 19. On 102 the unchanged native SQL matched.
File 1 has substitute evidence from a rewrite after the native run
hit its cap. The receipt leaves acceptance to the owner. See the
[roadmap check][m01] for the distinction from the earlier timings.

The [file 28 preflight][check28] recovered four counts on historical
pins. The overlap-only arm lacks an execution record in the comparison.
The diagnostic stopped without establishing a reduction in reads.

[check28]: modules/08d-join-cardinality.md#sf10-file-28-preflight

The [filtered shadow check][filtered] matched SQL
counts on two local foreign inputs with one equality filter each.
Refresh work exceeded a single execution in requests. No default
or release gate changed.

[filtered]: modules/08d-join-cardinality.md#filtered-postgresql-shadow

The [PostgreSQL shadow controls][hook] in #735 and #737 reached
the join hook with complete scalar and paired counts on local
foreign fixtures. They leave default plans unchanged. They do
not qualify the filtered multiway SF10 plan. Follow the
[planning ledger][scan] for managed visibility, refresh decisions,
remaining checks and consumer pins.

[repeat]: modules/fixtures/stock-results-sf10.md#repeat-on-2026-12-27
[m01]: 12-roadmap.md#december-27-check-on-m0-and-m1
[hook]: modules/08d-join-cardinality.md#gate-2-shadow
[scan]: modules/06o-portable-advice.md

## Reader crate, accepted design

2026-12-22 · The F1, F2 and F5 designs are accepted.
[06h Group 5 preparation](modules/06h-lake-io-frame.md#group-5-preparation-ports-and-module-order-2026-12-22)
fixes the module order, the internal ports, the ScanUnit record and the
admission port that lead to a separate Reader crate. The
[admission port](modules/06h-lake-io-frame.md#admission-port) exists for
Rust hosts, though the Reader reserves only retained output through it.
The ScanUnit record exists as well, and nothing executes a unit yet. The
first modules have moved into the new order. The work stopped there on the
owner's decision, and 06h records
[where to resume](modules/06h-lake-io-frame.md#where-the-work-stopped-2026-12-22).

## Contracts crate, first types

2026-12-22 · [06h Group 3](modules/06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22)
starts `anvai-io-contracts` with the Iceberg table model, `StorageError`,
the scan predicates, the read window mode and the run records, moved
without changing their JSON or texts. A kit check keeps host, Arrow and
I/O crates out. The crate also holds the ScanUnit v1 record and its checks.
Executing units and the Reader and Writer split remain open.

2026-12-30 UTC · The [kit check](../../scripts/test_reader_conformance.py)
distinguishes packages by source and rejects transitive Arrow
components in the contracts graph. The independent Reader build
and host checks remain open.

## Finite stages on Reader workers

2026-12-22 · [06h F6 finite work](modules/06h-lake-io-frame.md#f6-finite-work-in-a-rust-host-2026-12-21)
has one shared adapter over `ctrlstep-graph` 0.0.3, tested in both build
profiles. It replaces an external fixture that CI did not run. With the
default features, tests also run it over the
[tiles of a pinned table](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/finite_tiles.rs)
and over
[recorded opens](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs),
against a loopback origin. No host uses it on storage reads yet. ProximaDB
adoption and performance qualification remain open.

## Recorded Reader worker admission

2026-12-21 · The [06h F6 worker port](modules/06h-lake-io-frame.md#f6-worker-admission-and-progress-2026-12-21)
reserves complete input groups on host-supplied threads.
[Worker tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader/workers/tests.rs)
exercise paused consumers, saturation, cancellation, recovery after a
panic during payload cleanup and close.
[Recorded reads](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
cancel a held range, verify release and reopen on the same worker.
Host adoption, dynamic tile scheduling and performance qualification
remain open.

## Recorded Reader object runtime

2026-12-21 · The [F6 Rust runtime option](modules/06h-lake-io-frame.md#f6-recorded-object-runtime-2026-12-21)
lets a host share one reactor across recorded opens.
[Recorded stream tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
drive a current-thread runtime, refuse nested grants and pulls, cancel
a held range and reopen with the same admission owner. Decode scheduling,
downstream adoption and matched performance qualification remain open.

## Scoped S3 request accounting

2026-12-21 · The [06h Meter port](modules/06h-lake-io-frame.md#group-4-scoped-s3-request-accounting-2026-12-21)
offers [08b attempt events](modules/08b-io-cost.md#scoped-s3-attempt-events-2026-12-21)
on explicit Rust meters.
[Service tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/request_meter/tests.rs)
cover partial bodies and queue loss.
[Recorded streams](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
compare events with the signed origin through reuse, retry and grant
refusal. [Cancellation](../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/inventory.rs)
accounts for parallel probes. Host ledger adoption remains separate.

## Host funding for retained output

2026-12-21 · The [F5 Rust port](modules/06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
lets a recorded Reader share the host's memory envelope. The
[funding tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/retained_batch/funding_tests.rs)
exercise a racing refusal, a retained slice and a separately funded copy.
[Recorded streams](../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_task_tests/embedded_cache/recorded_sessions.rs)
cover refusal, cancellation and release after close. The
[admission port](modules/06h-lake-io-frame.md#admission-port) adds the
other F5 classes. Their use by the Reader and host adoption remain open.

## Portable projection sizing

2026-12-21 · [06f](modules/06f-portable-planning.md#projection-sizing-before-reader-extraction-2026-12-21)
moves decoded row targets and compressed window limits into the portable
planner. The [projection tests](../../src/backend/access/lakehouse/core/anvai-io-plan/tests/projection.rs)
check width bounds and static range ceilings. The [paired decoder test](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/direct_tests.rs)
compares resident and ranged batches on identical bytes. No host scheduling,
release selection or default changes.

## Range admission under one process owner

2026-12-21 · [06l](modules/06l-scan-controls.md#process-local-range-admission-2026-12-21)
limits concurrent ranges and requested bytes across participating file
tiles and recorded local or Glue streams. [Portable group tests](../../src/backend/access/lakehouse/core/anvai-io-plan/tests/groups.rs)
exercise partial merging at a smaller ceiling. The [installed wheel fixture](../../src/test/lakehouse/fixtures/embedded_reader_fixture.py)
checks admission and Arrow equivalence. The limits are optional and local
to one process. Provider attempts and resident bytes remain separate.

## Shared scan preferences

2026-12-21 · [06l](modules/06l-scan-controls.md) carries seven physical
hints through a checked Rust record. The [worker regression](../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs)
compares the imported settings and provider count. The [wheel fixture](../../src/test/lakehouse/fixtures/embedded_reader_fixture.py)
checks matching Arrow output, explicit hints and refusal before
authorization on local and emulated Glue routes. Distributed grants and
downstream dependency pins remain separate work.

## Continued Parquet group controls

2026-12-21 · [06f](modules/06f-portable-planning.md#continued-group-planning-2026-12-21)
compares compressed spans inside Anvai Lake I/O. The reader applies
[02e](modules/02e-read-window-policy.md#which-control-wins-2026-12-21)
at dispatch. The [loopback fixture](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet.rs)
checks that continued reads respect the configured width even when
several coalesced ranges are ready. No adaptive default or caller pin
change.

## Immutable Parquet publications

2026-12-21 · The [06e](modules/06e-lake-io-transition.md) Rust host
stages immutable spools, then publishes a pinned generation manifest.
The embedded Reader can reopen the schema and inventory without a
catalog. [Local storage fixtures](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/publication_tests.rs)
check replay, incompatible attempts, ambiguous outcomes, field IDs,
authority and replacement. The host retains responsibility for durable
intent, generation selection and cleanup. No SQL or Python surface change.

## Standalone Parquet datasets

2026-12-21 · The embedded [06e](modules/06e-lake-io-transition.md)
set contract binds an ordered inventory to physical files. The
[writer tests](../../src/backend/access/lakehouse/core/anvai-io-writer/src/tests.rs)
refuse incomplete transfers and late input errors. The
[reader tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/direct_tests.rs)
exercise replacement, denied access, generation changes and an export
of visible batches after position deletes. The detached
[PyArrow fixture](../../src/test/lakehouse/fixtures/direct-parquet-check.py)
checks tagged and untagged readback. This is local correctness evidence.
Durable publication, remote qualification and SQL integration remain open.

## Direct Parquet in Anvai Lake I/O

2026-12-21 · [06e](modules/06e-lake-io-transition.md) separates file
encoding from table visibility and commit. The embedded Rust
[reader tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/direct_tests.rs)
cover pinned input, cancellation, projection and physical rows beside
a position-delete mask. The [writer tests](../../src/backend/access/lakehouse/core/anvai-io-writer/src/tests.rs)
keep Iceberg IDs mandatory on the table path. The [PyArrow check](../../src/test/lakehouse/fixtures/direct-parquet-check.py)
runs an independent embedded consumer over both file shapes. This slice
requires a resident input file and returns provisional output. No table
protocol, host SQL syntax or release selection changes.

## Anvai Lake I/O Writer

2026-12-21 · The [05d](modules/05d-parquet-emission.md) Parquet encoder
now accepts Arrow streams and PostgreSQL row groups in the same internal
crate. [Stream tests](../../src/backend/access/lakehouse/core/anvai-io-writer/src/tests.rs)
check filtered readback, invalid inputs, receiver failure and spool limits.
[Adapter tests](../../src/backend/access/lakehouse/core/pgdatalake-core/src/writer/emission.rs)
compare the emitted layouts. [06k](modules/06k-arrow-table-writes.md)
tracks the remaining upload and publication gates.

## Publication safety and extension packaging

2026-12-17 · A legacy publish reconciles a staged segment only to a carrier
whose digest of that segment the ledger's row reproduces (#412;
[module 03](modules/03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17),
[15 §4.3.1](15-staged-writes-and-caching.md#431-legacy-publish-protocol-content-derived-operation-marker)).
After an archive restore, a promotion that lost the end of the WAL, or,
until #428 (below), a crash under asynchronous commit, a reissued segment
id's rows are sent in a new snapshot instead of being lost. After a logical restore under the
carried identity, the load publishes beside the source's snapshots instead
of being lost, so the rows the source had already published are read
twice; rotating the identity after a restore stays the rule. Scenarios K and K4 of the
[marker fixture](../../src/test/lakehouse/fixtures/legacy-publish-marker-check.py)
pin the rewound ledger, and its scenario L pins that a segment committed
during the publisher's lock wait is judged and sent with its rows. Steps
5–7 of the
[dump-restore fixture](../../src/test/lakehouse/fixtures/managed-dump-restore-check.py)
pin the logical-restore outcome, and its hand-made lost flip pins that a
carrier whose digests match still reconciles, with no snapshot added. Bounds: a segment kept beside a lost one
of a carrier stamped before per-segment digests is sent again, so its rows
are read twice; the bound transport (04b) is not covered.

2026-12-17 · The pre-release extension versions 1.0 through 1.48 (stock
1.0-fdw through 1.5-fdw) are one version, 0.1 (0.1-fdw) (#418;
[Extension SQL](../../src/backend/access/lakehouse/README.md#extension-sql-migrations--behavior)).
A fresh 0.1 install builds the same catalog as a fresh 1.48 install,
members, rows and sequences included, and the empty 1.48 → 0.1 bridge
leaves it unchanged; the stock package matches the same way. The
comparison is recorded on #418. An installation below 1.48 (stock: below
1.5-fdw) has no update path in this build. The
[hygiene check](../../src/test/lakehouse/fixtures/extension-script-hygiene-check.sh)
installs 0.1, runs every later upgrade script under
`default_table_access_method = lakehouse`, and reads every script for a
`CREATE TABLE` without `USING heap` (#418). #422 counts every table the
extension owns, in any schema, and makes the
[statement reader](../../src/test/lakehouse/fixtures/extension_script_tables.py)
follow PostgreSQL's lexer, with a 67-case self-test.

2026-12-17 · [06j](modules/06j-elastic-warehouse-execution.md) records the
processes-against-threads analysis as a proposed decision (#429): an
elastic warehouse is decided by where its cache lives and how work reaches
it, not by whether a node runs processes or threads. It audits fourteen
seams against 06h, 06i and 21a, four of them missing: affinity routing
across readers, cache-holding and cold reader classes, memory totals
checked against the container limit, and a start-time shared-memory
check. It proposes a warm floor of cache-holding readers beside burst
readers that read cold, and names the measurements that decide whether
the scan and cache layer stays inside each backend or becomes one reader
service per node. It amends no contract: its two changes to 06i and 06h
take effect only when those modules adopt them.

2026-12-17 · `lakehouse.create_remote` refuses in a read-only transaction
before any other check (#427; [06i](modules/06i-lake-compute-topology.md#roles)).
Creating a catalog table writes published state, and every transaction on
a hot standby is read-only, so a standby session can no longer create a
catalog namespace or table. A
[regress case](../../src/test/regress/lakehouse/sql/tableam.sql) pins the
refusal; the review also ran it on a streaming standby, where a recorder in
place of the catalog saw no request.

2026-12-17 · The legacy publisher flushes the WAL before it sends a batch
(#428; [module 03](modules/03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17)).
A segment staged under `synchronous_commit = off` can be selected before
its commit record is on disk, and a crash in that window lost the staging
commit while the catalog kept its rows. The flush ends at the last WAL
record: at a page boundary the insert position lies past the next page
header, where no flush can reach until more WAL is written. The guarantee
assumes `fsync = on` and is local, so promoting a synchronous standby can
still lose such a commit. Scenario M of the
[marker fixture](../../src/test/lakehouse/fixtures/legacy-publish-marker-check.py)
pins it; without the flush the scenario fails.

2026-12-19 · The re-enrolment fixture pins what the second review of the
re-enrolment change found unpinned
(#444; [04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table), stage 4;
the [re-enrolment fixture](../../src/test/lakehouse/fixtures/publication-reenrol-check.py)).
A revoked and an expired read grant do not follow the table, of two native
send approvals the receipt counts one to repeat, and a grant that cannot be
given is read before two grants that are carried, so the procedure goes on
past a reported grant; the pin still holds with the first two roles swapped.
What follows keeps its expiry, and another table's read grant and approvals
are neither carried nor counted. 04b and 06i
say that the record's refusal of a stale head cannot order a proposal that
names no sequence number, which the transport's own never do. No behaviour
changes.

2026-12-19 · A table whose reads stopped below a carrier a lost tail left is
enrolled again, so its reads start from the lake's head
(#442; [04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table), stage 4;
the [re-enrolment fixture](../../src/test/lakehouse/fixtures/publication-reenrol-check.py)).
`lakehouse.reenrol_managed_capture` enrols a drained table as a new lineage
at its first generation, anchored at `main`'s head read after the drain, in
one transaction with the table locked. It refuses while a bound row is
unpublished or a publication of the table is open, and a head this ledger
published above. The old lineage is retired
with its send grant and is never enrolled again; its rows, anchor and claim
history stay, and nothing is copied, rebound or deleted. Read grants, lookup
approvals and the send grant follow the table; a read grant that can no
longer be given is named in the receipt. The procedure is revoked from
PUBLIC and runs under a fixed `search_path`, as enrolment does, and unlike
enrolment as its owner, so an operator's role needs USAGE on the schema and
EXECUTE, and nothing else. Reads at
snapshots older than the head are no
longer served with an overlay. The extension moves to 0.5. This closes the
four stages: sends are safe from stage 3 and reads recover from stage 4.

2026-12-18 · A cut a lost tail left no longer stops a bound table: the
members a carrier of this ledger already holds are adopted there and the
claim is released for the remainder
(#441; [04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table), stage 3;
the lost-tail scenario of the
[native dispatch fixture](../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)).
The dispatcher reads the stage-2 stamps of a carrier whose whole-list digest
is not the claim's: a member it lists with that member's own digest is
already in the lake, so it is adopted there instead of being sent again, and
the claim is released so the remainder is claimed and sent beside it. A
carrier holding none of the claim's members is passed over, whichever
lineage of this database left it, so two lineages of one database on one
remote table are no longer parted by a refusal; one without this ledger's
well-formed stamps is still refused. A dispatch reports an adoption only
once the ledger made it: at 0.3 it adopts nothing and holds the
operation, as a refusal does, until the extension is updated and
the operator releases it. The carrier gets no attempt
and is never certified, because it also holds rows the restore undid: reads
stay below it until the table is re-enrolled. The extension moves to 0.4.

2026-12-18 · Every member of a new bound publication is stamped on its
carrier, a bound claim holds at most 256 members, and a carrier refusal
holds its operation until the operator releases it
(#439; [04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table), stage 2;
the lost-tail scenario of the
[native dispatch fixture](../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)
and the [chain fixture](../../src/test/lakehouse/fixtures/publication-chain-check.py)).
The send job names the ledger, and the dispatcher stamps each member's id
and its digest over the claim's own member input under
`pgdatalake.send-*` keys, so stage 3 can judge a carrier member by member.
A refusal at 0.2 rolled back with the dispatch and stayed dispatchable;
from 0.3 it is recorded first, discovery reports `hold`, the send scope
refuses the operation, and `lakehouse.release_publication_refusal` is the
operator's release. The extension moves to 0.3.

2026-12-18 · A bound operation whose carrier already holds its members is
confirmed at that carrier instead of being sent again, and a carrier it
cannot attribute refuses the send
(#437; [04b, "A lost tail on a bound table"](modules/04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table);
the [chain fixture](../../src/test/lakehouse/fixtures/publication-chain-check.py),
the lost-tail scenario of the
[native dispatch fixture](../../src/test/lakehouse/fixtures/native-managed-dispatch-check.py)
and the [standby fixture](../../src/test/lakehouse/fixtures/publisher-standby-check.sh)).
A restore or a lossy promotion can take the claim or the attempt while the
catalog keeps the carrier. Before its first attempt the dispatcher judges
the carriers the bound transport stamped, walking down to the newest
snapshot its lineage verified, by sequence number. One whose input digest
is the claim's has its proposal rebuilt and recorded like any proposal,
never sent, and the lookup role confirms it against the catalog. Any other
refuses the send by name, and a carrier the transport did not stamp is
passed over. This is the first upgrade script after 0.1, so the extension
moves to 0.2. `lakehouse.start_publisher()` returns false on a standby and
is revoked from PUBLIC.

## Portable file planning

2026-12-16 · [Range checks](modules/fixtures/portable-plan.md#touching-ranges--2026-12-16)
cover the extracted adjacent Parquet chunk calculation. The
[Arrow roadmap and local smoke](modules/06g-arrow-transforms.md) separate
portable kernels from host planning and partition effects. ProximaDB's
dependency stays at its own qualified revision.

2026-12-16 · [06f](modules/06f-portable-planning.md) isolates file grouping.
[Local checks](modules/fixtures/portable-plan.md) cover boundaries, Cargo
features and incremental stock build inputs. Release gates remain open.

The [local projection control](modules/fixtures/embedded-projection.json)
matched the PyIceberg reference at SF1 and SF10 in both installed wheels
and Python DuckDB. That control has no comparative timing or cost result.

2026-12-16 · The [paired local jobs](modules/fixtures/embedded-pairs.md)
separate Reader batch size from Arrow histogram size on one CPU.
Both factors affected this projection. Keep the larger Reader batch
experimental until wide input and concurrency limits are qualified.

## Python decode target

2026-12-16 · [02d](modules/02d-embedded-published-reader.md) exposes the
[reader target](23-reader-reuse.md#parquet-decode-batches) per local or
Glue scan. The [shared check](../../src/test/lakehouse/fixtures/embedded_reader_fixture.py)
covers callback sizes, fallback and refusal before authorization on both
routes. [Installed wheel and emulator receipt](modules/fixtures/python-decode.md).
The [paired control](modules/fixtures/python-decode.md#local-projection)
uses one release wheel with separate decoder and consumer settings.
The default and recorded assignment format are unchanged.

## Shared read-window default

2026-12-17 · [02e](modules/02e-read-window-policy.md#shared-default-and-caller-overrides-2026-12-17)
makes the shared reader the default owner for direct, recorded, Python and
PostgreSQL read-window policy. Python omission and `None` inherit it. The C
boot function keeps stock and fork `SET DEFAULT` and `RESET` aligned, and
explicit `off` remains available for historical comparisons. The non-interruptible
path still forces `Off`.

Local qualification on the #397 base passed 792 core tests with one manual
benchmark ignored, the Python native-host test, the installed-wheel fixture and
the AWS emulator Glue/S3 suite. Disposable stock and assertion-built fork
clusters both passed boot, session-local, transaction rollback, default, RESET
and database-reset checks. The new stock and reader-reuse regression assertions
cover the same values and a real transactional rollback. The recorded terminal
fixture explicitly retains its historical `Off` cancellation contract. Raw copy-on-write and rewrite handles retain `Off`; they
do not consume the PostgreSQL scan GUC. An independent review caught the initial
constructor change before merge. ProximaDB must pin this merged reader revision
before its inherited default changes; #2725's historical measurements retain
their pinned `off` default. Broad TPC-DS performance and early-stop byte behavior
still need separate requalification after the default rollout.

## Benchmark accounting

2026-12-15 · The [launch model](../../scripts/perf/aws-cost.md) prices
one pass across all arms under the [comparison rule](RULES.md#101-benchmark-cost-reporting-2026-12-15).
[Offline billing cases](../../scripts/perf/test_aws_cost.py) cover minimum
billing, shared time, bundled cache, volumes and incomplete S3 counts.
This is local modeling evidence only.

## Cache accounting

2026-12-15 · [Bounded manifest checks](modules/fixtures/manifest-window.md)
passed signed loopback and fork regressions. Interruptible unbound
`auto_prefix` scans can overlap up to eight retained manifest probes.
The default stays serial.

2026-12-15 · [Automatic metadata prefix](modules/fixtures/metadata-prefix.md)
passed the signed loopback checks and fork regressions. The opt-in
[metadata policy](23-reader-reuse.md#metadata-proof) preserves executor
validation after dynamic planning. One byte remains the default.

2026-12-13 UTC · [Range delivery v1](modules/fixtures/cache-delivery-v1.json)
records local fork and stock FDW worker, connection and bypass checks
against a loopback provider. The fork also checks managed reads following
FDW fills. [W5](23-reader-reuse.md#range-delivery-accounting-2026-12-13)
still needs the per-object q35 profile before scoped reuse qualification.

## SF10 performance qualification

2026-12-13 UTC · The [report](modules/08c-tpcds-hotspots.md#rebaseline-reports--2026-12-13)
replays the [archived inputs](modules/fixtures/sf10-gap/README.md#historical-inputs)
at fixed widths. At four threads, q15, q99 and q22 rank first among
the 68 result-matched pairs. This is a historical diagnostic.

2026-12-13 UTC · [Sweep diagnostics and local controls](modules/fixtures/sf10-gap/diagnostics.md)
cover original versus translated query identity, opt-in instrumented plans,
and a parallel FDW pruning and cache matrix. q15 repeated an aggregate on
a local heap fixture. q82 did not. The pinned SF10 rerun remains open.

2026-12-13 UTC · [Comparison audit and local PG19 controls](modules/fixtures/sf10-gap/README.md)
reproduce 99 historical PostgreSQL and DuckDB timing pairs, 68 with
equal counts and digests. The December 27 [stock repeat][repeat] checks
103 statements against native PostgreSQL, with substitute evidence for
file 1. It does not update the archived timings. The
[release sequence](modules/08c-tpcds-hotspots.md#sf10-release-sequence)
requires native result checks and a fresh candidate run before claims.
The local controls cover inner loops, catalog requests and temporary I/O.

## Anvai Lake I/O distribution

2026-12-15 · [Same-file failures](modules/fixtures/lake-io-switch/python-wheel.md#recorded-stream-failures)
now cover installed Python and the standalone Rust Reader with emulated
Glue and a loopback object origin. The [receipt](modules/fixtures/lake-io-switch/terminal-rows.json)
records one delivered group before decode failure or cancellation,
Rust repeat pulls and a fresh complete read. Remote replay remains open.

2026-12-15 · [Installed row checks](modules/fixtures/lake-io-switch/python-wheel.md#installed-row-checks)
now exercise both v2 generations on local files and emulated Glue/S3.
The [receipt](modules/fixtures/lake-io-switch/installed-rows.json) also covers
stock PG19 and cancellation during a loopback data request. The consumer
switch remains gated.

2026-12-15 · [Common Reader candidate](modules/fixtures/lake-io-switch/common-source.md)
records three local builds against one source. The [observations](modules/fixtures/lake-io-switch/common-source.json)
retain the host artifact identities and the scope of each check. Consumer
promotion remains open.

2026-12-14 · [Python recorded coverage](modules/fixtures/lake-io-switch/python-wheel.md#recorded-comparison-coverage)
exercised the same Reader integer comparisons and authorized completion
on local and emulated Glue/S3 inputs. The caller applies the exact filter.

2026-12-14 · [Shared Reader limits](modules/fixtures/lake-io-switch/python-wheel.md#shared-recorded-read-limits)
exercised contention, cancellation and retained Arrow ownership across
recorded Rust opens and installed Python local and Glue scans. The opt-in
limits cover one process. Consumer pin upgrades remain separate.

2026-12-14 · [Signed release admission](modules/fixtures/lake-io-switch/python-wheel.md#signed-group-and-conditional-selection)
verified a two-table group in Rust and the installed wheel. The optional
Python host recovered a conditional S3 assignment under contention and
reply loss on AWS Emulator. Hosted retention and dispatch controls remain open.

2026-12-14 · [Local Glue coordinator](modules/fixtures/lake-io-switch/python-wheel.md#local-glue-coordinator)
recovered the first committed selection after a lost acknowledgement.
An independent worker receipt rejected a different valid assignment.
Production dispatch authentication and host storage controls remain open.

2026-12-14 UTC · [Installed Glue restart](modules/fixtures/lake-io-switch/python-wheel.md#recovering-a-glue-winner)
restores required S3 validators in fresh workers. The private fixture
store models one trusted host. Production store qualification remains open.

2026-12-14 UTC · [Installed Python Reader](modules/fixtures/lake-io-switch/python-wheel.md)
removed the PostgreSQL ABI from the Linux wheel. Local and emulator reads
passed. Recovery against a durable host store remains open.

2026-12-14 UTC · [Sidecar recovery](modules/fixtures/lake-io-switch/data-validators.md#sidecar-recovery-across-processes)
checks a separately pinned S3 validator map across Rust processes. Each
host must still prove its own durable trust store and restart behavior.

2026-12-14 UTC · [Required S3 evidence controls](modules/fixtures/lake-io-switch/data-validators.md#required-evidence-on-retry)
exercise admission with cold and warm caches. The shared Rust Reader
can refuse absent or over-budget evidence before metadata resolution.
Host-side decoding limits and restart qualification remain open.

2026-12-14 UTC · [Reader profile fixture](modules/fixtures/lake-io-switch/reader-profile.md)
builds the Reader from the unchanged workspace source, checks excluded
APIs and replays local Arrow attachments. [06e](modules/06e-lake-io-transition.md)
tracks direct files, independent Writer qualification and consumer gates.

2026-12-14 UTC · [Recorded S3 validator fixture](modules/fixtures/lake-io-switch/data-validators.md)
refused same-length replacement across owner loss in the Rust reader.
[Stage A](modules/06e-lake-io-transition.md#generation-evidence) remains
open for host evidence, races and profile qualification.

2026-12-14 UTC · [Historical Reader dependency check](modules/fixtures/lake-io-switch/reader-boundary.md)
compiles the reduced module graph and tests native local attachments.
The independent distribution and integrated host gates remain open.

2026-12-14 UTC · [Transition order](modules/06e-lake-io-transition.md)
and [local replacement and transport controls](modules/fixtures/lake-io-switch/README.md).
Owner loss exposed a dependency on source immutability. The new profile
gate, detached Reader build, two-host oracle and switch rehearsal remain open.

2026-12-13 UTC · [Reader Conformance Kit v1](modules/reader-conformance.md)
packages shared reader checks independently of the combined Rust workspace
and the PostgreSQL 19 FDW source. [Local source and stock receipts](modules/fixtures/reader-conformance/README.md)
cover detached packaging and explicit-root integration.

## Writer and maintenance

| Date UTC | Scope | Evidence |
|---|---|---|
| 2026-12-13 | [08 pinned binpack](modules/08-pinned-binpack.md) on fork 1.45 and stock 1.3-fdw | [Replacement receipts](modules/fixtures/pinned-binpack-20261213.md). Explicit owner action only. |
| 2026-12-13 | [05d](modules/05d-parquet-emission.md) shared emission, marker isolation and [owner inventory](modules/08-file-inventory.md) on fork 1.44 and stock 1.2-fdw | [Local qualification](modules/fixtures/writer-emission-20261213.md). Repair and destructive retention actions remain separate milestones. |

## Reader and planner performance

2026-12-23 UTC · [Spec 19 §2: the q35 pair rerun at `c646c5dba3d`, with
the server under a 16 GB memory cap](19-query-shape-taxonomy-and-cost-model.md).
Both SF10 arms passed three samples. With caching on the medians are
118.90 s without the rewrite and 1.42 s with it, repeating 2026-12-17.
With caching off, where no tier retains bytes, they are 358.50 s and
1.52 s: one execution sends 28,461 range GETs and 11.56 GB against 72–88
GETs and 13–20 MB. The scope peaked at 0.21 GB and memory pressure
stayed at zero (sidecar record, not receipted per sample). This answers the
open-evidence question left by the failed 2026-12-17 arm; the instance
and private tiers stay open for q35.
[Defaults receipt](modules/fixtures/q35-pullup-20261223-defaults-sf10.json) ·
[Cache-off receipt](modules/fixtures/q35-pullup-20261223-nocache-sf10.json) ·
[Host record](modules/fixtures/q35-pullup-20261223-host.json)

2026-12-20 UTC · [A serial managed scan beside a parallel one](22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04).
A statement whose plan holds a serial managed `CustomScan` beside a parallel
one no longer runs without workers. The build measured here opened those scans
before a run entered parallel mode; since
[follow-up 8](22-managed-vs-fdw-shapes.md#follow-up-slices-2026-12-04) they open
at their first fetch. On the SF10 rig, an earlier build
brought managed q30 from 3.45× to 1.15× the foreign time (0 → 3 workers).
That measured q30 shape has no managed init plan. The q68 result from the
same build (2.60× → 1.14×) is historical only: later code kept its recorded
managed init-plan shape serial until follow-up 8. Neither timing was remeasured
with that restriction.
[Receipt](modules/fixtures/serial-managed-scan-beside-parallel.md).

2026-12-18 UTC · [Fewer catalog requests per statement (#421, #425)](23-reader-reuse.md#from-a-plans-planning-cycle-to-the-statement-that-runs-it--2026-12-18).
A plan asks its catalog for the configuration once, and a backend keeps a
configuration for ten minutes while it carries no storage keys and its
loads succeed ([#421](https://github.com/anvai-labs/pgdatalake/pull/421)).
The first statement to run a plan, in the client message that planned it,
takes the planner's load-table answers instead of loading each table again
([#425](https://github.com/anvai-labs/pgdatalake/pull/425)). Over 21
executions of 7 TPC-DS queries, 4 at SF10 and 3 at SF1, configuration
requests went from 153 to 0 and load-table requests from 264 to 132;
planning made 44 load-table requests throughout, and 2 configuration
requests after #421. Every result matched.
[Receipts](modules/fixtures/catalog-request-budget-2026-12-17.json)
([2026-12-18](modules/fixtures/catalog-request-budget-2026-12-18.json)).
No time or cost is claimed (RULES §10.1): the 2026-12-18 run shared the
workstation with other sessions' work, the 2026-12-17 times were not
tested for a change, and neither run had a billed or modeled launch. A
later change the same day made a count through a subquery or a view plan
no statistics walk, as the direct count does, so the two count cursors
agree
([#438](https://github.com/anvai-labs/pgdatalake/pull/438)). Bounds: a
managed table's count is rewritten only in its direct shape; through a
pulled-up subquery it is an ordinary scan, sized and handed the planner's
answer as any scan.

2026-12-18 UTC · [One read-planning model for both table faces](22-managed-vs-fdw-shapes.md#read-planning-one-model-two-owners-2026-12-17).
Managed tables and their foreign twins are now sized and costed by one
shared model. On the SF10 rig, the plans of q60, q68 and q72 now match the
foreign face's; before, 14, 88 and 60 plan lines differed. Managed q60 went
from 2.6× to 1.4× the foreign time and q72 from 2.9× to 1.2×, because
their Gathers now launch workers. q22, q30 and q68 keep their gaps:
execution-side causes with their own slices.
[Rig receipt](modules/fixtures/read-planning-faces.md).

2026-12-15 UTC · [Correlated-aggregate pullup through query wrappers (#356)](https://github.com/anvai-labs/pgdatalake/pull/356).
After a statement-wide volatility check, the rewrite descends through
wrappers with one subquery in `FROM` and no `WHERE` clause of their own.
On the #356 SF10 `smoke10` build, count-wrapped q1 returned 100 in
1.10–1.78 s with grouped hash joins. A separate 103-query count-wrapped
sweep on that build timed out on q4 and q11.
[SF10 receipt](https://github.com/anvai-labs/pgdatalake/pull/356#issuecomment-7741573750).
[#359](https://github.com/anvai-labs/pgdatalake/pull/359) later preserved
pivots under bare count wrappers and completed plain and wrapped q4 and q11
on local Iceberg fixtures using a different data population.

2026-12-15 UTC · [Shared CTE predicate pruning on conversion-exact scans (#338)](https://github.com/anvai-labs/pgdatalake/pull/338).
With dynamic statistics, one typed integer equality or membership may
prune row groups in an eligible single-relation lakehouse producer. The
reader checks the schema once and validates physical types and field IDs
per file. PostgreSQL evaluates the shared restriction on retained rows.
Multi-relation producers such as q42 and q43 retain the producer fence.
[Fork and stock PG19 review receipts](https://github.com/anvai-labs/pgdatalake/pull/338#issuecomment-7724412894).

2026-12-13 UTC · [Catalog and object isolation](modules/fixtures/instance-cache/README.md#catalog-and-object-isolation)
checks PostgreSQL private and instance ownership, same-length replacement,
independent recovery and native Glue resolver identity on AWS Emulator.

2026-12-13 UTC · [Instance range owner](modules/21a-instance-ranges.md)
on fork and stock PG19, plus explicit recorded-run handles. [Local receipts](modules/fixtures/instance-cache/README.md)
cover new workers, sessions, FDW to managed reuse, mapping rotation,
spill pressure and four-client cold contention. Live service timing remains open.

2026-12-13 UTC · [Automatic reader policy](23-reader-reuse.md#automatic-policy-2026-12-13)
supersedes the disabled trial. [Identical serial cache controls on fork and stock](modules/fixtures/automatic-reader-20261213.jsonl)
and [parallel join control on both packages](modules/fixtures/automatic-joins-20261213.jsonl).
Synthetic loopback only. Distributed and SF10 receipts remain open.

2026-12-13 UTC · [Integer membership in grouped CTEs](modules/fixtures/cte-integer-membership-20261213.md).
The shipped query78 folds on the fork and opted-in PG19 FDW. Synthetic
ordered results agree with DuckDB. SF10 timing remains open.

2026-12-13 UTC · [Shared bulk windows](modules/02e-read-window-policy.md#explicit-bulk-consumption-2026-12-13) and [same-session Gather probes](modules/fixtures/parallel-window-20261213.md) with repeated HTTP and cache measurements.

2026-12-13 UTC · [Validated data ranges](21-cache-performance-plan.md#backend-local-qualification-of-65)
and [serial PostgreSQL receipt](modules/fixtures/validated-ranges-20261213.jsonl).
Historical loopback trial with the then-disabled default.

2026-12-13 UTC · [Shared bulk windows](modules/02e-read-window-policy.md#explicit-bulk-consumption-2026-12-13) and [same-session Gather probes](modules/fixtures/parallel-window-20261213.md) with repeated HTTP and cache measurements, including the [live capacity and rollback check](modules/fixtures/parallel-window-20261213.md#cache-capacity-and-small-decoder-controls).

2026-12-13 UTC · [Lakehouse scan budget](06-execution.md#lakehouse-scan-budget--2026-12-13) and [worker launch matrix](modules/fixtures/scan-parallelism-20261213.md) on the fork and stock extension.

The dynamic planner statistics provider landed (module 06d). Under
`lakehouse.stats_source = dynamic` a lakehouse foreign table's statistics
are read from the snapshot's manifest metrics while planning and fall back
to recorded statistics for what they cannot supply; `dynamic` is the
default since the per-backend memo landed, and `recorded` remains the
source for planning that must make no request. In its fixture a twenty-file table never analyzed estimates one
day of twenty at 5,000 rows against the 1,000-row default, its nulls at a
tenth, a dense integer value at a hundredth, and its semi, anti and inner
joins estimated at 100,000, 1 and 100,000 rows against 500 on the default
estimates (the anti join returns 0 rows);
planning makes no request under `recorded` and one fetch of 2 catalog and
22 object requests for its twenty files on a plan's first look, then 2
and 0 while the catalog answers the same pointer (the backend's memo, in
one backend: a commit makes the next look 2 and 23, then 2 and 0 again);
a self-join on a sparse key estimates 100,000 rows, the distinct
count capped at the values; a file committed
after `ANALYZE` moves the estimate to 105,000 where the recording stays at
100,000. [Module](modules/06d-planner-statistics-sources.md)

The FDW `ANALYZE` sampler uses a single reservoir across surviving
rows of the selected files. Within the budget it reads all files.
Above the budget it selects files independently by byte stratum.
The [sampling regression](../../src/test/lakehouse/fixtures/fdw-sampling-check.py)
covers repeated keys, position deletes, NULLs, correlation and
permission-sensitive scoped planning on both PostgreSQL hosts.
See [maintenance](08-maintenance.md#4-statistics-analyze) for the
limits of partial coverage.

The composed-manifest-bounds core export landed. The reader composes
each field's manifest metrics over the pinned snapshot's data files and
exports them with no data I/O (`pg_datalake_scan_column_stats_v2`; a second
export, `pg_datalake_scan_rows`, had no C caller and was deleted on
2026-12-22): counts with their coverage, and
table-wide lower/upper bounds decoded per the Iceberg encodings with
promotion by byte length. It passed 13 new Rust tests (decode, promotion
factors written out as literals, either-bound detection, symmetric bound
ordering, coverage, inverted bounds, the ABI struct and the accessor
against a real scan session) inside a 446/446 Rust suite, and the generated
C header
carries the struct, the type enum and the function. It is not read by
the planner yet: the provider, its GUC and the `ANALYZE` sampler fix are
the next slices. [Contract](19-query-shape-taxonomy-and-cost-model.md#4b-physical-and-storage-statistics-catalogue-l0-collector)

The q35 joined-input aggregate rewrite and opt-in small-range overlap
merged in #141 (`96335e9e7b0`). The planner rewrite was verified on the
fork and stock PG19. The SF1 query returned `16752.74` on both builds.
The fork completed in 4.49 s with 248 range GETs. The date-first correlated
control used 1,944. Stock PG19 completed in 4.60 s with the rewrite enabled.
Both builds passed the q1/q6/q35 planner fixture. The verified planner result
is a single-sample receipt. [Rewrite contract and measurement](19-query-shape-taxonomy-and-cost-model.md#joined-input-extension-to-entry-1)

The shared reader's opt-in small-range overlap passed the signed Rust wire
test with a held response, exact projected ranges, and cancellation.
Production-scale latency and the ProximaDB and Python adapters still need
their own receipts. The plan selector is a separate dependency chain.
The paired q35 canary captures exact pins, result parity, actual plan
loops and effective settings. The five-sample comparison ran on 2026-12-11
on both named host profiles at both scales (spec 19 §6.4); the remaining
labeled variants are still to be collected before fitting L1. L2 depends on L1 residuals. [Owners and gates](modules/README.md#reader-performance-and-planner-dependencies)

The initial opt-in continued row-group campaign passed the ds3 fixture
matrix and kept exact results on the Garage/Lakekeeper SF1 canaries. The
pinned live queries used the same requests and bytes across the matrix.
That campaign compared 16 KiB / 95% and 32 KiB / 95%. PostgreSQL now defaults
to a 16 KiB gap for eligible continued groups. Whole-group reads require an
explicit coverage setting. [Coverage policy and receipts](modules/02e-read-window-policy.md#initial-ds3-qualification)

The opt-in wide continuation refill passed the single-group wire fixture
and three pinned pairs each on SF1 and SF10. It reduced full-scan object
calls by 22% at both scales with identical response bytes, exact results
and the same LIMIT request sequence. The stock PG19 install and setting
rollback passed. Broader workload coverage and hosted CI remain open.
[Wide continuation qualification](modules/02c-parquet-range-delivery.md#r2-reduce-the-request-floor-within-the-byte-budget)

Later-file zero-gap coalescing ran at width one. It saved 62 of 226 SF1
object requests and 8 of 2,045 SF10 requests with identical result and
unique Parquet coverage. Only one of 73 pinned SF10 pairs fit the single
GET cap. The later-file early-close control transferred 766,464 extra
bytes. That campaign used the earlier 1 MiB opt-in build.
[Touching-column coalescing](modules/02c-parquet-range-delivery.md#touching-columns-in-a-later-file)

The first default-on PostgreSQL build used budgeted growth and zero-gap
coalescing. Its 2 MiB later-file pair cut SF10 full-scan object calls
from 2,037 to 1,401 with slightly fewer response bytes and the same
Parquet coverage. SF1 held 164 calls. First-row traces matched and no
whole Parquet GET was used. An SF10 early stop saved six calls at the
expense of 985,411 extra projected bytes. Broader workloads and service
memory limits remain qualification work.
[Matched default qualification](modules/02c-parquet-range-delivery.md#built-in-2-mib-default-qualification)

The 16 KiB PostgreSQL gap default merged a 12,312-byte gap in a
controlled continued-group fixture and saved three requests. On the
pinned SF10 wide scan it preserved all 1,401 object calls, 231,800,705
response bytes, and 97,031,917 bytes from the 2 MiB touching pairs.
Whole-group fetch remains an explicit option. Growth-only controls pin
zero gap. [Gap default qualification](modules/02e-read-window-policy.md#16-kib-default-on-top-of-2-mib-prefetch)
The [same-binary replay](modules/fixtures/parquet-gap-0-vs-16-kib.md)
confirms signed request and byte parity for 0 versus 16 KiB on the pinned
wide scans. SF1 uses three paired samples. SF10 uses one per arm.

### Reader performance and host qualification status

Four of eight tracked gates have landed (50%). This is a milestone count
with equal weights. It does not estimate engineering hours or calendar time.

```text
[DONE q35 attribution] --> [DONE grouped rewrite #141] --> [DONE paired receipt #142]
                                                                      |
[ACTIVE P3 sweep and resilience] -------------------------------------+--> [WAIT scale + selector fit]

[DONE bounded opens #143] --+--> [WAIT ProximaDB tiles]
                            +--> [WAIT Python Arrow C Stream]
```

The rewrite and file-open admission are merged. #143 covers both the FDW and
the published base of managed Iceberg cuts. Its local fault drills exercised
cancellation, backend exit and rescan at the original pin. Its versioned
40-file fixture measures about 2x speedup at width four with the same row bag
and storage requests. The paired q35 receipt tooling is merged too (#142, on
2026-12-07). Its named SF1 and SF10 measurements were taken on 2026-12-11 on
both host profiles, five samples per arm (spec 19 §6.4). The counted origin
operations were the same either way at that commit (a 2026-12-17 rerun
differs in range GETs; spec 19 §2); it cuts the median at SF10 from 570.8 s
to 35.7 s on `wsl2-dev` and from 1,418.7 s to 72.1 s on `dataserver3`.
[File-open receipt](modules/fixtures/file-open-benchmark.json) ·
[Paired q35 receipt tooling](https://github.com/anvai-labs/pgdatalake/pull/142) ·
[q35 pair host record](modules/fixtures/q35-pullup-host.json)

The sweep digest update is locally verified. Stock PG19 and DuckDB agreed on
a fixture with reversed result order, duplicate rows, NULL dates and exact
decimals. A same-count change failed and withheld the timing summary. The
catalog-config retry is also verified locally. The loopback fixture observed
recovery after one connection refusal, failure after two refusals, the
remaining deadline on retry, and a single attempt on response timeout.
The fork exposes `lakehouse.read_profile(true)` for snapshot and reset in
one backend. P3 integration and the full pinned sweep remain open.
[Sweep contract](../../scripts/perf/README.md#full-sweep-result-checking) ·
[Catalog contract](03-catalog.md#2-rest-catalog-operation-contracts) ·
[Read profiling](21-cache-performance-plan.md#opt-in-read-phase-diagnostic)

The ProximaDB and Python qualification gates can proceed independently of
the PostgreSQL selector fit. Each host still needs its own pin, cancellation
and retention receipt. Fit the selector once the labeled sweep is complete.
[Host gates](modules/02d-embedded-published-reader.md#work-packages-and-integration-order) ·
[Selector gates](19-query-shape-taxonomy-and-cost-model.md#4c-slice-interdependencies-binding-order)

2026-12-13 UTC · [Q35 layout controls](modules/fixtures/q35-layout-controls-20261213.md)
passed the local synthetic publication and offline checks. Two-host
SF10 qualification remains open.

## Published reader and current dependency order

2026-12-15 · [Local batch transcript](modules/fixtures/join-batch-20261215.txt)
compares one child per assignment with a single child per bounded job.
[08h](modules/08h-published-join-controls.md#bounded-process-reuse--2026-12-15)
keeps grants live and each SQL engine private. No routing default changed.

2026-12-15 · [Individual assignment logs](modules/fixtures/join-owner-logs-20261215.txt)
cover serial and engine execution plus a compacted input with an idle
lane. [08h](modules/08h-published-join-controls.md#individual-assignment-accounting--2026-12-15)
still requires evidence from every assigned owner.

2026-12-15 · [01k local worker loss](modules/fixtures/join-worker-loss-20261215.txt)
covers child termination with live spill, fresh execution and disk
reservation on cleanup error. [08h](modules/08h-published-join-controls.md#worker-loss-under-admission--2026-12-15)
keeps coordinator loss and distributed recovery open.

2026-12-15 · [01k host admission](modules/fixtures/join-admission-20261215.txt)
exercised concurrent local job reservations, scratch contention, drain
and child overrun refusal. [08h](modules/08h-published-join-controls.md#host-admission--2026-12-15)
separates the reservation checks from physical memory enforcement.

2026-12-15 · [01k scratch enforcement](modules/fixtures/join-pressure-20261215.txt)
corrects the earlier configured-only limit. The [local recovery log](modules/fixtures/join-resources-20261215.txt)
covers engine file traffic, process peaks and one ordinary replay after
summary refusal. Remote exchange and durable recovery remain open.

2026-12-14 · [01k local pressure controls](modules/08h-published-join-controls.md#compaction-under-a-shared-budget--2026-12-14)
compare independent buffer limits with a shared engine across the same
Parquet rewrites. The ordinary join remains the reference for unique keys.

The [source recovery release](retro/v0.1.0-reader.1.md) is tagged on `lakehouse-dev`
at `163090b98b1b`. #119 banked the bounded reader and growth-mode page-header
lifetime fix. Its linked release record distinguishes the Rust suite, stock/fork
SQL smoke, Trino comparison and the shaped SF10 measurements.

E1 now routes FDW, COUNT, ANALYZE and TableAM through one PostgreSQL batch
advance. An empty candidate selection advances at a C interrupt checkpoint.
On a rebuilt stock PG19, scoped and unscoped FDW retained one four-row task
at Lakekeeper pin `5755893204298342355`. Enabling row filtering reduced the
executor's rejected rows from four to zero; the second query returned two
copies of score 20 (sequence 2 and 3) in both modes. The raw Rust control
observed candidate counts 0 then 2 then EOF. This qualifies the tested
serial read path. E2 routes both Rust cursor advances through a fallible source. Tests distinguish
a delivered prefix from a later codec or provider failure and exercise repeated
terminal pulls. See the [decoder results and remaining error-mapping gate](modules/02d-embedded-published-reader.md#fallible-decoder-and-host-error-mapping).
E3 shares [admitted task opening](modules/02d-embedded-published-reader.md#scoped-task-opening)
between PostgreSQL and a sibling Rust caller. The signed fixture verifies
repeated transport columns, hidden equality keys and typed cancellation.
Q materializes the [shared vector](modules/fixtures/embedded-reader-v1.json)
as Iceberg v2 metadata, Avro manifests and Parquet data/delete files. Stock
PG19 and Trino returned the four expected bags/counts at pin `9007199254740993`.
E3 now exposes a synchronous [owned visible stream](modules/02d-embedded-published-reader.md#owned-visible-batches-in-rust)
for ordered Boolean, Int32, Int64 and UTF-8 transport fields. Tests exercise
buffer ownership beyond stream close, bounded retention, typed cancellation,
residual inputs, and zero-column visible counts. The public Rust example
matched the field schema and expected bags in ten cases across pins
`9007199254740993` and `9007199254740995` on the local Lakekeeper fixture.
PostgreSQL checked four cases on each pin and Trino checked the canonical pin.
Signed controls cover scoped manifest re-addition, hidden floating-point
equality keys, and migrated files with explicit name mappings. A multi-batch
delete-file regression checks native cancellation during membership construction.
The [v3 mutation writer](modules/05-iceberg-mutations.md#preparing-one-v3-file-deletion) can prepare a replacement deletion vector for an exact main parent and one unpartitioned file. The TableAM now checks whether a file position fits its executor CTID and resolves addressable rows against the pinned task before COW capture. The COW guard now rejects ambiguous scan origins such as a second cursor or a sorted self-join. Deferred trigger row-version fetches beyond the origin portal still require independent handling. Extension 1.34 adds gated WAL capture and local visibility for one pending v3 DELETE. The test keeps the equal-valued sibling, verifies savepoint and transaction rollback, recovers the same operation and row position after an immediate restart, and drops the relation with its pending tombstone. Native commit preparation and dispatch, child membership, lost-reply recovery and reclamation remain gates before enabling v3 by default. [Row-addressing contract](modules/05-iceberg-mutations.md#resolving-a-physical-row-during-a-postgresql-mutation) The savepoint drill distinguishes a rolled-back target mutation from a surviving staged INSERT. [Managed visibility](modules/03-managed-visibility.md#native-observation-and-exact-pin-open)

The bound TableAM now reads an explicitly enrolled v3 `main` anchor with one stable schema, one unpartitioned spec and no visible local segments. The fork's loopback fixture returned four rows at the parent and three at the DV-bearing child using separate enrollments. SELECT and COUNT agreed at both. A matched DELETE produced `0A000` and zero ledger rows or provider writes. A concurrent local INSERT left the earlier READ COMMITTED row and COUNT cursors at 4 or 3 for their pin. Fresh SELECT and COUNT returned `55000`. COUNT returned `58030` when a required Parquet file was missing. *(2026-12-25: `LD001` since the typed lost-file error.)* [Managed anchor fixture](../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py)

On the Lakekeeper fixture, the fork FDW, native Rust and Trino 484 returned counts 4, 3 and 2 at parent, child and grandchild. Trino checked each survivor's file, row ID and last-updated sequence. The grandchild retained the `20` in file A with ID 1 after the fixture committed the Rust-generated vector for file B. Enrolling that same grandchild as the bound TableAM anchor gave `[10,20]` and count 2 across all four readers, with zero managed writes or ledger rows. [Cross-engine evidence](14-v3-conformance.md#managed-read-at-a-v3-enrollment-anchor)

Published v2/v3 reads use one API. The [scoped v3 profile](14-v3-conformance.md#current-published-read-profile) adds selected Puffin DVs, manifest-list snapshot inheritance and partition pruning by field ID. The scoped reader and the managed writer have independent promotion gates. The managed target default and its [local-to-published delete test](14-v3-conformance.md#managed-default-and-ownership-of-deletes) are tracked separately.
The next independent work
packages are Python Arrow C Stream release semantics and downstream native
split scheduling. New managed wiring and cross-host performance evidence
remain open. See the [module dependency table](modules/02d-embedded-published-reader.md#work-packages-and-integration-order)
for the file owners and first reds. R4 owns slot cost. Reconcile PR #109's native
batch/planning proposal on this baseline before it changes a shared interface.
The upstream sync has its separate integration queue.

The read-window policy has a shared Rust `auto` mode for published Parquet reads. It starts conservatively per file and uses the second physical batch pull to admit bounded growth. Explicit `off` and `on` remain controls. The [policy and evidence contract](modules/02e-read-window-policy.md) owns the measured covariates, action labels and promotion gates. [Host adapter work packages](modules/02d-embedded-published-reader.md#composing-the-reader-with-an-external-execution-engine) describe where ProximaDB and the embedded client can consume an admitted owned stream and which visibility guarantees each host must supply.

## Earlier integration evidence

Public #100 at `d929bdfa9af` integrated the reader audit after
public #104 at `adea16c04ab`. Its tested tree passed fork, stock and Rust
CI. Fork and stock FDW scans are serial. Explicit scoped pins support
approved rename and reorder changes at stable Iceberg field IDs. The
catalog outcomes first qualified by #99 distinguish
missing or concealed tables (`42P01`), explicit refusal (`42501`),
provider failure (`08000`) and an absent selected pin (`22023`).
The downstream deployment lock remains on public `c104bd72f90`
at service main `9b5ed0909198`.

The [foundation audit](20-foundation-audit.md) traces the cache and
planning repairs, scan ownership, release gates and estimated schedule.
Public #105 covers cancellation while an FDW task object request is
outstanding. The `feature/m1-interruptible-fdw-session` checkpoint extends
the probe to scoped REST LOAD during ordinary scans and COUNT. Local stock
and fork fixtures verify same-session recovery for held headers and bodies. The scoped REST cancellation change subsequently merged in #113. Object-store reads during scan
startup and unscoped catalog waits retain separate coverage gates. Parallel
admission depends on an authorized immutable work description and a
qualified per-worker request and memory budget.
[Scoped lookup](modules/06b-scoped-read-handoff.md) ·
[Reader ownership](modules/02-iceberg-reader.md#fdw-scan-ownership)

Public #91 at `8765e97f4ba8015171178ff39067b6b47cdc1ded` qualifies separate
fresh proof and original-snapshot payload access. Public #90 at
`c104bd72f9058215ce5018f90c7a9d188aa8974a` bounds and reuses
the approved scoped catalog observation. Public #89 at
`0dc85911759b8880aa59424289c174d473719e5c` qualifies the
purpose-scoped native session credential adapter. Public #88 at
`32dc215a402312739bbd7b38caf693144f7d2067` qualifies the accepted-child proof. Its
[native CI](https://github.com/anvai-labs/pgdatalake/actions/runs/45187258595)
runs the lost-reply fixture. Public #87
qualifies both one-shot reply-loss cases on one primary. Public #86 adds
the opt-in 1.15 read evidence schema. Public #85 supplies the
[stock and prepare-only CI receipt](https://github.com/anvai-labs/pgdatalake/actions/runs/45139266582).
The #81 foundation has its own [CI receipt](https://github.com/anvai-labs/pgdatalake/actions/runs/45112681173).
The first independently shippable path is a serial, read-only FDW on stock
PG19.0. The managed writer and its visibility proof can advance separately.

The range-attribution parent (#118) merged at `a68b9713635` after
exact-head hosted CI and an independent clean review. Its lab diagnostic
checks argument and result types before reading or resetting counters.
The default-off serial reader candidate met its local SF10 q9 wire gate
in five pairs, 9,453 → 995 ranged requests at identical bytes, 32.361 →
20.951 s median. SF1 grouped q1, LIMIT, deletes and same-backend cancel
and retry have separate controls. The remaining one-thread DuckDB gap
is approximately 5.9× on the compared configurations. The R4 slot-materialization experiment follows the E1 consumer contract
and its own value-lifetime test. [Parquet delivery runbook](modules/02c-parquet-range-delivery.md#r4-measure-postgresql-slot-materialization)
· [Measurement receipt](modules/fixtures/parquet-window-receipt.json)

| Track | Established evidence | Next dependency and exit |
|---|---|---|
| FDW cardinality and physical cost, 02/19 | #111 merged at `552c1e1c67e` after independent review and hosted CI. Pinned one- and three-file layouts returned `[10,20,30]` with 9 and 19 object requests, estimated 1 and 3 pages, and cost 10.07 and 30.07 planner units. The floating control retained 1 page. Plain EXPLAIN issued zero origin requests. The two-arm cursor kept its initialized pins across an append. | Qualify the accepted projection baseline on pinned q1/q9/q10 before fitting request or lookup costs. A lazy-admission design must preserve the authorized pin across matching scans and portal suspension. Managed costing needs separate compatible-cut visibility evidence. [Reader statistics](modules/02-iceberg-reader.md#foreign-table-statistics-from-live-rows) |
| FDW projection and storage counters, 21 | #106 merged at `b96b5c0bccf` after independent review and hosted CI. The same-pin eight-file broad stock join read 24 ranges and 14,696 bytes versus 48 ranges and 1,635,888 bytes on the baseline. The payload-required control kept the same I/O. The fork verified same-backend counter reset. The paired runner rejects divergent result bags. | Measure pinned q1/q9/q10 on this projection baseline with an independent oracle and wire recorder before calibrating costs. [Cache performance plan](21-cache-performance-plan.md) |
| FDW in-flight cancellation, 02 | #105 merged at `cd30593eedd` after independent review and hosted CI on both Linux packages. The shared fixture covers task-open, projected-column decode and delete-bearing COUNT fallback, signed same-pin retry, statement timeout (`57014`), administrator termination (`57P01`) and transaction timeout (`25P04`). The held HEAD with a 2 s transaction timeout took 5.09 s before the fix and 1.87 s from the observed hold on stock PG19 after it. | Periodic client-disconnect detection, catalog, scan planning, ANALYZE and managed I/O have separate interruption boundaries. [Reader cancellation](modules/02-iceberg-reader.md#in-flight-object-cancellation) |
| Conditional ranges, 06b/21 | #110 merged at `a3395f2f2e8` with scoped conditional and logical-range validation, local-file truncation coverage, held-response cancellation and provider-scoped evidence. | Requalify provider issuance, encryption and revocation before enabling cross-execution reuse. [Conditional range evidence](modules/06b-scoped-read-handoff.md#conditional-ranges-for-a-future-cache) |
| Reader request reuse, 23 | Slice 0 measured the per-statement request shape on both faces against an in-process origin: 9, 27 and 54 requests for a short read, a three-scan join and a twelve-file scan, with the product ledgers equal to the wire record per kind. Slice 1 landed behind `lakehouse.reuse_scope`: with it on, the three-scan statement issues 11 requests instead of 27 and a nested statement 19 instead of 27, with no reuse past a statement and a fresh walk after another engine's commit. Slice 2 landed behind `lakehouse.skip_file_head`: with it on a scan opens its Parquet files at the length the manifest declares and sends no HEAD, a length the store does not confirm is an error, and the twelve-file scan issues 42 requests instead of 54; with both settings on, a three-scan statement issues 8 instead of 27. Slice 3's `validate` mode landed behind `lakehouse.reuse_metadata` (default off): a metadata object an earlier statement stored is asked about with one signed byte and served only on the provider's 304; a refusal fails closed and drops the entry; the request count stays and the bytes fall. [Baseline](modules/fixtures/reader-reuse-before.json) · [Statement scope](modules/fixtures/reader-reuse-scope-paired.json) · [Manifest-length open](modules/fixtures/reader-reuse-length-paired.json) · [Defaults](modules/fixtures/reader-reuse-defaults-paired.json) · [56 small files, scanned once and twice](modules/fixtures/reader-reuse-many-files-paired.json) · [Validate](modules/fixtures/reader-reuse-validate-paired.json) · [SF10 pair](modules/fixtures/q35-reuse-defaults-sf10.json) · [SF1 pair](modules/fixtures/q35-reuse-defaults-sf1.json) · [Host record](modules/fixtures/q35-reuse-defaults-host.json) · [dataserver3 SF10 pair](modules/fixtures/q35-reuse-defaults-dataserver3-sf10.json) · [dataserver3 SF1 pair](modules/fixtures/q35-reuse-defaults-dataserver3-sf1.json) · [dataserver3 host record](modules/fixtures/q35-reuse-defaults-dataserver3-host.json) | Both settings are on by default since 2026-12-06 on the evidence of spec 23 §9: 31% fewer requests on average over the five workloads, and neither setting ever adds one. A statement that scans a table once keeps only the HEAD it no longer sends: on the SF10 guarded q9 that is 56 of its requests. On a table of 56 small files, both settings off against the defaults: 231 → 175 scanned once, 462 → 175 scanned twice. `RESET`, `SET ... = DEFAULT` and the end of a transaction that set them locally return to the defaults in the core as well as in the setting (the smoke's w13). The paired run of the defaults on the LAN rig's SF10 and SF1 data (2026-12-10, bound tables at exact snapshots, server on a WSL2 workstation) shows the HEAD and nothing else on the pinned q35, whose five scans each run once: 113 → 0 HEADs of 2,156 origin requests at SF10 with the median of five 35.8 s → 33.8 s, and 15 → 0 of 278 at SF1 with 4.34 s → 4.03 s; the range GETs are the same in both arms. On dataserver3 itself, with the catalog and the object store on the same host, the same pair: 113 → 0 HEADs with the median of five 77.3 s → 71.1 s at SF10 and 15 → 0 with 8.49 s → 7.66 s at SF1. Cross-statement reuse follows the ordered revocation qualification: the `validate` mode's default and the `root` mode, an amendment of I1, follow a receipt and the owner's sign-off. [Reader request reuse](23-reader-reuse.md) |
| C.2 zero-gap range coalescing, 21 | #114 banked the bounded opt-in adapter. At the pinned SF1 q9 fact layout all eight groups exceed the first-batch limit and neither projected leaf pair touches in any file. A loaded offset index alone still requests four batches’ compressed bytes in the large-group control. | Qualify other SQL shapes with exact projection, per-pull decoder demand and wire measurements. Within-column growth used 513 versus 4,628 Parquet requests with equal bytes in five paired SF1 q9 trials. Qualify other layouts and review the [preference contract](modules/02e-read-window-policy.md) before choosing a default. [C.2 workload decision](21-cache-performance-plan.md#524-large-group-handoff-review-and-decision) |
| Stock reader, 01/02/06 | #53 supplies execution-time FDW COUNT and same-pin fallback. #54/#58/#61 cover effective mapping, enrolled root, real SQL logins, rotation and revocation. #70 runs the [TLS smoke](../../src/test/lakehouse/fixtures/stock-scoped-tls.sh) for those reads and reconnect on verified PG-wire with SCRAM. | The scoped reader now bounds catalog and metadata reads and reuses the approved observation for exact-pin planning. The ordinary external pilot needs a deployed client-network, login and grant-generation test. Governed provider identity follows its own gate. Preserve ordinary/pinned count and denied-sibling controls. [External client handoff](modules/10-downstream-handoff.md#external-postgresql-client-handoff) |
| Governed tables, 01/02/06/08 | #67–69 define BI reuse, provider scope and a verifier for 12 positive SQL executions and six refusals. Current governed results come from synthetic evidence. | Implement and run one provider's protected plan on a real enrolled table. Require exact source pin, actual consumption, masks and distinct effective scopes. Only then qualify reuse and multiple readers. [Verifier](modules/06c-governed-published-read.md) |
| Managed send and recovery, 01/04 | #75–79 qualified discovery, scoped credentials, bounded ledger loads, stale-work refusal and native lookup/finalize after WAL restart. #80 qualified a native WAL authorization hold with zero provider requests and a lookup-only receipt. #81 rejects assigned launcher XIDs, bounds ledger-lock waits and qualifies a process-local Rust prepare handle that can be dropped without a catalog POST. #83 adds the [C preparation ABI](modules/04b-scoped-send-admission.md#process-local-native-preparation-abi), which exposes the exact bounded proposal. #85’s opt-in native 1.14 diagnostic joins role-bound static Send credentials to it after closing the ledger transaction, then discards the proposal. Opt-in 1.16 [dispatches once](modules/04b-scoped-send-admission.md#native-one-shot-dispatch) through the live handle after durable authorization and proves both reply-loss barriers with the static mapping fixture. Opt-in 1.17 supplies separate purpose-checked native session credentials and rejects mapping rotation during preparation. | Qualify actual provider issuance, renewal and revocation, hard-disable fencing, bounded polling and primary promotion. Keep recovered attempts lookup-only. [Publisher handoff](modules/04b-scoped-send-admission.md#native-worker-integration) |
| Managed read visibility, 01/03 | #80 qualified the compatible-pin selector under three PostgreSQL snapshots. #81 certifies bounded Iceberg v2 explicit-`main` parent links with real Lakekeeper metadata. #84 rewinds retained cursors and fixes a missing staged rescan result. Opt-in 1.15 persists a pristine enrollment anchor and reads finalized membership separately from the statement-visible segment IDs. At the lost-reply barrier the independent read-only verifier can now prove the unfinalized child from one observed catalog head, exact WAL proposal, bounded manifest digest and sealed membership. Opt-in 1.18 reads pending facts and original-snapshot overlay bytes through separate private scoped ledger accessors. The Rust/C ABI owns one scoped observation with certified pins and a consuming exact-pin plan. Integration commit `510a6dc94d5` (1.18→1.19) joins the cut into ordinary bound TableAM SQL: scan_begin admission, demand-time install with dual scope preflight, fresh-frame grant recheck (direct grant-row query under an explicit fresh snapshot — a VOLATILE SQL function body cannot honor a pushed snapshot), rescan retention, mid-window revocation refusal and the rotated-scope consistency error; all five drill cases green. The managed COUNT red case is landed (#95/#96, two slices) and the RC statement-isolation campaign (rc-statement-campaign case: fresh cut per statement, stable conservative fallback under external publications, portal-suspended self-join stall with M[v]² join parity and zero re-resolutions) plus the RR held-transaction counterpart (held-snapshot trio + rescan-retained-cut) are landed in the lost-reply drill — which now RUNS IN CI (build-and-test, #101: first CI run caught the count fast-path use-after-free, #100, on its maiden run); retained object lease / provider proof and distinct refusal/timeout telemetry remain gated bands. [Visibility contract](modules/03-managed-visibility.md#certified-retained-ancestry) | |
| Cost and expansion, 02/08/09 | #60 defines per-catalog profiles. #62 qualifies pinned benchmark digests. #66 reduces one projected canary from 4,719 to 16 data range GETs. `scripts/perf/lakehouse_perf.py` (branch `feat/perf-harness`) now carries tpcds (with scale variants), tpch, scan and write suites. **Baseline receipts, release build @ #93 content**: TPC-H SF=1 q1–q10 medians 20.9/355.7/13.7/20.9/21.0/18.7/167.1/29.7/49.9/39.4 s (q2/q7 are the row-transport canaries); write suite: staged INSERT 464k rows/s (1M wide rows), publisher drain 4–10 s, direct-mode hot-path INSERT commit 484k rows/s, COW UPDATE ≈124 rows/s at 10k rows (the measured fragmentation trade of spec 18 §3b). | **SF10 q1 timeout DIAGNOSED 2026-11-24 (corrected)**: reproduces at SF=1. NOT an inlining problem — upstream never inlines multi-ref CTEs (A/B verified: a materialize-always barrier changed no plan). The cost driver is the correlated avg-subplan re-scanning the materialized CTE tuplestore per outer row (O(outer x ctr)); SF1 receipts with the barrier: q4 timeout, q5 8.8s, q6 timeout, q7 6.0s, q8 2.2s, q9 128.6s, q10 3.6s. Remedies are executor-side (memoized/hashed correlated subplans) or a query-shape rewrite. Measure cold/warm dashboard completeness and spend on a qualified profile before selecting an elastic floor or enabling persistent reuse. [Cost evidence](modules/08b-io-cost.md) |
| COW mutation boundary, 05/18 | Spec 18 §3a–3c pin the routing contract (half-routed UPDATE, assert-ref commit, zero-row no-op, mixed-transaction identity, 0A000/55000/40001/40003 table), the fragmentation/maintenance caveat and the FDW write-refusal contract. `cow-boundary-check.py` pins all seven boundary cases green against the existing slice-28 implementation; the 55000-vs-0A000 unaddressable-row correction came from code reading. | DV write (V3), FDW external writes and M4 compaction remain the gated follow-up bands. [Boundary contracts](modules/05-iceberg-mutations.md#boundary-contracts-qualified-cow-profile--implemented) |
| Correlated-agg pullup, 03 | **q1 FIXED 2026-11-24**: `pullup_cte_agg_sublinks` (planner hook, managed_count.c) rewrites the q1 shape — `c1.t > (SELECT avg(t)*k FROM ctr c2 WHERE c1.key = c2.key)` over a foreign-table CTE — into a grouped subquery joined INNER on the correlation keys (one grouped pass + hash probes = O(N+M) instead of O(outer×ctr) tuplestore rescans). Matcher declines fail-safe (SubPlan kept): volatile, non-equality correlation, group/having/limit/window/distinct/setops in the subselect, non-CTE or local-heap CTEs, parallel mode. Receipts (release build): **TPC-DS q1 SF=1 82.3s → 5.0s, SF=10 timeout (>1200s) → 4.2s**; EXPLAIN shows the `agg_pullup` grouped hash join with no SubPlan; `agg-pullup-check.py` pins the shape + decline control green; regress 11/11; PREPARE×7 identical across the custom→generic plan switch with the pullup retained. The second pullup accepts the direct foreign-table correlated shape in q6. q4 still needs repeated-scan and materialization work. | Diagnose each declined shape before extending rewrites. Rebaseline q1 and q6 with exact pins after the cache and estimate changes. |
| Query-shape taxonomy and cost ladder, 19 | Spec 19 fixes the five-family pathology taxonomy (A correlated-agg subplan — q1 fixed by the pullup; B declined correlated subplans — q4/q6 suspected; C row transport — q2/q7; D overfetch — q9/q5; E foreign cardinality), the telemetry contract that makes families self-identifying (fingerprint + per-SubPlan counters + resources, `--telemetry` in the perf driver), the remedy registry (deterministic, equivalence-proven rewrites only), and the cost-model ladder ending in an ONNX-compiled variant selector (≤50 µs p99, fallback-to-L1 on load failure, embedded restricted-ONNX evaluator preferred over a full runtime). | Dependency order is binding: telemetry → taxonomy → registry → L1 regression fit → L2 compiled model; L2 trains only if L1 residuals justify it. First empirical rows land with the 99-query sweep. [Spec 19](19-query-shape-taxonomy-and-cost-model.md) |

| Cross-profile capture, §6.4 (2026-11-26) | **dataserver3 profile stood up and first SF1 medians recorded** (32c Xeon E5-2630L v3, 30Gi, rotational RAID; Garage S3 replacing the twice-wedged SeaweedFS; lakekeeper seeded from the WSL2 catalog dump; same pinned SF1 snapshots). SF1 medians: q1 34.8s, q2 118.5s, q3 18.5s (WSL2 NVMe: 4.8/2.3/~7 — storage-bound ×7-50 as §6.4 predicted). **q6 completed in ~160s** on this profile with pullup-v2 (pre-v2: >1800s timeout) — family-A fix confirmed cross-profile. **q4 classified: NOT family A/B — it is family C/D** (3 materialized CTEs each independently re-scanning the same fact tables from object storage + a 3-way join of the materialized results; no correlated SubPlans). 2-3h on this profile. Collectors captured 195 table_stats + 4,959 column_stats rows across the sweep. | Scan-sharing across CTEs re-scanning the same fact tables is the q4 remedy (registry: C/D lane) — next slice after entry-2. Dataserver3 env recorded in memory: garage S3 on compose alias s3:9000 (no host binding — host:9000 is another service), lakekeeper seeded via full pg_dump (partial seed = broken FKs), datalake flag REQUIRED in meson setup, flex/bison/cbindgen needed, tmp cleaner eats /tmp files. |
| q4 DNF fix: stats hook + pivot fold, 19 §5 (2026-11-27) | **ALL 10 TPC-DS SF1 queries now complete on dataserver3** (first full-completing sweep on this profile). A1 `cte_stats_hook` (gated `lakehouse.cte_stats_hook`) synthesizes n_distinct for multiply-referenced CTE discriminator columns from reference-qual literals — planning input only. A2 q4-pivot fold (gated `lakehouse.q4_pivot`) rewrites the UNION-ALL-of-grouped-SELECTs CTE referenced 6× into per-key FILTERed aggregate clones over a coarsened GROUP BY (spec 19 §5 entry 3 contract: RTE_GROUP groupexprs lockstep law, per-branch FILTER conds, width-descriptor law, mixed numeric/float8 branch coercion). ds3 receipts (3 samples each, fold on, branch `feat/q4-pivot` @ `4d8b467f27e`, CI green): **q4 370.1s median (3/3 consistent; pre-fold: >900s DNF every run)**, q1 2.3s, q2 3.5s, q3 28.1s, q5 23.4s, q6 21.7s, q7 23.2s, q8 0.9s, q9 114.3s, q10 52.2s. EXPLAIN: "folded 6 references into 6 keys", NL chains → Merge/Parallel-Hash joins. Fixture `q4-pivot-check.py` (oracle A/B + decline preservation + mixed types + r7-r9 regression cases). Rounds 7-9 adversarial review: walker NULL-children convention bug (NULL from `CASE` with no outer expression aborted the whole traversal — why ds3's secyear CASE-only refs declined while the fixture passed) found via the ds3 receipt, fixed, CI-verified. PR #102 subsequently merged at `0215c50672d`. | q4 residual: outer join still Merge-Joins with CASE Join Filters at ~95s warm / ~370s cold vs 191ms manual-rewrite experiment — candidate slice: stats on the appended clone columns or join-order work. LATERAL-in-subselect sweep hardening (reviewer-judged ship-safe). Gate-off A/B numbers not re-run post-fix (pre-fix gate-off = 900s DNF baseline). |
### MVP integration order

1. [Stock published reader](modules/10-downstream-handoff.md#external-postgresql-client-handoff) delivers the independent read-only pilot. For hosted use, verify the deployed backend and complete the external grant-rotation and cancellation drill. Provisioning and hosted admission can proceed alongside managed work.
2. Opt in to the one-shot 1.16 test boundary before joining [read-only discovery](modules/04b-scoped-send-admission.md#discovery-and-dispatch) and its scheduler. The scheduler consumes exact claim and grant inputs without gaining authority to resend a recovered proposal. Qualify separate provider-issued temporary Send and Lookup credentials through the opt-in credential adapter, a retiring writer fenced at the provider, and the source/intent WAL horizon on replacement. Reuse both reply-loss drills with the actual scheduler and deployment profile.
3. Qualify the bound managed cut and eligible COUNT with effective-role admission and an enforced object lifetime. Native SQL already joins the bounded observation, fresh committed proof and original-snapshot overlay. Repeat the lost-reply and rewind drill on the intended managed profile before opening a managed preview.

### One-shot native dispatch smoke for 1.16

The original worker made zero POSTs after losing the PostgreSQL authorization
reply. Restart recovered source WAL `0/01D8BF88` and exact reserved intent
WAL `0/01D8E6E8`. After five catalog GETs across the drill, lookup remained
unresolved and parent `7762361749703517515` still held `[10]`.

With a lost accepted catalog reply, the proxy saw one POST and matched its
bytes against the already-flushed intent before forwarding. Restart
preserved source WAL `0/023F4E78` and intent WAL `0/023F6388`. Two catalog
GETs verified child `3822450108288747699` with `[10,20,20]` above parent
`5004875050324735321`. Both cases refused resend and kept `[30]` staged.
These are single-primary fixture samples with separate static Send and Lookup
mappings. [Native dispatch contract](modules/04b-scoped-send-admission.md#native-one-shot-dispatch)

### Purpose-bound native session credentials for 1.17

Wrong-purpose Send and Lookup mappings refused before origin access. A
missing synthetic session token received one scoped S3 `403` before an
intent or POST. Replacing a token at the same mapping OID during preparation
returned `40001` with zero intent and POST. A signed purpose-matched Send
then made one accepted catalog POST. A separately signed Lookup recovered
the exact intent across restart and Trino read `[10,20,20]` at
`4744071831784341871`. The later `[30]` stayed staged. Source and intent
WAL were `0/02A60118` and `0/02A62448` in that local sample.
[Credential adapter](modules/04b-scoped-send-admission.md#native-session-credential-adapter)

### Bounded observation for scoped reads

An exact-pin scoped read resolves one approved REST metadata pointer and
loads one size-bounded metadata object. The planner consumes that same
observation. Scoped reads allow up to 8 MiB for each body and four seconds
per origin request. Gzip expansion shares the metadata byte limit. Oversized
or stalled metadata fails before manifest reads. Current-schema mapping
continues to serve the stock path. Managed execution still needs to prove
the selected pin's compatibility with the enrolled source schema.

On the parent, a valid oversized catalog envelope returned
`[10,20,30]`. The candidate returned `08000` after one catalog call and zero
object requests. An oversized gzip expansion returned `08000` after one
catalog call and one metadata object request. Trino and stock PostgreSQL
agreed on `[10,20,20,30]` at `7887953748271609562`, `[10,20,30]` at
`6364289661650475664` and sibling `[90,90,99]` at
`3088841630106092750`, with 7, 9 and 7 object calls respectively and zero
forbidden-root requests. Single-sample SQL latencies were 25.048, 28.032
and 24.333 ms. These are local Lakekeeper/S3 fixture observations.
[Scoped observation interface](modules/01-catalog-storage.md)

### Historical pending-head verifier evidence

At the accepted-reply-loss barrier, read the unique retained attempt and its
sealed members under a fresh committed ledger snapshot. Verify the exact
binding, body and manifest-list digest against the same bounded catalog
metadata used for ancestry certification. Reuse the read-only verifier.
Keep the original statement snapshot for visible rows and leave generation,
attempt and finalization state untouched. The live verifier now resolves parent `7809961547152552931` for the
old and middle views with overlays `[]` and `[2]` and the accepted child
`4884973408649104829` with an empty overlay for the fresh view. All three
ran before local finalization. One bounded metadata GET and three healthy
manifest ranges supplied their proof. A fourth, corrupt range forced the
safe parent overlay. Missing or mismatched local evidence avoided object
I/O. Zero reader POSTs and unchanged attempt, ownership and member state
held throughout. The subsequent native SQL integration is tracked above.
[Executor acceptance](modules/03-managed-visibility.md#sql-executor-acceptance)

### Scoped ledger reads for 1.18

The first local run took 13.574 seconds. At the one accepted publication,
a fresh committed ledger read found the pending child
`2688773085668657737`, while the held original data snapshot could see
no intent. The old and middle cuts used parent `7777046454610483096` and
returned `[10]` and `[10,20]`. The fresh cut returned `[10,20,20]` on
the child. One reader metadata GET and three valid manifest ranges
established the cuts, with zero reader POSTs. A separate corrupt range
exercised fallback. After finalization, the pending accessor returned
NULL and overlay member 2 still returned the same sealed bytes under the
middle snapshot.

A tenant without grants received `42501`. Missing or invisible members
and changed binding failed with `55000`. A byte cap failed with `54000`.
A newer generation was refused under the held snapshot and the retired
generation failed the fresh scope check. These accessors enable the
[executor join](modules/03-managed-visibility.md#native-statement-cut-boundary).
At the 1.18 accessor revision, ordinary bound scans returned `0A000`.

### Native managed observation ABI

The loopback fixture certifies exact ancestry IDs above 2^53 from one
catalog GET and one metadata GET. Planning reads only the selected
manifest. A changed, missing or duplicate schema, a pin outside the
certified chain and dropping the unconsumed owner issue zero manifest
requests. Failure consumes the owner slot. A C11 test compiled the
generated header and the stock PG19 smoke matched Trino at the two
position-delete pins and the sibling pin without forbidden-root calls.
The local Rust suite passed 173 tests with one manual ignore.

The next #88 join needs the effective-role managed Read grant and the
native membership, pending-proof and scan lifetime integration. Start
with a direct serial append scan in the local scoped v2 profile. Before
output, verify the full cut and exact copied bytes. Existing bound reads
still return `0A000`. [Admission and native ABI](modules/03-managed-visibility.md#admission-before-the-native-cut)

### Enrollment and membership smoke for 1.15

The local fixture kept child `9132704555144924173` unknown while the catalog
had accepted it and the local receipt was still pending. With certified
parent `1263166121538778487`, the old, middle and fresh PostgreSQL snapshots
produced `[10]`, `[10,20]` and `[10,20,20]` by overlaying exactly the
visible segments. One fixture POST and two authorized catalog GETs later,
lookup proved the child and the ledger returned exact members `[2,3]`.
Removing a receipt member in a rolled-back control returned the child to
unknown. The SQL model verifies a conservative parent cut before local
finalization. At this historical revision bound TableAM returned `0A000`.
[Membership contract](modules/03-managed-visibility.md#certified-retained-ancestry)

### Evidence at #81

- **Native hold.** The fork CI receipt records one authorization under two
  concurrent workers, zero provider requests, and a `57014` lost reply. An
  immediate restart recovered source WAL `0/076FF590` and intent WAL
  `0/07704398` with the original proposal bytes and the later member still
  pending. A separate lock test refused after 10,007.369 ms in that run.
- **Managed read model.** The Lakekeeper fixture wrote once and the native
  verifier issued two catalog GETs. Under three PostgreSQL snapshots the
  selector returned exact multisets `[10]`, `[10,20]` and `[10,20,20]` for
  parent `5524602987576199479` and child `6516738430694082503`. Missing and
  expired compatible parents refused the cut. These are model and provider
  fixture receipts. At #81 the bound TableAM path returned `0A000`.
- **Scope of measurement.** These are individual correctness observations.
  Apply the [cloud and runtime evidence rules](RULES.md#10-cloud-and-runtime-evidence)
  and the [smoke receipt format](10-testing.md#milestone-tdd-and-smoke-receipts)
  when promoting either path.

### Managed recovery smoke at the #71 baseline plus the lookup-only driver

In the local ordinary-INSERT fixture, the lost PostgreSQL reply left Trino at parent `8991556753635846896` with `[10]`. The candidate snapshot `3622891792842048566` never entered table history. The catalog recorder saw zero commit POSTs and five table GETs, including the deliberately unavailable and stale responses. Recovery advanced ownership from generation 2 to 5. Segment 1 remained reserved and segment 2 remained pending. PostgreSQL recovered the source and intent commits at `0/029C0428` and `0/029C2350` and retained identical request bytes. The other two local reply-loss cases observed one catalog POST apiece and verified exactly the first member. Each case is one correctness observation. These runs exercise the test ledger adapter and scoped Rust transport on a single primary.

## Historical findings through PR #52

**Managed COUNT and local writes.** On the PR #47 fork a prepared COUNT returned 1 while the same backend scanned `[10,20]`. The executor now takes the ordinary scan for relations with transaction-local write state. The SQL regression covers savepoint rollback, full rollback and commit with one reused generic plan. Compatible published-base and committed-overlay counts still need a membership proof. [Original reproducer and regression](modules/03-managed-visibility.md#first-red-case-for-managed-count)

### Dependency order at PRs #46–52

| Dependency | Merged evidence or current gate | Next consumer |
|---|---|---|
| Public distribution | #46 specifies the release boundary. #47 builds and exercises the serial stock reader. #48 and #51 make the two builds use one C source list and test named fork dependencies under the stock preprocessor. #49 maps the public evidence. | Preserve each flavor's compile, install and pinned read smoke when extending shared code. |
| Scoped enrollment | #50 fixes the meaning of 22 provider/consumer cases. The ordinary FDW role smoke in this slice exercises owner/invoker mappings and revocation during prepared reuse. | Test independently configured and catalog-resolved roots, cross-scope cache reuse and zero forbidden requests before claiming tenant isolation. [Scoped read handoff](modules/06b-scoped-read-handoff.md) |
| Aggregate correctness | #52 fixes the observed own-write managed COUNT regression by using the ordinary scan when the backend has local write state. The FDW upper-path successor subsequently landed in #53. | Every aggregate must agree with its ordinary scan at the same authorized pin, including actual deletes. Neither shortcut establishes a compatible managed base-plus-overlay view. |
| Managed publication | #39–45 supply claims, intent, request retention, bounded lookup and immutable writer preparation. | Join bound SQL capture to the worker, then require the lost-reply one-POST restart and mixed-visibility scan before offering managed append publication. |

## Stock read foundation following PR #46

Base `8ed4cbab0b0`. On upstream PG19.0 (`5c839a2a08b`), the original planner failed to compile at the fork-only RTE field; clean SQL installation returned `0A000`. The [PGXS source package](../../src/backend/access/lakehouse/stock/README.md) now installs and runs the read-only surface on that release. The fork's assertion build passed 243 upstream subtests and 11 lakehouse SQL groups. One final local stock smoke took 12.18 seconds including Trino DDL and cleanup. Stock PG, schema-only dump/restore and Trino returned exactly `[10,20,20,30]` at snapshot `184327008694008591` and `[10,20,30]` at `1130167751514016848`. This sample measures fixture duration. Query p95/p99 and deployment SLOs are unmeasured.

**Dependency identified at #47.** prove the permission-checking role and approved storage root at planning, execution and cache reuse, including owner/invoker views and a denied sibling tenant with zero forbidden object requests. Signed runtime artifacts, multi-node qualification and managed worker recovery remain open. Downstream services pin the interface specification. A service rollout requires a separate runtime artifact and evidence.

## Original review findings at the historical baseline

| Assessment | Evidence | Next action |
|---|---|---|
| **Beautiful** | Immutable object naming and manifest carry-forward repair the original append-history failure. Normal PostgreSQL heap/WAL durability is a sound foundation for staged inserts. The typed batch ABI, projected reads, and decode-on-demand remove work at the right layers. | Preserve these seams. Test old snapshots with an independent reader, and prove ranged early stopping and memory bounds. |
| **Good** | The fork ported to the CF #5631 AM-options contract, added commit-base validation, improved delete/schema handling, added validators and mappings, split the FDW and publisher, and landed dependency audit checks. Fresh local Rust and assertion-enabled SQL suites passed. | Retain the unit and SQL coverage. Extend the required CI path to live success cases, role boundaries, and fault barriers. |
| **Bad** | M3 isolation and cloud parity are incomplete. The all-columns read remains eager. SF10 q1 timed out in the latest receipt, and q2/q3 baselines are unqualified. The benchmark runner lacks snapshot and result-digest qualification. | Fix the test harness, record one comparable baseline and profile the hot paths before choosing the next optimization. |
| **Ugly** | A generic prepared COUNT kept returning 2 after a third row committed. A transaction inserting into 65 staged relations committed with only 64 ledger entries. Managed COUNT also removes query relation metadata, and publication has a remote/local failure window. | Gate the affected paths. Fix COUNT at execution and use durable, exact publication claims with remote reconciliation. Require negative tests before restoring the fast paths. |

## Milestone status

The [milestone status tables](12-roadmap.md#milestone-status) give each
roadmap item's state from M0 through M5, with the record behind it. The
[2026-11-27 audit](20-foundation-audit.md#milestones-and-specification-conformance)
is the review they were measured against. Each section above is the dated
record of its work stream.

## Historical milestone evidence and work queue

- **Implementation briefs.** The [module index](modules/README.md) assigns
  ownership and independent tests for the next wave. Land the shared contract
  and fixture vectors first, then qualify each provider with its consumer.
- **M2 publisher, design reviewed 2026-11-21 against `5b31b230680`.** The [staged recovery slice](modules/04a-publisher-recovery.md) defines the first red test and the proof required after a lost catalog reply. The exact-ID update is implemented. Local send intent and receipt finalization are implemented. Catalog lookup on takeover and the full end-to-end worker crash smoke remain pending. The existing successful-append smoke covers a different gate.
- **Bounded staging for large direct appends (module 05c), merged 2026-12-10 as `490a02fed68` (#239).** A direct append staged every row in the transaction's memory until pre-commit, so a large `COPY` cost memory in proportion to its rows. Above `lakehouse.direct_stage_max_size` (kB, default 256 MB; 0 streams from the first row; on the stock package too) the band now streams: the rows go to the writer tagged with the subtransaction id that staged them, files never mix ids (a flush at every id change), the rollover is by measured JSON bytes (flushed before the row that would cross `lakehouse.target_file_size`), and a subtransaction abort discards by id — the dropped files become orphans, never referenced. The switch is all or nothing: a push that fails catchably (the codec's NaN or infinite-date refusal at render time, an upload failure, a cancel) discards what the switch pushed, returns the entry to staged mode and re-raises, so the refusal comes back loudly at `COMMIT` and no row is lost or doubled; below the threshold nothing changes. Pinned by two Rust unit tests and the fixture's B1–B7 and B9–B11 (B8 is the mutation list) (a 200000-row `COPY` streamed with the entry's context at 512 kB; exactly the savepoint's file orphaned; three subtransaction runs in three files of one snapshot; measured rollover, four files where the estimate would make one; both switch-failure shapes), with mutations for the discard, the id-change flush, the staged-mode push and the switch's reset and discard. Three review rounds: the first found the switch half-switched on a caught failure (rolled-back rows committed, survivors twice), the author found the next window (a first-push failure losing outer rows silently) before the second round ran.
- **The append commit's retry bound and its schema/spec assertions (module 05b §8), merged 2026-12-09 as `a14d7a7545a` (#229).** Spec 07 §2 named `lakehouse.commit_retries`; every append commit passed a fixed 3. The GUC exists now — an integer 0–20, default 3, registered by the shared plan-GUC init so the stock package has it too — and is read at each append commit on both write faces and by the publisher; overwrites never retry inside the writer, which must not re-plan them. Every commit — appends and the publisher's included — also asserts the fresh base's current schema id and the default spec id the files were written for, so a table whose schema or default spec moved between load and commit is a conflict that reloads and re-plans the append instead of a file written against a moved definition. Pinned by a Rust unit test and the pre-existing append-commit wire pin, the fixture's requirement checks and its conflict case counting the attempts at the default (four), at one retry (two) and at zero (one), and the regress `gucs` test. Two review rounds caught false test-plan claims — a test count from a filtered suite, a default-count pin the fixture did not assert — before the third came back clean.
- **The writer's column-type check (module 05b §8), merged 2026-12-09 as `e250673f37f` (#227).** A data file carries the types of the definition that wrote it under the table's field ids, and the write session resolved each written column by name only: a foreign or managed table defined with another type wrote a file Iceberg may refuse to read. `write_table_open` now requires every written column's local type to equal the table's current field type — decimal precision and scale, the timestamp variants and fixed lengths included — and refuses the session with both types named, before any output, on both write faces and in the publisher's publish (a staged table whose rows were defined with other types keeps its segments unpublished, with the refusal in the server log). `create_remote` builds the remote schema from the same local types, so tables we create always match; the one definition `IMPORT FOREIGN SCHEMA` produces that the rule refuses is a `fixed(n)` field, imported as `bytea`, whose `binary` the writer emits as `BYTE_ARRAY`. Pinned by two Rust unit tests (a narrowed type; `binary` for `fixed(16)`), the FDW fixture's `ev_narrow`, and the managed cow path in `managed-analyze-check.py`; a review round proved the import claim wrong before it was corrected.
- **The v3 tombstone slice's review advisories (#219), merged 2026-12-09 as `73ab4674c9`.** While a managed v3 tombstone is pending, only `ADD`, `RENAME` and `DROP COLUMN` had been refused ahead of the statement; an `ALTER COLUMN TYPE` that changed only a typmod, `DROP NOT NULL`, `SET NOT NULL` where a validated `CHECK` already implied it, or `ATTACH PARTITION` of the table still went through, and the table then read as `managed capture source schema changed` until the ledger row was removed or the table dropped, because the fresh enrollment its hint asks for is what the tombstone forbids. The hook now classifies each `ALTER TABLE` subcommand by the fingerprinted field it changes and refuses those ahead of the statement (`0A000`), `ATTACH PARTITION` included, for the relation's owner; a default, statistics, storage or identity change, and `SET NOT NULL` on a column that is already not null, are left alone, and without a tombstone nothing changes. A DELETE with capture on, in a database below extension 1.34, is refused with the version it needs instead of the anchor message. Spec 18 says what the slice does beyond its tests: the `ANALYZE` drain, a drop from an older snapshot, the ledger read's cost, and that the ways out are the drop or removing the ledger row. Fixtures `managed-capture-binding-check.py` and `managed-v3-delete-guard.py` carry the pins; mutation rounds by two reviewers and the implementer leave every mutant caught but two: the `FOR VALUES` form of the attach, and the drop-expression branch, which cannot be reached on a capture-bound table. Four review attempts were cut off by a usage limit; the fourth was resumed and gave the clean verdict, and left four advisories recorded on the pull request: two messages still speak of reconciling the tombstone, the `FOR VALUES` attach is unpinned, the drop-expression refusal is unreachable, and a `NOT NULL` constraint dropped through a parent is found by name where core finds it by column.
- **FDW direct append, module 05b (#223), merged 2026-12-09 as `074ce6e75a0`.** A foreign table opts in with `OPTIONS (writable 'true')` and takes `INSERT` and `COPY FROM` directly into its externally owned Iceberg table: rows are staged for the transaction with their subtransaction id and committed as one append snapshot per table at `XACT_EVENT_PRE_COMMIT`, in first-write order, through the unchanged writer; the writer's row codec moved verbatim into a shared source so both faces stage byte-identical rows. `UPDATE`/`DELETE`/`TRUNCATE`/`MERGE` stay refused by core; every table without the option keeps the read-only refusal (T6). `IsForeignRelUpdatable` reports the INSERT bit for every lakehouse foreign table so that T6 keeps its `0A000`; the begin hooks refuse, before any request, a non-writable table, a zero-column table, a time-travel pin (including one a view definition carries onto the target), `ON CONFLICT DO NOTHING`, `RETURNING` a system column and a non-Boolean `writable` value; the batched path is skipped where core's batched insert projects no `RETURNING` rows. Qualified by F1–F11 of module 05 on the fork build and the stock PG19 package (`fdw-direct-write-check.py`, pyarrow as the independent row oracle; a moved `main` rebased once; a lost reply `40003` with one snapshot), the two-session case probed live by the first review (both sessions commit, two snapshots), the regress `fdw_writes`, and two clean-context reviews whose advisories became pins (NaN refusal on both faces, zero-column refusal at begin, `HV005` on both paths, the first-write order across six pairs). Follow-ups are tracked in module 05b §8: a column-type check at the first staged row, `lakehouse.commit_retries` and `AssertCurrentSchemaId` on appends for both faces, and a bounded-memory COPY.
- **Column DDL on managed tables (#199), merged 2026-12-08 as `b2f25546dde`.** The staged read decoded each ledger segment under the table's current columns and skipped the ones that did not decode: on a staged table with rows `ALTER COLUMN TYPE` swapped an empty rebuild in, `ADD COLUMN` hid the rows written before it and `DROP COLUMN` the rows written while the column existed, each while `count(*)` kept answering from the ledger (regress `managed_ddl` is RED on the base with `0 rows` after each). A managed table's layout is now fixed once it has an identity or any legacy segment: `ADD`/`RENAME COLUMN` refused (`0A000`) for the owner, through inheritance and partition parents too, with core's NOTICE kept for `IF EXISTS` / `IF NOT EXISTS` and for a child that already has the column; `DROP COLUMN` refused while unpublished rows exist; rebuilds (any `ALTER TABLE` rebuild, `REFRESH MATERIALIZED VIEW`, `SET ACCESS METHOD` both ways) refused before a row moves, under SPI too; a segment that does not decode fails the scan instead of vanishing; a row stored under an older layout reads padded. The hook that carries the refusals runs in every database the library is preloaded into and matches no relation where the extension is absent. Ten adversarial review rounds (findings 7, 5, 2, 4, 6, 3, 2, 3, 1, 0), every rule mutation-checked; the integrity gaps the reviews surfaced are tracked in spec 22 §2.2.
- **Capture of one managed v3 DELETE in PostgreSQL WAL (#140), merged 2026-12-08 as `e931b28a6b` (extension 1.34).** At the enrolled, unpartitioned v3 anchor a matched DELETE was refused with `0A000` and wrote nothing. Extension 1.34 adds `lakehouse.managed_v3_tombstones`, a WAL-logged heap ledger for one pending DELETE per managed relation, behind the superuser setting `lakehouse.experimental_v3_delete`, off by default. Reads and COUNT honor a committed tombstone under the statement snapshot, once the captured position is proven live under the pinned deletion vector; a second physical target, an append over the tombstone and a binding transition are refused. The first adversarial review found two blocking defects (a relation with a pending tombstone could be neither dropped nor, after a column change, read or re-enrolled) and fourteen smaller items; the fix round makes a drop discard the pending tombstone, refuses `ADD`, `RENAME` and `DROP COLUMN` while one is pending, and adds eight Rust tests for the liveness proof. The branch was rebased onto five bases in two days as other pull requests landed, and its migration renumbered twice, to 1.33 and then 1.34. [Fixture](../../src/test/lakehouse/fixtures/managed-v3-delete-guard.py) `--local-delete`, with an immediate restart. Two full xhigh reviews, the second clean; two more attempts were cut off by a usage limit. The clean review left nine advisories. Native commit preparation and dispatch, child membership, lost-reply recovery and reclamation remain gates before enabling v3 by default ([spec 18](18-anvai-lake-dml.md#experimental-local-delete-at-a-v3-anchor)).
- **Reader-performance handoff and its fourth reconciliation (#139, corrected by #210), merged 2026-12-08 as `19f3db9b54` and `17ba371fb8`.** The handoff of 2026-12-03 proposed an in-statement reuse lane on the strength of a q35 re-scan regression it attributed to lost reuse. Its fourth reconciliation closes that claim as false (spec 21 §1 attributes the amplification to plan placement), records the reuse as implemented and on by default, and names what is still not measured: whether the reuse itself moves q35. #139 merged with three statements that #208's landing had made stale; #210 corrects them and records the flag-matrix receipt, q35 at 128 range GETs with window growth on a commit that carries the defaults, which is not a paired run of the defaults. [Handoff](handoffs/reader-perf-2026-12-03.md)
- **Managed `COUNT` for a grantee (#197), merged 2026-12-07 as `f0b51671b8b`.** The COUNT rewrite resolved `lakehouse.managed_count` by a name resolution that checks schema `USAGE` as the current role, so a grantee with `SELECT` on a managed table was refused for the extension's schema (the fixtures had been granting `USAGE ON SCHEMA lakehouse` to readers to get past it). The functions are resolved from the catalog, cached per backend and re-resolved on `pg_proc` invalidation. Regress `managed_count_grantee`; one review round.
- **The FDW's trivial `count(*)` beside the parallel twin (#182), merged 2026-12-07 as `022e9d4d5c9`.** With the parallel twin offered and parallel costs tuned low, `count(*)` planned `Aggregate → Gather → Parallel Foreign Scan` and read every file — at default costs too on an analyzed 240,000-row table — because the upper-path hook required the cheapest total path to be a foreign scan. No twin is offered when the statement's FROM is exactly this table; the count path is parallel-unsafe; the count path is offered from any foreign path as belt-and-braces. `fdw-parallel-check.py` pins it on fork and stock; seven review rounds.
- **Legacy publish durable claim (#150, design #195), merged 2026-12-07 as `48b7d01623b` (#196).** A legacy publish stamps a content-derived, ledger-scoped operation marker on every commit, reconciles against the catalog's snapshot log before emitting, checks its own freshly loaded base on every attempt, and verifies the carrier before the flip: the crash between `commitTable` and the flip, an ambiguous commit outcome, two publishers of one table, a set that grows between attempts, the no-Conflict window a lost reply opens, and two ledgers on one remote table each commit no segment twice (spec 15 §4.3.1; [the fixture](../../src/test/lakehouse/fixtures/legacy-publish-marker-check.py), nine scenarios (A–I and C2; there is no F), on its own CI server). Extension 1.32: the ledger identity is a configuration sequence, carried by `pg_upgrade` and dump/restore; a database below 1.32 kept the pre-protocol path under a server-log line until the 0.1 collapse (#418). Three xhigh review rounds and a CI round, every finding real and fixed. Its remaining gap, the claim-identity questions on bound relations (#201), is the next row.

- **Legacy segments beside bound relations (#201, design #209), merged 2026-12-08 as `4547dd48266` (#212).** The design review retired the tempting fix — stepping over legacy carriers in the certified walk would have served uncertified rows as certified reads, because a certified pin is the full cumulative table state — and recorded that the freeze such a carrier causes is the enrollment contract failing closed. Decided and landed (extension 1.33): the legacy publisher refuses a certified publication target with `0A000` before emitting, and again on every commit attempt's fresh base (the rule-3 closure, as a dedicated commit failure), so a bound publish landing mid-emission is caught too (reproduced end to end in review); the worker's discovery skips capture-bound relations (`lakehouse.legacy_publish_pending(regclass)` is its predicate); `lakehouse.ledger_drop_legacy_segments(regclass)` removes the stranded ledger rows of a bound relation. `reclaim` is deferred until a restore procedure needs it. Recorded consequence: a legacy-only relation pointing at a table another relation certified-writes to still fails each cycle by design (spec 15 §4.3.2). Review rounds from the design (#209) through the last delta review, the first a BLOCKER in the design itself; a delta review found the race path surfacing as `08006`, fixed with a dedicated failure, and the last reproduced the race end to end (PR #212 records the driver and its receipts).

- **Spec 22's P1 rows and the DROP TABLE P2 from the #199 reviews (2026-12-08), merged as `ea28808caf0` (#214, extension 1.35).** "ATTACH PARTITION of a staged table crashes" was never about partitions: `VALIDATE CONSTRAINT` crashed the same way. Both read the table through `ATRewriteTable`'s validation loop, in the per-tuple context core resets every row; the scan formed each row's heap tuple in that context and the slot freed it again at its next clear — a double free that corrupts a release allocator silently (the next statement, anywhere, segfaults) and trips `pfree called with invalid pointer` under assertions. Rows are formed in the slot's context now; ATTACH, routing through the parent, DETACH and VALIDATE all work. Two guards in the #199 hook: the identity keys (`table`, `endpoint`, `warehouse`, `s3_endpoint`) cannot be re-pointed once the table has an identity or any legacy segment, and `write_mode` cannot flip while unpublished staged rows exist (`SET (write_mode = 'staged')` pins the mode and is allowed; the session GUC still resolves a table without an option, so pin such a table). `DROP TABLE` takes its legacy ledger rows with it (1.35 composes #140's tombstone collector with that). The review found a BLOCKER in the guard itself — a bare number as the option's value crashed the backend cluster-wide (`strVal` on a non-String node); the omitted-value variant (a NULL arg, which `IsA` does not guard) surfaced while fixing it — both closed and pinned with the exact statements. Green on the release-type build and under assertions + ASAN (the `lakehouse` suite, no report); the fixture battery on the final build, 36 runs, 0 failures, 0 crashes (PR #214 records the count and the runs). `count_elision` had relied on the hazardous flip to fake a cow table; calibrated to a real one.
- **Files written before an added column (#224), merged 2026-12-09 as `f02a215572f` (#226).** Probing the last open row of #199's reviews (spec 22 §2.2) found the unscoped reader refusing a whole scan when one live file predated a projected column (`column "extra" not in parquet schema`): any attached or staged table whose remote schema had grown was unreadable. A column a file provably lacks reads NULL now, as an all-NULL array of the column's own type — optional in the table's current schema, without an initial default, and every root field of the file carrying a positive Iceberg field ID, none the column's; among the fields spelled like a column the one carrying its ID is it, so a dropped column's reused name never stands for the new column (the format: a column is its field ID). The absence of a name alone stays the schema-drift error (a file without field IDs, a rename — reported with the spelling the file carries — a required or defaulted column). An equality delete keyed on the absent column meets NULL in every row: a NULL key deletes them all, any other value none. The bound path is unchanged; its admission refuses changed field IDs before any file opens. Seven Rust tests and the CI fixture `schema-evolution-read-check.py` pin it — two local tables on one remote table across REST schema commits, an added column then a drop and a re-add under a new ID, files that lack the column and files that carry it, predicates over both — and two mutants fail at their steps. Review: a clean-context round found the reused name (MINOR) and two advisories, a second was clean with four advisories, a delta round found a wrong clause in the spec text (MINOR) and one advisory, and a second delta round was clean with three advisories; all taken.
- **Adopting the published base (module 03), merged 2026-12-10 as `5708c95cbad` (#243, extension 1.38).** A staged table read nothing until it published a row of its own, and a publish with nothing staged was a no-op, so a table attached to an existing remote table — or re-attached after a logical restore (#240) — showed none of its published rows. `lakehouse.adopt_base(t)` adopts the remote head with a zero-row published marker and the table reads at once: for the owner, refused with unpublished staged rows, for a pinned table, without an identity, and while the table's history carries a segment of this database's ledger ahead of the ledger's highest (`lakehouse.ledger_max_segment()`) — the sign of a ledger restored without a rotation. Regress `managed_adopt_base` (every offline refusal with its SQLSTATE, message, DETAIL and HINT — a NULL target, a heap table, a table without identity, one with capture state, one pinned to another write mode, the dead endpoint, unpublished staged rows, a time-travel pin, the owner check — and that nothing is recorded), the capture-binding fixture (the enrolled table's refusal, no request), and the dump/restore fixture at that merge (refused before the rotation and `1,2` at once after it; a fresh table `<none>`, then `1,1,2,2,3`). The staged base is an explicit pointer, `managed_tables.base_snapshot_id`, which the publisher sets to the snapshot it committed — no longer the numerically largest published snapshot id, which is not the newest when an adopted base or another engine's snapshot outnumbers a later publish (this stack mints ids from the clock, the bound transports and other engines at random), and no rule over the ledger's segments either, since segment ids are minted at staging and need not commit in order: a relation whose pointer says 100 with a published segment at 900 pins the scan at 100, and one without a pointer falls back to 900 (regress `managed_adopt_base`); after a reconciliation-only cycle the publisher orders the carriers and the current base by ancestry.
- **The table identity travels with the table (module 03), merged 2026-12-10 as `909640ebf81` (#247, extension 1.39).** A managed table's identity is a row keyed by the table's OID, which no logical dump carries, so after a restore the table had none and it was re-made by hand (#240). `attach_table` now writes the same facts by name into `managed_table_attachments`, a configuration table `pg_dump` carries; `lakehouse.reattach_dumped_tables()` rebuilds the attach rows from it for the tables the caller owns (a missing table, a non-managed one or one not the caller's is skipped with a WARNING; a record whose server is missing refuses the call as a whole) and rotates the carried ledger identity itself while the ledger has produced no segment; the record follows a RENAME, a SET SCHEMA and a renamed schema — a stale record already under the new name is replaced — and dies with the table; a temporary table takes none. The record table is heap whatever the session's default access method. Regress `managed_reattach` (a hand-made restore, every skip, the renames of a table, a schema and a table moved to its own schema, a partitioned parent, a quoted name off the search path, a temporary table, the drop), the dump/restore fixture's second restore (the records in the dump under a renamed table's new name, one call returning 2, the identity differing from the source's, `adopt_base` with no refusal) and the delete-guard fixture's upgrade under `default_table_access_method = lakehouse` (the record table heap).
- **Identity hygiene, admission and the owed pins (module 03), merged 2026-12-10 and 2026-12-11 as `8f53b1a5789` (#257, extension 1.40), `1f2a60b00e4` (#260, extension 1.41) and `1e25e9f1986` (#263, extension 1.42); the pins as `daab1fdd90b` (#258).** The advisories of the #247 reviews, of the reviews they earned, a refusal CI met and a probe, in three slices, and pins earlier reviews had asked for. A dropped schema takes the by-name records that name it, and the record keeps the server's catalog name. `attach_table` refuses a temporary table — its attach row and the rows staged for it outlived the session that created it — a relation that is not a table (`42809`), a NULL target (`22023`) and a relation the caller's `regclass` no longer names (`42P01`), and reads the catalog under its own `search_path`. The writer refuses an identity on a temporary table at the first write, whichever way it was named — an identity in `WITH` options left a staged row in the ledger after the session — and `reattach_dumped_tables()` skips a record naming one, so no path gives a temporary table an identity. Every table the extension's scripts create is heap, whatever the session's default access method: an upgrade script that named no access method created a managed table under `default_table_access_method = lakehouse`, and a managed table refuses the indexes they build. Pinned: regress `managed_reattach` (the identity refusals of the three slices by SQLSTATE through one helper; each reverted alone turns its pin red, and the writer's shows the leak it prevents), `version` (PUBLIC's privilege on the record table, the function's `search_path`), the capture-binding fixture (a read after `ADD COLUMN` on a capture-bound table is refused `55000`), the dump/restore fixture (`adopt_base`'s two catalog refusals by SQLSTATE, and the reconcile-only publish's base pointer — a lost flip made by hand is repaired by the next publish, which emits nothing), and the install-and-upgrade fixture, in CI's job: the extension installed at 1.0 and upgraded to the top under `default_table_access_method = lakehouse`, every extension table heap.
- **`attach_table` names its argument refusals (module 03), merged 2026-12-11 as `58053e245cb` (#267, extension 1.43).** The second batch of review advisories around `attach_table`: a NULL `identity` failed on the attach row's own constraint — `23502`, the constraint's message, nothing written — and a NULL `server` was reported as `server "<NULL>" does not exist`; both are `22023` now, "an identity must be named" and "a server must be named", before any row is written — the message changes, not the outcome. No reader or writer change: one function is replaced by an upgrade script and one C comment is extended. With it, two test-hygiene notes of #258: the dump/restore fixture's `refusal()` helper joins its fields with ASCII SOH instead of `|` (a message or a hint may contain a pipe, and the separator must not be whitespace, which the fixture's `q()` strips from the ends), and the re-attach's temporary-table gate says in its comment that a record may name another session's temporary table by its `pg_temp_N` schema — the catalog lookup finds it by name, and the gate skips it alike. Pinned: the regress case `managed_reattach` (each check removed alone returns `23502` and the constraint's message, or `42704`, where the pin expects `22023`), and `version` at 1.43. Review: a clean-context round was NOT CLEAN (a C comment taken from an advisory without a probe of the author's own was false, and the helper's unit-separator join broke on a refusal without a HINT); the second was clean.
- **Bound reads across additive schema evolution (module 06b, spec 05 §4), merged 2026-12-11 as `e8ea795faeb` (#269).** A bound (pinned) read refused a table whose retained schemas differed in any field — `0A000`, "evolved bound reads require identical field IDs, types and requiredness" — and its file rule refused any Parquet file lacking an expected ID, so one optional column added to a table made every bound read of it fail, while spec 05 §4 lists the addition as transparent and the unscoped path reads it as NULL (#224). The admission reads schema order: a field an earlier schema lacks was added by the snapshot's time — admitted when optional and without an initial default, the files written before it reading NULL for it and only those (the admission names the IDs a file may lack; every other missing ID stays the file-open refusal); a field only a later schema has does not concern an earlier snapshot; a snapshot whose schema dropped a field, and a field two schemas disagree on in type or requiredness, are refused. Pinned: unit tests `bound_reads_admit_a_table_that_added_optional_fields` and `a_scoped_read_reads_null_only_for_the_fields_the_admission_named`; the scoped-read fixture's `historical-schema-add-column` case — Trino adds a column, the bound foreign table reads the earlier rows with NULL for it and Trino's counts for predicates on the column — and each of the three parts reverted alone turns that case red.
- **Bound reads across a dropped column (module 06b, spec 05 §4), 2026-12-12.** A pinned reader resolves retained equality deletes by historical field ID even when a catalog restores an older schema ID. Dropped fields remain private to the delete evaluator. The scoped-read fixture covers drop, name reuse and the same delete before and after a drop. Rust tests cover a NULL key, rejected schema changes, lineage, projection and worker export.
- **Initial defaults on the unscoped read path (spec 05 §4), merged 2026-12-12 as `36b32b87898` (#273).** Spec 05 §4 listed "add column with initial default" as transparent and recorded that it was not read yet: the column map gave a defaulted column a file lacks no absence, so a table another engine evolved with `ADD COLUMN … DEFAULT` could not be scanned with that column projected. The unscoped path now reads the schema's `initial-default` from the files written before the column — a constant column, never NULL, for boolean, int, long, float, double and string defaults in either spelling the writers use; an equality delete keyed on the column meets the default in every row of such a file. A file that spells a dropped column under the column's name lends no row-group statistics to a predicate on the column: on unscoped reads the pruning resolves a column only through the field that carries the column's field ID — a field under the column's own ID still prunes, projected or not, and a file without field IDs is pruned by name — where `grade = 8` against such a file's bounds `9..9` had lost rows that all read 8. A default of a type the reader does not carry stays the schema-drift error, and the bound path still refuses a defaulted addition at admission (spec 14 row 8). The Iceberg format defines column defaults for format version 3 (the REST catalog refuses a non-null default on a version-2 table) and the managed writer emits version 2. Pinned: unit tests `a_defaulted_column_added_after_a_file_reads_the_default`, `an_int_and_a_float_default_read_as_their_own_column_types`, `a_constant_column_carries_a_carried_default_and_refuses_any_other`, `the_column_map_names_what_a_file_lacking_a_column_reads` and `an_initial_default_becomes_the_value_of_the_rows_that_predate_it`; the new fixture `initial-default-read-check.py` — Trino writes a version-3 table, the REST API adds the defaulted column, an unscoped foreign table reads Trino's rows and counts, the column is dropped and re-added under a new ID over a file that spells the dropped column — with the default's materialization reverted alone failing on the old error and the pruning fix reverted alone returning two of the four rows.
- **Local baseline.** 118 Rust tests passed and one manual benchmark was ignored. A clean assertion-enabled native build passed 243 upstream regression subtests and all 11 lakehouse SQL groups. Fork CI passed on PRs #27 and #28. See the [review receipts](16-release-reassessment-and-scale.md#evidence).
- **First mutation and catalog dependencies.** The [Trino and PostgreSQL smoke](../../src/test/lakehouse/fixtures/cow-delete-guard.sh) starts with rows 10, 20, 30. On parent `839fca8c668`, the managed DELETE accepted a rewrite after Trino had removed row 20. Both managed UPDATE and DELETE now refuse that snapshot with `0A000`. In a separate transaction, a concurrent Trino position delete causes PostgreSQL COMMIT to return `40001`, and Trino sees exactly 10 and 30. A Rust catalog fixture applies an append, returns a gateway timeout and verifies one POST plus a subsequent read of snapshot 101.
- **M2 local claim provider (1.4).** On parent `c6884a1df59` the new SQL test stopped at missing bound-segment storage (`42703`). The [implementation and cutover contract](modules/04a-publisher-recovery.md#local-claim-provider-in-extension-14) and [live smoke](../../src/test/lakehouse/fixtures/publication-claim-check.py) cover fresh install and upgrade, competing claimants, rollback, exact replay, late staging, a second target and legacy publisher isolation. An assertion build passed all 243 upstream and 11 lakehouse SQL groups. On the local fixture, a 1024-member claim over 8 MiB of previously sealed input took 40.1 ms on fresh install and 34.3 ms after upgrade, one client-side sample each including psql startup. An immediate PostgreSQL restart took 1.52 s and recovered the exact two-member claim. Trino read row 42 in the one newly introduced snapshot while the bound row remained pending. The foreground TableAM still writes through the existing protocol. Remote recovery and a publication latency SLO remain open.
- **M2 send intent and receipts (1.5).** With the new smoke on parent `9ea7c116f55`, the first generation transition fails with `42883`. On the candidate, one of two sessions receives authorization. Its WAL commit record is present at the local flush position despite session-level `synchronous_commit=off`. The fixture restarts PostgreSQL immediately, observes a lookup-only hold, fences the stale owner and verifies rollback and exact-member finalization. The first local restart sample was 1.42 s. The [1.5 transition contract](modules/04a-publisher-recovery.md#send-intent-and-receipts-in-extension-15) identifies the remaining catalog and worker integration gates.
- **M2 prepared append provider.** The [catalog module](modules/01-catalog-storage.md#prepared-staged-append) pins the exact outgoing bytes to the bound table and `main`. The parent `1f6b8fec333` fails to compile the test at the absent prepared-append API. The HTTP fixture compares emitted bytes with the prepared bytes, inspects the UUID/ref/schema/spec requirements and operation markers, and records one POST after a gateway timeout. The empty-ref and moved-binding cases run without POSTs. At that slice the integrated worker and lookup were open. PR #43 later supplied the lookup provider.
- **M2 proposal retention (1.6).** The smoke failed on parent `4792ed6749f` at missing proposal storage (`42703`). The Rust provider also accepted a request larger than the ledger limit on the parent. The candidate retains exactly 1,044 fixture bytes after a locally flushed authorization and an immediate PostgreSQL restart (1.32 s in the first local sample). A digest-only 1.5 attempt remains reserved through upgrade. The test exercises digest and size rejection, one authorization under contention, two exact completions, and one later segment still pending. [1.6 upgrade and recovery contract](modules/04a-publisher-recovery.md#exact-proposal-retention-in-extension-16)
- **M2 catalog acceptance lookup.** The new test fails to compile on parent `8e5f7f2ecf0` at the missing lookup provider. The HTTP fixture observes an inconclusive lookup before the original request, one accepted POST with a lost reply, and a second lookup that proves snapshot 101 under head 102. Changed manifest bytes, a stale branch, a replaced UUID and contradictory markers remain unresolved. The snapshot writer checks its manifest-list digest against the persisted Avro bytes. [Lookup contract](modules/01-catalog-storage.md#acceptance-lookup-for-a-retained-proposal)
- **M2 bounded manifest verification.** The test fails to compile on parent `9022ea5d1f0` at the missing scoped digest adapter. The candidate reads exactly the allowed size, rejects an oversized or missing object, and uses one ranged GET for a healthy S3 fixture. A stalled fixture read returned in 500.74 ms under a 500 ms deadline in one local sample. The catalog test uses actual object bytes, rejects a different bound root and sees a changed object on a fresh lookup. [Bounded lookup contract](modules/01-catalog-storage.md#acceptance-lookup-for-a-retained-proposal)
- **M2 immutable append preparation.** The tests fail to compile on parent `bc536425614` at the missing writer prepare and create-only entry points. Preparation writes actual Parquet and Avro, preserves the parent manifest, and makes no catalog POST. Stale pins and oversized child lists leave the metadata directory unchanged. A local create collision preserves the original bytes. The SeaweedFS fixture returned 200 on the first create-only PUT and 412 on the collision, with the original body intact. [Writer preparation contract](modules/04a-publisher-recovery.md#prepare-immutable-writer-output)
- **First.** The 65-relation capture regression landed. Managed COUNT executes at runtime and guards SPI fallback against recursion. Its base-and-overlay proof still needs qualification. FDW COUNT landed as a shared, execution-time one-row upper path — live receipts (manifest-count parent, visible-row child, prepared freshness, owner/invoker views) run in BOTH native CI jobs via fdw-count-check.py. The private local segment-to-claim mapping landed in extension 1.4. The 1.5 send fence and exact receipt are implemented. The Rust catalog provider can prepare and submit one immutable append request. Extension 1.6 persists the exact proposal. The read-only catalog lookup provider is available. The Rust lookup verifies the manifest list through scoped, bounded storage reads. The writer can prepare real immutable manifests from a verified pin. Next come verified capture binding, worker integration, end-to-end publication and the compatible-pin visibility model. Keep delete-bearing rewrites gated until the reader and writer agree on physical ordinals and applicable deletes.
- **Second.** Qualify row-group laziness, bounded and cancelable I/O, cache scope, and byte/memory counters. Land the remote positive smoke and result-digest runner in CI.
- **Third.** Profile SF10 and one concurrency workload. Use the measured time split to decide between fewer planning calls, batching an exact aggregate, or improving a join/rescan path. Keep page-index work independent.
- **Milestone completion.** Follow the [TDD and smoke protocol](10-testing.md#milestone-tdd-and-smoke-receipts) and record PASS, FAIL, or NOT RUN against each named gate.

Historical slice notes and receipts are in the [handoff](HANDOFF.md) and [takeover notes](HANDOFF-TAKEOVER.md). Dates, commit IDs, limitations and raw measurements belong with the receipt.

### 2026-12-20 · bounded file summary qualification

[08h](modules/08h-published-join-controls.md#reproduce-the-local-controls)
adds local controls for immutable inventory reuse and private FJQ1 pipes.
[Lookup tests](../../scripts/qualification/test_pinned_catalog.py) exercise
revocation, TTL, contention and bypass. [Exchange tests](../../scripts/qualification/test_published_join_exchange.py)
exercise malformed replies, replay, cleanup, timeouts and separate credits.
These are local correctness checks only. Hosted placement remains open.

### 2026-12-25 · stock reader against native copies at SF10

[A comparison](modules/fixtures/stock-heap-equality-sf10.md) of the 103
TPC-DS statement files on stock PostgreSQL 19: 95 return the same row count
and typed digest on the Iceberg foreign tables and on native copies at SF10,
the other 8 were compared at SF1 only and are equal there, and no pair of
complete results differs. The
native copies were filled through the extension's own full scans, so this is
not an independent reference, and the R1 gate stays open.
