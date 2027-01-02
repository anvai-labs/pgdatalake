# 06o · Scan evidence delivery ledger

2027-01-01 · A [support record](06h-lake-io-frame.md#support-record-v1)
says what a build can run and what was tested. The list is empty, so no
host is admitted to run a scan unit.

2026-12-31 · The [Reader kit](reader-conformance.md) carries the table and
both units of the F2 handoff, written without the Rust crates. The
recorded F5 and F6 cases read the same table. Both
[list their evidence by clause](06h-lake-io-frame.md#f5-evidence-by-clause).
Real hosts remain open.

2026-12-31 · The [parallel fixtures](06h-lake-io-frame.md#f2-evidence-by-clause)
move the catalog after the leader plans. Workers keep the leader's rows
and files on both table faces. F2 now lists its evidence by clause.

2026-12-31 · The [handoff replay](06h-lake-io-frame.md#reader-vectors)
reads both tiles on two synthetic hosts from the same units. No executor
accepts a unit.

2026-12-31 · A [host contract](06o-grouped-controls.md#host-contract)
for Arrow membership is proposed. It takes its proof from the finished
aggregate and keeps the full cost estimate. *(2027-01-01: approved, and built
behind a switch as SP13.)*

2026-12-31 · The [test producer](06o-grouped-controls.md#producer-selection-before-conversion)
funds physical indexes through the last host borrow. Scratch refusal
keeps every live row. [Host adoption](06o-grouped-controls.md#conditions-for-host-adoption)
remains gated on visibility and consumer proofs.

2026-12-31 · The [F2 retry cases](06h-lake-io-frame.md#reader-vectors)
check callback counts, tile boundaries and the last permitted read
on one synthetic host before and after renewal.

2026-12-31 · The [F1 delivery input](06h-lake-io-frame.md#f1-portable-delivery-expectations)
specifies cross-major expectations. Two native recorded routes
check the projected batches. Binding work remains gated.

2026-12-31 · The [ScanUnit version examples](06h-lake-io-frame.md#scanunit-execution-versions)
replay crossed routes, missing support and generation mismatches
before simulated dispatch. Announcement and runtime support remain open.

2026-12-31 · The [cursor budget](06o-grouped-controls.md#producer-selection-before-conversion)
originally covered only temporary witness selection. The live index
vector has a separate lifetime.

2026-12-31 · [Pinned PostgreSQL controls](06o-grouped-controls.md#pinned-postgresql-controls)
compare the original query and an explicit grouped producer through
both adapters. Managed auto remains observational in the fork.

2026-12-31 · [Producer selection](06o-grouped-controls.md#producer-selection-before-conversion)
now exercises the final live positions before typed conversion in the
Reader test build. An independent outer cursor retains every visible row.

2026-12-31 · [Direct membership](06o-grouped-controls.md#standalone-parquet-membership)
checks the five-table result across pinned Parquet files in the Reader
test build. The host retains joins and exact sums.

2026-12-31 · [SIMD results](06o-grouped-controls.md#simd-synthetic-result)
show lower medians for both ordered shapes at two batch sizes. Only
clustered input at 8,192 rows separated the ordered timing ranges.
No adoption or cost change follows.

2026-12-31 · [Full blocks](06o-grouped-controls.md#simd-for-ordered-membership)
must be checked in the selected vector loop. Exercise supported lower
x86 levels as well as the baseline and detected level.

2026-12-31 · The [SIMD comparison](06o-grouped-controls.md#manual-simd-comparison)
keeps the adaptive control and changes batch boundaries on the same
input. The ignored timing test requires its own reservation.

2026-12-31 · [SIMD adapter checks](06o-grouped-controls.md#simd-visibility-checks)
compare ordered witnesses before and after deletes and across the
PostgreSQL batch view. No live SQL execution uses the reducer.

2026-12-31 · [Vector comparisons](06o-grouped-controls.md#simd-for-ordered-membership)
pack adjacent differences in the shared Reader test build. Host
eligibility, selection order and funding stay unchanged.

2026-12-31 · [Adaptive results](06o-grouped-controls.md#adaptive-synthetic-result)
show lower medians than full grouping on four reduced inputs. Four
others passed through with overlapping timing ranges. No serving gate
or cost model changes.

2026-12-31 · The [three-arm comparison](06o-grouped-controls.md#manual-arrow-membership-comparison)
rotates the full caller, the original hash and the adaptive reducer.
Three additional inputs check narrow keys, descending runs and late
outliers. Timing needs an explicit reservation.

2026-12-31 · The [adapter check](06o-grouped-controls.md#adapter-batch-check)
compares the post-delete Arrow input with the PostgreSQL batch view
in a Rust test. Live executor shadow remains open.

2026-12-31 · [Adaptive membership](06o-grouped-controls.md#adaptive-arrow-membership)
tests ordered runs and small key ranges in the Reader. It can decline
a whole visible batch. No planner input or public capability changes.

2026-12-31 · [Synthetic timing](06o-grouped-controls.md#first-synthetic-result)
favored the reducer in one of five shapes. Keep serving disabled.
Global distinct counts did not predict the effect of batch locality.

2026-12-31 · The [manual comparison](06o-grouped-controls.md#manual-arrow-membership-comparison)
includes final grouping in both arms and checks the qualifying keys.
It supplies no planner cost or per-host serving authorization.

2026-12-31 · [Offline parity](06o-grouped-controls.md#proposed-arrow-reduction-for-positive-membership)
compares the same membership keys and outer identities in the Rust
test build and PostgreSQL SQL plans. The adapter still runs its
ordinary executor.

2026-12-31 · [Arrow producer tests](06o-grouped-controls.md#proposed-arrow-reduction-for-positive-membership)
now exercise the shared reducer in the core test build on independent
Parquet and delete-filtered inputs. The earlier proposal below describes
the original gate. Live adapter shadow, cost and serving remain open.

2026-12-31 · [Arrow membership proposal](06o-grouped-controls.md#proposed-arrow-reduction-for-positive-membership)
keeps just enough distinct values per key in each visible producer batch.
The proposed gates were kernel tests, adapter shadow checks and serving approval.

2026-12-31 · [Sorted rewrite](08-sort-aware-rewrite.md#implemented-operator-slice)
writes files whose bounds let the existing file and group pruning leave more
out. The declared order is not a scan fact here: no reader uses it, and the
06l input, the preferences wire and the 08d gates are unchanged.

2026-12-31 · [Catalog-current membership](06o-grouped-controls.md#catalog-current-foreign-membership)
supersedes the [earlier pin requirement](../19-query-shape-taxonomy-and-cost-model.md#superseded)
for ordinary foreign tables in the PostgreSQL membership proof. One scan
supplies the producer. Paired evidence still requires a pin. No new
reader advice, managed execution or preference changes.

2026-12-31 · [Direct Parquet](02f-file-reader-dispatch.md#current-read-support)
now checks grouped membership in an independent host over projected
Arrow batches. File authorization stays with that host. No scan wire or
adapter gate changes.

**2026-12-27 · Revised scope.** This page tracks the
[06l evidence input](06l-scan-controls.md#scan-evidence) and
[08d gates](08d-join-cardinality.md#implementation-gates).
[Decision](../ADR-portable-advice.md) · [Roadmap](../12-roadmap.md)

```text
        Shared kernel                  Host adapter
   scoped scan evidence  -------->  validate scope and legality
   read policy and tiles            estimate demand and recurrence
   physical observations            rank paths in host cost units
           |                                   |
    authorized batches  --------->  join, filter, spool and schedule
```

## Shared range payloads

[Delivery tracker](#cache-delivery-tracker) · [Dependencies](#order-of-work-and-stop-conditions) · [Exit checks](#c2-exit-checks) · [Forecast](../12-roadmap.md#cache-delivery-forecast)

**2026-12-30 · Design restart.** [Decision](21c-range-payloads.md) ·
[Acceptance cases](21d-payload-tests.md) ·
[Ownership and sizing audit](21e-cache-sizing.md) ·
[Opener controls](21d-payload-tests.md#opener-and-request-counts) ·
[Shared implementation and adoption](21c-range-payloads.md#one-implementation-in-anvai-lake-io).
Update the evidence and open
gates in each slice. A cache match supplies no additional scan fact.
Keep the existing 06l input and preferences wire, uncertainty, 08d gates
and host ownership of policy, joins, visibility, costing and scheduling.

| Stage | Depends on | Exit evidence | State |
|---|---|---|---|
| C0 Scope | 21a, 21b, 23, 06e | Separate access from immutable retention and quantify the limits of the churn example | Design only. No approved domain |
| C1 Model | C0 | Offline synthetic state transitions, byte equality, independent transfers, logical and physical charges, final release. A2–A6 and R1–R4 | [Offline fixture](fixtures/range-payloads/README.md) covers synthetic single-interval cases. Eighteen tests include three-grant removal orders, pressure and a changing reference limit, and retirement with live copies. Five more [sizing cases](fixtures/range-payloads/sizing.rs) check arithmetic only. [Drain replay](21e-cache-sizing.md#where-headroom-stops-today) remains a host concern. See C1b below for multi-extent checks. Real provider and host controls remain open |
| C2a Scoped publication | C1 cases and 21a | [One charge calculation](21c-range-payloads.md#c2a--pricing-a-scoped-fill) for estimate and commit. Preserve independent file ownership and provider behavior | [Rust owner cases](21d-payload-tests.md#c2a-partitioned-owner-cases) cover maximum offset, competing fills, every interval in a small byte map and malformed input |
| C2 Owner | C1b, C2a–C2ae and [exit checks](#c2-exit-checks) | Test the shared Reader without PostgreSQL. Require full A and R controls applicable to RAM, concurrency, failpoints, replay and bounded pressure. No serving change | [Isolated RAM controls](21d-payload-tests.md#linked-ram-controls) exercise a subset. Live owner qualification remains open |
| C3 PostgreSQL shadow | C2, 03b, 03c, 06b, 06c, 06e | Establish trusted scope and private protocol, qualify owner service limits and compare fork and stock adapters with observation off. A1–A9, R1–R6 and H1–H4 | Held pending approval of observation scope |
| C4 RAM decision | C3, 06a | Require explicit domain, privacy and revocation decisions, provider proof, measured net benefit, rollback and independent authorization for any serving trial | Blocked |
| Disk | C4, R7–R8 | Qualify scoped spill first, then any new durable format and crash recovery separately | Deferred |
| Transfer | C0, A1–A9, H5 | Separate serving design, authenticated witness, provider and policy review. Repeat applicable resource, recovery and adapter gates | Deferred |

C2 owns the common Reader implementation. C3 qualifies FDW, managed
reads, portal snapshots, scan opening and protected-path exclusions separately.
No helper admission, distribution or consumer change. Keep Python and
ProximaDB behind separate restarts and pins.

### Cache delivery tracker

**2027-01-02 UTC · C2 open.** Count each milestone equally through the
RAM decision. C0 and C1 are complete (2/5, 40%), C2 is in progress
(1/5, 20%) and C3 and C4 are pending (2/5, 40%). **Three of five gates
remain open (60%).** Engineering effort varies by gate.
The [forecast](../12-roadmap.md#cache-delivery-forecast) uses working
time and shows parallel dependencies. A passing test adds evidence
without closing an entire gate.

| Milestone | Evidence or blocker | Next decision |
|---|---|---|
| C0 and C1 complete for design and model | [Scope](21c-range-payloads.md) and [synthetic oracle](fixtures/range-payloads/README.md) | Preserve independent provider access and logical charges |
| C2 through C2ab | [#941](https://github.com/anvai-labs/pgdatalake/pull/941) limits modeled visibility to enrolled peers. [#946](https://github.com/anvai-labs/pgdatalake/pull/946) fixes private demand. [#948](https://github.com/anvai-labs/pgdatalake/pull/948) shows why separate identities still compete | Bound credit and reclaim rights separately |
| C2ac and C2ad offline | [#949](https://github.com/anvai-labs/pgdatalake/pull/949) covered [fixed allowances](21e-cache-sizing.md#fixed-domain-budgets) and [pressure](21d-payload-tests.md#remaining-cache-checks). [Interruption controls](21d-payload-tests.md#domain-interruptions-and-queue-progress) cover clean handoff, queue progress and interrupted group work | Review limits of separate fixtures before timing |
| C2ae preflight, untimed | [Private operations, conditional GETs and owner status](21d-payload-tests.md#a9-independent-reader-controls) agree across four peer states with separate budgets | Preserve independent admission and restrict aggregate status. Verify privileges in C3 |
| C2ae regression proposal | After [#964](https://github.com/anvai-labs/pgdatalake/pull/964), [36 fresh visits and synthetic scoring](21d-payload-tests.md#a9-bounded-regression-proposal) exercise the schedule and comparisons | Owner reviews the scope and sets separate queue and completion bounds. Neither has a default |
| C2ae timing held, C2 exit open | [A9](#c2-exit-checks) lacks an approved qualifying comparison. The [diagnostic](21d-payload-tests.md#c2x-diagnostic-result) flagged controls | Owner decides [study scope and bounds](21d-payload-tests.md#c2ae-decision-before-measurement). Reserve a quiet window separately. Reconcile the RAM matrix before requesting C3 |
| C3 held | No approved PostgreSQL observation scope | Owner authorizes shadow only after C2. Verify hosts independently |
| C4 blocked | Requires C3 and measured net benefit | Owner records a decision and separately authorizes any trial |

For every change update this ledger, the [checkpoint](../PROGRESS.md#isolated-range-lifetimes)
and affected acceptance rows together. Record the test profile, expected
and observed results, remaining gaps and any decision that changes scope.
Use the linked pull request for the reviewed head, base, CI and verdict.
Track the landed commit and any change in forecast at the next checkpoint.

### Order of work and stop conditions

```text
 C0 access contract -> C1 single-interval model
                        +----> C1b independent multi-extent oracle --+
                        +----> C2a existing scoped accounting -------+
                                                                     |
                        +--------------------------------------------+
                        v
 C2b lifetime and receipts -> C2c isolated equality and pressure
                        -> C2d recovery and combined admission
                        -> C2e host records and receiver handoff
                        -> C2f capacity, concurrent retirement and Linux exits
                        -> C2g grant churn, cancellation and lost replies
                        -> C2h issued handles, races, mapped recovery and indexes
                        -> C2i request traces, heap costs and interrupted recovery
                        -> C2j tree churn, buffer replacement and recovery funding
                        -> C2k fixed churn, record checks and competing grants
                        -> C2l persistent lookups and free slots under one grant
                        -> C2m booked balances and liveness in those buffers
                        -> C2n admission, recovery freezes and publication edges
                        -> C2o host retry, drain and interrupted transfer
                        -> C2p key separation, process loss and lease refusal
                        -> C2q peer identity, provider failures and pressure
                        -> C2r paused sends, HTTP fanout and recovery
                        -> C2s interrupted validation, delivery and refunds
                        -> C2t route, deadline, capacity and visibility audit
                        -> C2u paired visibility dry run and proposed bounds
                        -> C2v cold settlement and warm copy credit
                        -> C2w operation traces by request
                        -> C2x approved mechanism timing study
                        -> C2y bounded fanout check, synchronous settlement
                        -> C2z one trusted group, explicit enrollment
                        -> C2aa fixed private demand under group pressure
                        -> C2ab partitioned socket pressure and requests
                        -> C2ac fixed bytes and slots
                        -> C2ad prefix and exact replays in parallel
                        -> C2ad handoff, queue and enrollment controls
                        -> C2ae independent reader controls and synthetic regression check
                        -> C2ae privacy qualification, held
                        -> C2 exit checks below
                        -> C3 PostgreSQL shadow -> C4 RAM decision
                                                   |
                                                   +--> disk decision

 separate tracks
   21e measurements -> shadow sizing -> elasticity decision
   local metadata lifetime -> two-index experiment -> adoption review
   new serving evidence + H5 -> transfer decision
```

C2a can proceed with a byte-map oracle because it uses existing
independent files and whole-file receipts. It cannot justify a new
backing lifetime. Require **both** C1b and C2a before splitting ownership.

| Stage | Evidence needed to advance | Hold or fallback |
|---|---|---|
| C1b · Synthetic traces | The [flat oracle](21d-payload-tests.md#multi-extent-controls) handles holes, partial overlaps, held copies and replacement. Recompute independent committed and pinned receipts after competition, simulated spill and retry. Pending reservations use explicit vectors | A coverage oracle alone cannot verify a pin or a grant. Keep the offline model independent of Reader internals |
| C2b · Isolated | Two test ledgers fund files, extents and payloads. Compare independent receipts against C1b. Check failed reservation, cancellation, shrink, stale release and last pin. Still need actual capacity and replay through owner loss | No splitting existing live receipts. Decline on missing headroom or unbounded candidate state. Retain the partitioned control |
| C2c · Isolated | [Synthetic bindings](21c-range-payloads.md#isolated-ram-ownership) exercise tag, bytes, representation, scope, victim order and quota outcomes. Test retirement during comparison, conflict fencing, fanout shrink and simulated RAM restart | Any unauthorized lookup, observable difference outside the agreement, lost receipt or partial install blocks C3. No live registrations |
| C2d · Isolated | After C2b and C2c, test [expiry and allocation](21d-payload-tests.md#expiry-and-allocation-controls), [delayed releases](21d-payload-tests.md#delayed-release-controls) and [host table replay](21d-payload-tests.md#host-table-replay) in both Reader profiles | Require live ledger and IPC evidence separately. A checkpoint cannot admit a fill |
| C2e · Isolated | After C2d, enforce [host records](21d-payload-tests.md#host-record-controls) during admission and test [receiver handoff](21d-payload-tests.md#receiver-handoff) with synthetic backend generations | Hold C3 for live reconciliation, real capacity and the remaining controls. A replay cannot fund a new destination |
| C2f · Isolated | After C2e, check [held capacity](21e-cache-sizing.md#capacity-through-eviction), [concurrent retirement](21d-payload-tests.md#concurrent-retirement) and [Linux process exit](21d-payload-tests.md#linux-owner-and-peer-exit) | Keep linked bytes in the test owner. The socket tests exercise the current partitioned Reader. Peer credentials identify grant holders only |
| C2g · Isolated | After C2f, check [scope admission and cancellation](21c-range-payloads.md#admission-and-cancellation-in-flight) and [interrupted requests](21d-payload-tests.md#in-flight-owner-loss-and-upload-interruption) | Count pending debt across the marker. Keep synthetic grants separate from peer credentials. No live policy or shared mapping |
| C2h · Isolated | After C2g, exercise [host-issued file handles and cancellation races](21c-range-payloads.md#issued-file-handles-and-terminal-decisions), [mapped reattachment](21d-payload-tests.md#one-mapping-across-owner-processes) and [ordered index controls](21e-cache-sizing.md#choosing-an-extent-index) | Keep the standard tree. The identity fixture and the Linux FFI test are separate. No production grants or DSM qualification |
| C2i · Isolated | After C2h, separate [validation from demand](21c-range-payloads.md#requests-per-issued-handle), interrupt [recovery itself](21d-payload-tests.md#interruption-during-takeover) and measure [index and recovery allocations](21e-cache-sizing.md#requested-heap-bytes) | Equal scripted traffic with lower body costs. Budget for history and shape even at zero booked bytes. No production sizing change |
| C2j · Isolated | After C2i, trace [tree growth during churn](21e-cache-sizing.md#growth-between-steady-states) and [fund simultaneous buffers and recovery](21d-payload-tests.md#capacity-during-replacement-and-recovery) | One insertion can outgrow its marginal charge. Vector capacity is known before allocation. Recovery allowances remain experimental |
| C2k · Isolated | After C2j, bound [read-only record checks](21e-cache-sizing.md#bounded-record-checks-before-recovery) and [fixed index churn](21e-cache-sizing.md#fixed-capacity-under-the-same-churn). Overlap [recovery grants](21d-payload-tests.md#competing-recovery-grants) on separate images | No growing index or complete host bound. Keep the serving tree and host protocol |
| C2l · Isolated | After C2k, [fund persistent lookups](21e-cache-sizing.md#persistent-lookups-within-one-grant) before replay. Compare [free slots, mutation and refunds](21d-payload-tests.md#replay-lookup-and-free-slot-controls) with the existing host and ledger | The table, ledger and takeover scratch remain separate. Keep production lookups unchanged |
| C2m · Isolated | After C2l, [reuse indexed rows](21e-cache-sizing.md#balances-and-liveness-within-the-lookup-grant) for booked balances. Test [takeover and interrupted probes](21d-payload-tests.md#takeover-balances-and-probe-failure) under overlapping grants | The host still admits new reservations and publishes changes. No production ledger or takeover bound |
| C2n · Isolated | After C2m, compare [fresh admissions and freezes](21d-payload-tests.md#admission-and-recovery-freezes) with the ledger. Reopen at [four publication edges](21d-payload-tests.md#publication-interruptions-and-the-next-identifier) | [Confirmation flags](21e-cache-sizing.md#confirmation-flags-in-spare-slots) reuse queue space. The production host still owns admission and publication |
| C2o · Isolated | After C2n compare [retry and drain limits](21e-cache-sizing.md#host-retry-and-drain-capacity). Combine C2e receiver credits and C2i leases in an [interrupted transfer](21d-payload-tests.md#interrupted-transfer-with-a-paused-receiver) | [Resume under a new grant](21c-range-payloads.md#resuming-a-pinned-scan-after-owner-loss). Reserved-key separation, live registration and IPC remain open |
| C2p · Isolated | After C2o [separate keys in the model](21e-cache-sizing.md#ordinary-keys-and-drain-replay-after-restart). Continue C2h with [four owner processes](21d-payload-tests.md#paused-reply-across-four-linux-owners) and C2i with [resume and cancellation](21c-range-payloads.md#refusal-during-resume-and-handoff) | Keep ambiguous records charged. Ledger registration grants no file access. Optional retention failure preserves verified demand |
| C2q · Isolated | After C2p test [peer lifetime](21d-payload-tests.md#peer-lifetime-and-a-single-registration), [conditional HTTP](21d-payload-tests.md#conditional-http-requests-with-independent-grants), [fanout and publication](21c-range-payloads.md#independent-requests-and-simultaneous-publication) and [eviction](21e-cache-sizing.md#evicting-against-both-deficits) | Independent fixtures. Connect registration to delivery and compare observable behavior before qualification |
| C2r · Isolated | Join C2q registration to a [paused send](21d-payload-tests.md#checking-a-paused-send), compare [HTTP traffic](21d-payload-tests.md#nine-independent-http-readers), sample [simultaneous costs](21e-cache-sizing.md#both-indexes-during-reattachment) and test [drain settlement](21e-cache-sizing.md#settling-a-drain-without-the-grant-reply) | Model requires an additional notice. The live socket case uses partitioned data. No serving approval |
| C2s · Isolated | After C2r combine [partial HTTP](21d-payload-tests.md#a-conditional-response-cut-short) with [process replacement](21d-payload-tests.md#linked-delivery-across-process-loss). Test [concurrent pressure](21e-cache-sizing.md#a-copy-during-concurrent-recovery) and [lost release replies](21e-cache-sizing.md#losing-the-release-reply-too) | Keep one logical spending limit. The internal allocation count varies even when request outcomes match |
| C2t · Isolated | After C2s compare [opener routes](21d-payload-tests.md#reader-routes-and-bypass), [stalled responses](21d-payload-tests.md#a-stalled-conditional-body), [concurrent allocation](21e-cache-sizing.md#reconciling-the-two-thread-peaks) and [visible capacity](21c-range-payloads.md#status-and-remaining-capacity) | Keep [ambiguous refunds](21e-cache-sizing.md#what-survives-a-lost-reply) charged. Timing remains unqualified |
| C2u · Isolated | After C2t rehearse [paired requests](21d-payload-tests.md#paired-visibility-dry-run) at equal peer load with synthetic clock marks. Test [diagnostic bounds](21d-payload-tests.md#diagnostic-bounds) separately | The [manual pilot](21d-payload-tests.md#manual-pilot) needs a quiet reservation. No privacy approval |
| C2v · Isolated | After C2u separate [cold comparison and settlement](21d-payload-tests.md#cold-comparison-and-settlement) from [warm copy credit](21d-payload-tests.md#warm-copy-at-equal-occupancy) | Zero fanout still compares. Equal occupancy cannot establish timing privacy |
| C2w · Isolated | After C2v record [candidate and body operations](21d-payload-tests.md#operation-traces-by-request) with an empty observer on existing callers | Event counts describe work. They do not measure queue, copy or elapsed cost |
| C2x · Diagnostic | After C2w implement the [mechanism study](21d-payload-tests.md#mechanism-timing-study): cyclic cold paths, padded warm copies and denied/context controls | [Owner-directed run](21d-payload-tests.md#c2x-diagnostic-result) completed. Cold paths and controls are Outside, warm copy is Within. No privacy or linking approval |
| C2y · Isolated | After C2x [bound the fanout walk](21d-payload-tests.md#bounded-fanout-check) once the donor is authorized | Count attached edges, including fenced ones. Preserve byte comparison and synchronous settlement |
| C2z · Isolated | After C2y model [one trusted group](21c-range-payloads.md#one-trusted-occupancy-group) and [exclude outsiders](21d-payload-tests.md#occupancy-enrollment-controls) before group registration | Only explicit members accept mutual occupancy visibility in this model. No serving domain or new timing study approved |
| C2aa · Isolated | After C2z [hold private policy fixed](21c-range-payloads.md#independent-demand-under-group-pressure) and [replay admissions and HTTP](21d-payload-tests.md#private-pressure-controls) | Separate host fixtures, fixed outer receipts and a loopback Reader check. No evidence of scheduler or timing isolation |
| C2ab · Isolated | After C2aa compare [prefix and exact grants](21c-range-payloads.md#pressure-across-separate-retention-pools) with [controlled pressure](21d-payload-tests.md#partitioned-pressure-controls) | Common credit changes offers, staged overflow and private GETs. Equal charge and reclaimability produced the same request trace for matching and unrelated data |
| C2ac · Isolated | After C2ab preflight [both domain budgets](21e-cache-sizing.md#fixed-domain-budgets) | Check bytes, slots, receipts and victims on separate sockets |
| C2ad · Isolated | After C2ac [compare both paths](21d-payload-tests.md#remaining-cache-checks) at fixed private demand | Replay prefix grants and GETs under pressure, then [interrupt each domain](21d-payload-tests.md#domain-interruptions-and-queue-progress) |
| C2ae · Untimed | After [#962](https://github.com/anvai-labs/pgdatalake/pull/962) compare independent observers at fixed demand | Four preflight tests. No inference about timing or SQL visibility |
| C2ae · Timing held | Review [domain allowances](21c-range-payloads.md#domain-allowances) and remaining privacy risks after C2ad | Require new owner-approved bounds, a quiet reservation and a qualifying comparison before C2 exit |
| C3 · Held | Shadow only after approval. Compare with observation disabled and verify [each adapter](21c-range-payloads.md#one-implementation-in-anvai-lake-io) separately, including negative controls. Exercise ledger loss, peer authentication, revocation and cancellation | Preserve the current owner protocol for unsupported peers. No serving from shadow results |

**2026-12-31 · Next C2 checks.** Keep the experiment test-only.
C2d exercises synthetic grant deadlines, delayed acknowledgements,
injected allocation failure, simultaneous delivery and interrupted
spill pins. The [combined control](21e-cache-sizing.md#combined-admission-control)
checks retention and copies under one target per view before allocation.
C2e applies [record limits](21c-range-payloads.md#host-records-and-fixed-costs)
including drain in that path. A separate test reconciles interrupted
release and PID reuse at handoff. C2f verifies separate Linux owner
and backend loss between requests, plus twelve controlled schedules
in the linked and independent test arms. C2g adds synthetic denial,
cancellation checkpoints and Linux interruption during upload and
ledger mutation. C2h checks host-issued handles in process, races at
two terminal decisions, a size-sealed Linux mapping and occupied index
layouts. C2i measures requested heap layouts and repeats recovery
after a second loss. Synthetic request counts remain equal across
the two arms. C2j compares splits with funded vector replacement
and exercises three recovery sizes under a competing limit. C2k
bounds scratch for record validation and tests a fixed index against
the tree. Overlapping recoveries on distinct images still use the
C2j allowances. C2l holds the record vector, both lookup indexes
and the free queue under one grant across replay and mutation.
C2m uses those buffers for booked balances and observed exits,
including shrink and delayed acknowledgements across two images.
C2n compares byte and slot pressure, stale epochs, freezes and
identifier exhaustion with the real ledger. It stops an in-process
writer before and after publication. C2o compares host retry and
drain decisions with the bounded book. An isolated R5 and R6 trace
holds a receiver across lost replies and reissues a grant after
owner replacement. C2p adds a stricter admission alternative, a held
socket response across two interrupted requests, and separate scripted
provider and cancellation tests. The socket still serves partitioned
bytes. A synthetic binding cannot authorize a registration.

The [sizing proposal](21e-cache-sizing.md#delivery-gates) and local
metadata experiment can use independent files. Hold each change to
its own fixed-policy control before combining experiments. Measure
request count and bytes per purpose, peak funded capacity, occupied
slots, pending spill, releases, rejected fills and authorized output.
A new sharing policy cannot spend deduplication savings on extra
admissions in the initial comparison. A transfer-saving profile must
repeat applicable owner, privacy and adapter gates even if C4 passes.


### C2 exit checks

**2027-01-02 UTC · Open after the synthetic A9 check.** The untimed audit now covers the
five questions raised after C2s. Scope each result to the controls
below and the [acceptance matrix](21d-payload-tests.md#authority-and-equality).
The isolated linked experiment and partitioned Reader are distinct.

```text
  C2t
    +-- A1-A8   routes and conditional failures --+
    +-- R1-R6   pressure and recovery ------------+--> A9
                                                        |
                          equal logical status and free bytes
                          different physical counters
                                                        |
                                  C2u paired dry run, no clock
                                                        |
                                  C2v untimed work by request
                                                        |
                                  C2w exact operation traces
                                                        |
                                  C2x owner-directed diagnostic, flagged controls
                                                        |
                                  C2y bounded fanout, no clock
                                                        |
                                  C2z one synthetic occupancy group
                                                        |
                                  C2aa fixed private pressure control
                                                        |
                                  C2ab pressure on one socket ledger
                                                        |
                                  C2ac separate allowances
                                                        |
                                  C2ad prefix and exact controls
                                                        |
                                  C2ad handoff, queue and enrollment controls
                                                        |
                                  C2ae private trace, HTTP, status and synthetic pairs
                                                        |
                                  timing held pending approval and quiet time
                                                        |
                                    assess C2 before requesting C3
```

Use this inventory to prepare the [RAM exit review](21d-payload-tests.md#retention-pressure-and-recovery).
Each row links to partial evidence. The [authority matrix](21d-payload-tests.md#authority-and-equality)
and RAM matrix still define the acceptance criteria. Check actual
receipts against every row before recommending an exit.

| ID | Evidence available at this checkpoint | Remaining verification or boundary |
|---|---|---|
| A1 | [Prepared Parquet route](21d-payload-tests.md#reader-routes-and-bypass) retains across bypass and returns with a probe | Verify actual workers, leader settings, two connections and FDW and managed aliases |
| A2 | [Each grant](21d-payload-tests.md#conditional-http-requests-with-independent-grants) fetches its own body. [Enrollment](21d-payload-tests.md#occupancy-enrollment-controls) gives outsiders no group registration | Rotate mappings and pooled roles, including reuse of a name or credential |
| A3 | [Ineligible tasks](21d-payload-tests.md#reader-routes-and-bypass) leave the private pool empty. [Stale handles](21d-payload-tests.md#a9-independent-reader-controls) make zero requests | Authenticate scope and cut and rebuild them on every relevant catalog or authority change |
| A4 | [Model](21d-payload-tests.md#linked-ram-controls) covers forbidden evidence, partial fills and last-byte conflicts | Reconcile every identity dimension and hostile collision case with the actual representation and source |
| A5 | [Conditional HTTP](21d-payload-tests.md#conditional-http-requests-with-independent-grants), early EOF and [stalled bodies](21d-payload-tests.md#a-stalled-conditional-body) reject denial, replacement and incomplete responses | Confirm every exact read still requires proof after restart, eviction and changes between ranges |
| A6 | [Expiry](21d-payload-tests.md#expiry-and-allocation-controls) and [group closure](21d-payload-tests.md#occupancy-enrollment-controls) reject held work | Verify host cancellation, statements, policy reload, paused cursors and later discovery of provider revocation |
| A7 | [Zero-age validation](21d-payload-tests.md#conditional-http-requests-with-independent-grants) and [deadlines](21d-payload-tests.md#a-stalled-conditional-body) preserve scoped demand | Positive ages, write epochs, refusal fences, late replies and stock-version behavior require distinct evidence |
| A8 | [Route checks](21d-payload-tests.md#reader-routes-and-bypass) describe the limit of Reader authority | PostgreSQL must check role, view, masking, RLS, protected output and unsupported paths against a heap oracle |
| A9 | [Untimed private controls](21d-payload-tests.md#a9-independent-reader-controls) agree under separate allowances. Physical books can differ. A common ledger exposes occupancy | [Synthetic check](21d-payload-tests.md#a9-bounded-regression-proposal) only. Host status visibility, contention and unapproved observations remain open |
| R1 | [Two fills](21d-payload-tests.md#linked-ram-controls) can retain one body with separate charges. [HTTP](21d-payload-tests.md#conditional-http-requests-with-independent-grants) preserves both first requests | Reconcile metadata and reference costs and measure net benefit separately. No first-transfer saving |
| R2 | [Pins and delayed release](21d-payload-tests.md#expiry-and-allocation-controls) preserve charges through handoff | Verify live last-holder exit and receipt reuse across failures before adoption |
| R3 | [Gap pricing](21d-payload-tests.md#c2a-partitioned-owner-cases) and [stale comparisons](21d-payload-tests.md#linked-ram-controls) cover partial plans and replacement | Reconcile synchronization and host races, including overlap and lock scope |
| R4 | [Pressure](21d-payload-tests.md#remaining-cache-checks) and [socket admission](21d-payload-tests.md#a9-independent-reader-controls) exercise slots, reserve and independent credit | Qualify actual headroom, allocator costs and shrinking with held work |
| R5 | [Continuous ledger](21d-payload-tests.md#domain-interruptions-and-queue-progress) preserves debt and distinguishes changed-shape replay | Lost replies still require proof of publication and ledger continuity. A new empty table loses evidence. Never recover ambiguous rows automatically |
| R6 | [Clean handoff](21d-payload-tests.md#domain-interruptions-and-queue-progress) and [process loss](21d-payload-tests.md#linked-delivery-across-process-loss) exercise different recovery boundaries | Live takeover, stale replies, generation checks on bypass and cursor reset need host qualification |

**Next decision.** Keep A9 open. The diagnostic under concurrent
build load cannot qualify a quiet comparison. In C2v the cold path
can compare without linking. A warm hit already has its own entry.
Equalizing physical occupancy preserves its copy charge. C2w separates
candidate probes, byte comparisons and backing swaps by request.
Denied and warm traces contain none of those events. These are fixed
work descriptions. The owner-directed C2x diagnostic completed with
active work recorded. Cold comparison and installation are Outside,
and context and denied controls also flag. Warm copy is Within in this
run. These observations cannot separate a match from contention or
establish privacy. C2y stops the second file walk when the link
decision is certain. The walk still depends on occupancy. Settlement
stays synchronous because the displaced body must remain funded
through retirement. C2z models one explicitly enrolled group whose
members accept mutual occupancy visibility. A reader with the same
file rights but no enrollment stays outside the group. This assumption
applies only to the model. Do not expose a match, repeat a measurement
or replace samples.

C2aa keeps private grants, demand and limits fixed. Group pressure,
closure and refunds preserve the private admission and victim trace in
the synthetic replay. Lending even four saved bytes changes the trace.
The separate embedded replay checks actual conditional requests and
evictions. Neither replay proves scheduler or physical isolation.

C2ab demonstrates a limit of the existing partitioned path. With
requester credit fixed, one 2,052-byte entry changes a prefix grant
from 5,120 to 3,068 bytes. One fewer byte of available credit can
move a complete staged batch to overflow. Exact private retention
can reclaim an owner entry but cannot reclaim a competing local
grant. That distinction changes conditional GETs even with equal
charged bytes. Substituting unrelated data at equal charge within
each class preserves the observed traffic.

C2ac bounds bytes and slots for two independent socket owners before
starting either. C2ad repeats the private offer, spill and GET checks
under group pressure and after release. The idle control has the same
private limits. These tests separate capacity effects in one process.
The [interruption cases](21d-payload-tests.md#domain-interruptions-and-queue-progress)
add both directions of clean handoff under debt and deterministic
progress during a pause. In the model private work finishes with
group refunds pending. Keep live takeover and scheduler qualification
in C3. A9 still needs a decision on allowable observations under
ordinary contention and evidence at equal load. No live protocol
change is approved.

The [C2ae preflight](21d-payload-tests.md#a9-independent-reader-controls)
distinguishes a private owner with no comparison policy from an
enrolled owner with a zero link limit. The latter still probes.
A common ledger also reveals a past eviction after capacity returns.
Use separate private controls for both live headroom and historical
counters. A passing untimed comparison cannot resolve the flagged
C2x measurements.

The [regression proposal](21d-payload-tests.md#a9-bounded-regression-proposal)
tests exact arithmetic and the order of a future comparison.
Even a clean replay cannot establish equivalence with three attempts.
Keep the [5% screen](21d-payload-tests.md#diagnostic-bounds) diagnostic
only. Do not repeat the pilot or replace samples. A separate timing
study needs an approved design and
[a quiet reservation](../RULES.md#102-reserving-shared-machines-owner-2026-12-27).
Use the same optimized test build, fixed demand and interleaved paired
runs. Compare denied and permitted requests with a peer absent, resident,
evicted or replaced by equal unrelated demand. Separate ordinary
contention from a match at equal load. Record request outcomes,
queue and completion medians and ranges, sample counts and uncertainty.
Block on an unapproved difference or an inconclusive bound. Keep
the pilot receipt separate from the untimed controls.

Keep PostgreSQL worker, role, mapping, cursor, RLS, status privilege
and shared-memory takeover checks in C3. Require approval for that
shadow. Keep disk R7–R8 and transfer savings separate from RAM C2.

### Local Iceberg metadata

The [21e experiment](21e-cache-sizing.md#which-duplicates-to-remove)
is independent of shared ranges and parsed Parquet retention.

| Stage | Evidence | Boundary |
|---|---|---|
| Local admission | [Store tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/store/retention_tests.rs) exercise grant refusal, concurrent publication, authority-specific cancellation and disqualification. [W14](../../../src/test/lakehouse/fixtures/reader-reuse-smoke.py) checks the probe and whole-read sequence across an oversized replacement | Each index owns its own payload. No TTL or permission changes |
| Two-index lifetime | Six release orders with independent copies and a synthetic link under the real test owner | Test only. Measure peak allocation, failure between insertions, authority, invalidation and host parity before adoption |

### Parquet page reads with execution credit

[21a M2](21a-instance-ranges.md)
keeps one unread tail within an open. The
[reader tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/funded_header_tests.rs)
cover a dictionary followed by a page, exact local credit, pressure,
interruption and separate opens. The host still chooses the memory
budget and authorizes the scan. No change to 06l evidence, preferences,
08d gates or parsed metadata admission.

## Parquet metadata

[21b contract](21b-parquet-metadata.md) · [Design](../ADR-parquet-metadata.md).
Update the row and its evidence with every slice. Local means tested
on the named path. Serving and deployment decisions remain distinct.

| ID | Depends on | Work and exit check | State |
|---|---|---|---|
| PM0 | 05e, 06r, 21, 23 | Map physical hierarchy, caller boundaries and loss behavior | Design recorded, 2026-12-30 |
| PM1 | PM0, 06l, 08d | Observe authorized repeated footer work on PostgreSQL. Compare exact plans, requests and answers with observation off | Local on fork and stock 19. `fdw-file-open-admission-check.py` compares plans, request multisets and exact rows over 14 files. Both passes parse all 28 acquired footers with the observer enabled |
| PM2 | PM1, 21a | Bound parsed footer retention, pin lifetime, admission, reset and concurrent publication. Test the shared code without PostgreSQL | Local. `footer_publication_is_scoped_and_fenced` races eight producers, retires a handle and churns raw blocks. `footer_reuse_rebinds_and_keeps_pins_charged_after_reset` checks last release. `footer_pressure_reclaims_only_idle_entries` covers refusal without partial eviction, skipping reader pins and counting retired bytes |
| PM3 | PM2, 06m | Reuse parsed footers after ordinary acquisition. Verify FDW and managed parity, bypass and pressure under data eviction | Local FDW on fork and stock 19. Two scans under `footer` parse 14 instead of 28 with the same requests. HEAD-derived lookahead bypasses retention at widths one and two. The `gucs` regression pins the diagnostic keys and empty backend state. Protected evidence tracked in PM5 |
| PM4 | PM3, 05e | Reuse eligible page and Bloom evidence lazily. Test missing, malformed, unsupported, positive and negative cases | Local. `repeated_indexes_rebind_the_current_predicate` and `a_bloom_filter_decides_for_its_own_group` change matches on warm opens. Parquet suite passed 250 tests, eight ignored. `single_page_indexes_do_not_compete_with_footers` covers the PM6 pressure regression |
| PM5 | PM3, 03c, 06b | Qualify protected reads, workers and instance bytes. Prove column isolation, loss, regrant and concurrent writes. Preserve mandatory acquisitions | Local on fork and stock 17–19. `data-age-check.py` launches two workers on fork and 19. Versions 17 and 18 always revalidate and omit the private diagnostic. `fdw-file-open-admission-check.py` checks revocation, regrant, credential rotation and 403/412. `managed-rls-projection.py` repeats six-file loss, a concurrent staged commit across snapshots and policy changes on the fork. `parquet_commit` holds two FDW cursors across a third session’s catalog append. Local loopback on all four builds and Lakekeeper checks passed in [#823 CI](https://github.com/anvai-labs/pgdatalake/actions/runs/52774136079). Live provider qualification remains a rollout gate |
| PM6 | PM4, PM5 | Compare pressure and cold and warm controls on pinned inputs. Decide separately on broader sharing, skipping acquisition and rollout | [Three-round comparison](../parquet-descriptor-study.md#timed-comparison) on an SF10 projection and synthetic pressure. Original timing series excluded by §10. Keep acquisition and backend-local sharing. Serving stays off by default. `metadata_capacity_sweep` tests 0/5/10/13/20% with raw eviction. The 13% opt-in ceiling holds all eight dense-layout footers. Wider workloads, production costs and rollout remain open |
| PM7 | PM2, PM4, PM6 | Verify exact-input recency and reject infeasible publications before funding | [Descriptor controls](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/cache/descriptors/tests.rs) cover same-length mismatches, zero capacity, stale and duplicate misses, all 4,096 slots pinned and a reset during funding. Serving remains opt-in. |
| PM8 | PM4, PM7, SP8 | Rebind nested AND and OR conditions across cold and warm opens in all four metadata modes | [Page test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/pages.rs) `nested_disjunction_rebinds_on_every_metadata_cache_open` checks exact rows across a page boundary, per-open footer and index reuse, and pin release. Included in both Rust CI configurations. |
| PM9 | PM8 | Profile repeated identity construction, directory locks, copies, page predicate binding and retention sizing separately from physical parses | [Local profile](../parquet-descriptor-study.md#where-the-work-went) and [counter definitions](21b-parquet-metadata.md#work-per-open). Shuffled full mode took 144 lookup locks and copied 512 offset locations per warm scan. Lock wait remains unknown. |
| PM10 | PM9 | Reduce redundant identity and allocation work within a single admitted open. Check failed pins, scope changes, resets and exact bytes | Local. Shuffled full fell from 72 to eight identity builds per eight-file scan. Page predicates share the type without copying chunk locations. The standalone nested test covers all four modes. |
| PM11 | PM9, PM10 | Exercise off, shadow, footer and full on one fork build with pinned SF10 inputs, cold and warm, one and four callers | [Local comparison](../parquet-descriptor-study.md#postgresql-comparison). All 540 client results matched including diagnostics. Three timed waves per cell. No consistent latency advantage. |
| PM12 | PM11 | Repeat with a constrained block budget. Measure eviction, charges, pin release, requests and body bytes | Local. At 256 KiB every enabled warm client evicted eight entries. All modes made 11 one-byte warm GETs. Keep the 13% ceiling. PM14 adds [live cursor resizing and owner refusal](../parquet-descriptor-study.md#resize-and-recovery). Deployment pressure remains open. |
| PM13 | PM11, PM12 | Account for the complete launch and each arm, including diagnostics and idle time. Check coverage and replay receipts | Local elapsed and [reference cost model](../../../scripts/perf/parquet_descriptor_same_20261231.cost.json) replayed. No deployment bill or savings claim. |
| PM14 | PM10–PM13, PM5 | Decide rollout after adapter parity, concurrent writes and loss, provider and workload qualification | In progress. [Local qualification](../parquet-descriptor-study.md#broader-local-qualification) covers 360 further SF10 executions, generation replacement, managed policy changes and owner credit refusal. The [follow-up](../parquet-descriptor-study.md#resize-and-recovery) covers concurrent grants, budgeted bypass, prepared parameters and recovery after failed probes. Skip infeasible sizing and defer private decoder indexes. [Pressure checks](../parquet-descriptor-study.md#retired-pins-and-footer-priority) cover retired charges, footer priority, transaction-local modes and loss after validation. Check successful probes by snapshot file before reporting each warm wave. [Skip optional lookups](../parquet-descriptor-study.md#section-lookup-pressure) when live footers rule out reuse. Recheck after pin release and budget growth. [AWS Emulator checks](../parquet-descriptor-study.md#aws-emulator-qualification) cover direct S3 revocation, signed conditional reads and request cost replay. Glue ignored explicit denial. [Fork and stock 19](../parquet-descriptor-study.md#credential-rotation-and-competing-writes) check deleted keys, competing writes and replacement before consuming a trailer. [Concurrent checks](../parquet-descriptor-study.md#concurrent-failures-and-recovery) cover cancellation, per-reader revocation and recovery under pressure. Keep serving off by default and the 13% ceiling. Deployment workloads, pressure, live authorization, write races, failures and bills remain open. Preserve 06l, 08d, preferences and consumer pins. |

## Predicate delivery

[Specification and design](06r-scan-predicates.md) · Update this table in
each implementation slice. Local means synthetic checks passed for the
stated subset. Open means the acceptance proof is outstanding. Neither
means rollout approval. Record a failing example before each fix and
retain an enabled and disabled control.

| ID | Depends on | Acceptance evidence | State |
| --- | --- | --- | --- |
| SP1 | 06l, 03 | Preserve visibility, read preferences and authority boundary in one design | Design recorded, review open |
| SP2 | SP1 | Shared expression decoding and typed comparisons, malformed and incompatible input tests. [Column identity in manifests](06r-scan-predicates.md#column-identity-in-manifests) for every read, including nested IDs and duplicate Parquet roots | Local, ordinary and pinned contracts |
| SP3 | SP2 | FDW fork and stock parity, managed published and mixed cuts, protected v2 and v3 fallback | Local subset, see adapter checks below |
| SP4 | SP2, SP3 | Type and expression matrix including regex, NaN, overflow, NULLs and error order | Local fallback checks, wider acceleration open |
| SP5 | SP3, SP4 | Separate file, group, page, column and Arrow evidence, including missing data and concurrency | Local page, group and Bloom controls, including impossible page counts and reversed bounds. Protected masks disabled |
| SP6 | SP2, 08d | Completed build, sparse and range fallback, paired keys, byte and work budgets | 16 KiB retained values per probe. Single-build FDW pairs through 1,000 in local I/O controls. Managed-cut proof open |
| SP7 | SP3–SP6 | Reproducible cost, recovery, fast CI and independent review per candidate | Local paired hint dry run, measured comparison open |
| SP8 | SP2–SP5, 06l | [Shared Arrow evidence](06r-scan-predicates.md#shared-arrow-filtering-and-evidence), execution switch parity, delete and open-file controls | Fork and stock 19 controls passed |
| SP8a | SP8 | [One keep mask per batch](06r-scan-predicates.md#one-keep-mask-per-batch) for the scan's conditions, late conditions, positions, the deletion vector and equality deletes, in that order. Same rows, final mask counts, reservations and hidden batches as the row by row check, on generated batches without PostgreSQL. Deleted positions are walked once per batch, looked up where [the counts of kept rows and deletes](06r-scan-predicates.md#lookups-or-a-walk) say that this costs less, or left alone where it kept none. A batch with no row to hand over takes one more walk, which asks whether deletes cover it | Local. Shared reader only, so every adapter that takes batches has it. Results identical, no timing claim. The step for late conditions takes the cutoff of a top N (SP12). Visibility, rechecks and polling stay in the host. Loading deletes into one structure is open |
| SP8b | SP8 | [One payload per column](../23-reader-reuse.md#one-payload-per-column) of a batch view. The variant of `ColumnData` is the kind, one table maps an Arrow type to its variant, and only `batch_parts_for_c` fills the C structure. The parity matrix of the view passes with its expectations unchanged, a staged date and time read the same text, and each kind is charged the same bytes for its buffers. Rust and C assert the numbers of the kinds and the layouts at compile time. The generated header gains the nine names of the kinds and nothing else. The view is 72 bytes, not 152, and its slot is charged at that size | Local. A refactor of the shared reader: no kind added, and every batch that reaches C has the same kinds, values, NULL bytes, spans, scales, texts and errors. One number of PostgreSQL changes: each batch in a helper queue counts 80 bytes less per projected column, in `Lakehouse Helper Queue Peak Bytes` of `EXPLAIN (ANALYZE)` and against the byte limit of the queue. It prepares the narrow kinds for 32-bit integers, floats and dates (SP8c), then 128-bit decimals, times and fixed-width bytes, which are open |
| SP8c | SP8b | [32-bit values as stored](../23-reader-reuse.md#32-bit-values-as-stored). Int32, Float32 and Date32 columns share their Arrow buffer with C under kinds 10 to 12, slice offset included. Kinds 1 to 9 and every layout stay. Pointer equality for whole, sliced, empty and all-NULL arrays, every float pattern against the old text path, and the same SQL on the parent and on this change, errors included. Distinct statistics and join counts read both integer widths. A capture of join counts now also records a scan whose `smallint` or `integer` column has a deleted value out of range. Before, it did not for 64-bit values, or for 32-bit ones in dense batches | Local. Shared reader with a C reader for each kind in the PostgreSQL adapter. Results, errors and SQLSTATEs identical, no timing claim. In `EXPLAIN (ANALYZE)` a batch in a helper queue counts 8 bytes less for each row of each such column, in `Lakehouse Helper Queue Peak Bytes`. 128-bit decimals, times and fixed-width bytes, a range with the column and an optional NULL map are open |
| SP8d | SP8a | [Position deletes load as Arrow columns](../06-execution.md#loading-position-deletes): one decision on the path for each run of rows in a batch, and the positions of a run stored together from a list that grows with the positions deleted, not with the rows. A batch is decoded when the loader asks for it, so one is held at a time, for equality deletes too. Same positions and same errors as the cell by cell loader, which stays as the model in the tests, on generated delete files without PostgreSQL. A path that the file does not mark as text is read as text, with and without field IDs. Checked through the batch stream of the embedded reader too | Local. Shared reader only, so every adapter has it. 1,000,000 deletes took this share of the old loader's CPU time, as the mean of three samples per loader in a release build on a busy machine (`cargo test --release -p pgdatalake-core --lib -- --ignored --nocapture load_of_a_million`): sorted, 23 % for one data file, 15 % for 10 and 12 % for 1,000. In random order, 14 % for one and about the same as before for 1,000. Applicability, sequence and partition rules are unchanged. Visibility and policy stay in the host |
| SP9 | SP6, SP8 | Same-column integer OR membership under one Bloom cost gate, preserving disjunction semantics | Extractor and writer Bloom controls passed |
| SP10a | SP8, 02d, 03c | [Published v2 masks](06r-scan-predicates.md#published-v2-masks) on integer schemas, SQL rechecks and cached plan fallback | Fork mask and fallback controls passed |
| SP10b | SP10a, 03, 21b | [Mixed v2 masks](06r-scan-predicates.md#mixed-v2-masks) and Boolean fields. Preserve tasks and every staged row | Fork mixed and Boolean controls passed |
| SP10b.2 | SP10b, 03c | [Scalar conversion parity](06r-scan-predicates.md#scalar-conversion-parity) for floating-point fields and malformed decimals | Fork ordinary, mixed and protected controls passed |
| SP10b.3a | SP10b.2 | [Validate the current decimal batch](06r-scan-predicates.md#decimal-batch-validation) before a final mask. Preserve every input and host error | Ordinary and mixed masks passed with overflow and protected controls |
| SP10b.3c | SP10b.3a, SP8 | [Read all decimals with the filter](06r-scan-predicates.md#reading-decimal-columns-first), then defer other columns only for proved rows | Local published and mixed controls passed, including late overflow, dense and overlay-only cases |
| SP10b.3b | SP10b.3a, 21b | [Validation before storage exclusion](06r-scan-predicates.md#where-to-apply-a-predicate). Require generation, stale, partial and wrong-field controls and measure avoided I/O | Open, no proof for unread bytes |
| SP10c | SP10a, 03c | Protected reads. Prove policy, error order and disclosure safety before any row elimination | Open, metadata hints only |
| SP11 | SP2 | [Integer min and max and count(column) from manifests](06r-scan-predicates.md#aggregates-from-file-statistics), with the scan's own plan as the fallback. Damaged, partial and deleted controls, zero data requests when proved | Fork and stock 17, 18 and 19 controls passed. Off by default. [Iceberg Java and PyIceberg](06r-scan-predicates.md#aggregates-from-file-statistics) record exact integers for values they write, and copy the footers of files they import or join by row groups. Dates, timestamps and decimals open |
| SP12 | SP2, 02d | [Files beyond a top N cutoff](06r-scan-predicates.md#files-beyond-a-top-n-cutoff). The host offers the keys of rows it kept. The shared planner crate keeps the n best and the core turns them into a range, both tested without PostgreSQL. The core checks field identity before applying the range a join build uses. Cover reused names and worker-only row-group pruning | Both faces: fork controls passed. Off by default. NULLS FIRST uses null counts too. A host without PostgreSQL can give the same conditions to a planned stream, and Python does (SP14). The files with the best keys are read first, in an order that the core forms and the leader of a parallel scan shares. [Rows beyond the cutoff](06r-scan-predicates.md#rows-beyond-the-cutoff) are left out of each batch before conversion, in the shared reader, so streams have it too. On an unmodified PostgreSQL a parallel scan below a `LIMIT` that can change between passes [has no cutoff](06r-scan-predicates.md#a-new-limit-on-an-unmodified-postgresql): a rule of that host, kept in its adapter. [Workers share the tightest cutoff](06r-scan-predicates.md#one-cutoff-for-all-workers) as one atomic word that the shared crate defines. Streams can do the same. No timing claim. A row mask for join ranges is open |
| SP13 | SP8, 06o | [Rows a distinct-value test needs](06r-scan-predicates.md#rows-a-distinct-value-test-needs). The host proves that an aggregate needs two rows of a key. The reader chooses them per batch after the keep mask, tested without PostgreSQL. Foreign and managed tables take one path, and [parallel workers](06r-scan-predicates.md#leaving-out-rows-in-workers) follow what the leader proved. A [table stream](02d-embedded-published-reader.md#keys-with-two-values-from-a-stream) offers it on request | On by default in PostgreSQL. [Timed](06r-scan-predicates.md#rows-a-distinct-value-test-needs) on warm foreign tables, serial and parallel. Off in a stream until a host asks. [Python can ask](02d-embedded-published-reader.md#python-reduction--2027-01-01) through a recorded run, with the same rules and no timing claim. ProximaDB does not call it |
| SP14 | SP12, 02d | [Late filters from Python](02d-embedded-published-reader.md#python-late-filters--2027-01-01). A recorded run passes join keys, ranges and a top N on to its stream, with the grant and cancellation checks of each pull unchanged. The adapter checks types and the moment of a call, and the reader decides the rest. Equal results with and without them on generated files with deletes, NULLs and ties, files that are not opened, the same caches, and misuse that fails | Local. Used by the Python package on its directory and Glue routes. PostgreSQL does not use recorded runs, and ProximaDB does not call it. The completed observation says how many files and rows were left out. No timing claim |
| SP15 | SP8, 02d | [Single rows by the integer hints of a stream](02d-embedded-published-reader.md#python-recorded-coverage--2026-12-14). The host rechecks every row. NULL, an unprojected field and an unbound hint keep the row. Deletes and cutoffs apply as before | Shared reader, no adapter change. Tested without PostgreSQL. Other types are open |
| SP16 | SP8, 23 | [Uuid, time and wide decimals as values](../23-reader-reuse.md#uuid-time-and-wide-decimals-as-values). Three kinds of the C interface replace the text of a uuid, a time and a decimal beyond 64 bits. Any other target type, a typmod that rounds and a time outside the day still go through the text, with the same results and errors | Shared reader with the PostgreSQL adapter. Python and ProximaDB read Arrow arrays and are unchanged. Instructions are counted for each value, and no query was timed |
| SP10d | SP8, 06q | Aggregate execution requires profiling, permission, hook and error parity | Open, shadow only |

### Adapter checks

- SP8. The original FDW label reported projection only for an equality
  that excluded rows. Plain managed pruning also stayed active after
  disabling it. Compare both faces on one 1,000-row group and one match.
  With the switch on, both final masks examine 1,000 and reject 999.
  Before SP10a the published cut left 999 rejections to PostgreSQL.
  The mixed cut retained a duplicate and left 1,000 rejections there.
  [Control](../../../src/test/lakehouse/fixtures/managed-projection-check.py)
- SP10a. The same published cut now examines 1,000 and rejects 999 in
  Arrow. The prepared scan leaves all 999 exclusions to PostgreSQL with
  pruning off. Before SP10b a staged append kept both matching copies
  and left all 1,000 exclusions to PostgreSQL.
  Comparison NULLs still reach SQL. Coverage-only membership inside OR
  disables that OR's mask. A nested loop visits the same three published
  rows twice and rejects two in total. A held cursor keeps its original
  cut across a concurrent append on both published and mixed inputs.
  A fresh statement sees the additional copy. Guarded reads retain the
  existing group path.
- SP10b. With pruning on, the same mixed query now rejects 999 published
  rows in Arrow and one staged row in PostgreSQL. Both copies survive.
  Across three files a staged-only match retains every published task.
  A missing disjoint file still fails with `LD001`. Full metadata cache
  mode and file open widths 1 and 4 preserve results when alternating
  predicates. Short native output buffers now refuse the whole selection.
- SP10b.2. On the previous build a malformed 100.00 under decimal(4,2)
  raised 22003 in a full scan. Selecting an unrelated column returned
  a row instead and a disjoint group returned no rows. Both now raise
  22003 on published, mixed and protected controls. Ordinary float and
  double validity masks preserve SQL comparisons and both signs of zero.
  Protected masks remain disabled.
- SP10b.3a. In the [managed projection fixture](../../../src/test/lakehouse/fixtures/managed-projection-check.py)
  each of two published files contains two groups. Arrow examined all six
  rows and rejected five for one ID, six for a staged-only ID and four for
  a decimal NULL test. The overlay still reached PostgreSQL. With pruning
  off or field IDs missing, no mask ran. A late negative overflow in a
  second column preserved both LIMIT and the full scan error. Across nine
  groups with precision 38, the mask rejected 4,096 of 4,097 valid rows.
  Replacing only the last amount with an overflow still raised 22003
  on exhaustion with pruning on and off.
- SP10b.3c. The [managed control](../../../src/test/lakehouse/fixtures/managed-projection-check.py)
  initially decoded the extra column for all 32,768 rows on a miss.
  Reading the filter and decimal first avoids decoding those payload
  rows. On both published and mixed scans, data file GETs fell from 14
  to eight and bytes from 386,109 to 193,230. A dense predicate kept
  all 14 GETs and 386,109 bytes. The overlay-only match still returned.
  [Range tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/filter_first_tests.rs)
  on two groups with one match used 68 reads and 387,159 bytes for an
  integer filter, down from 98 and 510,369. A direct reader decimal
  comparison used 38 and 263,949. PostgreSQL numeric comparisons still
  require existing operator admission. These are synthetic I/O counts.
- SP10b.3b evidence. The [reader range test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/parquet/pages.rs)
  compares a signed decimal equality at -0.01 with page statistics
  and group statistics alone. Both keep physical row 11,999. This
  exercises the portable kernel independently of managed admission.
  A managed v2 scan without a generation pin cannot reuse a prior
  validation. A descriptor cache identity or matching footer alone
  cannot certify decimal payloads in a later open.
  [Decimal bounds](06r-scan-predicates.md#decimal-bounds-before-decoding).
- SP9. The [Bloom extractor](02g-predicate-evidence.md#implemented-optional-bloom-strategy)
  originally found no membership for two integer chunks. Accept only a
  complete bounded union. Exercise a hit in the last chunk, all misses,
  mixed columns, unsupported alternatives and overflow.

- SP5. [Index consistency](02g-predicate-evidence.md) controls now reject a
  page with 11 NULLs in ten rows even if the group sum agrees. The prior
  `IS NULL` check kept only ten of the 30 candidates. All 30 now remain.
  Reversed Boolean and signed integer decimal intervals invalidate the
  column index even if another page supplies the correct group extrema.
  Consistent indexes still narrow candidates.
- SP6. [Paired file checks](02d-embedded-published-reader.md#join-observation-cost-control)
  on the fork now skip both crossed files at 257 and 999 observations.
  Probe GETs fell from 15 to six there and to nine at the first late
  match at 1,000. At 1,001 the range fallback still returns both matches
  (four rows) with 15 GETs. Only a sole direct serial FDW build can use
  the wider pair buffers. The independent scalar limits below still apply.
  A separate gap control exposed a missing 22003 when projected numeric
  matched its decimal declaration but the file exceeded that precision.
  A time outside the day likewise hid 22008. Both scalar and paired
  exclusions now require a conversion covering the full physical domain.
  Unprojected decimals and times still permit the paired file check.
- SP6 history. The original 16 KiB candidate initially fetched file 02 at 65 observations
  on the FDW and file 03 on a plain managed probe. On the fork and stock
  19, both skipped those files through 256 observations and reopened them at
  257. The paired case keeps file 03 excluded by its second scalar range,
  even on overflow. Files 02 and 04 distinguish paired coverage from
  ranges. The fork cut controls retain all rows and install no join
  bound before or after an overlay append. The older
  controls below describe the preceding 64-observation implementation.

- SP7. [Paired protected hints](03c-managed-rls.md#paired-protected-hints)
  compares the same sorted mixed cut with hints off and on. The local
  untimed run reduced requests and Parquet bytes in all 12 pairs.
  The original single-group default and reuse checks retained 59,348
  Parquet bytes per managed read. Timed qualification remains open.

- SP2. The ordinary decoder previously returned the AND child when the
  same object also contained OR. The rejection test failed with
  `reject invalid predicate: And([Eq { field: "id", value: Number(7) }])`.
  Both ordinary and strict readers now reject this ambiguous shape.
  The shared constructor uses `ComparisonOperator` and retains the
  integer name for existing callers. Only the pinned binder grants a
  typed pruning hint. Neither entry point supplies an authority decision.
- SP3. The [FDW fixture](../../../src/test/lakehouse/fixtures/fdw-join-pruning-check.py)
  on stock PostgreSQL 19 and the fork made 52 versus 16 fact GETs
  including repeat requests, skipping nine files in the parallel case.
  The [managed join checks](../../../src/test/lakehouse/fixtures/managed-join-pruning-check.py)
  use the same assertions on the fork and stock 19 (`--stock`). Stock
  uses the extension pair and sets staged mode after attachment. Local
  stock runs passed with and without preloading. Fork protected mixed
  overlay controls passed separately.
  Keep stock 17/18, protected stock support and evolved v3 integration separate.
- SP3. The fork [protected v3 fixture](../../../src/test/lakehouse/fixtures/managed-rls-projection.py)
  compares a parent and its deletion-vector child against forced-RLS heap
  controls with hints off and on. Both retain duplicate 20s. Only the
  parent returns 30. Payload and count reads cover both columns of every
  group at each pin. Losing the policy-disjoint file raises `LD001`.
  Removing the child vector raises `55000`. This qualifies fallback only.
- SP4–SP5. The [physical evidence](03c-managed-rls.md#reading-predicate-evidence)
  isolates indexed pages, groups, Bloom reads above and below the cost threshold, projection, exact SQL and conversion
  failures. Keep regex, unsafe float comparisons and error-sensitive
  conversions local. A passing fallback does not qualify acceleration.
- SP4. [Arrow text comparisons](06r-scan-predicates.md#arrow-text-comparisons)
  initially returned no mask for UTF-8 views in two tests (ordinary
  comparison and text membership). All five row-filter tests now pass
  locally, including non-byte-aligned slices and a binary refusal.
  This qualifies the kernel only. Protected hints still bypass masks.
- SP6. The [finite key contract](02d-embedded-published-reader.md#finite-semi-join-keys)
  now covers a [two-key file check](06r-scan-predicates.md#composite-file-coverage).
  The red FDW control fetched part 02 for the first 64 observations despite
  disjoint pairs. The new check skips it, keeps the unbounded file and
  returns both matching rows when the final key arrives at observation
  65. Staggered NULLs, conversion-sensitive projections and parameterized
  rescans exercise fallback. A mixed managed build initially skipped
  part 02 too. Restrict both faces to FDW and require the mixed control
  to read it. No additional key storage or execution of the build.
  A scoped scan initially fetched the excluded next footer at width two.
  Limit lookahead before the first disjoint pair. The stock and fork
  FDW controls at widths 1, 2 and 4 now read the matching file and issue
  no GET for the disjoint neighbor. Both on and off return two rows.
  At 999/1,000/1,001 pairs the separate direct fixture initially planned
  an inner join with a uniqueness step. The bounded position interval now
  exercises a single hash semi join build on the fork and stock 19. Both
  observed two scalar keys per row and opened file 02 in each case.
  This verified the old range fallback. The [join cost control](02d-embedded-published-reader.md#join-observation-cost-control)
  records the 256-observation change against the 64-observation build.
  The paired extension above adds a separate cost comparison and
  accounts for memory at the new limit.
- SP7. Keep the recovery, reserved performance comparison, release tests
  and review gates open. Do not infer a deployment decision from local I/O.

### Local qualification on 2026-12-30

The following results cover implementation revision `51087e783cb6`.
They do not cover a subsequent merge tree. Use synthetic databases and
isolated object stores. Keep timed comparisons on a reserved host.

| Scope | Result | Remaining limit |
| --- | --- | --- |
| Shared and PostgreSQL core | 356 targeted checks passed, 8 ignored. The macOS release run passed 1,513 tests and four doctests, 9 skipped | Nextest flagged an open handle on the origin-meter poison test. An isolated rerun passed without that flag. The portable release suite separately passed 525 tests and 10 doctests, 8 skipped. Strict local core lint retained the baseline's 24 distinct diagnostics |
| Stock PostgreSQL 19 and fork | FDW and managed joins passed, including the mixed-face exclusion and four paired-key cases on the foreign probe | Stock 17/18 require independent builds. Protected opt-in is fork only |
| Fork protected v2 | Projection, residuals, restart and restore controls passed. The untimed reuse check returned 48 samples | No fresh latency or production claim |
| Embedded reader | 18 local fixture records on disposable SeaweedFS and Lakekeeper, including v2 delete cases and v3 parent, child, replacement and partitioned pins | No Trino comparison or evolved managed anchor in this run |

The [embedded check](../../../src/test/lakehouse/fixtures/embedded-reader-fdw-check.py)
used `--rust-reader` and `--dv-writer`. The fork runs the
[projection fixture](../../../src/test/lakehouse/fixtures/managed-rls-projection.py)
and [residual fixture](../../../src/test/lakehouse/fixtures/managed-rls-residuals.py)
in private clusters. Keep the measured query results separate from the
tests of the reader and from release approval.

## 2026-12-30 UTC · Decode Parquet dates in days

Every reader of a Parquet data file or delete file takes each column's type
from the footer, in an ordinary scan as in a scoped one
([rule](02-iceberg-reader.md#physical-field-binding)). An embedded Arrow
schema that called a DATE column `date64` had ordinary scans read its days
as milliseconds against statistics in days, so a condition on a column declared
as a whole number lost rows, and a column declared as a date failed the scan.
Rust tests check the declared-length footer, continued groups, page reads,
coalescing, filter-first reads, deletes and the row interface. The `hinted`
tables of `date-pushdown-check.py` check direct projection and predicates.
Legacy INT96 checks cover years 1 through 9999 with and without stored
Arrow schemas. The Rust mixed-file case checks dates beside INT96 values
in ordinary, coalesced and eager reads. A second projection skips repeated
and null INT96 fields. Where supported, exact rewrite dry runs check both
the presence and absence of the embedded schema. The INT96 cursor test
crosses pruned and retained groups with nullable columns and a short last
batch. SQL checks compare INT96 and nanosecond INT64 on both sides of
1970, including exact equality at the epoch.
The page-skipping fixture checks helper plans for each installed interface,
including PostgreSQL 19 with only the FDW. Typed comparisons, the evidence
a condition reads, the 06l input, the 08d gates, scheduling and the
preferences wire are unchanged.

## 2026-12-30 UTC · Reader setting audit

The [operator guide](02j-settings-guide.md) records which controls combine,
override or bypass each other. The shared reader stores one catalog
configuration age. PostgreSQL translates retired server defaults at load
and exposes four scoped TTLs in seconds. No change to physical read
preferences, visibility, planner authority, 06l evidence or 08d gates.

## 2026-12-30 UTC · Join mode and SF10 preflight

[Gate 2](08d-join-cardinality.md#gate-2-shadow) now separates observation
from applied estimates with [one PostgreSQL mode](../08-maintenance.md#43-join-counts).
Scalar shadow capture can consume complete scans within a transaction.
The adapter owns their lifetime and eligibility. No additional reads,
06l evidence fields, preference changes or consumer pins are required.

The [preflight](../../../scripts/perf/sf10_shadow.py) checks the archived
SQL hashes, table bindings and statistics inventory. Run it with standard
PG connection variables against a disposable preloaded fork with the
pinned SF10 schema and recorded statistics restored. All 103 off/shadow
EXPLAIN plan pairs matched locally with zero measured planning GETs
and origin bytes. Query 99 emitted a CTE cost diagnostic. Query 9 met
a necessary scan shape only. There was no join diagnostic with capture
off and no refreshed counts. These checks establish neither execution
coverage nor permission to serve a different plan.

## 2026-12-30 UTC · PostgreSQL shadow checks

The owner reopened observation for six candidates. Stock 19 and the
fork share the same join setup, grouped membership and FDW entry
points. PostgreSQL checks SQL eligibility, owns visibility and compares
costs. Anvai Lake I/O computes filtered composite overlap, live Arrow
selection and scalar partials, and candidate task geometry. Both Rust
profiles expose those calculations. See [membership](08d-join-cardinality.md#membership-observation),
[scan observations](06l-scan-controls.md#observing-selected-rows)
and [the adapter](06q-postgres-batch-aggregates.md#serial-observer).

The local fixtures compare plans, results and requests. No new server
hook, path, scheduling decision, cache, preference field or consumer pin.
No qualification for the multiway SF10 workload. Python and ProximaDB
adoption, serving changes and timed comparisons remain separate gates.

The proposed [PostgreSQL batch aggregates][batch] consume authorized
batches in the host. Their design leaves the scan evidence and join
gates below unchanged.

[batch]: 06q-postgres-batch-aggregates.md

The [CI fixture clients](../10-testing.md) share immutable inputs
for PostgreSQL checks. Concurrent suites use separate postmasters.
Page-skipping checks reuse heap results for each predicate and deletion
case. Query counts and elapsed times describe test execution only.
The 06l evidence and 08d gates remain unchanged.

### Pinned membership across PostgreSQL relations

A focused restart covers [managed membership in shadow](06o-grouped-controls.md#pinned-membership-in-shadow).
The host visits the producer and all consumers once. It delegates
attachment checks to the existing adapters and compares producer costs
using the current dynamic planning memo. No new scan fact, request,
preference field or serving selector. The [08d observation gate](08d-join-cardinality.md#membership-observation)
still applies.

*(2027-01-01: PostgreSQL now [serves](../19-query-shape-taxonomy-and-cost-model.md#managed-membership)
managed inputs by the rule for foreign ones, and the observation is gone.
This adds no scan fact, request or preference field.)*

## 2026-12-29 · Verify experiment settings

The [sweep](../../../scripts/perf/README.md#re-baseline-sweep-with-both-ledgers)
can require effective PostgreSQL settings and sources on every connection.
The [staged reader](../../../scripts/perf/staged_readers.py) checks each
login's memory and spill settings before comparing builds. These checks
establish host configuration only. They supply no 06l scan evidence or
08d cost input. The preferences wire and reader defaults stay unchanged.

## 2026-12-29 · First file after pruning

The PostgreSQL [file-open coordinator](02d-embedded-published-reader.md#bounded-parquet-file-opens)
uses the last successful tiled open in the current cursor to distinguish
continued demand from a skipped prefix. A test skips four tasks, requests
one permit for the first surviving file and checks that the next request
can use two within the tile. Rewind clears that history. PostgreSQL still
grants the permits. The default width stays at one. This correction leaves
the 06l input, 08d gates and preferences wire unchanged.

## 2026-12-30 · Reader ages in seconds

PostgreSQL imports a legacy REST configuration age at shared preload.
The shared reader receives seconds and bounds configuration reuse.
A separate analytics session profile opts in to 600 seconds for eligible
data checks. The default still asks on open. See
[scope and upgrade](../../../src/backend/access/lakehouse/READER-AGES.md).
No new scan facts, preference fields or scheduling inputs. The 06l
evidence and 08d gates are unchanged.

## 2026-12-30 · Staged retention on demand

The [Arrow reader](03-managed-visibility.md#projected-staged-batches-2026-12-29)
grows a funded prefix as whole projected batches arrive. PostgreSQL
supplies a ceiling and owns the temporary file. Visibility, scheduling,
06l evidence, 08d gates and the preferences wire are unchanged.

## 2026-12-29 · Catalog response ownership

The shared Rust [configuration owner](../23-reader-reuse.md#rest-configuration-lifetime-2026-12-20)
resolves one lifetime for cross-statement reuse. Eligible batched lookups
share a response while retaining their own storage options. This changes
neither the scope of scan evidence nor the 06l input, 08d gates, scheduling
or preferences wire.

## 2026-12-29 · Validation records under pressure

Anvai Lake I/O uses one bounded eviction policy for the
[instance checks](../23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)
and [host grants](../23-reader-reuse.md#host-validation-max-age).
A new file at capacity displaces the least recently recorded confirmation.
A hit leaves the deadline and eviction position unchanged. The two owners
retain their own scopes and invalidation rules. These records convey no
06l scan evidence, cost advice or change to the preferences wire. The
08d gates and host scheduling remain unchanged.

## 2026-12-29 · Staged reader source checkpoint

The [source checkpoint](../retro/v0.1.0-reader.2.md) records local
checks of the PostgreSQL reader and the installation path for the test
suites. Its historical comparisons separate DuckDB proxy counts from
PostgreSQL logical reads. It changes no 06l scan fact, 08d gate, authorization policy,
consumer pin or preferences field. The planning work remains in shadow.

## Paired protected reads

[Client measurements](03c-managed-rls.md#paired-postgresql-canary)
cover the complete SQL response. Keep PostgreSQL scope cost and the
combined memory peak separate from portable Arrow inputs. No change
to portable planning, gates or preferences.
[Repeated reads](03c-managed-rls.md#same-connection-comparison)
compare paired deltas within a backend. Keep these request and latency
observations local to the fixture. They cannot predict cache hits.
The [paired observations](fixtures/memory-budget/protected-reuse-20261230.md)
show lower managed CPU on repeat with identical request and byte totals.
Keep portable cost assumptions unchanged.

## Typed scan predicates

[Shared binding](03c-managed-rls.md#typed-scan-hints) checks the schema
and Boolean tree once. The PostgreSQL adapter owns conversion safety,
permissions and SQL rechecks. Only the managed v2 adapter adopts the
new typed binding here. No planner estimates or consumer pins change.

## Protected data file loss

[Published object replay](03c-managed-rls.md#loss-of-a-published-data-file)
keeps the snapshot and staged membership fixed. A missing file must
fail the protected read even when a local segment can provide a partial
answer. PostgreSQL owns recovery checks and policy decisions.
[Catalog entry loss](03c-managed-rls.md#loss-of-a-catalog-entry)
must stop the protected read before object access. A missing pointer
supplies no evidence of an empty scan.
The [selectivity preflight](03c-managed-rls.md#untimed-selectivity-preflight)
records authorized rows separately from physical response bytes.

## 2026-12-29 · Protected recovery checks

[Recovery](03c-managed-rls.md#restart-and-physical-restore) compares
authorized results and the managed cut across fresh PostgreSQL sessions.
Keep fixture response bytes separate from Arrow scan evidence and
independent Iceberg verification outside the timed workload.

## 2026-12-29 · Fixture resource accounting

[CPU and thread observations](03c-managed-rls.md#resource-observations)
describe the workload in a Linux cgroup. Keep them outside the portable
scan model. A shared service can spend CPU on unrelated queries or
background work during the observation window.

## 2026-12-29 · Capture-bound row security

[03c](03c-managed-rls.md) keeps eligibility, policy evaluation and
aggregate decisions in PostgreSQL. Reuse existing typed batches and
conversion. No change to portable evidence, preferences, 08d gates or
other consumers. Physical row counts cannot answer protected queries.
The [publication drill](03c-managed-rls.md#publication-drill) compares
invoker-visible rows and counts at each cut. Keep the pending proof
and committed membership in the PostgreSQL visibility layer.
[Protected plan evidence](03c-managed-rls.md#protected-plan-evidence)
compares PostgreSQL executor filters, actual rows and managed cuts.
Keep these synthetic results out of portable scan statistics.

## 2026-12-29 · PostgreSQL staged scan checks

[Projected batches](03-managed-visibility.md#projected-staged-batches-2026-12-29)
follow the [shared Arrow boundary](../RULES.md#shared-arrow-boundary).
Anvai Lake I/O validates, projects and retains an ordered Arrow prefix.
Malformed binary pairs in omitted columns still invalidate the segment.
Reads and publication share the same iterator for positional padding.
The shared decoder reuses row slots and borrows plain text during one
segment. The [local four-role experiment](../../../scripts/perf/staged_readers_20261229/README.md)
checks heap answers, grants and starting page residency. Its elapsed
times describe local execution and supply no portable costing input.
PostgreSQL selects visible segments and replays the temporary suffix
after that prefix. The adapter shares published batch conversion.
The host preserves staged type input semantics and strict published
width checks, including conversion checks on retained side columns.
The standalone API is tested without host integration. Python and
ProximaDB pins and adapters remain unchanged.
A shared retention refusal changes the spill decision only. The decoded
row count serves ANALYZE. None of these local observations crosses the
06l input, alters 08d eligibility or changes the preferences wire.

## 2026-12-29 · Local read and overwrite evidence

The [audit follow-up](../handoffs/data-structures-2026-12-29.md#implementation-status)
covers retention facts, commit-local manifest reads, delete keys,
Parquet ranges, schema checks, managed visibility, staged writes and
legacy marker replay. Schema import uses PostgreSQL's existing catalog
concurrency limit for distinct names in one scoped listing. It shares
no table result with a planning cycle. The same audit covers cache
eviction, partial and cold ranges, owner release acknowledgments, helper
accounting, catalog expiry, selected Puffin ranges and publisher discovery.
The [reuse rules](../23-reader-reuse.md#bounded-reuse-and-release-acknowledgments--2026-12-29)
describe their lifetimes. PostgreSQL budgets the decoded
[staged overlay](03-managed-visibility.md#projected-staged-batches-2026-12-29)
under work_mem. Its local count serves ANALYZE only. A spill does not
supply a cost estimate or a planning fact. The
[manifest length check](../07-transactions.md) applies again when the
writer rereads a body. Local range assembly borrows spare execution
credit from the file open. The first managed pending publication can
use a certified empty parent prefix. The loopback tests use the locked
`tiny_http` 0.12.2 development dependency. These checks add no
read-planning evidence.
These are execution checks scoped to their existing owner. The
[06l evidence input](06l-scan-controls.md#scan-evidence) and
[08d gates](08d-join-cardinality.md#implementation-gates) still require
separate qualification before any planning use. No portable preferences,
advice, worker wire or adapter change. PostgreSQL owns snapshot visibility,
join decisions, cost and scheduling.

## Delivery order

1. [x] [Q4 fixture](fixtures/q4-consumers.md). Establish where the
   estimate breaks. Distinguish a PostgreSQL tuplestore rescan from
   another storage pass. The indexed lookup control protects useful
   nested loops. These local records cannot qualify a release.
2. Deliver the contract and its producer separately.
   - [x] 2a. [Rust evidence v1](06l-scan-controls.md#rust-evidence-v1)
     supplies the read-only type and capability. Tests cover scope,
     coverage, bounds, absent fields and observed zero requests.
   - [x] 2b. [Manifest producer](06l-scan-controls.md#manifest-producer)
     and read-only C getter. Test data and delete tasks, checked
     counts, the empty inventory, refusals, memo hits and the DEBUG1
     detail. This is inventory evidence only. The host still owns
     admission and complete scope matching.
   - [x] 2c. [Projected bytes][projection]
     from manifest column sizes. Check coverage by field ID, deletes,
     zero, overflow and unsupported types. The [live control][ceiling]
     compares two equally costed dynamic FDW projections with distinct
     physical sizes against Parquet metadata. Check filter columns,
     duplicate references, plans, results and origin requests.
3. [x] Consume eligible facts in a PostgreSQL shadow experiment.
   Use the getter on an existing head. Include a case where planner
   rows exceed the ceiling. Record abstention when the bound cannot
   help. An upper bound alone cannot raise a low estimate. Keep Q4
   consumer errors separate from foreign scan errors.
   Compare host estimates and physical observations with the unmodified
   plan, separating consumer work and probe costs. Prove no additional
   planning I/O, no serving path changes and identical row semantics.
   Record each [qualification case](08d-join-cardinality.md)
   separately before any proposal to change defaults.
   The [PG19 observer](fixtures/pg19-scan-shadow.md) matched plans and
   ordered results on two synthetic FDW pins. Plain EXPLAIN made zero
   fixture calls. The [test](../../../scripts/perf/test_q4_consumers.py)
   checks archived counters. The [live control][ceiling] caught a stale
   overestimate and abstained on a low estimate.
   The [projection check][sensitivity] separates planning requests
   from execution on three width controls, a correlated rescan and
   synthetic q28, q18, q54 and q68 inputs. At equal host cost, the
   offline one-pass score rises for wide text and falls for the two
   integer projections. The [repeat controls][demand] separate startup
   requests from data GETs, HEADs and bytes for a known projection.
   Check skipped work and buffered consumers independently. File opens,
   general probe calibration and 08d qualification remain open.
   The [SF10 shape index](fixtures/sf10-shapes.md) tracks coverage
   across 103 statements and compares two archived families. Keep
   execution labels separate from planning features. Reserve external
   workloads for transfer checks after freezing the model.
   The [pinned pilot](fixtures/sf10-shapes.md#pinned-projection-pilot)
   separates projected bytes from observed origin traffic on files
   18 and 28. Their date join errors remain. Keep probe calibration
   and held-out qualification open outside the bounded experiment.
   Optional plan capture now retains the metered EXPLAIN for each
   connection mode. Sweep and index tests check nested scans, source
   validation, SQL identity and missing plans. The untimed stock PG19
   check indexed 103 statements per mode with simulated meters.
   The stock test alone supplies no SF10 or held-out qualification.

[demand]: fixtures/pg19-scan-shadow.md#repeat-demand

[sensitivity]: fixtures/pg19-scan-shadow.md#projection-sensitivity
[projection]: 06l-scan-controls.md#published-projection-bytes
[ceiling]: ../../../scripts/perf/check_scan_ceiling.py

Record tests and status with each implementation change. These steps
do not gate R1 or R2. Python and ProximaDB adapter changes wait for
separate restarts and consumer pins. Neither a portable type nor a
fixture constitutes qualification of an engine.

At each consumer pin, [verify both routes][routes] from that client
before comparing scan evidence. Record catalog lookup and projected
data access separately. Keep the existing restart requirements.

[routes]: 06b-scoped-read-handoff.md#catalog-and-storage-routes

**2026-12-28 · Pending host qualification.** Follow the
[attachment decision][a06o] and [delivery tracker][qt].
The Linux wheel remains the existing target. A macOS object reader
needs its own consumer pin and qualification. Directory support
requires a separate confinement proof. Keep the preferences wire,
PostgreSQL checks and external consumer gates unchanged.

The existing Rust Reader keeps the same bucket accessor on every
target. An S3 root reports its bucket. Only Linux can also open
a directory root, which reports none. On macOS the standalone
Clippy command in the [Reader checks][lint06o] checks the build
with just the S3 root variant. It qualifies no Python wheel.

**2026-12-28 · Reader B in progress.** The owner resumed Groups
3–5. Track signed ScanUnit boundaries and retained output accounting
in the [Reader vectors](06h-lake-io-frame.md#reader-vectors).
These tests qualify no external consumer and change no scan estimate.

[lint06o]: reader-conformance.md#reader-dependency-check--2026-12-14
[a06o]: 06h-lake-io-frame.md#reader-attachments-and-arrow-delivery
[qt]: 06e-lake-io-transition.md#reader-delivery-tracker

**2026-12-28 · Reader port checks.** The Rust tests replay the
[F5 and F6 cases](06h-lake-io-frame.md#port-fixtures-in-the-workspace).
These cover host credit and cancellation. The separate consumer
and planner gates remain open.

**2026-12-29 · Reader B.** The [F2 tile case][tiles06o] checks
coverage separately from alignment. In the [F5 and F6 replay][hold06o],
a canceled range releases its permit while delivered output stays
charged. An interrupted read supplies no completion observation.
The checks change no preference, planning evidence or host gate.

[tiles06o]: 06h-lake-io-frame.md#reader-vectors
[hold06o]: 06h-lake-io-frame.md#port-fixtures-in-the-workspace

**2026-12-30 · Contracts.** The [kit check][kit06o] follows
versions and sources in the packaged lock and catches individual
Arrow components below the contracts crate. It changes no 06l scan
facts, preferences, host decisions or 08d gates.

[kit06o]: 06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22

**2026-12-29 · Reader admission.** The [recorded Rust checks][grant06o]
refuse S3 validators on incompatible routes before resolution.
After the manifest walk, loss of the live grant prevents both delete
and data reads, including on a warm inventory. These controls change
no planning evidence, preferences or consumer gates.

[grant06o]: 06h-lake-io-frame.md#reader-vectors

**2026-12-29 · Reader manifest checks.** The [Rust fixture][grant06o]
compares the existing 06l inventory digest with an F2 record before
loading deletes. A stale Arrow projection now stops at that boundary.
Cancellation during a delete read releases the stream permit. No new
scan facts, preferences or 08d decisions follow.

**2026-12-30 · F2 delete ranges.** The [inventory checks][grant06o]
distinguish delete offset and length changes while 06l row and
file bounds stay fixed. An inventory mismatch leaves all tile ends
unread. The tests change no preferences, host decisions or 08d
gates.

**2026-12-29 · Reader helper lifetime.** The Rust host test checks
[statement handle cleanup][scope06o] in both shutdown orders with
idle helpers. It leaves the 21a and 06m gates open. No change to
planning evidence, preferences or scheduling follows.

[scope06o]: 06h-lake-io-frame.md#internal-ports

**2026-12-29 · Reader versions and cancellation.** Keep the approved
[ScanUnit version rule][v06o] separate from the 06l preferences
and scan evidence. No host advertises execution. In the Rust tests,
canceling a dispatched helper returns range capacity and leaves
the shared handle alive until its last owner releases it. These
checks change no host planning decisions or 08d gates.

[v06o]: 06h-lake-io-frame.md#scanunit-execution-versions

**2026-12-29 · Reader helper memory.** The [logical names][names06o]
used for row-group pruning now draw on a funded helper's local
execution credit. These tests change no 06l scan facts, preferences,
host scheduling or 08d gates. Real budgeted helpers stay disabled.

[names06o]: 06m-scan-helpers.md#fund-the-logical-name-vector

**2026-12-29 · Field identity.** A [funded helper][ids06o] checks
credit for physical root IDs and string defaults in the file's
column map. A dropped field cannot supply statistics for its
replacement. No change to 06l facts, preferences or 08d gates.

[ids06o]: 06m-scan-helpers.md#fund-field-ids-and-string-defaults

**2026-12-30 · Missing fields.** The [helper tests][abs06o] cover
temporary names and retained defaults for fields absent from an
older file. Shared Arrow and adapter checks include private delete
keys with zero outputs. No change to 06l facts, preferences, host
scheduling or 08d gates.

[abs06o]: 06m-scan-helpers.md#fund-absent-parquet-fields-on-a-helper

**2026-12-30 · Reader schema references.** A [helper][refs06o]
reserves temporary and retained arrays of Arrow field references
when a file lacks a requested field. The [F5 tests][grant06o]
separate field lifetimes from buffer credit. No change to 06l
facts, preferences, host decisions or 08d gates.

[refs06o]: 06m-scan-helpers.md#fund-augmented-schema-references

**2026-12-30 · Column map names.** The [helper tests][map06o]
cover the UTF-8 bytes of every copied name, including dropped
private keys. They check refusal before file resolution and release
before the first pull. No change to 06l evidence, preferences,
host decisions or 08d gates.

[map06o]: 06m-scan-helpers.md#fund-column-map-names

**2026-12-30 · File predicates.** [Reader tests][pred06o] cover
immutable join hints, late replacement and release at file open.
The shared reader borrows each predicate root for row-group, Bloom,
page and Arrow decisions. Tests keep the four integer chunks in one
alternative and check physical positions after filtering. No change
to 06l facts, the preferences wire, host decisions or 08d gates.

[pred06o]: 06m-scan-helpers.md#borrow-predicates-during-file-open

**2026-12-30 · Helper inputs.** Local helpers share the prepared
predicates in the [admitted inventory][inventory06o]. A funded test
helper reserves [private missing fields][private06o] through cursor
drop. Both Rust profiles check [F5 execution retry][retry06o] after
output release on another thread. Real budgeted helpers stay disabled.
No change to 06l evidence, preferences, host decisions or 08d gates.

[inventory06o]: 06m-scan-helpers.md#sharing-one-admitted-inventory-with-helpers-s4j
[private06o]: 06m-scan-helpers.md#fund-private-missing-fields
[retry06o]: 06h-lake-io-frame.md#port-fixtures-in-the-workspace

**2026-12-30 · Helper batches.** The [helper][batch06o] moves an
unchanged physical Arrow batch and releases its source references
after other projections. [F2 checks][grant06o] reject a changed data
sequence with unchanged tile boundaries. Matching evidence bytes alone
cannot make a dropped field available for pruning or projection.
In both Linux Rust profiles a cancelled local open returns its stream
slot while preserving a separate output reservation. These checks
add no 06l facts or 08d qualification. Preferences, visibility,
costing, join decisions and host scheduling are unchanged.

[batch06o]: 06m-scan-helpers.md#transfer-the-projected-batch

**2026-12-30 · ScanUnit encoding.** The [F2 checks][grant06o]
cover the exact escaped JSON limit and refusal within the encoder.
The host still owns the claims and signing. No dispatch, change in
06l evidence or preferences, or new 08d qualification.

**2026-12-30 · Repeated projections.** [F5 tests][grant06o] check
field sharing within one Rust transport schema and independence
between schemas. No change to 06l facts, preferences or 08d gates.

**2026-12-30 · Evolved batches.** [Helper checks][batch06o] cover
column vector transfer through an augmented identity projection
and separate ownership of schema slots. No new 06l evidence,
preferences, scheduling decisions or 08d qualification.

**2026-12-30 · Join hint replacement.** The [Reader checks][pred06o]
keep four integer chunks together and preserve an earlier hint
during narrowing. PostgreSQL decides when to offer a restriction.
The 06l facts, preferences wire and 08d gates are unchanged.

**2026-12-30 · Visible projection.** [Rust admission][grant06o]
limits temporary field lookups by both input widths. Retain the
same error order, 06l facts, preferences and 08d gates.

**2026-12-30 · Dispatch cuts.** The [F2 checks][grant06o] compare
one complete assignment to planner boundaries in one pass. The
host still plans and schedules. No new 06l evidence, preferences
or 08d qualification.

**2026-12-30 · Parquet text.** [Row-group comparisons][pred06o]
borrow text from the predicate and footer. Pruning policy, 06l
evidence, preferences and 08d gates are unchanged.

**2026-12-30 · Scoped fields.** [Local helper fixtures][inventory06o]
share immutable field maps within one admission. Worker imports
rebuild their own. No change to 06l evidence, preferences or 08d
gates.

**2026-12-30 · Projection widths.** [Recorded reads][grant06o]
borrow field IDs. Direct reads keep full-width validation. No
change to 06l facts, preferences or 08d gates.

**2026-12-30 · Manifest byte targets.** [F2 checks][grant06o]
exercise both sides of a one-byte change with the Rust Reader's
tile iterator. Keep the same 06l evidence, preferences and 08d
gates.

**2026-12-30 · OR alternatives.** [Row filters][pred06o] group
alternatives during compilation. Preserve host rechecks, 06l facts,
preferences and 08d gates.

**2026-12-30 · Repeated columns.** [Visible compaction][grant06o]
remembers positions across batches. No change to 06l facts,
preferences or 08d gates.

**2026-12-30 · Inventory counts.** [F2 tests][grant06o] check
declared counts against streamed entries. Invalid data stops
before delete iterator construction. No extra 06l fact, preference
change or 08d qualification.

**2026-12-30 · Buffer ownership.** [Arrow tests][slots06o]
check slot reuse and independent validity offsets. No change
to host admission, 06l facts, preferences or 08d gates.

**2026-12-30 · Cancellation.** [Finite work][hold06o] checks
worker and range release while a text slice survives. Host
scheduling, 06l evidence, preferences and 08d gates are unchanged.

**2026-12-30 · Direct packages.** The [kit check][kit06o] compares
the direct lock edges of the contracts and planning crates with
their declared boundaries. No change to 06l evidence, preferences
or 08d gates.

**2026-12-30 · Ordered dispatch.** The [F2 checks][grant06o]
skip both sorts for strictly increasing IDs and task starts.
Host scheduling, 06l evidence, preferences and 08d gates stay
unchanged.

**2026-12-30 · Late repeats.** The [F5 plans][slots06o] retain
order indices only from the first repeated column. Buffer funding,
06l evidence, preferences and 08d gates stay unchanged.

**2026-12-30 · Grant loss.** The [recorded Rust tests][hold06o]
revoke access or change its generation during a held range.
A refused batch cannot escape. Keep host authority, 06l facts,
preferences and 08d gates unchanged.

**2026-12-30 · Sealed units.** The [F2 record][grant06o] keeps
one labeled message and borrows its JSON suffix. Recheck the tag
on each open. No change to 06l facts, preferences or 08d gates.

**2026-12-30 · Reused names.** The [F2 fixture][grant06o]
distinguishes a pinned field from a later field with its old name.
Keep the same 06l facts, preferences and 08d gates.

**2026-12-30 · Eviction snapshots.** The [admission port](06h-lake-io-frame.md#admission-port)
shares a list across calls while retaining weak targets. No change
to host policy, 06l facts, preferences or 08d gates.

**2026-12-30 · Pending ranges.** The [F6 tests][hold06o]
check cancellation around wakeup in both admission queues. Keep
host scheduling, 06l facts, preferences and 08d gates unchanged.

**2026-12-30 · Scalar text.** The [F2 codec][grant06o] reads decimal
and digest fields without requesting owned strings. No change
to version support, 06l evidence, preferences or 08d gates.

**2026-12-30 · Worker reservations.** The [Rust worker port](06h-lake-io-frame.md#host-contract)
checks idle capacity before allocating slot indices. Host scheduling,
06l evidence, preferences and 08d gates stay unchanged.

**2026-12-30 · Finite stages.** [Rust stages](06h-lake-io-frame.md#f6-finite-work-in-a-rust-host-2026-12-21)
reuse the first nonempty result buffer. Keep host scheduling,
06l evidence, preferences and 08d gates unchanged.

**2026-12-30 · Conjunctions.** [Arrow filters][pred06o] collect
nested AND terms together and keep each OR alternative intact.
No change to 06l evidence, preferences or 08d gates.

**2026-12-31 · Tag storage.** The [ScanUnit record][grant06o]
keeps at most 8 KiB of tag capacity, including after signing.
Host authority, 06l evidence, preferences and 08d gates stay
unchanged.

**2026-12-31 · Manifest identity.** The [F2 host test][grant06o]
distinguishes manifest lists with equal inventories. The trusted
witness still comes from the host. No change to 06l evidence,
preferences or 08d gates.

**2026-12-31 · Filter text.** The [helper test][pred06o] charges
projected text before the final Arrow filter copies it. Keep
budgeted helpers disabled. No change to 06l evidence, preferences
or 08d gates.

**2026-12-31 · Local crates.** The [kit check][kit06o] follows the
core's direct edges to the two checked local roots. No change
to 06l evidence, preferences or 08d gates.

**2026-12-31 · Partial returns.** The [F5 host][hold06o] can spend
only what the host returned after a partial grant reduction.
No change to 06l evidence, preferences or 08d gates.

**2026-12-31 · Escaping fields.** A [helper transfer](06m-scan-helpers.md#transfer-the-projected-batch)
can leave field metadata alive after the payload grant ends.
Keep the same 06l evidence, preferences and 08d gates.

**2026-12-31 · INT96 output.** The [helper decoder](06m-scan-helpers.md#transfer-the-projected-batch)
funds timestamp values and validity before advancing its column.
No change to host admission, 06l evidence, preferences or 08d gates.

**2026-12-31 · Portable fixtures.** The [Reader kit](reader-conformance.md) carries
the same ScanUnit, admission and cancellation examples as both
source archives. No new 06l facts, preferences or 08d qualification.

**2026-12-31 · Integer alternatives.** [Arrow filters][pred06o] trim
the lookup after removing repeated integer keys. Keep the host
residual, 06l evidence, preferences and 08d gates unchanged.

**2026-12-31 · INT96 cursor.** [Cursor tests](06m-scan-helpers.md#transfer-the-projected-batch)
compare a funded pair of timestamp columns to ordinary Arrow
output and check refusal before index allocation. Check every
read interval from open onward, including crossing reads. Keep host
admission, 06l facts, preferences and 08d gates unchanged.

**2026-12-31 · Deletion vector ranges.** The [F2 test][grant06o]
checks two ranges in one shared Puffin file against a recorded
manifest plan. No ScanUnit execution or change in 06l facts,
preferences or 08d gates.

**2026-12-31 · Portable refusals.** The [F2 examples][grant06o] use
the host's supplied tag decision and exercise decoding. No new
execution profile, 06l evidence, preference or 08d qualification.

**2026-12-31 · Required generations.** The [lease fixture](06h-lake-io-frame.md#internal-ports)
keeps conditional reads under cache pressure. No change in
reuse policy, 06l evidence, preferences or 08d gates.

**2026-12-31 · Repeated arrays.** Both [retention paths][slots06o]
skip the identity map and order vector when every column is
the same array. Keep the existing delivery charges, 06l facts,
preferences and 08d gates.

**2026-12-31 · Arrow metadata.** The [funding tests](06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
follow cloned metadata past the last field or schema. Keep
host limits, 06l facts, preferences and 08d gates unchanged.

**2026-12-31 · Evidence order.** The [F2 replay][grant06o] holds
inventory facts fixed while the record changes. Its synthetic tile
ends add no planning evidence or host execution support.

**2026-12-31 · Retained output.** The [F5 sort and copy][hold06o]
distinguish shared input storage from a separately funded host copy.
Host limits and planning policy stay local.

**2026-12-31 · Private transport.** The PostgreSQL helper takes
typed columns and physical row count after projection. Live indices
still control access. No new public output, 06l fact or 08d gate.

**2026-12-31 · Dispatch cases.** Compare the [F2 checks][grant06o]
with local planner ends. The host still owns submission, scheduling
and costing. No executor is enabled.

**2026-12-31 · Runtime refusal.** The [Rust fixture][hold06o]
checks admission, repeated refusal, release and a fresh read on
direct and REST opens. Scheduling stays in the host.

**2026-12-31 · Helper parity.** The PostgreSQL adapter tests
distinguish physical offsets and counts from live row counts
without changing visibility, costing or scheduling.

**2026-12-31 · Test host.** The [F2 fixture][grant06o] supplies
synthetic authority answers and replays one approved tile with the
existing plan API. This adds no execution profile or planning fact.

**2026-12-31 · Reader examples.** The [kit](reader-conformance.md)
adds record checks, dispatch, local authority, output funding
and nested pulls. No new 06l input, preference or 08d qualification.

**2026-12-31 · Detached checks.** Include the [replay steps](reader-conformance.md)
in each archive. Fixture expectations and host policy stay unchanged.

**2026-12-31 · Archive parity.** Both crate distributions must
match the [Reader inputs](reader-conformance.md) byte for byte.
This check creates no new planning evidence or qualification.

**2026-12-31 · Local admission.** The [Rust host test][hold06o]
checks the local directory boundary in both profiles. The host
retains its grant decisions and scheduling.

**2026-12-31 · Owner isolation.** The [F5 ledger fixture][hold06o]
checks retained output against independent execution charges.
The instance budget and the output ceiling keep separate owners.

**2026-12-31 · Pinned bindings.** The [F2 host fixture][grant06o]
checks evidence and projection against the pinned schema. Passing
a check grants no new preference or execution capability.

**2026-12-31 · Helper debits.** The [F5 tests][hold06o] check
backend settlement and a worker's local ceiling with owner credit
still free. No helper startup policy or 08d gate changes.

**2026-12-31 · Backend probes.** The [F6 checks][hold06o] keep
interrupt handling on the caller and check that the helper pool
is gone after stop. No visibility or scheduling changes.

**2026-12-31 · Range refund.** The [F6 test][hold06o] checks
actual slot and byte reuse before the delayed response. The host
retains file grant and cancellation policy.

**2026-12-31 · Owner contact.** The [F5 tests][hold06o] compare
socket activity and balances on the local test owner. No new
telemetry, production counter or worker permission follows.

**2026-12-31 · Host inputs.** The [Reader kit](reader-conformance.md)
carries the Rust fixture controls for F2, F5 and F6. The host
still owns policy, dispatch and scheduling. No 08d qualification.

**2026-12-31 · Retained scores.** The [F6 control][hold06o] checks
Arrow validity at both surviving rows after cancellation. A null on
the deleted row leaves the result unchanged.

**2026-12-31 · Detached guide links.** Each source archive and the
[Reader kit](reader-conformance.md) must contain the local targets
of the guide's relative Markdown links.

**2026-12-31 · Unbudgeted workers.** The [F5 test][hold06o] checks
owner exclusion with a worker that reads no cache data. An
unbudgeted worker still has its existing cache permissions.

**2026-12-31 · Pending first open.** The [caller test][hold06o]
checks interruption with a grant outstanding. A later grant cannot
revive the cancelled handle. File scheduling stays in the host.

**2026-12-31 · Pruned inventory.** The [F2 fixture][grant06o] checks
the host's pruned assignment against the manifest planner on a
fixed test snapshot. No filtered stream is opened.

**2026-12-31 · Full local stream.** The [Rust host test][hold06o]
checks authorization and cancellation with the only stream in use.
An inner refusal leaves the existing stream and output alone.

**2026-12-31 · Late dispatch checks.** The [F2 replay][grant06o] checks
twelve dispatch sets. Coverage failures must consume no planner
ends. The host continues to own dispatch.

**2026-12-31 · Record members.** The [F2 replay][grant06o] adds
six cases for version handling, duplicate fields and nullability.
The supported version and decision to execute stay unchanged.

**2026-12-31 · Independent observations.** The [F2 control][grant06o]
inspects the equality delete metadata. The [F6 test][hold06o]
requires fresh caller diagnostics for each interruption.

**2026-12-31 · Helper cancellation.** The [parity fixture](06m-scan-helpers.md)
takes its idle sample before the first timeout. It checks task
membership and a fresh helper grant after each timeout.

**2026-12-31 · Denied partial open.** The [helper test](06m-scan-helpers.md)
checks a storage denial after one of three pending opens receives
a grant. It verifies full range recovery and retries all files.

**2026-12-31 · Cancellation during delivery.** A successful grant
that also cancels the read must discard the pending batch. The
[local test][hold06o] checks both leases and retries each binding.

**2026-12-31 · Retained slice at helper exit.** The [Linux
test](06m-scan-helpers.md) keeps the grant through three terminal
paths and verifies one receipt after the last slice drops.

**2026-12-31 · Late filtering.** The [F2 test host][hold06o] checks
the approved inventory and boundary on a metadata preview. One
recorded plan supplies both that preview and the ordinary read.

**2026-12-31 · Exact key lists.** The [Reader checks][hold06o] compare
the validity and order of inventory keys and reject unexpected
nulls during recorded retries.

**2026-12-31 · Recovery examples.** The [kit](reader-conformance.md)
shares inputs for helper termination, a denied partial open and
cancellation at delivery with both source archives.

**2026-12-31 · Detached governed reads.** The [kit](reader-conformance.md)
ships the synthetic oracle beside the verifier's other inputs.
Discovery runs outside the checkout and must exercise the CLI.

**2026-12-31 · Physical file after pruning.** The [helper
check](06m-scan-helpers.md) verifies that the first dispatched
file still carries its original number on denial and recovery.

**2026-12-31 · Second file and empty selection.** The [test
host][tiles06o] maps the remaining file to tile zero. An empty
selection takes no assignment and rejects an invented end.

**2026-12-31 · Validation after cancellation.** The [recorded
test][hold06o] checks the original grant across two reopens.
Only denial and generation change force renewed probes.

**2026-12-31 · Contracts alone.** Rust CI tests the
[packaged contracts](06h-lake-io-frame.md#group-3-contracts-crate-first-part-2026-12-22)
in a separate Cargo invocation so other members cannot supply
missing dependency features.

**2026-12-31 · Independent seed replay.** Each archive regenerates the
[ScanUnit vectors][tiles06o] byte for byte with the same Python script.

**2026-12-31 · Statement coverage.** A [synthetic host][tiles06o]
checks tile boundaries per scan and partition IDs across the two
scans. An ID repair alone lets it send all four units.

**2026-12-31 · Run input coverage.** Both [wire replays](01d-run-input-foundation.md#implementation-order-and-promotion)
exercise 42 requests and 46 records. Empty lists, duplicate names and
unknown targets fail before qualification.

**2026-12-31 · Retry approval.** The [test host][tiles06o] checks the
approved bytes and live epoch before observation. A fresh approval
still needs the inventory check before preparation.

**2026-12-31 · Two-scan example.** All three archives carry the same
[statement inputs][tiles06o] and instructions for the ID repair
and invalid cut.

**2026-12-31 · Run input targets.** Pin the six single-decoder
exceptions by name in both [test suites](01d-run-input-foundation.md#implementation-order-and-promotion).
Every other case must reach both decoders.

**2026-12-31 · Count-only delivery.** A [retained batch](06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
can outlive a Rust stream with no buffers. Release the wrapper
or the stream first and verify both slot counts.

**2026-12-31 · Contracts dispatch.** The [F2 examples][tiles06o] now
live with the contracts tests. A shared test module keeps parsing
and expected outcomes identical in both suites.

**2026-12-31 · Fixture location.** Check the [portable inputs][tiles06o]
for duplicate crate copies in the workspace and stock archives.

**2026-12-31 · Empty inventory.** The [zero-slot test](06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
compares a completed empty stream with a refused count-only batch.
Neither terminal pull repeats requests or grant callbacks.

**2026-12-31 · Stream case identity.** The [distribution test](02d-embedded-published-reader.md#portable-oracle-and-handoff)
binds each case name to its group ordinals, actions and terminal
evidence before any host replay.

**2026-12-31 · Delete generation.** At both [v2 pins](02d-embedded-published-reader.md#portable-oracle-and-handoff)
compare physical rows in position order, then compare visible
bags including duplicate scores and nulls.

**2026-12-31 · Repeated fields.** Both recorded routes keep the
[original charge](06h-lake-io-frame.md#f5-retained-output-funding-2026-12-21)
for a nullable score after EOF and release it with the last alias.

**2026-12-31 · Reused column name.** The [assignment fixture][tiles06o]
refuses a premature one-task inventory before taking an end or
issuing a payload request.

**2026-12-30 · Tile progress.** [F2 tests][grant06o] reject
impossible boundaries before inspecting the rest of an assignment.
The host still supplies the plan. No new 06l evidence, preference
change or 08d qualification.

**2026-12-30 · Prepared schema.** [Helpers][inventory06o] share
the selected Iceberg schema within one admission. Independent plans
and worker exports own their schemas. No change to visibility,
06l evidence, preferences or 08d gates.

**2026-12-30 · Retained output.** [Ownership tests][slots06o]
check vector reuse and repeated array identity under both funding
paths. No change to payload charging, 06l facts, preferences or
08d gates.

[slots06o]: 06m-scan-helpers.md#sharing-retained-arrow-storage-with-the-reader-s4f

**2026-12-30 · Scoped IDs.** The [helper checks][scopedIds06o]
cover temporary field-ID scratch, original error order and refund
on scoped reads. No change to 06l evidence, preferences, scheduling
or 08d gates.

[scopedIds06o]: 06m-scan-helpers.md#fund-scoped-field-id-lookups

**2026-12-30 · Block cache setting.** PostgreSQL derives the existing
Boolean scan report from a positive [block limit][cache06o]. Both
managed and foreign adapters use the same policy. Keep capacity in
the host settings receipt. A zero limit supplies no new scan fact,
cost adjustment or 08d evidence. The 06l input and preferences wire
stay unchanged.

[cache06o]: 02j-settings-guide.md#block-cache-upgrade

**2026-12-30 · Range and tracked capacity.** Use the [new kB names](02j-settings-guide.md#range-and-memory-upgrade)
in PostgreSQL settings receipts. Preserve earlier receipt keys when
reading historical evidence. The execution reserve and the total bound
tracked retention together. The [coverage threshold](02j-settings-guide.md#relative-settings-and-absolute-limits)
still operates on compressed ranges. Host admission, join decisions,
visibility, costing, scheduling, 06l inputs and 08d gates stay unchanged.

## Exit from the scan experiment

**2026-12-27 · Closed for files 18 and 28 on the pilot pins.** Require
matched inventories, unchanged plans and typed results across message
levels, equal observed planning reads, and comparison of a score frozen
before execution with measured work. The ceiling, width and repeat
controls above cover abstention, both score directions and buffering.

For each file the sum of projected column sizes was within 1% of
execution body bytes, using body bytes as the denominator. They count
different things. The host page term was identical across the files.
The differing projections do not repair the date join estimates.
Propose no page-term change. Zero and one result rows give little
coverage. Probe calibration, held-out cases and all 08d promotion
requirements stay open. The timed sweep and transfer studies are on
hold. No selector, serving hook or default change.

## PostgreSQL join observation

**2026-12-27 · Owner decision.** Follow the [gate 2 exit][g2].
The scalar check in #735 established delivery. The local
composite comparison and abstention controls close this restart. Keep the
calculation shared. PostgreSQL owns eligibility and plan state.
Any further integration, grouped experiment or runtime
qualification requires a new owner decision.

**Managed visibility prerequisite.** Before reusing either count,
the adapter must bind both sides to their authorized visible rows
under the query snapshot. Cover the published base, applicable
deletes, staged rows and private changes exactly once. Recheck
the cut and field mapping at use. A changed overlay or an
unproven component requires refusal. Both collectors here remain
foreign-only.

**Maintenance handoff.** The other session reported an intermittent
failure of `range_prefetch_revocation_fails_closed_mid_wave`
that passed on retry without changes. Cause unknown. On recurrence
retain the first failure, request order and cancellation state.
Check for a sticky denial and no later reads. Track this separately
from estimates. Do not weaken the assertion or count a retry as a fix.

[g2]: 08d-join-cardinality.md#gate-2-shadow

### Managed refresh shadow

**2026-12-28 UTC · Local check.** Use one summary of unfiltered
integer key pairs on one managed append input. Recheck each input
separately before considering any join. The Rust adapter calls
the existing compatible-pin selector. The [controller][choice]
compares eligible options. Neither calls a planner or opens a file.

- Require a complete v1 observation of the published scope and
  an independently verified current target. The caller certifies
  authorization, field mapping, data and delete coverage, pin
  holds and the statement ledger. Require two distinct integer
  fields in a unique current schema and the same explicit snapshot
  schema ID. Unknown or present private writes stop the comparison.
- The base scope covers the published component only. Bind it to
  the managed lineage and selected pin. Require exactly one seal
  per selected overlay segment, with positive row count and the
  payload digest supplied by the host. Limit visible segments to
  16,384. Also bound the total IDs in complete membership claims
  to 16,384, counting repetitions across pins. Refuse a changed
  seal for a common overlay segment. Within one lineage, require
  one certified history to extend or equal the other from the
  same anchor. Compare the two observations in append order.
  Complete claims must agree on common pins and grow or stay
  equal across pins, even for skipped pins. An earlier claim
  cannot select the current cut.
- The caller supplies a prior identity only with a complete retained
  summary decomposed by contribution. An identity alone cannot prove
  cache availability. A changed base scope or lineage rules out both reuse
  and partial refresh. For a matching base, unchanged overlays permit
  reuse. Otherwise the partial candidate removes departed segments
  and loads newly visible ones in ascending ID order. Retain the
  common contributions exactly once.

The [test][cut-test] changes one visible segment, compares the
resulting frequencies with the complete expected counts and checks
a head that absorbs both segments. It uses synthetic ledger
inputs and work counts. There is no serving caller, measured
saving or new ABI.
This closes the local comparison. Runtime proof of private writes,
live refresh economics and qualification on managed queries remain
open. The dispatch and qualification steps below remain design work.

[choice]: 06l-scan-controls.md#shadow-refresh-comparison
[cut-test]: 08d-join-cardinality.md#managed-append-control

### Placement and stop

**2026-12-28 UTC · Owner decision.** Stop at #743. Keep the work
comparison, managed adapter and checks under the core's
`managed_visibility` tests. Only the replay consumes the decision.
The shared work arithmetic stays in the planning crate. No live
collector or SQL planner uses these refresh results.

Before another planning restart, name the consumer and decision,
show how the evidence could change that decision and define a
stopping condition. Require an explicit owner restart. Keep the
[roadmap](../12-roadmap.md#frozen-tracks) holds in force.

### Managed refresh replay

**2026-12-28 UTC · One local replay.** Use the [append control][cut-test]
with one retained segment, one departure and three arrivals under the
same published base. Compare the whole key-pair frequency map with a
fresh count of the base and current visible rows. Require the exact
remove and load lists before applying the change. Reject missing,
duplicate or unexpected contributions.

Keep the work profiles fixed. The test varies the worker count
after eligibility and scoring. It replays delivery orders explicitly
after joining the workers. This checks accounting under reordered
delivery. It does not exercise a live queue, cancellation, retention
lifetime or budget enforcement. The dispatch design below stays open.

### Future refresh and dispatch decision

A query shape identifies the evidence needed for a
decision, such as the joint distribution of two keys under a filter.
The host identifies the decision and supplies scope. The
[read controller](06l-scan-controls.md) keeps preferences, constraints,
evidence, resources and observations separate.

1. Check authority, identity, visible cut, deletes, key order,
   predicates and coverage. Reject stale or incompatible evidence.
2. Compare valid reuse, refresh of changed inputs, full rebuild and
   abstention. Require proof of unchanged contributions for partial
   refresh. Account for validation, requests, bytes, decode work,
   memory and reuse horizon. Missing costs are unknown. Keep the
   host baseline when the decision cannot benefit or the evidence
   cannot distinguish the options.
3. Under a fixed policy revision, use a stable tie rule and inventory
   order. Equal inputs must reproduce the choice and tile boundaries.
   Dispatch independent tiles within the shared request, worker and
   byte budgets. Recheck grants before dispatch. Completion order
   cannot change coverage or count a tile twice.
4. Before enabling any policy, replay the same inputs with varying
   worker counts and compare with a full recount. Measure acquisition
   separately from plan effects. The offline q28 model cannot choose
   a production threshold. No scheduler or automatic refresh starts
   under the observation gate.

## PostgreSQL file 28 preflight

**2026-12-28 UTC · Closed.** The [local check][check28] recovered
all four historical inputs. No matched execution shows whether the
extra date estimates prevented remote rereads. Stop here. No new
collection or planner work follows.

[check28]: 08d-join-cardinality.md#sf10-file-28-preflight

## Filtered PostgreSQL shadow

**2026-12-28 UTC · Closed.** The [observer check][filtered-hook] links
the bounded count to an opt-in consumer. PostgreSQL verifies
column and predicate identity. Rust filters the projected keys
and counts exact pairs. The observer matched five pairs and zero
on a local fixture. Both refreshes together made 107 requests.
Costing, multiway joins and external consumers remain on hold.

The [sweep identity][arm-id] distinguishes a missing observer setting
from one turned off. The local check above used a separate fixture.

[arm-id]: 06d-planner-statistics-sources.md#planner-evidence-in-a-sweep
[filtered-hook]: 08d-join-cardinality.md#filtered-postgresql-shadow

## Filtered key replay

**2026-12-28 UTC · Closed.** The [file 28 check][compact] kept
3237 distinct candidate keys and recovered 12 pairs. A second
pass over the filtered returns verified full keys. The later
observer reuses the count on a smaller shape. PostgreSQL owns
recognition and costing. The observer cannot consume this
filtered multiway case. No fresh
authorization for live acquisition or embedded adapters follows.

[compact]: 08d-join-cardinality.md#filtered-key-replay

## Offline join work

**2026-12-27 · Changed snapshots complete.** In the
[local fixture][delta], stable sales files retained their pair counts.
An append, replacement and removal matched independent recounts.
The refresh read two data files across the changes against eight
for full rebuilds. Keep the candidate limited to immutable files
with verified scope. Real workloads stay frozen.

[delta]: 08d-join-cardinality.md#changed-sales-snapshots

**2026-12-27 · Bounded acquisition replay complete.** The
[date-first comparison][acq] kept the exact q28 count within
8 MiB of logical state on the existing pins. The projected
traffic reduction depends on clustering. One missing file count
was rebuilt offline. Reusing the final scoped count alone needs
less state for identical requests. No cache or planner change.

[acq]: 08d-join-cardinality.md#bounded-acquisition-and-refresh

**2026-12-27 · Closed.** [08d gate 1][exit] ended with the
[SF10 q28 overlap][final]. Exact summaries and a separate SQL
join each yielded 12 pairs. Nearly every complete key was unique.
Acquisition, refresh and transfer remain unqualified. With no second
consumer identified, #729 moved the grouped key arithmetic into
PostgreSQL replay tests.

[final]: 08d-join-cardinality.md#sf10-q28-filtered-overlap

The owner resumed only offline estimates.
The [planning inventory][plans] found candidate edges in 87
statements. Reusing a backend changed planning reads but none of the
103 plan trees. No execution results were collected.

[plans]: fixtures/sf10-shapes.md#planning-inventory-for-offline-join-work

The [first comparison](../../../scripts/perf/join_strata.py)
tests whether sampling each file can catch matches a prefix misses.
[Tests](../../../scripts/perf/test_join_strata.py) cover clusters,
unequal weights, duplicates, NULL, sparse overlap and refusal.
The [SF10 replay][sample] produced estimates at all 16 seeds on both
catalog-sales date joins. The equal-budget prefix missed 26 of 32
cases. The tests check scope rejection, duplicate keys, sample sizes,
exact counts and the archived comparison. These are known pins.

**2026-12-27 · Owner decision.** [Gate 1 exit][exit] required
one bounded offline SF10 q28 composite comparison. Record the
estimate with bounds or an abstention, then close. At exit name
a second consumer for `grouped_keys.rs` or move it beside the
PostgreSQL adapter. Tests and the offline example do not count.

**2026-12-27 · Unreceipted observation.** The private catalog-sales
date vector had 1835 distinct non-NULL keys. Packing two eight-byte
values per key plus one NULL count used 29368 bytes, excluding
metadata. This single-column histogram supports exact date joins
when only the build side is filtered. Filtering the probe requires
matching conditional counts. It cannot answer customer and item
overlap. No acquisition savings or qualification follow.

[exit]: 08d-join-cardinality.md#gate-1-exit

[sample]: 08d-join-cardinality.md#catalog-sales-date-keys-at-sf10

## Cumulative work arithmetic

The independent arithmetic helper lives in the Rust planning crate,
module `work`. Its pure estimate function takes an optional pass count
and two `Work` values.
The first describes one initial pass and the second one repeat. It
returns a total for the same component. Keep a shared producer separate.
The host must split a sequence whose repeat behavior changes or leave
the affected measures unknown. No adapter calls this by default.

The [grouped PostgreSQL section of this ledger](06o-grouped-controls.md)
records the controls for grouped producers and buffered consumers.
Update that section with grouped observations. Record changes to the
shared arithmetic, scan facts or delivery gates here.

Each field defaults to `Unknown`. A `Known` count represents a supplied
value or computed estimate, with no implied confidence. An unknown pass
count leaves all fields unknown. Zero passes give six known zeroes.
One pass ignores all repeat fields. For a used dimension, a known
`Overflow` in either nonnegative term takes precedence over missing
evidence in the other. Otherwise missing evidence propagates. Both
multiplication and addition check the unsigned 64-bit limit.

### Observations to cumulative work

The core function `scan_work::physical_work` connects the contracts
and planning crates. Keep the planning crate free of dependencies.
The caller verifies authorization, freshness, pass attribution and a stable
repeat pattern. Require the verified target and a complete v1 scope
match. Missing clearance or a scope mismatch yields no estimate.

Convert exact observed requests, fetched bytes and decoded rows in
their own units. Keep bounds in the evidence. Manifest measures and
bounds supply no point observation. Decoded rows establish neither
decoded bytes nor rows inspected or emitted. Keep host spool reads
and writes outside scan work. The
[composition tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped_scan.rs) cover
a buffered producer, cached repeats, absent fields and overflow.
No executor calls this conversion.

## Historical control check

The [08d comparison](08d-join-cardinality.md)
uses different diagnostic arms. The [offline archive test][archive]
checks q18, q28, q54 and q68 against recorded requests, outcomes and
SQL identities. This guards the baseline for step 3. Gate 4 remains open.

[archive]: ../../../scripts/perf/test_join_plan_archive.py

## Technical debt

- Validate pass attribution with the first host adapter. A scoped
  observation alone cannot distinguish a repeat from a spool read.

- TD1, step 2. Do not derive fetched bytes from file size or requests
  from file count. Test unknowns and explicit lower and upper bounds.
- TD2, step 3. PostgreSQL loses statistics at some CTE boundaries.
  Inspect group sizes, channel, year, sign, overlap and ratio filters
  separately. Include skew, sparse and disjoint keys. Keep the guard,
  CTE synthesis and index eligibility with the PostgreSQL adapter.
- TD3, step 3. Avoid charging for the same repeat twice. Distinguish
  unchanged parameters, cache misses, buffered consumers and spill.
  Leave a measurement absent if it cannot be isolated.
- TD4, deferred. Confirm field and unit parity on the exact Python and
  DataFusion consumer revisions. Compare equal inputs including NULLs,
  cancellation, unsupported capabilities and retained batches.

## Superseded

2026-12-28. Narrow the planning stop for one file 28 comparison.
The two-input observer cannot test the multiway plan. The
comparison ended at the local evidence check.

2026-12-28. Share the replay verifier with the PostgreSQL shadow
observer now that two filtered base inputs have a consumer.

2026-12-28. Allow one offline filtered comparison because a complete
frequency table for each side would exceed the group limits.

2026-12-28. Retire the library placement in #740. Delivery
order checks did not establish a serving consumer.

2026-12-28. Allow one untimed replay after the managed check to
exercise completion order without starting scheduler work.

2026-12-28. Allow a local managed cut comparison. The earlier
foreign controls covered neither the ledger nor the overlay.

2026-12-27. Replace the scalar-only boundary with the one
authorized composite check. Marginal frequencies do not identify
the overlap. No shared-machine work follows.

2026-12-27. Resume gate 2 only for PostgreSQL observation.
The offline experiments could not test the live join hook.
No new sizing rule or statistics acquisition is authorized.

2026-12-27. Extend the same-pin evidence of #733 only to a
bounded local fixture. A nonzero replacement and removal test
whether the counts can track changed inputs.

2026-12-27. The owner reopened acquisition and refresh only
for a bounded investigation. Existing traces suffice for a model.
The replay ends here with live economics still unqualified.

2026-12-27. Close the one remaining comparison from #728. The
verified overlap resolves the count on these pins only.

2026-12-27. Replace the open gate 1 checklist after #727. Date
accuracy alone did not resolve scan exposure. The remaining offline
decision concerns sparse overlap. Economic qualification stays frozen.

2026-12-27. Separate the scan experiment from promotion. The owner
closed the two-case check because changing the page term cannot
correct join rows. Probe calibration and holdouts still gate promotion.

2026-12-27. Replace the two temporary I/O fields in `Work` with a
decoded row count. Scan observations can report decoded rows directly.
Only the host can attribute spool I/O to buffered consumers.

2026-12-27. Split step 2 because the typed contract alone did not
produce evidence. Require an informative shadow case in addition
to agreement controls before closing step 3.

2026-12-27. The original A through I plan in #687 combined a shadow
candidate recommendation, a new replay envelope and multiple host
rollouts. A scan cannot infer outer join demand or local spool work.
Use the existing 06l inputs and 08d gates instead. Keep pure arithmetic
separate from host choice. This change leaves the existing 06f offline
aggregation experiment intact.
