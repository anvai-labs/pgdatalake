# 21d · Acceptance tests for shared immutable ranges

**2026-12-30 · Proposed tests.** All [21c](21c-range-payloads.md) qualification gates remain open. Existing
[instance controls](fixtures/instance-cache/README.md) and
[admission controls](fixtures/memory-budget/README.md) exercise the baseline.
They do not qualify a new sharing domain.

## How to compare

Start with a deterministic model outside the serving path. Use synthetic
objects, independently scripted provider replies, a manual clock and
barriers around reserve, compare, install, delivery and release. Drive a
separate oracle with the same events. It keeps a byte array per approved
object version, an interval set per scope, a list of live holders and a
book of individual receipts. Recompute coverage, distinct retained bodies
and outstanding credit from this list after **each** event. Never use
the implementation's equality key or refcount as the oracle.

Run with reuse disabled, ordinary partitioned reuse and proposed RAM
retention. Hold the pin, grants, resources, file layout, demand and cold
state fixed. Check identical authorized results including duplicates,
deletes, nulls, error order, cancellation and cleanup. Compare service
decisions under the same freshness rules. Test deliberate differences
such as positive validation age separately. Check the requested provider
intervals as well as the delivered bytes. Keep traces test-only.

### C1 offline cases

The [Rust model](fixtures/range-payloads/README.md) scripts a single
interval for each scope. It checks a subset of A2–A6 and R1–R4.
The [tests](fixtures/range-payloads/tests.rs) exercise three differences
that can make an alias observable even before a timing study.

| Event | Failing behavior | Required control |
|---|---|---|
| Full reference list | A matching fill alone loses retention | Keep an independent copy if funded |
| Scoped eviction during delivery | A shared backing makes a logical slot available too early | Hold the retired scope's debit through the last copy |
| Eviction during comparison | Only the linked arm blocks the next fill | Account for a stale plan in both arms until settlement |

These are deterministic model cases. The implementation still needs an
independent event trace for actual reservations, multiple gaps, pressure
and cancellation inside the owner. No PostgreSQL or release credit.

### Multi-extent controls

**2026-12-30 · Test-only inputs in the shared Reader.** Run both
[range suites](#c2a-partitioned-owner-cases). The
[flat oracle](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/oracle.rs)
records each byte of a 16-byte file under its synthetic scope. A run
of previously absent bytes gets a new allocation number. Reconstruct
file and extent charges from current coverage, and body charges from
the union of resident allocations and held copies. A replacement may
occupy the same offset while an old pin holds the previous body.

The [receipt tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding.rs)
use the Reader admission ledger. Check grant sizes, record counts,
stale acknowledgements, the reserved execution slot and shrink debt.
The [binding tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/identity.rs)
change synthetic evidence one component at a time. They cannot
authenticate a deployment. No production caller can select these tests.

The [isolated owner](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/mod.rs)
uses the Reader's gap iterator with separate file, extent and body
receipts. [Event traces](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/traces.rs)
compare every nonempty interval in two small files and sorted charges
against the flat oracle. A three-gap fill over two islands needs six
new receipts. Walk the record limit through every refusal and exact
fit. Also constrain physical slots after logical funding. During
replacement, model spill as a held copy and require a new file
reservation on retry. There is no disk write, backend or IPC here.

### Delayed release controls

The [receipt book](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding.rs)
keeps settlement state in each funded slot. Delay the acknowledgement
after freeing its allocation. The same bytes and slot must stay charged
through shrink, a refused admission and a failed retry. Settle one pending
message at a time out of order, then retry the rest. Repeat a reply lost
after settlement. Only the original book, epoch and ID can release the
grant, even when another book holds an identical ID and size.

A drained book can start a fresh ID sequence in a new epoch. A live
allocation or unacknowledged release prevents that reset. This checks
the bookkeeping side of R2 and R5. A host with committed reservations
must restore its authoritative table instead of starting empty.

### Linked RAM controls

**2026-12-30 · C2c test build.** The
[linked tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/links.rs)
apply the [isolated owner rules](21c-range-payloads.md#isolated-ram-ownership).
These are partial A4, A6 and R1–R4 controls.

| Injection | Observation required |
|---|---|
| Two independent equal four-byte responses | Six logical grants, five physical grants, one four-byte backing. Removing both scopes while copying retains the last body. A new fill cannot find it |
| Different representation, generation, tag, unknown domain or a clipped fill | Separate physical grants. A retained tail of a partial fill is ineligible even when a later demand covers exactly the tail |
| A holds `abcd`, B holds `ab`, then B supplies `aXcY` under the same evidence | Reject before clipping. Never deliver `abcY`. Check covered replays, interior reads and a mismatch on a later island under pressure. An ineligible binding can fence only its own scope |
| Final byte differs, including after retirement | Conflict takes precedence over an obsolete plan. Block affected deliveries and future exact links after RAM restart. An unrelated object remains usable. Exhaust the fence table separately |
| Revoke one grant or restart during a copy | Refuse the affected delivery and release its pin. A peer survives revocation. Restart invalidates every old delivery |
| Set fanout to zero with two existing links, then contradict one response | Block peer copies, staged fills, new links and refills after restart. Keep object fences even when an enrolled run starts at zero. Entering the enrolled experiment from ordinary partitioned retention invalidates earlier copies |
| New scope presents an unequal complete response after a limit change | Across all 16 transitions between limits zero through three, compare before linking or retaining independently. Test a newcomer before and after the existing scopes in key order. A conflict blocks even a held copy and survives restart |
| Reference limit, suspended comparison, refusal or shrink | The independent and linked arms keep identical logical headroom and victim order. Stop when no live victim remains, including while a copy pins the last backing |
| Worker thread compares after unlink and replacement | Reject the old revision and require a fresh independent response. Release receipts on every path |
| 512 deterministic events over four scopes | Compare admission and LRU order between arms. Recompute independent receipts and linked logical charges with the byte oracle. Compare selected deliveries, require a physical saving and drain all bodies |

The oracle checks committed independent state and held bodies. Explicit
vectors check pending funding and selected linked lifetimes. The trace
uses synthetic responses, an in-memory fence and a simulated spill pin.
It cannot measure provider requests, prove concurrent host recovery or
validate allocation sizes. Keep failures of real allocation, transfer,
ledger replay and persisted spill under their separate gates.


### Expiry and allocation controls

Run these cases in both profiles with the [range suites](#c2a-partitioned-owner-cases).
They extend A3, A6 and R2–R5 for an isolated owner.

| Injection | Required result |
|---|---|
| [Grant expiry](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/grants.rs) before publication or after assembly | Reject at the deadline even if the clock retreats. Reissuing the same deadline cannot revive a file, plan or pin. A live peer keeps its own copy |
| Donor expires after comparison | Reject the stale plan. Require fresh funding before publishing independently |
| [Control storage](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/capacity.rs) one byte short, overflow or no slots | Decline initialization. Exact fit can initialize with zero payload credit |
| Fail the first, middle or final gap allocation | Discard every staged extent. Preserve both existing islands and a peer's complete response. Retry with fresh funding |
| [Fragmented copy](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/copies.rs) one byte short or refused at either allocation | Acquire no usable handle. Return pins, slot and bytes through the release path |
| Two concurrent prepared copies, then discard both files | Fund both outputs, even for a linked backing. Release the final payload after the last handoff. Shrink to zero separately and refuse new buffers |
| Interrupt simulated spill while a peer tries to fill | Keep the scoped debit after unlink and through delayed release. Both profiles admit the peer after settlement with the same victim order |

These failures are injected at the allocation boundary. There is no
OS memory exhaustion test, persisted spill or actual provider time.

### Combined budget cases

Repeat the same two fills with a [single target per view](21e-cache-sizing.md#combined-admission-control).
One byte short of the logical total plus one copy, both arms must
decline. Exact fit permits one copy. Shrinking the reserve-adjusted
retention ceiling below the scoped balance blocks new execution.
Check the rounding boundary with four slots and the final record
reserved for execution. Delay just the physical copy acknowledgement.
A failed physical grant must roll back its logical counterpart.

### Delayed physical batches

Two paired cases originally gave opposite answers for a four-byte
copy under the same permissions. In both, supply identical bytes
independently under two scopes. Let C be the dynamic cost of one
copy. Set the fanout to zero in the control and two in the linked arm.

| Physical release delay | Before the fix | Required in both arms |
|---|---|---|
| After both fills, unlink the first scope at a target of 4,100 + C | Only the linked arm had room | Keep 4,104 scoped bytes charged. Refuse the copy until settlement |
| During the second fill, then stop delaying without retry. Unlink the first scope and shrink to 2,052 + C | Only the independent arm had room | Keep the four-byte comparison allowance until settlement even if no physical message was sent. Retry then admits the copy |

The [paired tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/copies.rs)
also compare 16 combinations of delayed comparison, publication, unlink
and last-pin release across two slot limits and six byte targets.
Check admission of a copy and a competing fill, plus logical receipts
before and after retry. Exercise individual acknowledgements and
overlapping logical delay in the [book tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding.rs).
The fixture switches faults between operations. Concurrent channel
failure inside one release still needs host qualification.

### Host table replay

The [checkpoint test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/recovery.rs)
uses the same eight-record [host table](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
layout in memory in both profiles. Snapshot two independent four-byte
fills and one prepared copy. Keep the execution reserve, total bytes
and record limit identical with and without links. Replay physical and
copy receipts under distinct keys. Exclude the logical control from
physical totals. Observe each check in both arms.

1. Interrupt the first reservation before commit and reattach. Require
   an empty book. Retry subsequent committed requests and keep one ID
   per key. Use the reserved drain record for one byte and release it.
2. Delay acknowledgements, clear RAM and refuse the prepared delivery.
   Interrupt release before commit. Reattach at a higher epoch and
   shrink to 4,100 bytes. Require the original charges and exact debt.
3. Reject stale-epoch release, extra drain credit and same-key retries
   with different sizes. A matching retry must still find its receipt.
4. Release in reverse order and repeat each acknowledgement. Compare
   totals after each settlement. Reattach a third time and require
   zero records. A delayed reply must fail after a drained book reset.

This is a checkpoint replay with one process, a synthetic unknown
liveness result and ordinary stores. It tests portions of R5 and R6.
It cannot prove atomic stores on process death, IPC, backend identity,
or admission before allocation in a live combined budget.

### Host record controls

C2e exercises [host admission](21c-range-payloads.md#admission-through-host-records)
with the independent and linked arms. Keep C2d as a separate replay
control. Check each allocation boundary in both Reader profiles.

| Case | Required observation |
|---|---|
| [Table](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/funding/table.rs) | At 1,024 slots, book 991 retention grants, 32 ordinary execution grants and a drain. At one slot only a drain fits. An identical replay cannot create a second receipt. Changed size must fail |
| [Three gaps](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/drain.rs) | With two islands and a copy, 9, 11 and 13 slots permit 0, 1 and 2 gap allocations before refusal. A fourteenth slot with extra physical pressure tests rollback after the logical grant. At 32 slots repeat with 19 copies. Require the original records and holes after failure |
| Nine slots | Two scoped files take six logical records after comparison. The linked arm takes five physical records. Two copies fit, a third cannot take the drain record. Test exact byte fit, shrink debt and delayed settlement independently |
| [RAM loss](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/hosted.rs) | Preflight both tables at exact fit and one byte short. Restart at zero budget with a prepared copy, a comparison and a delayed drain. Reject the old reply and both results. Retry settlement, then regrow and refill |

### Receiver handoff

The [receiver test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/peers.rs)
keeps the C2d separate copy book on the sender and uses a private
eight-record host table for synthetic backend generations.

1. Offer three bytes for a four-byte output. Keep the sender funded
   on refusal. Increase the target to eight. Take fresh credit for
   the entire vector capacity before consuming the prepared response.
2. Drop that output and interrupt release before commit. Reuse its PID
   and key with a different start time. Require two funded generations.
   Reattach and repeat the live request. A replay adds no record and
   cannot fund a second output even without local request history.
3. Restart the owner and reattach the receiver table at a new epoch
   with four bytes of debt. Check wrong holder, stale epoch, exact
   replay, changed size and refusal of new work. Confirm only the
   earlier exit. Keep the paused caller's bytes and grant intact.
4. Drop the vector before releasing its grant. The stale prepared
   response can acquire new credit but must fail final validation.
   Require both sides to return their credit and reattach empty.

Record counts identify a fresh grant only under exclusive access.
These traces use ordinary stores and unknown liveness. They leave
authenticated IPC, atomic writes during process loss, simultaneous
peers, allocator overhead and adapter parity open.

### Concurrent retirement

C2f runs the [capacity cases](21e-cache-sizing.md#capacity-through-eviction)
and [cutover test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/cutover.rs)
in both profiles. The test uses channels to hold two prepared copies
and a pending comparison. Timeouts bound failures only. Cross fanout
zero and three with revocation, expiry followed by regrant, and RAM
restart. Repeat with an equal response and a final-byte contradiction.

1. Require the directory, fence and receipt locks to be available at
   the pause. Retire both original directory entries. Eight logical
   records survive. Require seven physical records in the control and
   six when linked. Publish another scope before resuming comparison.
2. Compare against the pinned bytes. Require a contradiction to fence
   the replacement before the staged publication attempts to commit.
   When bytes agree, a plain unlink preserves the second reader's
   right to finish unless the RAM epoch changed.
3. Never deliver the first copy. Refuse the staged publication, remove
   the replacement and require all three books to settle. This checks
   selected R2 and R3 schedules with synthetic authority.

### Linux owner and peer exit

Run the host profile on Linux with
`cargo test --locked -p pgdatalake-core --lib reuse::ranges::instance::instance_tests`.
The tests launch the same unit-test executable as a child and use
local Unix sockets. Each parent waits for an observed checkpoint,
terminates its child and waits for exit before reattachment.

```text
  owner exits                                  backend exits
  ---------------------------                  ------------------------
  epoch 1   owner 2052 + peer 5                parent 4 + child 4
            save live table image              same request key
            refuse takeover while alive        replace owner thread
            kill and reap owner                       |
                     |                                v
  epoch 2   peer 5 survives                    8 booked, limit 5, debt 3
            no RAM or positive checks          reject wrong holder
            replay -> same ID                  kill and reap child
            drop copy -> release                      |
            refill and recheck                        v
  epoch 3                                      parent 4, debt 0
                                               1 fits, 2 refused
```

- [Owner loss](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/owner_loss.rs)
  exercises parts of R5 and R6. With disk disabled, publish four bytes
  and record a positive check. Save only the committed table while
  the child is parked. A stale socket yields no hit. Reuse the exact
  object identity after recovery and require zero check time and
  write epoch even after refill. Replay the old release against a
  different live receipt and verify its charge remains.
- [Backend exit](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/peer_exit.rs)
  uses the same execution size and key in two processes. Verify
  PID and start ticks in the holder list, preserve both across shrink
  and reconcile at the next attachment. The fixture has no timer.
  Require the surviving grant's original ID and a final empty ledger.

These checks use the existing socket peer credentials and local
process observation. Test inputs supply the grants, keys and proof
timestamps. They cover neither torn shared-memory stores nor a
PostgreSQL process crash inside a request. Keep interrupted marker
tests and synthetic PID reuse as separate controls.

### In-flight owner loss and upload interruption

**2026-12-30 · C2g.** Use the [same Linux command](#linux-owner-and-peer-exit)
for these R5 and R6 controls. They use the existing partitioned socket.
Run [both Reader profiles](#c2a-partitioned-owner-cases) for the separate
[A2, A6 and A9 controls](21c-range-payloads.md#admission-and-cancellation-in-flight)
in the test owner. Neither suite transfers authority between scopes.

[Interrupt a ledger request](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/commit.rs)
after preparing the pending record. The child stops immediately before
or after the [commit marker](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/host.rs)
while the client waits. Kill and reap the child. Require a lost reply.
Reattach at epoch two with a seven-byte limit and an unrelated
three-byte grant still held. C2g transferred a frozen image. The
[mapped control](#one-mapping-across-owner-processes) now exercises
the same outcomes without copying the table.

| Interrupted operation | Stop before marker | Stop after marker |
|---|---|---|
| Reserve five bytes | Three booked. Require an explicit `REFUSED` at epoch two | Eight booked, one in debt. Changed size must report mismatch. Replay original key and size once |
| Release five bytes | Eight booked, one in debt. Retry releases five | Three booked. Retry reports already released |

Preserve the unrelated ID. Settle, book four new bytes, reattach at
epoch three and drain exactly seven. In a separate batch release one,
two and four bytes in that order. Stop at the second marker. Expect
six or four bytes left respectively. Replaying the whole batch must
report the first released previously, the middle according to its
marker and the last released now. Repeat to check all three receipts.
Keep interruption inside a store and PostgreSQL process takeover as
separate gates.

[Disconnect during upload](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/disconnect.rs)
after admission for a declared four-byte extent. Send zero through
three bytes and require no new coverage or transit charge after each
disconnect. Retain the prior extent and peer credit. With all four
bytes sent, check rejection one byte below the retention peak and
successful publication at exact fit despite losing the reply. Retry
without growing retention. Distinguish invalid bounds closed before
admission from a valid maximum body refused by the budget.

### One mapping across owner processes

**2026-12-30 · C2h.** The [Linux fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/mapped.rs)
creates one anonymous memory file. Seal its length against growth
and shrink. Pass it on standard input to successive child processes.
The parent holds no mapping. Each child uses the
[existing FFI start and atomic store](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/ffi.rs)
with a separate socket. The kernel removes the mapping on exit.
Never map it in two owners simultaneously.

```text
 parent       sealed file, no byte access ----------------------+
                 |                         |                    |
 epoch 1      map shared                epoch 2              epoch 3
              pending row               reattach             reattach
              stop at marker            replay               drain
                 |                         |                    |
              kill + reap ------------> kill + reap --------> verify
```

Use both edges for reserve, release and the middle of a three-item
release. On the single-item paths also leave 2,052 owner bytes
resident. Recover zero retention and only the expected client credit.
Run the third epoch after those single-item retries. Changing the
mapping to private loses the unrelated three-byte grant, a negative
control for the fixture. Keep the [frozen takeover test](#linux-owner-and-peer-exit)
for the separate refusal while the previous owner is alive.
No PostgreSQL DSM lifecycle, live permissions, power loss or torn
atomic write is simulated.

### Interruption during takeover

**2026-12-31 · C2i.** Extend the [mapped owner test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/commit.rs)
to lose the successor during its first retention cleanup. Run the
[Linux fixture](#linux-owner-and-peer-exit) at both commit edges.
The same sealed table survives all processes. Kill and reap before
every handoff. Count published cleanup commits at attach, before a
status query or client retry could advance reconciliation.

```text
  1  epoch 1   retain two ranges + peer's 8 bytes -> owner killed
  2  epoch 2   begin recovery with a 7-byte budget
                   |                              |
              kill before publish            kill after publish
                   |                              |
  3  retry 2 or 3  two commits left               one commit left
                   +--------------+---------------+
                                  |
  4  replay original peer ID with 1 byte debt -> refuse new work
  5  release -> reserve 7 -> kill -> next epoch -> replay -> drain
```

Both retry epochs must clear all dead retention without freeing the
peer. The last attach owes zero cleanup commits. A duplicate release
cannot touch the replacement. For a negative control, arm the second
edge in the first case. The remaining count falls from two to one.
This exercises repeated process loss on Linux, without concurrent
owners, live PostgreSQL takeover or persistent crash durability.

### Capacity during replacement and recovery

**2026-12-31 · C2j, isolated.** Compare the [tree growth trace](21e-cache-sizing.md#growth-between-steady-states)
with a [funded sorted vector](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/index/funded.rs).
Use the existing ordered operations and the independent oracle over
all 136 nonempty intervals in a 16-byte file. Reserve the full slot
layout as retention in a separate test book. Payloads and metadata
have their own receipts. Count empty slots and check multiplication
before allocating. Require the requested capacity exactly.

```text
  1  keep old buffer funded and readable
  2  refuse if requested capacity < live entries
  3  reserve the full replacement while the old buffer is live
                 |
          denied or cancelled -> keep old buffer and original entries
                 |
  4  allocate -> move entries -> free old backing -> acknowledge refund
  5  retire final entry -> keep slot funding until resize or drop
```

Exercise growth, shrink, no change and zero capacity. Require one
byte short to refuse before allocation. Inject cancellation after
reservation. Delayed credit cannot fund another replacement. Preserve
the last execution slot even when retention bytes would fit. The
vector is a control for tiny files. Its linear moves and simultaneous
backings have real costs. Keep the standard tree in service.

**Shared limit for overlapping lifetimes.** A recovering host cannot
ask its own uninitialized ledger for scratch. The [combined fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/combined_recovery.rs)
uses a separate admission ledger for the existing table, an empty
four-slot vector and the new host's private recovery heap. Test
only S = 8, 64 and 1,024. Use whole byte counts.

```text
  B = table_bytes(S) + alignment slack + 4 vector slots
  F = 384 × S   synthetic allowance for surviving private allocations
  X = 128 × S   extra space during attachment
  T = B + F + X

  T - 1    refuse before attach        -> unchanged image and receipts
  T        invalid table length        -> both recovery grants returned
  T        attach with delayed refund  -> five-slot replacement refused
  B + F    after acknowledgement       -> scratch reusable
  B        lower the limit             -> debt F until the host drops
  B        after drop                  -> no debt, original index intact
```

Populate every record including drain with a distinct backend.
Reattach once with unresolved holders and once with confirmed exits.
The private allowance remains funded even when no records survive.
After host drop, fund the full five-slot replacement alongside the
old vector and release every charge. For a negative control, reduce
the scratch reservation by one byte. The first attach runs when it
must have refused.

The allowances exercise admission and cleanup at the three sampled
sizes. Check requested peak against F + X and live bytes against F
after the operation. This observer cannot stop an allocation in flight.
Neither allowance is a proved upper bound. The outer ledger, test
inputs, original owner setup and the resources represented by the
inner grants sit outside this comparison. No serving limit or setting
is derived from these constants. Still require a pre-allocation bound
for tree growth and host recovery, including concurrent attempts and
delayed releases, before proposing any change to admission.

From the Reader workspace run

```sh
cargo test --locked --offline -p pgdatalake-core --lib --no-default-features \
  reuse::ranges::experiment::index
cargo test --locked --offline -p pgdatalake-core --lib -- \
  allocation_probe_tests tree_churn index::funded combined_recovery --nocapture
```

### Competing recovery grants

**2026-12-31 · C2k.** The [Linux test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/combined_recovery/contenders.rs)
uses the [C2j allowances](#capacity-during-replacement-and-recovery)
with two disjoint aligned tables. Let I fund both images and
alignment, F the allowance per surviving owner and X its scratch.
Repeat at 8, 64 and 1,024 slots. A zero-capacity channel pauses A
after admission and before attach. Exercise overlapping reservations
without racing two owners against one table.

```text
  1  fund I      -> populate A and B under the previous owners
  2  pause A     -> hold F + X while B requests its own F + X
                    |
                 +--+-- one byte short -> deny scratch, return floor
                 |  +-- exact, cancel  -> return both grants
                 |  +-- exact, proceed -> attach, return scratch
                 |
  3  resume A    -> unresolved holders stay booked, scratch returned
  4  settle      -> retry B when funded, replay stale refunds
  5  both live   -> I + 2F after confirmation, peer has zero holders
  6  drop hosts  -> I, then free backing and return the last credit
```

A return starts a delayed refund. No bytes become available until
acknowledgement. In the short case even settling the peer's failed
attempt first leaves too little while A's scratch refund is pending.
Denied and cancelled attempts must preserve the peer image. Replaying
old receipts cannot release live grants. The negative control pauses
A before scratch funding and fails the first balance check. The test
checks reservation overlap, independent cleanup and retry. It makes
no claim about simultaneous physical peaks. The
[bounded record scan](21e-cache-sizing.md#bounded-record-checks-before-recovery) is
a separate control. Only the fixture applies the C2j estimates
around the real attachment call.

### Replay lookup and free-slot controls

**2026-12-31 · C2l.** Apply the [fixed lookup layout](21e-cache-sizing.md#persistent-lookups-within-one-grant)
to the same stable images as the bounded census. Recount the
indexed records and bytes and require matching failures as well as
successes. Both use the host decoder. Keep the explicit expected
balances on the prepared and published images.

The [host comparison](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/oracle.rs)
mirrors accepted transitions at 8, 64 and 1,024 slots. The host
still validates requests, publishes the table and owns the ledger.

```text
  1  fill -> repeated PID and key, different start times -> drain
  2  reattach full -> exact retry hits, changed class or bytes fail
  3  release out of order -> reuse FIFO -> reject stale refund
  4  reattach sparse -> reconstruct free slots in table order
```

At each checkpoint compare every live record, replay key and free
slot with the real host. Change the owner generation alone to force
a miss. Probe the candidate separately from host work and require
zero allocation requests during lookup and mutation. At eight slots
also interrupt both operations before publication. An interrupted
grant returns the popped slot to the tail. An interrupted release
leaves the row live. A full index, wrong slot, duplicate key or ID
and wrong holder must leave both indexes and free capacity intact.

The [funding controls](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/funding.rs)
keep a spare ledger slot. Deny the second eight-slot layout at one
byte short with zero allocation requests. Admit it at the exact
limit, shrink to one layout, then drop the first backing. Its debt
survives a wrong-generation acknowledgement. Even restoring the
original limit cannot fund a successor until the correct receipt
arrives. A duplicate receipt cannot refund the successor. Corrupt
the ID frontier of a separate image under the same holder and check
that only its failed grant is returned.

Run from the Reader workspace on Linux with
`cargo test --offline --locked -p pgdatalake-core --lib recovery_cost::bounded`.
This checks index state on a single owner thread. Production ledger
allocation, liveness reconciliation and live takeover remain open.

### Takeover balances and probe failure

**2026-12-31 · C2m.** Exercise the [lookup balance and liveness model](21e-cache-sizing.md#balances-and-liveness-within-the-lookup-grant)
on Linux. Check byte totals, retention row count and both debts
through the C2l mutation cases. Refuse zero and overflowing charges
without consuming a free slot. Preserve room for execution and admit
an exact combined total of the largest unsigned 64-bit value in the
synthetic accounting case.

1. [Compare three epoch changes](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/takeover.rs)
   with the real host on 16 slots and twelve grants. Supply the
   same ordered observations, including PID reuse and a generation
   present in both roles. Keep current owner credit. Check every
   original key and ID, surviving balances and free slot multiplicity.
   Hash iteration can change the host's release order. This comparison
   checks the free set with multiplicity, without requiring the same
   FIFO order after takeover.
2. Interrupt each of six generation probes in turn after staging
   all preceding groups as gone. Require the original queue order,
   counters and lookups on each error. Retry to empty, then repeat
   without a probe. This exercises explicit callback errors before
   settlement, excluding process death and unwinding.
3. [Hold two populated images](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/overlap.rs)
   at 8, 64 and 1,024 slots each. Compare one generation per slot
   with one for the entire image. Refuse the second layout one byte
   short before allocation or probing, then admit at exact capacity.
   Keep all bookings on unknown observations. Shrink to one layout.
   Settling the first image and dropping its storage leaves the
   external debt booked until acknowledgement. The peer retains its
   own credit even after its last booked row is cleared.

Require zero allocation requests during the measured sweeps. The
fixtures run on one thread with overlapping grants on distinct
images. Run from the Reader workspace with
`cargo test --locked --offline -p pgdatalake-core --lib recovery_cost::bounded`.

### Admission and recovery freezes

**2026-12-31 · C2n, Linux Reader tests.** Compare the
[bounded admission model](21e-cache-sizing.md#confirmation-flags-in-spare-slots)
with `AdmissionLedger`. Supply fresh keys and a validated image.
Host fencing, retry lookup, extra execution headroom and the drain
route remain separate checks.

[Three pressure traces](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/pressure.rs)
give explicit expected decisions. Compare usage, debt, occupied slots
and next identifier after each step. Check refusals without changing
the next ID, stale and wrong-holder releases, repeated receipts,
execution borrowing, overflow and the final issuable identifier.
Shrinking only the retention ceiling below current usage blocks
execution too, even with total capacity left.

```text
  1  wrong epoch            -> stale
  2  recovery in progress   -> frozen
  3  no eligible slot       -> full
  4  total or class excess  -> over budget
  5  no successor ID        -> exhausted
  6  fresh grant            -> install and advance
```

[Recovery retries](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/freeze.rs)
fill 8, 64 and 1,024 slots. Change epochs during a freeze. Split the
confirmations across two attempts and require both to fail. Repeat
with the wrong generation and extra duplicates. Acknowledge a release
and change limits while frozen. Check the free queue after each
attempt. A complete pass reopens admissions subject to debt. Restore
headroom, reuse the slot and verify another freeze on a full table.
The measurements cover ledger decisions on already funded storage.
They do not cover generating or authenticating confirmations.

### Publication interruptions and the next identifier

The [in-process writer test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/memory/recovery_cost/bounded/lookup/admission/restart.rs)
uses the Linux thread-local publication probe. Unwind out of the
writer at the selected edge, discard it and reopen its table. Check
the pending sequence, header commit and next ID before reattachment.
A separate execution grant for three bytes survives every case.

| Interrupted operation | Prepared, before marker | Published, after marker |
|---|---:|---:|
| Reserve nine retention bytes | 0 | 9 |
| Release those bytes | 9 | 0 |

In every case the reservation ID has already been consumed. Compare
the next fresh grant and a late acknowledgement with the real host.
Reattach once more to ensure the new grant survives. This covers
in-memory publication ordering. Process death, IPC and durable
storage require their own controls.

Run both C2n groups from the Reader workspace on Linux with
`cargo test --locked --offline -p pgdatalake-core --lib bounded::lookup::admission`.

### Interrupted transfer with a paused receiver

**2026-12-31 · C2o, parts of R5 and R6.** Run the
[transfer trace](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/transfer.rs)
with independent retention and with up to two references. Use
one backend generation, two request keys and the real host table
for the receiver. Keep the issued owner and provider synthetic.
Model lost replies by discarding successful results at the caller.
The test oracle can compare the lost ID with its replay.

| Step | Expected receiver accounting and access |
|---|---|
| 1. Hold four bytes, then lose the grant reply for a second four-byte copy | Two records. The second copy is prepared but undelivered |
| 2. Restart, reattach and shrink from eight to four bytes | Four bytes of debt. Reject the stale epoch and changed size. The exact retry recovers one ID. A replay cannot hand off bytes |
| 3. Try the old lease and an unknown context, then warm another scope | Deny both without provider work. Require fresh issuance even for the same file. Discard the old prepared copy after reissue |
| 4. Interrupt release before publication, retry and lose the success reply | Debt persists until commit. Reattach and retry again. Only the first four bytes remain charged. Refuse another grant |
| 5. Drop the held response, release it and resume with the original file pin | Fetch the second interval conditionally even with a warm peer. Save four body bytes only with linking. Deliver on a fresh ID. Reopen with zero records |

Separately reject a different path at resume, validate a warm mapping
again and deny a changed generation on a later gap. Retrying the
refused lease adds no request. Run
`cargo test -p pgdatalake-core --lib issued::requests::transfer`
also with `--no-default-features`. The scripted reads observe file
access. Only explicit handoffs charge the receiver table. This trace
uses ordinary stores and excludes real IPC, process death and durable
recovery. The [bounded retry comparison](21e-cache-sizing.md#host-retry-and-drain-capacity)
runs separately against the host.

### Paused reply across four Linux owners

**2026-12-31 · C2p, R5 and R6.** The
[receiver](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/receiver.rs)
uses the existing partitioned socket and one size-sealed table. Each
successor starts after the previous owner has been killed and reaped.
Register the real backend generation for accounting. The receiver
holds the returned four-byte vector with five bytes of capacity after
removing the tier byte. Fund that capacity before lookup. Use another
key for the second five bytes. Never allocate a second reply on replay.

```text
  1  hold 5 + book 5 -> kill after reserve publication, lose reply
  2  shrink to 7 -> 10 charged, 3 debt -> recover exact second ID
                         |
                 release second ID
                 /               \
       kill before publish    kill after publish
  3    10 charged, 3 debt      5 charged, 0 debt
        retry releases         already released
                 \               /
              5 charged, held vector intact
              drop, release, reuse key with fresh ID
  4  restore room -> retry fresh ID, reject old releases, refill
```

The stale reserve gets a retry response. After registration in epoch
two, a changed size gets a mismatch. In epoch three the stale release
gets a retry response before the client registers again. The old
client cannot fall back to private bytes. Two delayed releases leave
the fresh grant charged and releasable by its own ID. Give the
last owner exactly 2,061 bytes for the 2,052-byte entry, five-byte
receiver and four-byte owner output. Refilling the same identity must
start with a zero check even though the old owner had a positive one.
Run `cargo test -p pgdatalake-core --lib owner_loss::commit` on Linux.
These are real process exits and ledger exchanges. The test driver
transfers the saved key and explicitly releases the undelivered grant.
No automatic cursor migration, shared bytes across grants, provider
authority or PostgreSQL takeover is implied.

### Peer lifetime and a single registration

**2026-12-31 · C2q, Linux Reader.** The
[registration test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/registration.rs)
uses a live child, a real accounting connection and two auxiliary
Unix sockets. A trusted test host issues a grant. Only the kernel and
the owner's process observation supply the peer PID and start time.
Compare them with the ledger. Client registration reports budget
state and the owner epoch. A separate execution reservation charges
four bytes. Neither operation grants file access.

```text
  epoch 1  one slot, serial 1 -> pause -> observe EOF -> revoke
           same peer, serial 2 -> reject serial 1 and late revoke
           deny unknown liveness and the exact expiry boundary
           serial 3, still current when the owner stops
  epoch 2  shrink to 3 -> 4 charged -> 1 debt
           reject epoch 1 even before expiry -> issue for epoch 2
           reap child -> deny even with saved peer identity
  epoch 3  reattach -> zero records
```

Keep the last serial when a slot empties within one owner lifetime.
At the decision check the full approval, observed generation, live
process and exclusive expiry. Reject a missing peer, changed start
time, scope or file pin. A delayed revocation for an earlier serial
must leave the newer registration usable.

Run `cargo test -p pgdatalake-core --lib instance_tests::registration`.
The parent explicitly revokes on EOF. The test uses successive owner
threads, one table and synthetic policy, scope, pin and time. It
does not send file bytes on the auxiliary sockets or install a live
authorization protocol. A check of liveness alone cannot serialize
revocation with delivery. The [handoff test](#checking-a-paused-send)
adds that serialization in the test host.

### Checking a paused send

**2026-12-31 · C2r, Linux Reader.** The
[paused send](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/registration/handoff.rs)
connects registration to a real partitioned lookup. The same test
thread decides cancellation, reissue and whether to write. The host
supplies whole-file and policy flags, scope and pin. A child with a
four-byte execution reservation counts what arrived over a separate
Unix connection per attempt.

```text
  1  Authenticate peer -> verify file grant -> fund lookup buffer
  2  Pause before send                      sender 5 + receiver 4
  3  Cancel, reissue or restart? ---> reject old copy, send EOF
             | continue
  4  Recheck peer, grant and epoch -> send four bytes, then EOF
  5  Child acknowledges count -> free sender buffer -> release 5
```

Check zero bytes after cancellation, a later serial, owner replacement
and a repeated cancellation after reissue. An old cancellation cannot
clear the first decision. Require the original scope and pin
on resume. Refuse partial access and policy-dependent results. Only
a fresh lookup after repopulation delivers four bytes.

The new directory is cold, yet three charges survive the restart.
Both execution reservations remain and the original 2,052-byte entry
stays charged. A server thread stopped while its process stayed
alive. The next owner cannot infer a dead process from a lost
directory. After the refill and child exit, reattach and check zero
execution bytes and two retention charges. Do not spend either
refund without evidence.

Run `cargo test -p pgdatalake-core --lib instance_tests::registration`.
The accounting service and sockets are real. Owner replacement uses
successive server threads and one table. This does not establish
cross-process ordering in a deployed host, evaluate catalog policy
or send linked data through the serving protocol.

### Conditional HTTP requests with independent grants

**2026-12-31 · C2q, A5 and A7.** The
[loopback test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin.rs)
opens the embedded Reader with a required strong validator for a
16-byte fixture object. Set its retention capacity and validation
age to zero. The driver associates the successful response with an
independently issued synthetic registration. It selects the real
lease probe only when that registration has retained its own range.

| Independent opening | No retention | Separate retention | Linked retention |
|---|---|---|---|
| First reader | GET bytes 4–7 | GET bytes 4–7 | GET bytes 4–7 |
| Second reader | GET bytes 4–7 | GET bytes 4–7 | GET bytes 4–7 |
| Second reader again | GET bytes 4–7 | GET byte 0 | GET byte 0 |

Require one GET to the exact path with the original `If-Match` on
each attempt. Test both first and repeat demand for the second
reader. Reject 403, 404, a 200 full body, missing or weak tags,
a malformed signed range and a same-length replacement returning
412. Compare Reader error variants, status and requested interval.
Failure must not change the experimental books, directory revision
or recency. Only linked retention saves four payload bytes.

Run `cargo test -p pgdatalake-core --lib issued::origin` with host
integration. The test supplies the grants, identities and connection
between Reader results and the experimental owner. It does not
qualify live catalog access, provider timeouts, positive-age sharing,
the serving path or any wrapper.

### Nine independent HTTP readers

**2026-12-31 · C2r, test only.** This extends the
[conditional requests](#conditional-http-requests-with-independent-grants).
The [fanout test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/fanout.rs)
holds the ninth requester's file fixed. Give the first eight grants
either that file or eight different objects. Use identical fixture
credentials. Compare the returned bytes or denial message, recorded
requests and Reader counters across separate and linked retention.

| Step | GETs | Successful demand bytes | Successful validation bytes |
|---|---:|---:|---:|
| Eight readers, two openings each | 16 | 32 | 8 |
| Ninth, cold denial then success at 18,471 bytes | 2 | 4 | 0 |
| Ninth, repeat at 18,472 bytes | 1 | 4 | 0 |
| Restore 32,768 bytes, probe denial then success | 2 | 0 | 1 |
| Total | 21 | 40 | 9 |

Nine logical fills need 9 × 2,052 plus four comparison bytes.
One byte short, return the verified range but leave no entry. The
next opening still needs data. At exact fit the ninth entry stays.
Eight links per body save 28 payload bytes only in the equal-file
case. No extra admission or request saving follows. Compare the
ninth reader across both peer sets, including the two HTTP 403s.
This checks indirect exposure through one capacity boundary. It
does not test access to host status, raw free space or timing.

The [interruption test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/restart.rs)
holds a data or validation response while the synthetic owner
restarts. Fill under another grant and reissue the original reader's
grant. For a probe, repopulate its range too. Release the late
response. A 206 cannot serve or install under the old grant. A 403
preserves the provider error. A stale retry issues no GET. Check
the replacement state and the next request in both modes.
Run `cargo test -p pgdatalake-core --lib issued::origin`.

### A conditional response cut short

**2026-12-31 · C2s, embedded Reader.** The
[loopback relay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/partial.rs)
forwards the original 206 headers and writes two body bytes. Close
the client connection before the declared end. The fixture uses a
2,049-byte object and explicitly selects prefix validation. This
makes even the validation response interruptible after a prefix.

| Opening | Requested | Advertised bytes | Completed range bytes |
|---|---|---:|---:|
| Cold, with a resident peer | 4–7 | 4 | 0 |
| Own retained hit, fresh lease | 0–2,047 | 2,048 | 0 |

Cross both requests with separate or linked retention and with or
without an in-process restart after the prefix write. On restart
refill the peer and reissue the reader. Restore its range only in the
warm case. Require an HTTP error, no tail fetch, no automatic retry
and no change to the current directory, recency or receipts. Count
the attempted probe but no validated object. The next valid opening
still needs its own conditional GET.

The relay records a successful write to the socket. It cannot say
when the Reader consumed those bytes. Completed range counters alone
undercount network traffic on failure. Run
`cargo test -p pgdatalake-core --lib issued::origin::partial`.

### Linked delivery across process loss

**2026-12-31 · C2s, Linux Reader.** The
[process test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/registration/process.rs)
joins the [registration](#peer-lifetime-and-a-single-registration) to
the [experimental directory](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin.rs).
A parent holds a funded four-byte destination across four child
processes. Each child owns a fresh directory. Compare distinct
copies and linking under the same independent GETs.

```text
  1  Start accounting epoch -> enroll parent PID and start time
  2  Check socket peer -> grant whole file on original scope and pin
  3  Fetch bytes 4-7 twice, once per grant -> retain two ranges
  4  Open again -> conditionally validate the reader's own range
  5  Prepare -> pause -> check live registration -> send

  Epoch    Event                              File bytes delivered
    1      Child exits at pause                         0
    2      Revoke at pause                              0
    3      Cut validation after two bytes               0
    4      Fresh validation and final approval          4
```

Verify the prior epoch cannot enroll again. Reject a different
scope or generation before the send decision. Each child reserves
four execution bytes for handoff. At a pause the accounting table
shows eight bytes including the receiver. After a confirmed sender
exit the next accounting service recovers the original receiver
reservation by key. Successful cleanup leaves zero records.

Run `cargo test -p pgdatalake-core --lib instance_tests::registration::process`.
The accounting service uses successive threads and one table in
the parent. It funds the two transfer buffers. Internal directory
and copy charges stay in each child's test books. File approvals,
clock and decision messages are synthetic. The sockets carry real
file bytes only after the last approval. This does not install a
new host protocol or evaluate catalog policy.

### Reader routes and bypass

**2026-12-31 · C2t, partitioned controls.** The
[opener tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges_tests/routes.rs)
read a three-row Parquet file through `PreparedReadPlan::open_task`.
Keep credentials and file constant. Capture a catalog route on the
plan, detach it from the thread and observe the first range request.

```text
  Mapping       4          4           5          4          5
  Route      private     bypass     private    private    private
  First GET    data       data        data      probe      probe
  Entries        1          1           2          2          2
```

Data begins with an unconditional multi-byte range. Each return
uses just one conditional byte. An empty address selects the instance
route without a usable owner. It cannot borrow the private hit.
This test supplies mapping numbers, without a running PostgreSQL host.

1. The [adapter](../../../src/backend/access/lakehouse/instance_cache.c)
   excludes bound origins and requires a mapping and static storage
   options before attaching a catalog client. Owner selection has
   additional platform, process, configuration and leader checks.
2. [Plan eligibility](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_binding/read_task.rs)
   looks for **any** qualifying Parquet task. A static grant, skipped
   file HEAD and shared statement authority are prerequisites. Test
   single-task negatives with HEAD enabled, vended credentials and
   local or foreign-bucket paths. The last two replace the task path
   after planning to isolate the opener. All read successfully and
   leave the private pool empty. The eligible control retains a file.
3. Each data open still needs the [same statement handle](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/authority.rs)
   to bind that host route. Recorded embedded leases have a separate
   gate. Delete loading bypasses this data binding. The host still
   resolves the approved files, roles, policy, protected results and
   revocation rules. Neither a qualifying sibling nor catalog membership
   authorizes a file.

Run `cargo test -p pgdatalake-core --lib ranges_tests::routes`.
These controls establish no linked serving or SQL policy behavior.

### A stalled conditional body

**2026-12-31 · C2t, test build.** The
[deadline test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/timeout.rs)
uses the [partial response relay](#a-conditional-response-cut-short)
but holds the connection open. Observe one HTTP 206 and forward only
two bytes. After the headers arrive, pause the Tokio clock. The same
future must still be pending one virtual second before the configured
request deadline measured from dispatch. Advance through it and
require a provider HTTP error within the guard while still connected.

Exercise four-byte data and a 2,048-byte validation probe with a warm
peer in both retention modes. Require one attempt, no completed range
or validation, no owner mutation and no peer substitution. Retry with
a fresh conditional request. Only matching linked retention then saves
four bytes. Run `cargo test -p pgdatalake-core --lib issued::origin::timeout`.
This distinguishes a stalled response from an early EOF. It supplies
no latency measurement, provider billing estimate or positive-age proof.

### Paired visibility dry run

**2026-12-31 · C2u, test build.** The
[paired test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired.rs)
runs actual test-owner requests with **synthetic clock marks** by
default. Only the explicitly invoked diagnostic uses elapsed time.
Neither exercise accesses a provider or authorizes sharing. Keep C3
and serving off.

```text
  Limit      0 separate, 2 linking permitted
  Request    denied, permitted cold, permitted warm
  Each of the six combinations uses fresh owners for both orders

  round 1    absent  -> matching -> unrelated -> evicted
  round 2    evicted -> unrelated -> matching -> absent
                         |            |
                   same peer bytes and demand
                   compare these two, preserve arm labels
```

The [fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/fixture.rs)
prepares a peer holding the same four bytes at either the same path
or a different path. Absent and evicted peers are context controls.
Set up each owner outside the request. Use one grant per admitted
scope and one call per observation. A denied caller has no grant.
Delay refunds to detect transient charges. Check denial, order, book
snapshots and revision. A cold request supplies its own simulated
verified bytes. A warm request must find its scoped hit. Verify output,
logical cost and final release. Only a permitted match with linking
enabled saves four physical bytes.

Keep each metric and combination separate. Queue delay runs from
submission to dispatch. Completion runs from the same submission
through the request. The two dry rounds supply 48 requests and cannot
decide a timing result. Reverse order on alternate rounds, then restore
matching and unrelated labels before comparing. A missing, reversed
or tied interval must never be silently dropped. A non-increasing
triple anywhere invalidates both metrics for its round.

#### Diagnostic bounds

The [screen](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/bounds.rs)
flags a large disagreement for investigation. The [sample cap](../RULES.md#10-cloud-and-runtime-evidence)
permits at most **three timed samples per arm**. This proposal cannot
establish a low probability of disclosure. A persistent smaller shift
could still distinguish peers. No tolerance has been approved for
exposing peer state.

1. Use three attempts per arm with no replacements or optional
   retries. Alternate the first arm by attempt. Record the order,
   counts, individual values, median and minimum to maximum for
   each arm and metric. Never infer tail percentiles from three.
2. Compare the two equal-load observations within each pair. Flag
   either direction when the absolute difference exceeds **5% of
   the smaller duration**. This pilot-only relative margin scales
   with request cost. Apply it to each pair so an isolated slow
   request cannot disappear in the median. It is a diagnostic
   threshold, with no assumed statistical or security guarantee.
3. Require all three pairs and positive intervals. A missing or
   invalid sample makes the cell inconclusive. Even one excess
   in a complete cell falls outside the diagnostic band. Check all
   twelve cells separately. Keep absent and evicted observations
   for interpreting load and order effects.
4. Block on any functional discrepancy, outside result, inconclusive
   result, unexplained control difference or unapproved observation.
   Check clock resolution, drift and order effects. Even if all cells
   fall within the band, keep linking off pending privacy review.

#### Manual pilot

Run `cargo test -p pgdatalake-core --lib experiment::paired` for the
untimed fixture, synthetic boundary cases and the
[handoff](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/pilot.rs)
with an atomic counter replacing the clock. Verify three ordered marks
for each of 72 requests. The manual test stays ignored.

```text
  Client                         Owner thread, fresh state per call
    wait <------------------------ set up peer, scope, optional hit
    submit ----------------------> dispatch
                                      lookup / fill / deny
                                   complete
                                   verify outcome and release
```

Queue delay includes channel and scheduler cost. Completion ends
when the in-process call returns, before the fixture verifies the
result. There is one outstanding request at a time. This cannot
measure production IPC, multi-client queueing, a provider or an SQL
adapter. A dynamic versus recorded statistics comparison does not
exercise these peer states either.

After an explicit [quiet reservation](../RULES.md#102-reserving-shared-machines-owner-2026-12-27),
use a prebuilt optimized core test binary with `PGDL_A9_PILOT=reserved`.
Select only `experiment::paired::pilot::reserved_visibility_pilot`
with `--ignored --nocapture --test-threads=1`. The flag guards against
accidental invocation. It grants no reservation. Record the build,
host activity, reserved and actual UTC intervals and verdicts. Keep
raw observations private. Compute each arm's queue and completion
summaries from its three observations, including absent and evicted
controls. Test success means collection completed. Examine the screen
output separately. A functional failure, lost sample or interruption
invalidates the receipt. Never splice two runs.

### Cold comparison and settlement

**2026-12-31 · C2v, untimed.** In the [paired fixture](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/fixture.rs),
zero fanout prevents a second edge. It still allows the owner to
find and compare a candidate. Treat that distinction as part of the
control when interpreting a difference between peers.

The [cold test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/fixture/cold.rs)
starts with one peer and a scoped miss. The reader stages its own
four bytes. All four combinations reserve a four-byte logical
comparison allowance before inspecting the peer. The same bytes at
a different path supply no candidate. Change just the final byte in
a separate zero-limit check. A contradiction at the same identity
fences the peer and rejects publication. The unrelated path permits
the independent fill.

```text
  Peer path   Limit   Candidate   Reader body after comparison
  different    0,2       no       incoming
  same          0        yes      incoming
  same          2        yes      peer

                          logical records   physical records
  Staged                         7                  6
  Compared                       7                  6
  Published, refunds held        7                  6
  Settled                        6           linked 5, else 6
```

Observe body identity without extending ownership. Swapping keeps
the displaced body alive through comparison. Hold acknowledgements
across publication. Only the linked case retires a physical body.
Every case releases comparison credit at the settlement barrier,
including when there are no physical releases to acknowledge.
Check delivery and drain the books. This control changes the release
schedule outside the pilot. It cannot assign time to a stage.

### Warm copy at equal occupancy

**2026-12-31 · C2v, untimed.** A warm request starts after the
reader has its own entry. Candidate selection and any swap happened
during setup. The [warm test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/fixture/warm.rs)
uses limit two. For one linked control only, hold a synthetic
four-byte retention reservation in the physical book. It adds no
file, payload, grant of access or logical credit.

```text
  Before lookup           logical records / bytes   physical records / bytes
  Unrelated                         6 / 4104                6 / 4104
  Matching, linked                  6 / 4104                5 / 4100
  Matching, linked + reservation    6 / 4104                6 / 4104

  lookup -> pin -> prepare -> finish -> drop extra reservation -> drain
              |        |         |
              +--------+         +-- original retention receipts
               one copy slot
               one part and four output bytes in each execution budget
```

Only the body may be shared. The reader pins its own scoped payload.
Check vector capacities, credit through preparation, returned bytes
and the original receipt identities after delivery. The last arm
matches the unrelated arm's record count and retained bytes. It does
not reproduce the same allocation history, table layout or scheduler
state. Never pad a serving book or infer timing equality from this
control.

Run both controls with `cargo test -p pgdatalake-core --lib experiment::paired::fixture`,
then repeat with `--no-default-features` before the filter.

### Operation traces by request

**2027-01-01 · C2w, untimed.** The [trace test](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/fixture/work.rs)
records three events without adding state to the owner or reading a
clock. `CandidateProbe` marks one candidate lookup after comparison
funding. `BodyComparison` marks one candidate body entering byte
comparison. `BodySwap` marks one completed backing exchange. Existing
callers supply an empty observer. The allocation-failure wrapper keeps
that empty observer too.

```text
  request -> scoped hit? -------------------------------> deliver
     |                                                       ^
     +-- miss -> stage -> fund comparison -> probe            |
                                |                            |
                                +-- candidate -> compare     |
                                      |          |           |
                                      |          +-- swap?    |
                                      |                      |
                                      +-- commit -> scoped hit+

  denied -> authorization error, no candidate or body events
  warm   -> scoped hit, no candidate or body events
```

| Demand | Peer | Limit | Exact event order |
|---|---|---:|---|
| Denied | Any | 0 or 2 | Empty |
| Warm | Any | 0 or 2 | Empty |
| Cold | Absent, evicted or unrelated | 0 or 2 | Probe |
| Cold | Matching | 0 | Probe, comparison |
| Cold | Matching | 2 | Probe, comparison, swap |
| Contradictory final byte | Matching | 0 or 2 | Probe, comparison, no swap |
| Contradictory final byte | Unrelated | 0 or 2 | Probe, no comparison or swap |

A probe reports one lookup invocation. It does not count file iterations,
key comparisons, authorization checks or bytes inspected. A comparison
concerns one four-byte candidate body in this fixture. A swap follows the
actual pointer exchange. The trace contains no identity, path, grant,
allocation ID or user datum and remains inside the test.

The observer is a source seam, not evidence of zero machine-code or
timing overhead. Event counts are work descriptions, not elapsed time,
a cost model or a privacy bound. In particular, an empty denied or warm
trace does not measure authorization, lookup, queue or copy cost. Use
these fixed differences to design a separate approved timing study.
Do not rerun the old pilot or infer a causal explanation for its load.

Run `cargo test -p pgdatalake-core --lib experiment::paired::fixture::work`,
then repeat with `--no-default-features` before the filter. The complete
paired suite keeps its functional and synthetic-clock checks.

### Mechanism timing study

**2027-01-01 · C2x, approved design and diagnostic build.** The owner
approved the study design and a new optimized build. Execution still
requires a separate quiet reservation under
[RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27).
The [study harness](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/paired/study.rs)
is separate from the original visibility pilot. It changes no serving,
provider, SQL or operator behavior.

```text
  paths, three cyclic orders
    A  limit 0, unrelated cold     probe
    B  limit 0, matching cold      probe -> compare
    C  limit 2, matching cold      probe -> compare -> swap

    A -> B  comparison
    B -> C  installation and physical settlement

  context-0 and context-2   absent versus evicted, alternate first
  warm                      matching with four-byte physical padding
                            versus unrelated, alternate first
  denied-0 and denied-2     matching versus unrelated, alternate first
```

Each arm supplies three observations in its cell, for **39 observations**
and **seven comparisons**. The three-arm cell rotates left by attempt.
Two-arm cells reverse on the second attempt. No sample is shared between
cells or pooled into a wider estimate. Every observation first runs an
identical fresh owner through the functional request and exact C2w trace.
That owner and its receipts are gone before the timed owner is created.
The control channel carries only a submission mark and carries no file,
grant or match information.

| Cell | Comparison | Purpose |
|---|---|---|
| paths | A/B | Byte comparison with independent backing |
| paths | B/C | Backing installation and physical settlement |
| context-0, context-2 | Absent/evicted | Order and occupancy context |
| warm | Matching/unrelated at equal occupancy | Scoped copy with a shared or private body |
| denied-0, denied-2 | Matching/unrelated | Foreign-work and contention control |

The warm control holds one synthetic four-byte physical reservation for
the matching arm. Logical and physical retention are both 4,104 bytes
before lookup. The reservation adds no file, access or logical credit and
is released before drain. Denied preflight and timed owners share the
same delayed-release preparation, state snapshots and revision checks.
The original pilot, its environment flag and its receipt remain unchanged.

Use one optimized Rust 1.100.0 default-profile test build from the merged
C2x source. Record the commit, tree, binary SHA-256, feature profile and
command before requesting the reservation. Do not reuse the #903 artifact.
Select only `experiment::paired::study::reserved_mechanism_pilot` with
`--ignored --nocapture --test-threads=1` and `PGDL_A9_STUDY=reserved`.
The flag prevents accidental invocation and grants no reservation.

The existing 5% screen is diagnostic only. A non-increasing interval in
any arm makes every comparison in that cell inconclusive, including a
pair that does not contain the bad arm. A later functional or trace
failure, watchdog expiry on either side, a submitter-side channel failure
or early worker exit preserves the collected prefix and marks all seven
comparisons inconclusive. No incomplete run
can produce a conclusive cell. Test success means collection completed.
Keep all observations, signed differences, orders, medians, ranges, actual
UTC intervals and host activity in a private receipt. Never replace,
splice or automatically retry a sample. Three observations per arm cannot
establish tails, statistical equivalence, causation or a privacy bound.
Even an all-within result keeps linking and C3 off pending the separate
owner decisions in [the linking approval section](21c-range-payloads.md#approval-before-linking).

Run `cargo test -p pgdatalake-core --lib experiment::paired::study` and
repeat with `--no-default-features` before the filter. The manual test
stays ignored in both profiles.

### C2x diagnostic result

**2027-01-01 · Owner-directed local run.** The owner directed execution
below load 10 on the 32-vCPU host. Load was 1.77 before transfer and 1.73
at the remote preflight. Active runner-state copying, container startup
and PostgreSQL/SQL work were recorded privately. This was not a
quiet-machine qualification and cannot establish timing privacy.

The optimized default-profile build used commit `9c4abe14fc04d7325e413f1207eab85c1b1ea025`,
source tree `66aabe3531a66f6a7469f0dca56fccbd95c8addb` and binary SHA-256
`a1f927128ad10bd39ba104de47ca9fea2cffd4923b28c75e45d6ab054699c6e1`.
All 39 trace preflights and measured requests completed with strictly
increasing intervals. An independent parser reproduced all 14 printed
metric decisions. No sample was replaced or retried.

| Cell | Queue | Completion | Median completion difference in nanoseconds | Minimum–maximum difference |
|---|---|---|---:|---:|
| paths, unrelated-0 / matching-0 | 1/3 Outside | 1/3 Outside | -4,722 | -55,448 to +18,704 |
| paths, matching-0 / matching-2 | 2/3 Outside | 1/3 Outside | -26,414 | -45,452 to -16,779 |
| context-0, absent / evicted | 1/3 Outside | Within | +14,114 | -14,446 to +22,376 |
| context-2, absent / evicted | 1/3 Outside | Within | +945 | -5,806 to +1,628 |
| warm, matching padded / unrelated | Within | Within | -842 | -1,780 to +1,542 |
| denied-0, matching / unrelated | 3/3 Outside | 3/3 Outside | +1,192 | -3,527 to +16,776 |
| denied-2, matching / unrelated | 1/3 Outside | 1/3 Outside | +83 | -6,083 to +657 |

Differences are left minus right, so a negative completion difference means
the right arm took longer. The linked limit-two arm took longer in all
three installation completion pairs. The matching limit-zero arm's
comparison differences cross zero. Context and denied controls also flag,
which prevents separating a match from ordinary contention or path effects.
Warm copy is Within in this run and does not prove equal timing or exclude
a smaller disclosure.

Local transfer and execution ran from 12:35:31.188910 to 12:35:42.290490
UTC. The remote test reported 12:35:41 UTC for both start and end and took
0.12 seconds. There were no cloud launches or provider requests. Local host
time is unpriced, so this result makes no execution-cost or cost-per-result
claim.

The diagnostic stops on the flagged comparisons and controls. Preserve the
private receipt and do not repeat the study, alter thresholds or pool these
observations with another run. Next inspect whether candidate comparison
and physical settlement can avoid unnecessary work while preserving
authority and logical accounting. Require a fresh design review before any
further timing study. Linking and C3 remain off.

### Bounded fanout check

**2027-01-01 · C2y, untimed test owner.** After
[donor selection](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/mod.rs), the owner needs
to know whether the body has room for one more link. Each file has
at most one extent at the requested offset. The donor already counts
once. Keep the full candidate search, authorization and byte comparison.
Bound only the second walk over files.

```text
  authorized donor found
    |
    +-- limit 0 or 1 --------------------------> independent
    +-- limit above file count ----------------> room
    |
    +-- inspect one file at a time
         |   same body at offset? count one
         +-- count reaches limit --------------> independent
         +-- count + files left below limit ---> room
         +-- otherwise continue

  Either decision -> compare bytes -> conflict? fence and reject
                                   -> equal? swap only with room
```

The [tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/links.rs)
compare the result with a full count for all 255 nonempty patterns
among eight files, at limits zero through nine and the maximum
`usize`. Check the first decisive prefix separately. At limit two,
two initial matches end the walk after two files. At zero or one,
no second walk is necessary. An inconclusive prefix can still require
every file.

A scoped fence leaves its edge counted until retirement. A detached
copy pin can keep bytes alive without occupying an edge. An independent
body with equal bytes never counts against the donor. Even the maximum
limit cannot qualify a fenced donor. Verify these cases in the owner
and drain the receipts.

Keep [settlement](#cold-comparison-and-settlement) synchronous. A swap
still displaces a funded body. Releasing comparison credit early or
skipping the empty batch barrier would change the accounting. The
number of files inspected can depend on peer state. The visit bounds
neither explain the C2x results nor establish a speedup or timing
privacy. Run `cargo test -p pgdatalake-core --lib experiment::links`
in both feature profiles. Keep both manual timers off.

### Occupancy enrollment controls

**2027-01-01 · C2z, untimed.** Exercise the [one-group model](21c-range-payloads.md#one-trusted-occupancy-group)
through the [issued host tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/enrollment.rs).
The allowlist is synthetic. The revocation bits and test clock reside
with the owner. Checking the caller's own authority uses neither the
resident file map nor the group conflict table.

| Control | Expected outcome |
|---|---|
| Two members, one file | Each starts with its own data request. Each subsequent read on the same lease returns the bytes without a second request. Six logical records and five physical records remain |
| Same grant, no enrollment | Independent before either fill, after each fill, under debt and after a group conflict. No registration, recency change, new charge or revision change |
| Wrong cut, missing domain, stale consent or excluded representation | A separately authorized reader stays independent. A caller substituting the group's pin or an unknown context is denied |
| Revoked, expired or weak evidence | Denied before the independent route can be selected |
| Matching grant and request with each required coordinate zeroed in turn, explicit zero domain or stale proof | Deny before routing with absent, current and stale enrollment. Preserve generation, order, receipts and owner revision |
| Contradictory response | The selected group returns conflict. The outsider still receives only the independent route |
| Group closed during a compared fill and a prepared copy | Reject stale handles, commit and delivery. Drain the books. A new host rejects the old context and handle, starts its member cold and leaves a removed reader independent |

The optional route returns no shared handle for an isolated caller.
The existing registration-only entry point requires a shared handle
and therefore refuses that request. Neither result validates a private
read. The replacement is a fresh synthetic host. Live migration and
monotonic policy distribution remain untested. No elapsed-time or
production isolation claim follows. Run
`cargo test -p pgdatalake-core --lib experiment::issued` with defaults
and again with `--no-default-features` before the filter.

### Private pressure controls

**2027-01-01 · C2aa, untimed.** Compare [independent demand](21c-range-payloads.md#independent-demand-under-group-pressure)
with the same reader and allowances when the group is idle. Use
two complementary controls on 16-byte objects. Neither changes the
serving path.

1. The [receipt replay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/pressure.rs)
   uses 16 slots per owner, zero execution reserve and combined copy
   funding. For this fixture only, let F be two metadata charges plus
   four bytes. C(n) is one payload reference and range plus n output
   bytes. Reserve P = 2F + C(3) and G = 3F + 4 + C(4), plus both
   hosted control floors. A one-byte shortfall must roll back the
   first reservation. No spare byte is available to a third request.
   These are modeled charges. Exclude allocator slack, tree growth,
   policy data, outer instrumentation and provider buffers from any
   claim about the covered allocations.
2. The [loopback replay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/private.rs)
   uses the embedded Reader with three pinned files, no disk, zero
   validation age and an 8,216-byte retention limit. The file header
   and three extent records cost 1,024 bytes each. With 12 retained
   data bytes, the total charge per entry is 4,108 bytes. Observe
   the actual requests, responses, delivery counters, resident order
   and retired bytes. This path has no synthetic refund IDs and
   measures no combined memory peak.

| Control | Required result |
|---|---|
| One context with three grants | Reject foreign contexts, handles on the other owner, wrong files, revocation and expiry. A four-byte fill plus its file and extent records fits exactly in 2,052 bytes without a comparison allowance |
| One private file plus a held three-byte copy | A five-byte fill for B fails by one byte and rolls back. Four bytes fit. Delayed release still blocks another copy until settlement |
| Idle, one resident, linked, peak, debt, closed and settled group | Each private trace keeps the same first fetch, same-lease reuse, validation, admission, refunds and victims. Touch A before admitting C and evict B |
| Peak group funding | Two linked fills, one compared fill and one prepared copy consume G logical bytes in 11 records and G minus eight physical bytes in nine. Shrink to zero. Refuse publication and delivery on closure. Preserve pending charges through private refunds until the group settles |
| Deliberately lend the four saved group bytes to P | The same returned bytes now need only validation. Fixed P needed validation and a conditional fetch. The oldest victim changes from A to B |
| Embedded A, B, A, C | Three conditional four-byte reads per cold file. A repeat on the lease sends no GET. Reopening A probes one byte. C evicts B. Check the 403 denial and the 412 on replacement before recovery |

Run `cargo test --locked -p pgdatalake-core --lib experiment::issued`
from the core workspace. Repeat with `--no-default-features` before
the filter for the receipt controls. The HTTP cases need host integration.

### Partitioned pressure controls

**2027-01-01 · C2ab, untimed.** Exercise the existing
[admission paths](21c-range-payloads.md#pressure-across-separate-retention-pools)
in a Linux test process with a local owner socket. Use real host
ledger records. No live role, database, tenant or cross-process
authorization is modeled. The linked RAM experiment stays separate.

1. [Offer and retry](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/owner_loss.rs).
   Start with 8,192 bytes and a 2,048-byte execution reserve. Hold
   1,024 retention bytes and four execution bytes for the requester.
   Ask for at most 5,120 retention bytes with a 3,068-byte minimum.
   An offer creates no grant. Verify the requests, memory snapshots,
   release and return to the requester-only baseline after eviction.

   | Resident charge | Offer | Requests | Funded bytes |
   |---:|---:|---|---:|
   | 0 | None | 5,120 | 5,120 |
   | 2,052 | 3,068 | 5,120 then 3,068 | 3,068 |
   | 2,053 | 3,067 | 5,120 | 0 |

   At equal charge the requester's own hit, another partition's
   identical data and unrelated data yield the same funding. Only
   the requester's own entry satisfies its lookup.

2. [Staged Arrow](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/staged_prefix.rs).
   Compute the charge K of a one-row batch on this build. Hold the
   requester's own 1,024 bytes constant. At 3K, 3K minus one, K,
   K minus one and finally 3K bytes available, retain respectively
   three, two, one, zero and three whole batches. Invoke the funding
   callback once per scan, including when the client retries an offer.
   Charge the unused tail until release. Replay retained batches then
   overflow in order and verify all three values and all refunds.

3. [Exact range](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/pressure.rs).
   Fix a four-byte execution window and 2,052 retention bytes. Compare
   a cold read, repeat and fresh lease against the same conditional
   loopback origin. Exclude pressure setup from the request trace.
   Match the file and range, then substitute different bytes at the
   same cost. Keep the two local pools separate. Seed the reclaimable
   entry directly through the socket and the held entry through the
   other Reader. Each test object has 16 bytes.

   | Pressure | First read | Repeat | Reopen |
   |---|---|---|---|
   | Idle | Four-byte GET | Local | One-byte probe, then local |
   | Reclaimable owner entry | Four-byte GET | Local | One-byte probe, then local |
   | Credit held in another local pool | Four-byte GET | Four-byte GET | Four-byte GET |

   Idle and reclaimable cases transfer five payload bytes in two GETs.
   The latter records an initial refusal before successful reclamation.
   The held grant blocks all three private fills, so there is no retained
   candidate to validate on reopen. The requester fetches 12 bytes in
   three GETs. Matching and unrelated content have identical request
   traces within each pressure class. Verify all bytes and require no
   remaining grants on exit.

From the core workspace on Linux, use the default features.

```sh
cargo test --locked -p pgdatalake-core --lib -- \
  socket_prefix_under_partition_pressure staged_prefix_under_retention_pressure \
  peer_reclamation_changes
```

These traces show pressure dependence in the fixtures. They do not
establish latency isolation or authorize sharing across domains.

### Remaining cache checks

**2027-01-01 · C2ac and C2ad, untimed Linux tests.** Keep the
[one-ledger comparison](#partitioned-pressure-controls) as the
negative control. Run two partitioned socket owners in one process
with the same peer credentials. Label one private and one group.
The private control has an idle group and the same private limits as
the pressure cases. Do not lend unused credit. See the
[proposed boundary](21c-range-payloads.md#domain-allowances) and
[budget calculation](21e-cache-sizing.md#fixed-domain-budgets).

| Check | Input | Required observation |
|---|---|---|
| C2ac [preflight](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/domains.rs) | 8,192 and 4,096 grant bytes including 2,048 and 1,024 execution reserves, plus two 16-slot tables | Fit 14,592 bytes and 32 slots. One byte or slot short starts neither owner. Reject disabled or overflowing budgets |
| C2ac slots and eviction | Fill the group with 14 retention, one execution and one drain record. Separately publish the same four bytes on both sockets | Private still retains 6,144 bytes and refuses 6,145 even after release. Return equal numeric IDs only to their own socket. Each full execution request evicts only its own 2,052-byte resident |
| C2ad [prefix](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/owner_loss.rs) | Hold the group's full 6,144 retention bytes between idle and released controls | Repeat the 5,120 grant, 3,068 retry and 3,067 rejected offer above. Verify exact requests and credit through release |
| C2ad [staged batches](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/staged_prefix.rs) | Hold one group byte, then 6,144, releasing each in turn | Preserve the 3, 2, 1, 0, 3 retained sequence, row order through overflow and final refunds |
| C2ad [exact demand](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/pressure.rs) | Allow each owner 2,052 retention and four execution bytes. Vary group pressure between held and reclaimable, matching and unrelated bytes | Preserve the conditional four-byte GET, local repeat and one-byte validation on reopen. Holding one additional private byte prevents retention and forces three four-byte GETs even with idle group credit |

Run from the [core workspace](../../../src/backend/access/lakehouse/core/Cargo.toml)
with default features. Include the preceding controls in the same run.

```sh
cargo test --locked -p pgdatalake-core --lib -- \
  short_common_allowance exhausted_group_slots execution_can_reclaim_only \
  domain_pressure_preserves private_gets_match_idle \
  socket_prefix_under_partition_pressure staged_prefix_under_retention_pressure \
  peer_reclamation_changes
```

All nine controls passed locally with the default Linux profile.
With one ledger a held peer grant raised private payload traffic
from five to twelve bytes. With two ledgers the same pressure kept
the five-byte trace at exact fit and the twelve-byte trace when the
private allowance was one byte short. The prefix and staged results
matched the table, including after group release.

The tests exercise deterministic admission and conditional HTTP in a
fixture. They do not route real readers, authorize a group, link
private and group bytes, bound process memory or prove timing privacy.
The following gates remain in the [tracker](06o-portable-advice.md#cache-delivery-tracker).

1. **C2 before timing.** Reconcile [authority](#authority-and-equality)
   and [RAM accounting](#retention-pressure-and-recovery) across domains.
   Use the [interruption results](#domain-interruptions-and-queue-progress)
   to separate handoff and queue progress from host recovery and
   scheduling. An unexplained difference blocks the affected path.
2. **C2ae held.** Obtain a new owner-approved study design and bounds,
   then reserve quiet time. The [C2x diagnostic](#c2x-diagnostic-result)
   cannot qualify A9. Do not rerun it. Record the paired observations
   and uncertainty or leave the gate open.
3. **C2 exit and beyond.** Review A1–A9 and R1–R6 by ID, recording
   Reader evidence and each host dependency. C3 needs separate
   approval for shadow checks including [H1–H4](#adapter-and-release-gates).
   C4 needs its own RAM decision. Disk R7–R8 and transfer H5 stay separate.

### Domain interruptions and queue progress

**2027-01-02 UTC · C2ad follow-up, untimed.** Extend the
[pressure controls](#remaining-cache-checks) from
[#949](https://github.com/anvai-labs/pgdatalake/pull/949) in three
independent fixtures. The Linux tests use two partitioned sockets in
one process. Only the offline model exercises a roster and linked RAM.

```text
 Linux handoff     stop A -> hold refund -> recover table A -> settle
                                  +-- B takes and returns credit

 Linux queue       pause A -> queue release + refill -------> resume A
                                  +-- B releases, refills and drains

 Offline model     stop group work -> hold refunds ---------> drain group
                                         +-- private copy + new extent
```

1. **[Handoff](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/domains/restart.rs) · R4–R6.**
   Fill 6,144 private and 3,072 group retention bytes. Stop either
   owner cleanly. While its refund is pending, the survivor keeps its
   equal-numbered receipt and can take and return one execution byte.
   Reattach the original table at epoch two with total credit one byte
   below the retained charge and one execution byte reserved. Expect
   one byte of total debt and two of retention debt. Retry a stale
   release, replay the original grant, reject a changed shape and
   refuse new work until settlement. A late duplicate refund leaves a
   fresh grant intact. An empty replacement table lost the record in
   the negative control. Only the continuous table qualifies here.

2. **[Queue progress](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/scheduling.rs) · A9, R2.**
   Pause one owner between accepts. Submit a release and a 6,144-byte
   refill to its listening socket. Require both replies to be absent
   before and after the other owner releases, refills and drains the
   same allowance with matching keys. Resume, verify the ordered
   replies, replay the refill, retry the old release and drain. Reverse
   roles. Without the pause the first response was already readable
   after a status request. The checks use message order alone.

3. **[Enrollment](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/enrollment.rs) · A6, A9, R2–R3.**
   Prepare a group copy and compare a pending peer fill with linking
   disabled and enabled. Cancel both operations, expire both grants or
   close the roster. Each of the six cases suppresses delivery and
   publication. Cancelling only the copy allowed the fill to commit in
   the negative control. While physical refunds wait, an independent
   reader finishes a copy and extends its range. Its subsequent eight-byte
   read needs one validation and no data request. Drain the group and,
   on replacement, reject the old context and require a fresh cold
   fill. Replaying messages bound to the old book leaves the new
   receipts intact.

Run the four tests from the core workspace with Linux default features.
The enrollment case also runs with `--no-default-features`.

```sh
cargo test --locked -p pgdatalake-core --lib -- \
  instance_tests::domains::restart:: instance_tests::scheduling:: \
  private_work_survives_group_cancellation_expiry_and_roster_replacement
```

All four passed locally. Each socket has a separate owner thread.
The restart fixture keeps pending client state on the correct thread.
These controls do not qualify transparent retargeting of a live client,
loss of both tables, host scheduling, parallel SQL or timing privacy.
See the [exit checks](06o-portable-advice.md#c2-exit-checks) before
requesting C2ae.

### A9 independent reader controls

**2027-01-02 UTC · C2ae preflight, untimed.** Build on the
[interruption tests](#domain-interruptions-and-queue-progress) from
[#962](https://github.com/anvai-labs/pgdatalake/pull/962). Hold the
private reader's demand and limits fixed. Exercise the same four
[peer states](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/mod.rs) in three separate fixtures.
Absent means no peer payload. Evicted means a matching payload was
retained and then fully removed. For the two resident cases, match
charge and reclaimability within each fixture.

```text
 group payload      absent   matching   unrelated   evicted
                         \       |         |        /
                         fixed private demand
                             /     |      \
                  model trace    HTTP     Linux sockets
                  probes, swaps  GETs     grants, status
                             \     |      /
                       review each result
                              |
                  timing still requires approval
```

| Fixture | Expected and observed locally | Sensitive control |
|---|---|---|
| [Issued model](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/isolation.rs) | Four states x two group fanout limits x cold, warm and revoked private demand. Each private lease runs twice. Cold makes one data call, warm one validation and revoked none. No private candidate probe, byte comparison or backing swap | With a different path and identical bytes the group still compares its own two fills. Both group members pay for a first transfer. The second fill swaps a backing only at limit two. A deliberate zero-fanout policy on the private path still produced a probe |
| [Loopback HTTP](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/origin/isolation.rs) | A stale private registration causes zero requests. A private handle used on the group also causes none even when scope and generation coincide. Valid private requests have the same six conditional GETs in all four states | An early speculative fetch failed the zero-request check. Real Reader HTTP uses synthetic grants and RAM hosts. The unrelated object differs in path and content |
| [Linux status](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/instance_tests/domains/status.rs) | Compare the complete internal private owner document before demand, at peak and after refunds. All four states match on separate sockets. One-byte retention attempts admit 14 of 15, then execution and drain each get one slot | One common ledger with a resident admits 13 of 15. Eviction restores admission but leaves 2,052 released bytes visible. Matching and unrelated residents at equal charge yield identical documents |

In the HTTP case use a four-byte demand and then a one-byte validation.
For each, require a 403 denial, a 412 after same-length replacement
and a 206 after restoration. Keep the prior private candidate state
through both failures and verify the returned bytes after success.
Exclude group setup from the private trace. Each resident group holds
two logical four-byte ranges and one physical copy plus metadata.

These filters select the four original preflight tests on Linux with default features.
The standalone profile runs the issued model only.

```sh
cargo test --locked -p pgdatalake-core --lib -- a9_independent_requests_ a9_private_ a9_common_
cargo test --locked -p pgdatalake-core --lib --no-default-features -- a9_independent_requests_ a9_private_ a9_common_
```

The [status boundary](21e-cache-sizing.md#fixed-domain-budgets) matters
even at equal free capacity. Internal socket documents include holder
information. These tests compare them in process. They do not test SQL
privileges, collect latency or establish privacy on a shared scheduler.
Keep [the decision](#c2ae-decision-before-measurement) open.

### A9 bounded regression proposal

**2027-01-02 UTC · C2ae, synthetic inputs only.** After
[#964](https://github.com/anvai-labs/pgdatalake/pull/964) the
[issued model](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/isolation.rs)
still checks 24 combinations at group limits zero and two. The
[replay](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/isolation/plan.rs)
fixes the group limit at two. Create both owners afresh for each visit.
Only the two enrolled members accept mutual occupancy visibility.
The outsider has no group grant. It has a separate private allowance
of 32,768 bytes and 32 slots with comparisons disabled.

```text
 A absent    M matching    U unrelated    E matched then evicted

 Attempt    Private demand order        Peer order for each demand
    1       cold    warm    revoked           A M U E
    2       warm    revoked cold              E U M A
    3       revoked cold    warm              M E A U

 36 visits --> validate sequence and marks --> split by demand
                                                 |
                                  queue and completion separately
                                                 |
                              M/U path      A/E eviction history
                              A/M A/U M/E U/E load and history
```

M and U hold the same bytes under different paths at equal charge
and reclaimability. Each member fetches its own bytes before the
private request. The group stays idle during private demand. Check
the same private calls, results, zero foreign work and full refunds as
in the [preflight](#a9-independent-reader-controls). A failure stops
the test. A functional replay supplies no durations.

The [screen](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/isolation/screen.rs)
uses invented marks. Keep the original input. Missing, extra, swapped
or duplicate visits, missing evidence, overlapping visits or marks
that fail strict ordering invalidate the entire result. For each
demand, restore peer labels before pairing within an attempt.
Each pair occurs in both orders, unevenly. The six contrasts for
each metric and demand yield 36 cells with three pairs each.
The 108 checks reuse observations and are dependent.

For queue use dispatch minus submission. For completion use return
minus submission. Supply two explicit integer budgets in basis points
from 0 through 10,000. One basis point is 0.01%. The
[comparison](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges/experiment/isolation/contrast.rs)
widens before multiplication. Flag either direction on any attempt
where the following inequality holds.

```text
 10,000 * abs(left - right) > budget_bps * min(left, right)
```

Equality is inside. Check every attempt even when the median signed
difference is zero. Test values of 100 and 200 basis points distinguish
the two metrics. Neither supplies a default or an approved bound.
Run `cargo test --locked -p pgdatalake-core --lib issued::requests::isolation`
with defaults and again with `--no-default-features` before the filter.

**Future collection remains held.** Before any measurement obtain the
[decision](#c2ae-decision-before-measurement) and verify the clock can
resolve both bounds. Keep setup, checks, same-lease repeat and refunds
outside the interval. Mark only the first read from submission to a
fixed worker through return, with dispatch recorded before the read.
Keep peer state out of the control message. Use one monotonic clock
and retain the ordered raw marks, counts, per-arm medians and ranges,
paired deltas, failures, drift and uncertainty. No replacement samples.
A flag or an inconclusive control blocks progress. Even a complete
within-budget result would describe only those visits. It cannot
qualify privacy, concurrent churn, scheduling or SQL visibility.

### C2ae decision before measurement

**Held for review.** Limit the proposed comparison to the independent
reader alongside one explicitly enrolled group. Enrollment permits
mutual occupancy observations only inside that group. Preserve all
whole-file checks. Keep the build, reader demand and limits fixed.

| Question | Comparison | Stop condition |
|---|---|---|
| Does content affect the private path? | Matching versus unrelated group fills with equal charge and reclaimability, for permitted and denied requests | Any foreign lookup on denial or unexplained change in private results, refusals, requests or credit |
| Does occupancy affect progress? | Repeat with group absent, resident and evicted. Compare queue and completion separately, retaining the equal-load controls | Unapproved contention or failure to distinguish ordinary load from a match |
| Can the proposed evidence answer the question? | Owner sets tolerances and their rationale before collection. Record order, individual pairs, counts, ranges and uncertainty | No agreed bound, missing evidence or a claim stronger than the observations support |

The [sample cap](../RULES.md#10-cloud-and-runtime-evidence) permits
at most three timed observations per arm here. They cannot establish
a disclosure probability or statistical equivalence. If the decision
requires either, leave A9 open and revisit the design before scheduling
a run. The [5% diagnostic](#diagnostic-bounds) supplies no acceptance
threshold. A quiet reservation and separate approval remain necessary.

### C2a partitioned owner cases

Run the [shared Rust tests](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/ranges_tests.rs)
from the [core workspace](../../../src/backend/access/lakehouse/core/Cargo.toml)
with both feature profiles.

```sh
cargo test --locked -p pgdatalake-core --lib --no-default-features reuse::ranges::
cargo test --locked -p pgdatalake-core --lib reuse::ranges::
```

| Case | Independent expectation |
|---|---|
| Four bytes ending at `u64::MAX` | Charge 2,052 bytes and read back all four. Refuse an overflowing end. The synthetic coordinate exercises integer arithmetic only |
| Nine publications over 16 bytes | Maintain a flat presence map. Price new contiguous runs and the first file header. Check every nonempty interval after every publication, including holes and covered replays (1,224 lookups) |
| Competing publisher between plan and commit | A nine-byte file initially needs 2,057 bytes. One-byte fills at positions two and five leave three gaps totaling seven bytes. Their cost is 3,079 bytes. Return the original receipt, publish nothing from it, then retry with full funding. Discard returns exactly the three retained receipts |
| Invalid response with previously queued release | Empty, out-of-bounds and overflowing inputs return only the incoming receipt. Preserve the queued release |
| Self-eviction during trim | Keep the existing spill retry control. Gap credit alone cannot fund a replacement file |

These checks cover parts of R3 and R4 on independent files with
synthetic receipts. Keep actual ledger replay, racing linked fills,
provider evidence and adapter qualification open.


## Opener and request counts

Qualify the [dispatch decision](21c-range-payloads.md#one-dispatch-point-per-file)
before changing an opener. These are future integration controls, outside
the offline model.

1. Record SQL admission, catalog loads, part grants, lease creation,
   validation probes, actual GET intervals, bytes, cache deliveries and
   cancellations independently. Hold the cut and projection fixed.
   Replay the [three demands](21c-range-payloads.md#count-requests-per-lease)
   across same-handle aliases, fresh leases and replacement mappings.
   Force a footer read and a resumed read. Assert no per-block catalog
   calls, no extra cold probe, and conditional misses after eviction.
2. Let two users share storage credentials. Deny the second user's
   filtered column, change a policy on re-execution and reject a
   protected view. Check against authorized visible rows and the
   corresponding uncached refusals. A denied operation cannot consume
   another user's decoded rows, raw bytes or owner reference.
3. Allow catalog resolution and the manifest, then deny one sibling
   object under the same prefix. Repeat with a delete file, version
   change and expired credentials. Keep provider errors and request
   order. Never try the direct API after a denial.
4. Read identical physical Parquet as an independently authorized file
   and as a table with deletes. Expect different row bags. Reject a
   changed digest and revoke the next part on reopen. Confirm no
   Iceberg traffic for the direct inventory. Keep cache ownership
   independent of the chosen source and reject cross-route lookups.

## Authority and equality

| ID | Change one input at a time | Required observation |
|---|---|---|
| A1 | Cold fill, fresh workers with leader participation off, second connection, eligible managed and FDW aliases, session bypass and return | Verify workers actually ran. With enough room the same scoped warm reads deliver the covered bytes from the owner after their own checks. Bypass leaves the owner usable. |
| A2 | Two concurrent mappings, then drop and recreate one with the same spelling. Repeat with pooled role change, matching credentials under separate grants and an invented agent label | Each new scope pays its full first transfer under RAM retention. No shared request, positive check or lease across grants. Repeat opens use only their own history. A label grants nothing. |
| A3 | Change database, effective role, view check-as role, server, mapping, grant generation, credential, catalog component boundary, root, table UUID, snapshot or schema | Rebuild authority, cut and scope. Reject a stale grant, never borrow the earlier record. Keep bound, vended, local, foreign-bucket and delete reads out of the new path. |
| A4 | Change tenant, approved domain, storage namespace, full path, key authority, transform, representation, generation, object length, offset or slice length. Force identical tags and candidate hashes with unequal bodies | No link across a forbidden or unknown boundary or with mismatched evidence. Verify every byte, including a last-byte difference. Reject empty, overflowing, short or malformed ranges. Partial overlap never qualifies as equality. |
| A5 | Expire or omit proof. Try HEAD alone, weak tags, wrong conditional response, 403, 404, 412, timeout and same-size replacement before cold open, between ranges, after eviction and after restart | Apply [06e generation evidence](06e-lake-io-transition.md#generation-evidence) even without caching. Refuse unprovable exact reads. A valid ordinary read may decline retention. No splicing, partial publication or recovery from denial via another grant. |
| A6 | Revoke or rotate while queued, comparing, delivering or paused in a cursor. Resume an admitted cut and open a new statement | Check authority and cancellation at publication and delivery. Never revive a revoked grant. Keep an admitted cut under its host rules, including reload semantics. The next statement resolves anew. Distinguish provider revocation discovered on a later miss from an explicit host revocation. |
| A7 | Exercise [reader ages](../../../src/backend/access/lakehouse/READER-AGES.md) independently. Test immediately before, at and after dispatch plus TTL, a late success, failed query, write epoch change, unsettled epoch, study and owner restart | No sliding deadline or borrowed proof. Zero always asks on a new eligible file open. A reported positive-age refusal ends all owner checks and fences earlier replies. Zero-age refusals and cancellation send no such notice. Unrelated physical bytes survive. Preserve strict checks on stock 17 and 18 and separate embedded grant expiry. |
| A8 | Change column privilege, view barrier, masking, policy and capture binding after plan preparation. Exercise staged, mixed and published cuts, projections omitting policy columns, duplicate rows, count and zero visible rows | Compare supported [protected reads](03c-managed-rls.md) to a heap with the same policies. Preserve refusal before data reads for unsupported paths. Never share policy answers or use physical counts for protected results. |
| A9 | Repeat a denied request with another scope absent, resident, spilled or evicted. Repeat as a permitted small reader beside a churning peer | No foreign body lookup on denial, leaked allocation ID, key, secret, count or hit diagnostic. Compare status privileges, request traces, refusals, eviction, free space and timing exposure. Any unapproved observable difference blocks sharing. |

## Retention, pressure and recovery

Use N independent permitted grants within the fanout limit, each reading
one complete B-byte interval once. Give them room for independent copies
and simultaneous transfers. For three receipts per independent file,
require the same 3N logical slots even when 2N + 1 suffice physically.
Repeat with one grant, two, the limit and one beyond it. At the limit,
test that a further independently admissible fill remains independent.
Compare both modes under slot pressure after unlinking a pinned edge
and while a comparison is suspended. Track requests and bytes independently.

| ID | Injection | Required observation |
|---|---|---|
| R1 | Identical approved bodies, then unique objects | For admitted identical fills expect N logical records, N × B logical and first payload bytes, B backing bytes and all reference costs. Unique fills retain N × B backing bytes or explicitly decline under pressure. Count validation separately. |
| R2 | Remove N−1 references, read through the survivor, remove the last during transfer and drop the final pin | Never refund a still-held allocation. Release it exactly once after the last holder, including pending I/O. Reuse a slot and present an old receipt. It must leave the new occupant untouched. |
| R3 | One publish spanning several holes, then retire one extent. Change coverage mid-plan, evict the source or candidate during comparison, race two publishers | Recheck under synchronization. Publish only complete funded coverage. Charge each surviving allocation or bounded slack until freed. No double credit, dangling reference or waiting for I/O under the index lock. |
| R4 | Flood one-byte entries and aliases. Exhaust slots before bytes. Shrink below outstanding use, deny a grant by one byte, fail allocation and pin all victims | Respect logical limits, execution reserve, record and drain headroom. No growth into debt. Eviction must terminate even if unlinking frees no body. Decline optional storage without losing a valid read. Refuse unfunded mandatory work. |
| R5 | Cancel before and after commit, lose reserve and release replies, retry with the same key and then a changed shape. Crash at each ledger commit boundary | One matching grant, no changed-shape replay. Count committed debt across epochs. Settle on acknowledgement or confirmed holder exit. Test reused PID, unknown start time, stale epoch, fenced book, idle backend and missing worker slot. No fallback to unbudgeted allocation. |
| R6 | Remove the owner mid-scan, interrupt IPC, exceed request bounds and switch reuse off then RESET during a cursor | Keep the generation precondition on misses. No late private fallback for a shared bypass. New owner starts without positive checks. Recover no authority from disk. Reconcile paused cursor credit with the successor. |
| R7 | Disable disk, then force per-scope spill and concurrent refill, private bank rotation, promotion failure, mount loss, reconfiguration and failed unlink | Count retired bytes through pending spill and occupied space through reclamation. Report duplicate disk copies separately. Verify each scope's disk identity and integrity before promotion. Preserve private quarantine and unrelated owner entries. |
| R8 | Corrupt or truncate a segment, interrupt publication, reopen an old index and roll back. For any future shared disk format crash between each data, index and reference update | Ignore incomplete, stale or incompatible records. No unchecked alias to a scoped slot. Reconcile or conservatively fence orphan charges. Require independent format and recovery qualification before disk sharing. |

## Adapter and release gates

| ID | Control | Pass condition |
|---|---|---|
| H1 | Block gate off, private RAM zero, private disk zero, instance off, shared RAM zero, no shared mounts, manifest length untrusted | Match [attachment](../../../src/backend/access/lakehouse/instance_cache.c) and the [21c route map](21c-range-payloads.md#routing-and-migration). Distinguish private selection from shared bypass. Zero private disk can leave private RAM. No shared mounts can leave shared RAM. One owner per lease. |
| H2 | Admission off, on with zero total, exact 256 KiB projected window and one byte short in the ledger. Hold a second cursor and vary reserve | Distinguish disabled admission from refusal. Count transfer, verification, retained and execution bytes while live. Preserve mandatory limit error and cleanup. No helper activation from spare capacity. |
| H3 | Release the last handle, clear private state, evict blocks while descriptors remain pinned, reset metadata validation and change predicates | Match [21b](21b-parquet-metadata.md) pin charges, 13% ceiling and mandatory acquisitions. Keep Iceberg, manifest and descriptor validation independent. Preserve v1 counter meanings and bounded status. |
| H4 | Fresh install, upgrade, late load, invalid legacy values, reload, restart, SET LOCAL rollback, RESET, pool reuse and downgrade | Compare effective registered values, units, source and context against the pinned [settings inventory](02i-settings-reference.md). Verify parameter ACLs, grant options and effective SET and ALTER SYSTEM rights as each role. No accidental privilege expansion, placeholder mistaken for an active setting or changed legacy receipt interpretation. |
| H5 | Separately approved trusted-equivalence experiment with and without a trustworthy witness, then expired, replayed, wrong-representation and denied proofs | Only a fresh independent authorization and matching immutable witness may avoid the second body. Otherwise require the ordinary authorized transfer or fail the exact request. Report proof requests and bytes. Never credit this saving to R1. |

Start with locked standalone Rust cases in `ranges_tests.rs` and the
embedded data-pin tests, then the host-integration cases in
`data_age_tests.rs`, `instance_tests.rs`, `admission_tests.rs`,
`host_tests.rs` and `segments.rs`. Compare the PostgreSQL fork and supported
stock builds using the [SQL fixtures](../../../src/test/lakehouse/fixtures)
for file admission, data age, catalog age, protected projection, FDW
and counters. Start with `fdw-file-open-admission-check.py`,
`data-age-check.py`, `catalog-config-age.py`, `managed-rls-projection.py`,
`stock-fdw-check.py` and `cache-counters-check.py`. Use the [instance probe](../../../scripts/perf/instance_cache_probe.py)
only in isolated functional mode for these controls.

Record the candidate SHA, build, roles, settings, fixed inputs, oracle,
observed event deltas and skipped cases by ID. Any safety failure blocks
the affected path. Approval for a serving domain also requires explicit
bounds on revocation delay and observable contention. Report unique and
logical resident bytes, index and reference cost, funded slack, live and
released credit, transient peak, physical spill, provider attempts by
class, bytes by purpose and small-reader progress. End-of-statement
status misses transient peaks. Timed comparisons, provider qualification
and cost claims require separate evidence under [§10](../RULES.md#10-cloud-and-runtime-evidence).
