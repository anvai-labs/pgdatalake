# 06k · Server-side Arrow table writes

**2026-12-21 · Proposed extension of [06h F9](06h-lake-io-frame.md).**
No SQL syntax, permission, ownership or default changes here. The first
target is an explicitly writable, unpartitioned Iceberg destination with
a single commit authority. A pinned read grant never conveys write access.
Keep existing FDW, staged visibility and managed COW contracts intact.

## Decide where rows go before starting the scan

```text
 SQL / DataFrame action
      |
 host checks source grants, target grant, schema and transaction support
      |
 pinned scan units -> Reader pruning -> exact expressions + host residuals
                                              |
                                     Arrow batch stream
                                   /                      \
                     client result                         table action
                   PGWire or Flight                  bounded partition queues
                                                       |       |       |
                                                   Parquet writers (05d)
                                                       +-------+-------+
                                                               |
                                             validate full set of receipts
                                                               |
                                            one conditional catalog publish
                                                               |
                                              completion or unknown outcome
```

The host selects one terminal consumer. A table action sends status and
counts to the caller. No client cursor, PGWire row encoder, Flight ticket
or result cache is in the data path. Decline RETURNING in this first path.
Retain SQL semantics for filters, casts, masks, NULLs, overflow, constraints
and row policies. Pruning removes impossible candidates. It never discharges
an inexact predicate. Complete the host join, sort, aggregate or other
global operation before consuming its final partitions. A bounded result
collected in memory and then chunked is a separate control.

## First principles and selection order

1. **Proven empty.** An exact empty append can acknowledge zero rows after
   checking authority and the applicable host rules. Empty CTAS must still
   create a typed table. Empty full overwrite must still remove all live
   target data. A missing statistic or a failed scan cannot prove emptiness.
2. **Reuse complete files only under an explicit lifetime contract.**
   Future opt-in only. A source and target must independently authorize
   the same immutable objects and encryption domain. Prove identity for
   every output row, field ID, type, partition transform and required sort
   order. Exclude residuals, masks, deletes, sequence or row-ID changes,
   required rewrites and any ambiguous coverage. Prove multiplicity and
   disjoint file membership. Require a durable retention reference respected
   by both catalogs, expiration, purge and orphan collection before commit.
   Without that guarantee use independent objects. Never attach the same
   path twice to represent a duplicate row set. This optimization can avoid
   data-object I/O, while metadata checks and publication still cost work.
3. **Independent copy.** A provider-side immutable copy can preserve encoded
   bytes under the same content and layout proofs. Require an authorized,
   version-bound copy to a fresh target object and verify the result. Meter
   copy bytes and requests. This still moves data. No generic copy fallback
   after an ambiguous outcome.
4. **Arrow pipeline.** First implementation. Reuse compatible input buffers
   under [F1–F6](06h-lake-io-frame.md), including the full retained charge
   for slices. Decode only needed columns, including residual, delete and
   partition keys. Computed vectors, filtering and Parquet encoding may
   allocate. Write through [05d](05d-parquet-emission.md), preserving its
   field IDs, codec, output target, group bounds and file limits. An open
   writer spans input batches. Never equate a task, batch or segment with a
   file. Prefer a single owner per small target partition. Split large
   partitions into disjoint lanes only when doing so preserves ordering
   and file quality. If the Arrow contract is unavailable, choose an
   equivalent existing host path before side effects or refuse.

## Bounded execution

The host schedules work. The shared I/O policy resolves the requested
ceiling once, alongside 05d options. Reuse deployed admission and option
precedence. Do not derive writer width from PGWire page size, client fetch
size or Reader rows per batch. Start the prototype with one lane. Compare
one, two and four under identical CPU and memory grants before changing
defaults. Clamp by independent output work, available CPU, concurrent
uploads and remaining bytes. A global cap covers all active partitions.
Never multiply per-query capacity by workers or threads.

Reserve progress space for the final upload and commit before admitting
input. The sum of retained input, queue, transform scratch, open row
groups, encoder and upload buffers, handle state, receipts and commit
scratch must fit charged capacity. Bound both bytes and counts. On
unavailable credit stop pulling, drain already funded work or decline.
Refuse an oversized indivisible unit before allocation. Hold no unbounded
list of completed files. Cap receipts or spill under a separately admitted
quota. No thread calls into PostgreSQL outside its backend main thread.
Cancellation stops admission, joins producers and sinks, aborts uncommitted
uploads when safe and releases every credit.

## Durability follows the target

For a table whose authoritative state is the Iceberg snapshot, write
Parquet objects directly, then manifests, a manifest list and table
metadata through the authorized publisher. The conditional catalog
transition is the durability and visibility boundary for the operation.
Do not replay result rows through a database WAL, a local staging table
or a client. A compact durable operation record may still be needed
to identify retries and reconcile lost replies. The catalog and host
can log their own metadata. This design makes no zero-WAL claim for
those services.

Choose the route by target authority and transaction obligations before
scanning. SQL spelling or a Parquet layout is insufficient. A managed
table with an authoritative local delta, row history, indexes or staged
cut keeps its existing transaction and recovery path. Reject a direct
export when those obligations cannot be satisfied. Do not dual-write
the same rows to independent authorities. Test that direct operations
submit zero row mutations and still recover after acknowledgement loss,
and that the same SELECT into a WAL-required table keeps its durability
contract.

## One visibility decision

| Action | Frozen condition | Success |
| --- | --- | --- |
| CTAS | Name absent, staged create and atomic registration supported | Schema and complete contents appear together. Never expose an empty placeholder while writing. |
| INSERT SELECT | Target UUID, compatible schema/spec and expected branch head | Add exactly this operation's files once. |
| INSERT OVERWRITE | Explicit full-table scope and exact target pin, with a complete removal set | Replace that set plus applicable deletes in one snapshot. Initially refuse partition overwrite and targets with deletes. |

The unit is one statement and **one destination**. For CTAS joining two
tables, freeze both input pins before any worker starts and reuse them on
retry. Repeat references to the same binding share a pin. Explicitly
different time-travel bindings stay distinct. Publish the destination once
regardless of source count, output files or worker count. No source commit.
Independent input pins do not establish a global read timestamp. Refuse
a required common snapshot without a shared read fence. Multi-target
atomic publication needs a catalog transaction covering every target and
is outside this route.

Small VALUES inserts normally use the host's current-state lane where
one exists. Size thresholds can guide packing and cost within permitted
routes. A one-row CTAS still needs atomic target creation. A large
transactional insert still needs the target's durability guarantees.
Test one, two and a hundred input rows plus a multi-source CTAS, with
zero source commits and one destination publication for each nonempty
direct operation.

Keep [07](../07-transactions.md) and [15](../15-staged-writes-and-caching.md)
as the host boundaries. An unpublished managed cut cannot be bypassed.
Do not translate overwrite to a visible delete followed by append. Reject
unsupported isolation and initially reject source/target aliasing by UUID
or overlapping storage ownership, even across catalog aliases.

Bind a durable operation ID to the authorized source pins, target identity
or create intent, schema/spec, plan and frozen options. Issue a fenced
attempt per expected unit. Each successful unit returns exactly one
completion, including empty ones, and zero or more immutable file
descriptors. Validate coverage, winning epoch, paths under the assigned
root, uniqueness, row and byte totals, partition values, statistics and
object identity before publication. Check live authority again. A lane
may upload objects but never advance a catalog ref.

A failed lane leaves the old pin readable. A stale target fails closed.
Lost acknowledgements require a durable lookup by operation marker and
target identity before retry or cleanup. Keep unknown outcomes pending.
Reconcile a successful commit into the host ledger before reporting success.
Garbage collect only proven unreachable attempt objects under retention
rules, never objects reachable by old pins or pending attempts.

## Delivery gates

1. **Contract first.** Red tests for missing, duplicate, stale and forged
   completions, empty operations, unsupported targets, revocation,
   cancellation under backpressure and oversize rows. Mutation controls
   remove each guard in turn. No publication on refusal.
2. **One lane.** Prove exact typed output and NULLs on filtered append from
   several pinned files against independent Iceberg metadata and Arrow reads.
   Check planned versus opened files with pruning on and off, zero client
   data rows, first upload before scan EOF on a forced multi-file case and
   bounded resident bytes as input grows.
3. **Fan-out and commit.** Hold one writer and observe progress on another.
   Inject failure after partial uploads, conflicting commits, crash after
   publication and lost acknowledgement. Verify old pins, retry identity,
   one visible effect, zero stranded credits and bounded small-file growth.
   Then qualify staged CTAS and full overwrite separately.
4. **Decide on fast paths.** Test deletion, policy changes, table drop,
   expired snapshots, layout mismatch and shared-file retention before any
   reuse. Keep reuse disabled until every lifetime owner participates.

Record execution, read, encode/upload and catalog times with overlap,
queue peaks, spill, input/output bytes and files, logical commit and
physical request counts, retries and [cost](08b-io-cost.md). Separate
local fixtures, shared-storage runs and distributed evidence. Compare
against client relay, ordinary server-side SQL and the one-lane control.

## Implementation boundary · 2026-12-21

[05d](05d-parquet-emission.md) provides the one-lane **file** component
inside Anvai Lake I/O. The host can feed final Arrow batches directly
and receive provisional Parquet files before input EOF. This is a
prerequisite for gates 1 and 2 above. Neither gate is closed by a local
file test. Next bind actual uploads to the authorized target and attempt,
check the complete set of receipts, then qualify a filtered append.
Keep fan-out, CTAS and overwrite behind their respective gates.

Bulk immutable files need no second copy of each row in a Writer WAL.
The host still owns durable operation identity, commit preconditions,
unknown-outcome recovery and any required local transaction logging.
One statement targeting one table has one publication decision across
its files. Several CTAS statements do not acquire cross-table atomicity.

### File selection cannot authorize a table action · 2026-12-21

Follow the [06e adapter boundary](06e-lake-io-transition.md). A standalone
Parquet output carries no target-table identity, manifest metrics or
commit authority. Do not retry an unsuccessful Iceberg operation through
the direct sink. A later Delta operation must establish its own version,
mapping, feature and log-commit evidence even when its data files share
the same encoder.

### Export to standalone Parquet · 2026-12-21

The logical export in [06e](06e-lake-io-transition.md) terminates in
a direct dataset. Feed the writer only visible Arrow results after
snapshot mapping, deletes and residuals. An Arrow relay is valid for
qualification. Server-side CTAS must prove that same visibility with
a deleted-row fixture before bypassing the relay. Creating an Iceberg
table still requires its own metadata and catalog commit.
