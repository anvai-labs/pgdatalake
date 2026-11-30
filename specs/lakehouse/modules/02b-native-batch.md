# 02b — Shared native batch execution

**Owners.** Module 02 owns readers, pruning, typed batches and Rust
kernels. Module 06 owns PostgreSQL expression admission and the slot
adapter. Module 03 owns managed membership and retained payloads.
The [execution decision](../21-native-query-execution.md) sets scope and
[qualification](08c-query-qualification.md) sets promotion criteria.

## Admission and input

Extend the existing typed ABI from [02](02-iceberg-reader.md). Add a new
version only for fields whose lifetime or semantics the old ABI cannot
express. The FDW submits one authorized Iceberg scan at an exact signed
64-bit snapshot ID. Managed execution submits two sources under one
[certified cut](03-managed-visibility.md#native-statement-cut-boundary).

| Source | Supplies | Owns until End or error |
|---|---|---|
| Iceberg | Table UUID, pin, projection keyed by field ID, planned tasks and applicable deletes | Catalog/storage grant, session, task readers and immutable snapshot proof |
| Managed overlay | Executor-visible, ordered segment identities and retained payload references for the independently proved cut | PostgreSQL snapshot relationship, payload and membership leases, catalog admission and append visibility |
| PostgreSQL adapter | Exact operator/type/collation allowlist, output and required input columns, runtime bound values, residual quals | SQL references and memory context, slot descriptors, permission and recheck obligations |

Separate output projection, predicate inputs, delete-key inputs and row
identity. Qual columns may be read without being emitted. File tasks use
object identity, schema and field ID, with a checked mapping to PostgreSQL
attributes. Reordering, evolution, missing defaults and type widening
need explicit rules. An ambiguous mapping declines the optimization.
Serialize descriptors using versioned PostgreSQL nodes. Resolve grants
and parameter values at execution. Do not serialize live Rust pointers,
secrets, an implicit catalog head or a bound PostgreSQL snapshot in a plan.

## Batch and mask contract

- The producer owns a bounded typed column view with null validity,
  source identity, physical file ordinals where applicable and a correct
  selection vector. Views are borrowed through the next advance or close,
  whichever occurs first. Any value retained above that boundary gets a
  copy in the consumer's memory context. Empty batch and EOF are distinct.
- Pruning is a conservative may-match test at each layer. The input to a
  selection kernel consists only of rows surviving physical Iceberg
  deletes or already admitted from the managed local arm. Preserve
  original file ordinals before applying position deletes and deletion
  vectors. Row-group skipping with such deletes stays disabled until
  absolute positions survive skipped groups. Equality deletes retain their
  applicability, comparator and field mapping independently of query quals.
- Preserve every true row until PostgreSQL evaluates residuals. Unknown
  comparison results, missing stats, lossy bounds and unsupported
  predicates keep candidates. Compile a subset of an AND only for proven
  conjuncts. OR needs a safe representation of every branch to prune.
  Keep ordinary recheck for the first release. A false-negative mask
  cannot be recovered downstream.
- First eligible pairs are built-in, same-type integer comparisons with
  proven representation and SQL ordering. Expand one pair at a time for
  null tests, bool, dates/timestamps, floats and text. Use type-aware tests
  for NaN, infinities, signed zero, time units, numeric overflow, unusual
  collations and invalid physical schema. Domains, user-defined
  operators/functions and security-sensitive predicates stay with
  PostgreSQL until their mapping and execution order are proved.
- Treat pruning, row selection and exact pre-aggregation as different
  capabilities. Metadata record counts cannot stand in for deleted,
  filtered or locally staged row counts. Early stop can halt demand from
  the PostgreSQL executor. Push LIMIT into a source only with proof of
  visibility, residuals and ordering.

## Ownership, fallback and scaling

Pull one bounded batch per active cursor. Enforce limits on decoded bytes,
variable-width storage, delete structures, open tasks, in-flight I/O and
retained overlay payloads. Account for concurrency across scans using the
backend, workers and deployment limit. Use PostgreSQL-owned spill for
joins and aggregation. A future producer spill or prefetch path needs a
measured peak budget, cancellation, cleanup and tenant-scope proof.

Establish executor ownership before acquiring handles. Close rows before
their session and release the cut once. Treat cancellation, scope loss,
corrupt data and stale/missing retained inputs as errors under the
existing route contract. Check interrupts across safe C/Rust boundaries.
Keep PostgreSQL ERROR outside Rust frames. Distinguish decline from an
I/O error. Pick the ordinary path before output when a descriptor
is unsupported and there is an executable fallback on the same cut.
Never restart with a different pin. A same-parameter rescan rewinds the
admitted cut. A new parameter can rebuild a predicate and task filter on
that cut without reacquiring remote HEAD or expanding grants.

The first managed consumer stays serial. A future published parallel
consumer requires the leader's exact tasks, stable task IDs, scoped
worker admission and aggregate memory accounting. A managed parallel
consumer additionally requires worker-visible membership and leases at
the same PostgreSQL snapshot, including leader failure handling.

## Independent acceptance

Run the [P0/P2 tests](08c-query-qualification.md#milestone-gates) over a
small fake object store and a synthetic overlay cursor. For each new
operator pair compare decoded, deleted, filtered and emitted rows,
including duplicates and ordinals, against PostgreSQL truth. Run the
same predicate compiler through stock and fork. Inject errors during
open, batch advance, projection and End. Observe one close, no new
origin calls on unsupported or unauthorized admission, no leaked view,
and exact same-pin rows after a same-backend retry. The managed smoke
adds old, middle and fresh snapshots and a stalled portal across a
publication.
