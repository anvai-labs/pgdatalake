# Preserve declared layout with an explicit sorted rewrite

**Accepted · 2027-01-01**, by the owner, for R2 ([train map](12-roadmap.md#where-each-milestone-item-goes)). Proposed on 2026-12-31. [Implementation contract](modules/08-sort-aware-rewrite.md) · [Technical debt and exit gates](TD-sort-aware-rewrite.md) · [Implementation handoff](handoffs/sort-aware-rewrite.md)

## Context

The shared Parquet writer packs the input order. Iceberg's default sort
order expresses intent. A manifest field or Parquet sorting declaration
is a claim about a particular file. The existing pinned binpack rewrite
takes files in manifest order, requires a reduction in file count, and
refuses RLS targets. Overlapping sorted files can lose useful bounds when
concatenated. Dictionary encoding lowers representation cost and can
fall back per chunk. Row-group and page bounds supply the primary
pruning evidence for a clustered equality or range predicate.

## Decision

Add an explicit opt-in sorted replacement operation alongside pinned
binpack. Resolve the Iceberg sort order at the source pin and freeze
typed field IDs, comparator, null ordering, direction and geometry in
the operation identity. Keep the memory and spill budget out of it. Ties
keep their arrival order, so a budget decides whether the sort finishes
and never what it writes, and a retry may raise it. (Amended on
2026-12-31 with the implementation. The first text froze the budget too.)
Sort or merge bounded streams before
using the existing Anvai Lake I/O Writer. Keep shared Arrow processing
format-neutral and let the PostgreSQL adapter retain permissions and
publication. Prove the output ordering across groups and file boundaries.
Set a file's Iceberg sort order ID only when its full output conforms.
Qualify Parquet sorting metadata separately from Iceberg publication.

Start with an eligible unpartitioned, delete-free Iceberg v2 table, a
typed integer key, and bounded explicit maintenance. Keep staged capture
fast and leave SQL ordering and top-N execution to the host. Preserve
the protected reader's completeness and RLS behavior. A governed table
needs a separately qualified maintenance authority and publication path
before it can adopt the operation.

## Alternatives

- Presorted staging can establish a control for writer emission.
  Mixed publishers and later binpack still need layout qualification.
- File per key offers sharp isolation of rewrite work when churn is
  localized. It adds small objects and footer requests under broad churn.
- Partition evolution, protected manifest exclusion and ordered SQL
  execution have distinct integrity, cost and authorization contracts.
  Each needs its own evidence.
