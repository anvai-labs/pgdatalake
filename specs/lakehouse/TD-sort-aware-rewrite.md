# Sort-aware rewrite technical debt

**Open · 2026-12-31.** [Decision, accepted on 2027-01-01](ADR-sort-aware-rewrite.md) · [Contract](modules/08-sort-aware-rewrite.md)

| Order | Gap and proposed owner | Exit and dependency |
| --- | --- | --- |
| 1 | Anvai Lake I/O Writer emits incoming order. Add shared bounded typed merge and order observation. | Local Arrow test matrix with spill, cancellation and encoded output receipts. Establish comparator parity first. |
| 2 | Managed publication and explicit maintenance have no sorted replacement strategy. Add pinned sort policy to the operator rewrite. | Preserve binpack and prove dry run, compare-and-swap, loss recovery and immutable old cut. Requires step 1 and pinned binpack. |
| 3 | Observed sort descriptors need verified Iceberg and Parquet mapping. Qualify metadata truth and independent-reader parity. | Only conforming files advertise order. Measure row-group and page skip after rewrite. Requires step 2 for end-to-end evidence. |
| 4 | Governed maintenance and deletion semantics require a separate admission contract. | Prove retained policies, grant withdrawal, missing-object refusal, current tombstones and restore on the exact consumer path. Requires steps 1–3. |
| 5 | Cost and scheduling require workload evidence. | Compare concentrated and distributed churn, reads, rewrites, retained bytes and recovery. Qualify opt-in scheduling separately. Requires steps 1–4 before governed rollout. |

**2026-12-31.** The [operator slice](modules/08-sort-aware-rewrite.md#implemented-operator-slice)
covers steps 1 to 3 on tables without row security.
Steps 4 and 5 are open. Step 4 has a [proposed contract](modules/08-governed-rewrite.md)
since 2027-01-01. A sort takes every selected file, so a small append can
rewrite the whole table ([measured](modules/fixtures/sort-rewrite-20261231.md)).
[Tiers](modules/08-tiered-sort.md) answer that since 2027-01-01. Open debt: a
repeated full sort of very wide tables or rows may never become a `noop`. That
needs an answer before step 5 schedules this operation.

Partition transforms, manifest file exclusion, dictionary-only pruning,
ordered SQL execution and cross-engine shipping are independent follow-ups.
