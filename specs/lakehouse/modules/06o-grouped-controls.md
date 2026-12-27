# 06o · Grouped PostgreSQL observations

This section of the [scan evidence ledger](06o-portable-advice.md)
tracks grouped producers, their buffered consumers and the evidence
available to the PostgreSQL planner. Record grouped observation
changes here. Keep delivery gates, scan facts and the
[shared arithmetic](06o-portable-advice.md#cumulative-work-arithmetic)
in the main ledger. The [08d gates](08d-join-cardinality.md#implementation-gates)
apply to both sections.

**2026-12-27 · Related PostgreSQL control.** The
[06f grouped experiment](06f-portable-planning.md#necessary-parameter-equality-in-shadow)
keeps the parameter guard in the PostgreSQL fixture. Its
[paired observations](fixtures/tpcds-hotspots/stock-grouped-guard.md)
separate plan builds, cached uses and object requests. Count the shared
producer once per execution that builds it and buffered consumer passes
separately. A skipped scan can still issue requests. The
[offline checks](../../../scripts/perf/test_grouped_guard.py) cover host
declines and reconcile the observations. The [composition test](../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped_scan.rs)
uses [v1](06l-scan-controls.md#rust-evidence-v1) for a synthetic physical
scan and the core conversion for host-supplied physical passes. It checks
the units and the fallback to unknown. The PostgreSQL controls record
statement totals and cannot by themselves supply that pass breakdown.
The [held-out control](08f-shadow-estimates.md#held-out-grouped-consumer-counts)
keeps per-alias history and proof of parameter independence in the host.
The existing grouped arithmetic consumes counts and local classes only.
These observations add no scan passes or fields to the portable contract.
The [joint control](fixtures/tpcds-hotspots/stock-grouped-joint.md)
accounts separately for extra profile reads. Do not acquire those
profiles in a serving planner. Reuse the existing scan contract and
keep key membership private to the authorized host.
The [existing-pass control](fixtures/tpcds-hotspots/stock-grouped-pass.md)
observed two PostgreSQL CTE scans without extra object requests on the
synthetic pins. The host keeps the bitmaps and evaluates each feasible
positive row count on a separate indexed lookup. A buffered consumer
is still distinct from a physical scan. Probe costs, real key mapping
and memory pressure remain open.
[Serving qualification](08d-join-cardinality.md#implementation-gates)
remains open.
