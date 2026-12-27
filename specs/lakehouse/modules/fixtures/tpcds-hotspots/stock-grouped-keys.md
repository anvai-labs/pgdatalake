# Group counts and self-join overlap on disjoint SF10 keys

26 December 2026 · Offline experiment on local PostgreSQL 19.0.
[Projection contract](../../06f-portable-planning.md#filtered-references-to-a-grouped-producer)
· [Planner gate](../../../19-query-shape-taxonomy-and-cost-model.md#shadow-aggregation-decision)

**Use group projections for sensitivity tests only.** The largest
held-out group-count error was 0.29%. Estimating the final rows was
harder. Even when every group has a unique join key, the references
can retain different subsets and the final comparisons can reject most
of their common keys.

## Results

Split 500,000 distinct non-null customer identifiers into eight
partitions with `hashtextextended(c_customer_id, 0) & 7`. Each trial
uses one partition of 62,052 to 62,997 keys to estimate the other seven.
For example, on ordinal 78 the first partition predicted 397,521 groups
for the other 437,948 keys. They had 398,261 groups. No fit used the
other partitions' outcomes. Different trials reuse keys, so the 24
comparisons are dependent. All belong to one dataset.

Full population totals describe the reference only.

| SQL ordinal | References | Producer groups | Equality tuples | After residuals |
| --- | ---: | ---: | ---: | ---: |
| 4 | 6 | 487,204 | 1,856 | 619 |
| 11 | 4 | 454,096 | 8,479 | 4,303 |
| 78 | 4 | 454,585 | 8,840 | 4,378 |

Each cell below gives median / maximum absolute percentage error across
the eight splits. Use the held-out count as the denominator.

| SQL ordinal | Producer groups | Equality tuples | Independent equality baseline | After residuals |
| --- | ---: | ---: | ---: | ---: |
| 4 | 0.05 / 0.10 | 6.18 / 11.89 | 0.80 / 3.66 | 3.06 / 9.31 |
| 11 | 0.14 / 0.29 | 2.53 / 5.55 | 0.78 / 2.16 | 5.35 / 8.02 |
| 78 | 0.11 / 0.26 | 2.81 / 5.15 | 0.94 / 3.20 | 3.42 / 6.31 |

The independence baseline multiplies the held-out frame size by each
reference's sampled presence rate, without rounding. It beat direct
sample overlap for equality tuples in 20 of 24 comparisons. No claim
about residuals follows. With one group per active key, common keys
equal equality tuples. Duplicate cases need multiplicities. Equal
marginals can also hide entirely disjoint filters. Keep both controls
when testing new layouts and skew.

With the same full demand, disposable order, one instance, zero fixed
overhead and either 512 or 1,024 hypothetical bytes per group, projected
and observed groups produced the same shadow decisions in all 96 cases.
At 64 MiB for both budgets, both limits were exceeded and the assessment
abstained. At 512 MiB for both, it prioritized a hash trial. Neither
budget was near the decision boundary.

Sweeping integer MiB budgets from 64 through 512 exposed 14 disagreements.
In nine cases projected groups suggested trying hash when the observed
group count exceeded the modeled budget. Five went the other way.
For 34 of the 48 split and width combinations the minimum whole MiB
budget agreed. The other 14 differed by one MiB each. This does not
justify a fixed one MiB margin on other populations. Keep the decision
in shadow when the assumed group count or state size changes the
outcome. These simulations establish no real state size, grant, spill
prediction or operator preference in serving.

## Capture and replay

This uses a private native heap loaded from five local projected
Parquet files. The stock comparison was based on `7ab5a44bf16` with
the isolated pivot experiment. The earlier archived dataset gave
different typed results on every query. Do not pool the series.
The reference retained the shipped SQL apart from removing LIMIT 100.
For the check, materialize the grouped branches for the two requested
periods, then run the original outer query. Compare ordered and
multiset digests, type OIDs and counts with native PostgreSQL.
The three checks matched. Validate one customer per identifier, one
row per identifier, branch and period after grouping, and no duplicate
output identifier before using boolean survival counts.

For every customer, count non-null aggregate values per branch and
period, requiring positivity for the earlier period. Preserve keys with
no activity by left joining to the full customer frame. Count active
keys independently of filter survival. The paired periods begin in
1999 for ordinals 4 and 78 and in 1998 for 11. Branch order is store,
catalog when present, then web. Record survival after all original
residuals. Verify every partition size against a separate frame count.
The held-out outcomes were collected for validation. Acquiring this
evidence required full native processing. It does not demonstrate a
cheap source of planner statistics.

The [count vectors](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_keys.txt)
carry no key values. Each block starts with the ordinal and three full
counts, followed by partition sizes and eight expected forecasts. Each
remaining line contains eight key frequencies, groups per key, survivors
per key and per-reference multiplicities. The
[replay](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/projection.rs)
passes only the sampled frequencies and frame sizes to the test module.
From the Rust workspace run
`cargo test --locked -p pgdatalake-core --test grouped_scan grouped::projection:: -- --nocapture`.
The saved counts reproduce the arithmetic independently of the heap.
There were no timed comparisons, object requests or provider cost
measurements in this check.

## Reusing existing statistics and saved plans

A separate retrospective check used the isolated stock PG19 baseline
at `7ab5a44bf16`. The analyzed customer identifier had 500,000 estimated
distinct values (`reltuples = 500000`, `n_distinct = -1`, zero sampled
null fraction). The native reference independently confirmed uniqueness
and non-null keys. The saved, full-demand FDW plans used the same
projected SF10 inputs. Each producer's group count agreed with the
native population. The ordinals identify test receipts only.

| SQL ordinal | Incomplete scans | Sum of unread groups across scans | Possible equality tuples | Independence estimate | Actual equality tuples |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 | 5 of 6 | 640 | 0–105,091 | 1,852–1,858 | 1,856 |
| 11 | 3 of 4 | 18 | 0–105,633 | 8,540–8,542 | 8,479 |
| 78 | 3 of 4 | 103 | 0–106,814 | 8,753–8,757 | 8,840 |

Even without LIMIT, one scan stopped with 240 groups unread. The
independence estimate varies only the unseen suffix of each filter.
The actual counts on 11 and 78 fall outside it. Marginal frequencies
alone leave open even zero overlap. Treat the estimate as a diagnostic.
Residual predicates further reduced the actual rows to 619, 4,303 and
4,378 respectively.

For this check we matched the pinned fixture, saved statistics export
and baseline profile locally. With both the catalog and object endpoints
pointing at a request-counting loopback fixture, the catalog lookups
and saved-plan extraction issued **zero new requests**. A role without
SELECT got no estimate. Granting SELECT on just the key exposed only
that column's estimate. Missing statistics and active row security
also returned no estimate. The disposable role and test relation were
rolled back. Prior ANALYZE and plan capture incurred their own costs.
This check measures neither future accuracy nor latency or cost savings.

Each line of the [numeric receipt](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/grouped_history.txt)
gives the test ordinal, estimated domain, producer groups and one pair
of passed and removed counts per reference in plan order. The
[replay](../../../../../src/backend/access/lakehouse/core/pgdatalake-core/tests/grouped/history.rs)
checks the marginal counts against the complete population above,
allowing for join reordering. Run
`cargo test --locked -p pgdatalake-core --test grouped_scan grouped::history::` from the
Rust workspace. See [input requirements](../../08f-shadow-estimates.md#grouped-execution-inputs)
and [calculation](../../06f-portable-planning.md#bounds-from-a-saved-grouped-execution).
