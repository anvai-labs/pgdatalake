# Joint membership of grouped filters

27 December 2026 · [Numeric observations](stock-grouped-joint.json) ·
[Shared bounds](../../06f-portable-planning.md#joint-evidence-on-a-common-subset)

**Keep separate profiling scans out of serving plans.** The eight
synthetic profiling queries alone issued 86 object GETs,
versus 80 GETs for eight held-out executions. Full membership
made the overlap exact. The next question is whether an existing,
authorized producer pass can supply enough evidence within a host budget.

## PostgreSQL control

The [runner](../../../../../scripts/perf/grouped_joint.py) repeats the
different-output cases from the [held-out experiment](../../08f-shadow-estimates.md#held-out-grouped-consumer-counts)
in the same disposable PG19 build. Keep dynamic statistics, statement
reuse, serial hash joins, pinned snapshots and the two forced plan modes.
Use two separate profile statements in each case. They execute the same
grouped producer and collect the booleans for pairs (0, 1) and (1, 0).
There is no training join. Require ordered keys 0 through 4095 exactly
once and two complete booleans per row. The host retains four local
masks of 512 bytes of bit payload each, excluding object and query
overhead. It checks scope and exact unary bindings before combining
masks from separate profiles.

Forecast the unseen pairs (0, 0) and (1, 1) before executing each.
Use the first 0, 2,048 and 4,096 key positions of the same complete
profiles. The coverage levels simulate retained information and do
not reduce profiling I/O. The fixture checks actual plan cache uses,
the sorted result multiset and both marginal counts against native
PostgreSQL. Both modes gave the following counts.

| Pin | Pair | No positions | Half | Full | Actual |
|---|---|---:|---:|---:|---:|
| 501 | Both pairs | 0–64 | 16–48 | 32 | 32 |
| 502 | First | 0–64 | 16–48 | 32 | 32 |
| 502 | Second | 0–64 | 0–32 | 0 | 0 |

| Loopback scope | Catalog GET | Object GET | Object body bytes |
|---|---:|---:|---:|
| Setup | 3 | 14 | 35,643 |
| Eight profiles | 1 | 86 | 261,204 |
| Eight held-out EXECUTEs | 8 | 80 | 252,712 |

Zero HEAD and LIST attempts. Profiles ran first, so cache state differs.
The counts describe the individual statements in order. The runner
discards auto_explain durations. No matched elapsed interval, cloud
configuration or rates were recorded. No speedup or billing claim follows.

## Scale sensitivity

These are separate offline count replays. The [scale script](../../../../../scripts/perf/grouped_joint_scale.py)
forms one binary membership per customer, channel and year. It requires
a positive earlier aggregate and a non-null later aggregate. The
intersection counts candidate keys before ratio comparisons, ordering
and LIMIT. It does not count final answers or estimate join fanout
with duplicate keys.

| Scale | SQL file | No positions | Partial | Full |
|---|---:|---:|---:|---:|
| SF1 | 4 | 0–11,071 | 7–5,512 | 14 |
| SF1 | 11 | 0–11,256 | 108–5,700 | 203 |
| SF1 | 78 | 0–11,153 | 91–5,661 | 187 |
| SF10 | 4 | 0–105,081 | 884–53,491 | 1,856 |
| SF10 | 11 | 0–105,633 | 4,200–57,165 | 8,479 |
| SF10 | 78 | 0–106,807 | 4,408–57,844 | 8,840 |

- SF1 uses a local read-only dataset identified by the source SHA-256
  in the receipt. DuckDB 1.4.4 reads raw components. Python evaluates
  sign and presence in integer cents, skipping NULL terms. Doubling the
  margin in file 4 preserves its sign. Partial coverage uses the first
  50,000 of 100,000 unique customers ordered by customer identifier.
  A separate SQL check using each original grouped producer and decimal
  multiplication by 0.5 in place of division by two matched all 192
  nonempty histogram cells. This checks the derived populations on
  that source. It does not establish Iceberg pin or engine parity.
- SF10 replays the [archived PostgreSQL key frequencies](stock-grouped-keys.md).
  The first four hash partitions contain 249,560 of 500,000 keys.
  Omit the archived residual labels and forecasts. Check the full
  intersection against each archived equality total. The scales have
  different sources and partitions. Do not pool them.

Full coverage supplies the intersection itself, so this is a check
of accounting, not predictive accuracy on unseen customers. On SF10
six complete masks would require 375,000 bytes of bit payload alone.
Stable ordinal mapping, capture CPU, concurrent histories and invalidation
are additional costs. At partial coverage all six intervals still span
thousands of keys. Never extrapolate from a prefix without evidence of
representativeness.

## Replay

Use the PG19 socket and fixture dependencies of the held-out experiment
and a locked offline Cargo workspace. Run `python3 -B scripts/perf/grouped_joint.py`
for the TAP diagnostic in `pg19`. With the source database available,
pass its filename to `python3 -B scripts/perf/grouped_joint_scale.py`.
The remaining fields hold the source hash, SF1 frequencies by binary
mask and partition, and the two scales' coverage rows. Each counts
vector contains frame size, covered size and common covered keys followed
by total and covered membership pairs. Channel order is store, catalog
when present, then web. Earlier year comes first.

Without a database, run
`python3 -BS -m unittest discover -s scripts/perf -p test_grouped_joint.py`
for the [receipt checks](../../../../../scripts/perf/test_grouped_joint.py).
In the Rust workspace run
`cargo test --locked -p pgdatalake-core --test grouped_scan grouped::joint::`.
