# Publication scheduler: when the worker publishes a table

**Status · 2026-12-23.** A design for the R2 train of the
[roadmap](../12-roadmap.md#release-trains). Slices 1 to 3 of
[Delivery](#delivery) have landed: the rule, the sleep, the backoff and the
status view below are what the worker and extension 0.6 do.

**Read** [the staged publisher](04-staged-publisher.md) for the persistent
stages and [publication timing](../17-anvai-lake-product.md#4-publication-by-size-or-age)
for the proposal this module turns into settings. **Own** the worker loop in
`publisher.c` and its settings. The ledger and the publish protocol belong to
their own modules and do not change here.

## Scope

The scheduler covers the legacy staged path: the segments that
`lakehouse.publish_staged` drains for a table that opted in with
`auto_publish`. Scheduling the bound path stays gated by
[scoped send admission](04b-scoped-send-admission.md#discovery-and-dispatch).
A manual `lakehouse.publish_staged` or `lakehouse.publish_table` call is
explicit intent and never consults the scheduler.

## What the worker did before

The worker woke every `lakehouse.publish_max_lag` seconds and published
every opted-in table that had an unpublished segment, oldest first. A table
that received one small insert per second therefore got one small file per
wake. Nothing reported how long a committed row had waited when the catalog
was slow or failing; [the status view](#status) does since slice 3.

## The rule

A table is **due** when either holds:

- **Age.** Its oldest unpublished segment was staged at least
  `lakehouse.publish_max_delay` ago.
- **Size.** Its unpublished payload bytes reach `lakehouse.publish_target_bytes`.

Each cycle, the worker publishes the due tables, oldest segment first, and
leaves the others to coalesce. The next cycle starts at the earliest of: the
age deadline of a table it left, and `publish_max_delay` or
`publish_max_lag` after this cycle started. The time the cycle took comes
off the sleep, which never falls below one second.

| Setting | Default | Range | Meaning |
|---|---|---|---|
| `lakehouse.publish_max_delay` | 60 s | 5 s to 300 s | The longest a committed segment waits before its table is due. |
| `lakehouse.publish_target_bytes` | 128 MiB | 1 MiB to 4 GiB | Pending payload bytes that make a table due before its age deadline. |
| `lakehouse.publish_max_lag` | 30 s | unchanged | The fallback scan interval. It no longer decides how often a table publishes, and a value above `publish_max_delay` has no effect. |

All three follow a configuration reload. A per-table override waits for the
option store that the stock managed package introduces, so that a table's
options live in one place on both packages.

### What the age measures

A segment's `staged_at` is its transaction's start time. A transaction commits
no earlier than it starts, so the age the scheduler computes is never less
than the time since commit: a table can become due early after a long
transaction, never late. The promise is therefore one-sided.

> With a healthy catalog and store, a committed segment's table is due
> within `publish_max_delay` of its commit. A table that a cycle left is
> taken by a cycle that starts within one second of its deadline, once the
> cycle then running is over. A segment that no cycle has seen, or a table
> that becomes due by size, is taken by the next cycle, which starts at most
> `min(publish_max_lag, publish_max_delay)` after the one before started,
> or one second after that one ends if it took longer. That is within
> `publish_max_delay` of the segment's commit unless the cycle then running
> lasts longer. It can be past the segment's
> age deadline by as long as its transaction was open before the last scan,
> because the age counts from the transaction's start.

One worker publishes one table at a time. The time it spends uploading and
committing the tables ahead of a given one, and that table's own publish,
come after that and are reported, not bounded. The R2 gate's load drill
measures the whole wait.

A short `publish_max_lag` alone no longer publishes fast: the shortest wait
for a small table is `publish_max_delay`, whose minimum is 5 s.

### What the size measures

The size is the sum of `octet_length(payload)` over the table's unpublished
segments. It is the staged representation, not encoded Parquet, so the
setting is a trigger and not a file size. `lakehouse.target_file_size` keeps
deciding where the writer rolls a file.

### Why there is no commit wake yet

Starting a cycle at the earliest deadline, and never more than
`publish_max_delay` after the one before, gives the age rule its bound
without shared memory. A wake at commit would shorten the wait of a
segment no cycle has seen that is due by age at its commit or soon after,
and of a table that becomes due by size. It is a later slice, taken if the load drill shows the wait
matters.

## Failure and backoff

A table whose publish fails stays due. Each attempt is recorded, and the
worker backs off per table:

- after the n-th consecutive failure the table is skipped until
  `min(2^n seconds, 300 s)` have passed since that attempt ended
  (`lakehouse.publisher_retry_after`), and the worker wakes when the backoff
  ends;
- a success clears the count;
- a manual publish ignores the backoff and, on success, clears it.

The record is one row per table in `lakehouse.publisher_state`: last attempt,
last success, consecutive failures, and the SQLSTATE and message of the last
failure. Two writers keep it:

- A success is written by the publish itself, in its transaction, so it
  commits with the ledger's flip. That is how a manual publish clears a
  backoff. A publish that found nothing to publish creates no row.
- A failure is written by the worker in a transaction of its own, since the
  failed publish rolled back. A manual publish that fails raises to its
  caller and records nothing.

A message is stored as the server log already carries it; the catalog client
redacts credentials before it raises. A dropped table loses its row, and a
failure of a table dropped since the worker found it is not recorded. The
worker waits one second for the row when it records a failure, because a
manual publish may hold it in an open transaction, and goes on without the
record after that: it logs why, and tries the table again at its next cycle.

The library can be newer than a database's extension. Until
`ALTER EXTENSION lakehouse UPDATE` reaches 0.6 the worker finds no state
table and runs as in slice 2: no record, no backoff, a retry at every cycle.

## Status

`lakehouse.publication_status` has one row per table with unpublished legacy
segments or a state row, limited to tables the caller may `SELECT`. It counts
what the worker's discovery counts: the legacy segments of a table under
bound capture, which publishes through the certified ledger, are not counted,
and such a table has a row only if it has a state row. The view is a security
barrier over two tables its callers cannot read. Any role with `USAGE` on the
`lakehouse` schema may select from it.

| Column | Meaning |
|---|---|
| `relation` | The table. |
| `auto_publish` | Whether the worker drains it. |
| `pending_segments`, `pending_rows`, `pending_bytes` | Unpublished work. |
| `oldest_staged_at`, `oldest_age` | The age rule's input. |
| `due` | Whether either rule holds now (`lakehouse.publication_due`, the worker's predicate). The worker acts on it only when `auto_publish` is true and no backoff applies. |
| `last_attempt_at`, `last_success_at` | From the state row. |
| `consecutive_failures`, `last_error_sqlstate`, `last_error` | From the state row. |
| `retry_after` | When the backoff ends, if one applies. |

`auto_publish` opens the table as the worker's discovery does. A query on the
view therefore waits behind an `ACCESS EXCLUSIVE` lock on a listed table. The
predicate reports false for a table whose options it cannot load, and at
present it also does so when that wait is cancelled or times out, without an
error. Fixing that belongs to the predicate (`lakehouse_publisher_scoped`) and
is owed.

`due` reads the clock at each call, like the worker.

This is the first lag surface: `lakehouse.table_health` reports file layout
and says nothing of pending work.

## What stays out

- **Claim caps by bytes and rows.** A publish still takes all of a table's
  pending segments, 256 to a snapshot. A byte cap needs a measurement of the
  emitter's memory first.
- **Backpressure.** Refusing new work before `COMMIT` when pending bytes, WAL
  or disk pass a reserve is [module 04's](04-staged-publisher.md#eligibility-small-files-and-backpressure)
  rule and a later slice. The status view is what an operator watches until then.
- **Fairness across tenants and concurrent publishes.** One worker publishes
  one table at a time.
- **A flush at shutdown.** Pending segments are durable in PostgreSQL and
  publish after restart.

## Delivery

| Slice | Content | Evidence |
|---|---|---|
| 1 | **Landed.** Reload, sleep floor, failure cause in the log, oldest first. No SQL object changes. | [publisher-reload-check.sh](../../../src/test/lakehouse/fixtures/publisher-reload-check.sh) |
| 2 | **Landed.** The two rules and the computed sleep, with `publish_max_delay` and `publish_target_bytes`. No SQL object changes. | [publisher-deadline-check.sh](../../../src/test/lakehouse/fixtures/publisher-deadline-check.sh): a small table coalesces, a table over the target by the sum of its segments publishes at once, a row waits to its deadline, and a segment committed during a slow cycle is taken right after it. |
| 3 | **Landed.** `lakehouse.publisher_state`, backoff and `lakehouse.publication_status`, in extension 0.6. | The same fixture: a failing table is retried 2, 4 and 8 seconds apart while a healthy one beside it publishes at its deadline; the view shows pending work, the last failure and the retry time, by `SELECT` privilege; a manual publish ends a backoff. |
| 4 | **Landed** (#597). The PyIceberg read of a staged append ([staged-publish-check.sh](../../../src/test/lakehouse/fixtures/staged-publish-check.sh)) runs in CI, and its worker guard is corrected. | The `fork-tests` CI job: it proves the guard refuses beside a worker, then runs the fixture. |
| 5 | The R2 load drill: inserts at a declared rate for ten minutes, sampling `oldest_age` each second. | A receipt under [RULES §10](../RULES.md#10-cloud-and-runtime-evidence). |

Each slice updates this table when it lands.

## Acceptance cases

Each is written to fail first.

1. One row per second into an opted-in table, delay 5 s, fallback scan 30 s:
   the table gets about one snapshot per delay window, and its oldest
   unpublished segment stays within the delay plus one publish.
2. A single insert above `publish_target_bytes`, delay 60 s, scan 2 s:
   published within a few scans, while a small table staged beside it stays
   unpublished across them.
3. Two tables, one failing: the healthy table meets its bound while the
   failing one is retried at growing intervals; the view shows both.
4. Reload of each setting changes the next sleep.
5. A table without `auto_publish`, and a segment under bound capture, are
   never taken, as today.
6. A manual publish of a table in backoff succeeds and clears the count.
7. Restart with pending segments: they are due by their original `staged_at`.
