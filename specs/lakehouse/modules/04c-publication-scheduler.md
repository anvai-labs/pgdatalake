# Publication scheduler: when the worker publishes a table

**Status · 2026-12-22.** A design for the R2 train of the
[roadmap](../12-roadmap.md#release-trains). Nothing below is implemented
unless a slice in [Delivery](#delivery) says it has landed.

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

## What the worker does today

The worker wakes every `lakehouse.publish_max_lag` seconds and publishes
every opted-in table that has an unpublished segment, oldest first. A table
that receives one small insert per second therefore gets one small file per
wake. Nothing bounds how long a committed row waits when the catalog is slow
or failing, and nothing reports how long it has waited.

## The rule

A table is **due** when either holds:

- **Age.** Its oldest unpublished segment was staged at least
  `lakehouse.publish_max_delay` ago.
- **Size.** Its unpublished payload bytes reach `lakehouse.publish_target_bytes`.

Each wake, the worker publishes the due tables, oldest segment first, and
leaves the others to coalesce. It then sleeps until the earliest of: the
next table's age deadline, `publish_max_delay`, and `publish_max_lag`. The
sleep never falls below one second.

| Setting | Default | Range | Meaning |
|---|---|---|---|
| `lakehouse.publish_max_delay` | 60 s | 5 s to 300 s | The longest a committed segment waits before its table is due. |
| `lakehouse.publish_target_bytes` | 128 MiB | 1 MiB to 4 GiB | Pending payload bytes that make a table due before its age deadline. |
| `lakehouse.publish_max_lag` | 30 s | unchanged | The fallback scan interval. It no longer decides how often a table publishes. |

All three follow a configuration reload. A per-table override waits for the
option store that the stock managed package introduces, so that a table's
options live in one place on both packages.

### What the age measures

A segment's `staged_at` is its transaction's start time. A transaction commits
no earlier than it starts, so the age the scheduler computes is never less
than the time since commit: a table can become due early after a long
transaction, never late. The promise is therefore one-sided.

> With a healthy catalog and store, a committed segment's table is due
> within `publish_max_delay` of its commit, and the worker starts on the due
> tables within one second of the first of them becoming due.

One worker publishes one table at a time. The time it spends uploading and
committing the tables ahead of a given one, and that table's own publish,
come after that and are reported, not bounded. The R2 gate's load drill
measures the whole wait.

### What the size measures

The size is the sum of `octet_length(payload)` over the table's unpublished
segments. It is the staged representation, not encoded Parquet, so the
setting is a trigger and not a file size. `lakehouse.target_file_size` keeps
deciding where the writer rolls a file.

### Why there is no commit wake yet

Sleeping until the earliest deadline, and never longer than
`publish_max_delay`, gives the age rule its bound without shared memory. A
wake at commit would only shorten the wait for the size rule, which is then
at most `publish_max_delay`. It is a later slice, taken if the load drill
shows the wait matters.

## Failure and backoff

A table whose publish fails stays due. Retrying it at every wake hides the
other tables' log lines and loads a failing catalog. The worker therefore
records each attempt and backs off per table:

- after the n-th consecutive failure the table is skipped until
  `min(2^n seconds, 300 s)` have passed since the attempt;
- a success clears the count;
- a manual publish ignores the backoff and, on success, clears it.

The record is one row per table in `lakehouse.publisher_state`: last attempt,
last success, consecutive failures, and the SQLSTATE and message of the last
failure. The worker writes it in a transaction of its own after each attempt,
so a failed publish cannot roll it back. A message is stored as the server
log already carries it; the catalog client redacts credentials before it
raises.

## Status

`lakehouse.publication_status` has one row per managed table with unpublished
segments or a state row, limited to tables the caller may `SELECT`:

| Column | Meaning |
|---|---|
| `relation` | The table. |
| `auto_publish` | Whether the worker drains it. |
| `pending_segments`, `pending_rows`, `pending_bytes` | Unpublished work. |
| `oldest_staged_at`, `oldest_age` | The age rule's input. |
| `due` | Whether either rule holds now. |
| `last_attempt_at`, `last_success_at` | From the state row. |
| `consecutive_failures`, `last_error_sqlstate`, `last_error` | From the state row. |
| `retry_after` | When the backoff ends, if one applies. |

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
| 1 | Reload, sleep floor, failure cause in the log, oldest first. No SQL object changes. | `publisher-reload-check.sh` |
| 2 | The two rules and the computed sleep, with `publish_max_delay` and `publish_target_bytes`. No SQL object changes. | A fixture that shows a small table coalescing until its deadline, a large one publishing at once, and pick-up within the bound. |
| 3 | `lakehouse.publisher_state`, backoff and `lakehouse.publication_status`, in a new extension version. | The same fixture reads the view; a failing table backs off and a healthy one beside it publishes on time. |
| 4 | The PyIceberg read of a staged append ([staged-publish-check.sh](../../../src/test/lakehouse/fixtures/staged-publish-check.sh)) runs in CI, after its worker guard is corrected. | The CI job. |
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
