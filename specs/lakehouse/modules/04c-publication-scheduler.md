# Publication scheduler: when the worker publishes a table

**Status · 2026-12-23.** A design for the R2 train of the
[roadmap](../12-roadmap.md#release-trains). All five slices of
[Delivery](#delivery) have landed: the rule, the sleep, the backoff and the
status view below are what the worker and extension 0.7 do. The
[load drill](#the-load-drill) held the gate's bound of that day (the earlier
measure of the [note below](#the-load-drill)) at the default settings of
its day, a delay of 60 s; at the shortest delay (5 s, with a sleep of 5 s) it held it in one recorded
run and went over it in two, for a cause not measured.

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
  `publish_max_delay` ago.
- **Size.** Its unpublished payload bytes reach `publish_target_bytes`.

Either rule can be off for a table, and the other then decides alone. With the
age off, rows that never reach the size wait, and the [status view](#status)
shows how long they have.

Each cycle, the worker publishes the due tables, oldest segment first, and
leaves the others to coalesce. The next cycle starts at the earliest age
deadline of a table it left, and no later after this cycle started than
`lakehouse.publish_max_lag`, the instance's `publish_max_delay`, or the
shortest delay among the tables with `auto_publish`. The time the cycle took
comes off the sleep, which never falls below one second.

### Where a table's values come from

Each value is looked up on its own. The most specific place that sets it wins:

1. the table: `ALTER TABLE t SET (publish_max_delay = '6h')`, or, where the
   table sets no such option, `SELECT lakehouse.set_table_option('t',
   'publish_max_delay', '6h')` (extension 0.11);
2. the foreign server it is attached to: `ALTER SERVER s OPTIONS (ADD publish_max_delay '6h')`;
3. the instance: `lakehouse.publish_max_delay` in the server configuration.

| Value | Default | Range | Off |
|---|---|---|---|
| `publish_max_delay` | 1 hour | 5 seconds to 30 days | `off`; `-1` for the instance |
| `publish_target_bytes` | 128 MiB | 1 MiB to 4 GiB | `off`; `-1` for the instance |
| `lakehouse.publish_max_lag` | 30 s | 0 to 2147483 s | instance only: the longest time between two cycles |

```sql
-- size alone: a table that receives rows without a pattern
ALTER TABLE events SET (publish_max_delay = 'off', publish_target_bytes = '128MB');
-- which values apply to a table, and where each comes from
SELECT * FROM lakehouse.publish_policy('events');
```

A table or server that turns both rules off itself is refused when it does:
`auto_publish = off` says that. Rules turned off in two different places can
still leave a table with none. It is then never due, and the view shows both
values as NULL.

`publish_policy.c` owns the names, units, bounds, the lookup and the rule. The
worker asks it whether a table is due and how long to wait.

A table's values have two stores, and both are the table:

- **Table options** (reloptions), beside `write_mode`. They need the fork's
  table access method options.
- **The table's row in `lakehouse.managed_tables`** (extension 0.11), written
  by `lakehouse.set_table_option(table, name, value)` for `auto_publish`,
  `publish_max_delay` and `publish_target_bytes`. A NULL value resets one. It
  needs no core patch, so it is the store the stock managed package will use.
  *(Superseded 2026-12-28: "will use"; it uses it since #745.)*
  The row also holds the writer settings (0.12 and 0.14, doc 02) and the table's
  `write_mode` (0.13,
  [spec 15 §3.7](../15-staged-writes-and-caching.md#37-where-a-tables-write-mode-comes-from-2026-12-27)).
  The caller owns the table and may write `lakehouse.managed_tables`, which
  `lakehouse.attach_table` requires too.

Where a table has both, its option wins, value by value, and
`lakehouse.publish_policy` reports `table` for either. The function checks
what it writes: each value alone, the row's two values together, and both
together with the table's options, so that neither the row nor the table as a
whole turns both rules off. `auto_publish` takes `on` or `off`. It and a
reset are checked without the two values, so a table can always be taken from
the worker and a value can always be reset. Turning it `on` where no
publisher runs in the database is accepted with a warning (extension 0.16):
one worker serves one database, and before that nothing said that the rows
would wait. It looks for the running worker, not at the settings, and does
not refuse, because the worker may be set up later. Where a worker
runs for another database it names that one, since moving the worker ends
publication there. It also warns for a direct (`cow`) table, which has no rows
that wait, and in the transaction that starts the worker. The table option of
the same name does not warn. `ALTER TABLE` checks
the options alone, so a `SET` can still turn off the rule that the row left
on, and a `RESET` can uncover a rule that the row turned off; the
table is then never due, as with rules turned off in two places, and the
function then accepts a reset of either value or a change of `auto_publish`.
A table under bound capture is not the worker's to publish, and the function
fails on it in the trigger that guards its row.

The row holds the six writer options too (extension 0.12, the two for Bloom
filters 0.14,
[doc 02](../02-sql-surface.md)), and `write_mode` since 0.13, as the list
above says. A logical dump with data carries the row's values since extension 0.15
([module 03](03-managed-visibility.md#logical-dump-and-restore-2026-12-09-probed)).
*(Superseded 2026-12-27: it did not carry them, and after a restore a table
with `auto_publish` in its row was not drained.)* A library newer than the
extension finds no such columns and reads every table as "not set".

The two options on a server are for the managed tables attached to it. A
foreign table on the same server does not read them, and its statements are
not refused because of them.

**Going back.** A library older than 0.7 knows neither the two names nor the
wider range of the instance's settings. Before going back to one:

- **Tables.** `ALTER TABLE ... RESET (publish_max_delay, publish_target_bytes)`
  on each table that sets them. The older library cannot open such a table, so
  it cannot reset it either.
- **Servers.** `ALTER SERVER ... OPTIONS (DROP publish_max_delay, DROP
  publish_target_bytes)`, naming those that are set. Under the older library
  every read of a foreign table on such a server fails. The options can still
  be dropped there.
- **Instance.** Set `lakehouse.publish_max_delay` to a value from 5 to 300
  seconds, and `lakehouse.publish_target_bytes` to one from 1 MB to 4 GB. The
  older library drops any other value with a warning and uses its own
  defaults, 60 s and 128 MB, as it does for a setting that is not there.
- **View.** `lakehouse.publication_status` and `lakehouse.publish_policy()` of
  extension 0.7 fail under the older library, which lacks their functions.
- **Rows (0.11).** A library older than 0.11 does not read the row. A table
  that opted in only through its row is no longer published by the worker,
  without a message, and `lakehouse.set_table_option` fails for lack of its
  check function. Before going back, give each such table its values as
  options (`ALTER TABLE ... SET`), where the build has them.
- **Writer settings in rows (0.12).** A library older than 0.12 does not read
  the four writer settings of a row either, without a message: such a table
  then writes with its Iceberg properties or the fallback. The same remedy.
  A library older than 0.14 ignores the two Bloom filter settings of a row in
  the same way, but it refuses the options of those names: reset them before
  going back.
- **Write mode in rows (0.13).** A library older than 0.13 does not read the
  row's `write_mode`, without a message. A table that is staged by its row
  alone then follows each session's `lakehouse.write_mode`, and a session in
  `cow` mode does not read the rows that wait unpublished. Before going back, publish such a table or
  give it the option (`ALTER TABLE ... SET (write_mode = 'staged')`).
- **Settings in a dump (0.15).** A library older than 0.15 re-attaches
  restored tables without their settings and without a message. Restore with
  the newer library, or attach by hand with `lakehouse.attach_table`, which is
  SQL and sets them.

An option changes the next cycle. An instance value follows a configuration
reload.

**Choosing.** A short delay makes rows visible to other engines sooner and
writes more, smaller files. The size is measured on the staged payload, before
Parquet encodes it, so the files come out smaller than the target.

### What the age measures

A segment's `staged_at` is its transaction's start time. A transaction commits
no earlier than it starts, so the age the scheduler computes is never less
than the time since commit: a table can become due early after a long
transaction, never late. The promise is therefore one-sided.

> With a healthy catalog and store, a committed segment's table is due
> within its `publish_max_delay` of the commit. A table that a cycle left is
> taken by a cycle that starts within one second of its deadline, once the
> cycle then running is over. A segment that no cycle has seen, or a table
> that becomes due by size, is taken by the next cycle, which starts at most
> the shorter of `publish_max_lag` and that delay after the one before started,
> or one second after that one ends if it took longer. That is within
> `publish_max_delay` of the segment's commit unless the cycle then running
> lasts longer. It can be past the segment's
> age deadline by as long as its transaction was open before the last scan,
> because the age counts from the transaction's start.
>
> The worker knows a delay from its last scan. One that is set or shortened
> after it, on a table, on its server or with a new table, counts from the next
> scan, so the first segment after the change can be taken up to that scan
> late: at most `publish_max_lag`, or the instance's delay if that is shorter.

One worker publishes one table at a time. The time it spends uploading and
committing the tables ahead of a given one, and that table's own publish,
come after that and are reported, not bounded. The R2 gate's
[load drill](#the-load-drill) measures the whole of it, from a segment's
staging to the commit that marks it published.

A short `publish_max_lag` alone no longer publishes fast: the shortest wait
for a small table is its `publish_max_delay`, whose minimum is 5 s.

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
| `max_delay`, `max_delay_source`, `target_bytes`, `target_bytes_source` | The table's own values and whether each comes from the `table`, its `server` or the `instance` (extension 0.7). A NULL value beside a source means that rule is off. |
| `due` | Whether either rule holds now under those values (`lakehouse.publication_due`, the worker's predicate). The worker acts on it only when `auto_publish` is true and no backoff applies. |
| `last_attempt_at`, `last_success_at` | From the state row. |
| `consecutive_failures`, `last_error_sqlstate`, `last_error` | From the state row. |
| `retry_after` | When the backoff ends, if one applies. |

`auto_publish` and each value that the table sets as an option are read from
`pg_class`, as the worker reads them for its scan. Nothing here opens the
table, so a query on the view never waits for a session that holds one, and a
table locked against readers keeps its place in the worker's scan. An opt-in
that the table has no option for is read from its row of
`lakehouse.managed_tables` (extension 0.11) and nowhere else. A value that the
table has no option for is looked up in that row, then on its server, which
the row names, and then comes from the instance. That lookup
waits for a session that holds `managed_tables` against readers, as `VACUUM
FULL` of it does; a cancel or a timeout ends the statement. A table whose policy values cannot be
read shows no policy, and the worker leaves it alone; `auto_publish` is false
only where the opt-in itself cannot be read. The cause is in the log and
the other rows are whole.

`due` reads the clock at each call, like the worker.

This is the first lag surface: `lakehouse.table_health` reports file layout
and says nothing of pending work.

## What stays out

- **Claim caps by bytes and rows.** A publish still takes all of a table's
  pending segments, as many to a snapshot as its
  [note](../15-staged-writes-and-caching.md#431-legacy-publish-protocol-content-derived-operation-marker)
  has room for: thousands of small commits make one file. A snapshot also ends
  when it has 256 data files, and the next one takes the segments left
  (2026-12-24; until then the publish was refused). A byte cap needs a measurement of
  the emitter's memory first.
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
| 5 | **Landed.** The R2 load drill: inserts at a declared rate for ten minutes, sampling `oldest_age` each second and computing each segment's lag from the ledger. *(2026-12-27: its verdict judges each segment's age at the start of its publication; see [the load drill](#the-load-drill).)* | [The load drill](#the-load-drill) and its four receipts, two of them failures. *(2026-12-27: and two receipts under the verdict of that date, both passes, with no build process in any sample of their side log.)* |

Each slice updates this table when it lands.

## The load drill

[publication_load_drill.py](../../../scripts/qualification/publication_load_drill.py)
inserts one row per transaction into one staged table at a declared rate. The
roadmap's R2 gate asks that the age of the oldest unpublished commit stays
within the table's delay plus one worker sleep. *(Superseded 2026-12-24: the
roadmap's gate now bounds a commit's age when its publication starts. This
section and the drill keep the earlier measure, which adds the publication's
duration and is the stricter one.)* *(Superseded 2026-12-27 for the drill's
verdict: the note below that says "the drill's verdict judges that
age".)* *(2026-12-27: since
2026-12-25 the drill records the start of each publishing transaction and reports each publish's
duration (the note of that date below). Since this date it also reports, in
`age_at_publish_start`, a summary of the published segments' ages at that
start: count, median, percentiles and maximum. Its verdict still judges the
two earlier measures. No receipt holds the new field yet.)*
*(Superseded 2026-12-27 for the last sentence: two receipts hold it; see
[the receipts of 2026-12-27](#receipts-under-the-verdict-of-2026-12-27).)*
*(2026-12-27, the owner's decision of that day: the drill's verdict judges that age, in
`age_at_publish_start_within_bound`, with at least one published segment.
The sampled age and the ledger lag are reported, each with its own answer on
the bound (`sampled_oldest_age_within_bound`, `ledger_lag_within_bound`), and
decide nothing. A publication that starts within the bound and then runs
long passes; `publish_duration` reports how long each ran. A publisher that
publishes nothing, or leaves a segment unpublished after the drain, still
fails. The drain ends when nothing is unpublished, and at the latest the
bound plus 30 s after the last insert: a last publication still running then
fails the run for its unpublished segments. That limit is the drill's own,
not a miss of the bound. What this section says below about the two
measures, the four receipts and their verdicts describes the drill as it was until this date.
No receipt under the new verdict exists yet.)* *(Superseded 2026-12-27: two
receipts under the new verdict exist; see
[the receipts of 2026-12-27](#receipts-under-the-verdict-of-2026-12-27).)*
*(2026-12-28: the drill runs on the stock managed package of PostgreSQL 19
as well. Its table gets `write_mode`, `auto_publish` and the delay through
`lakehouse.set_table_option`, into the table's row, and nothing through
`WITH (...)`: the stock package has no table options
([where a table's values come from](#where-a-tables-values-come-from)). A
database without managed tables is refused, and the receipt names the version
of each extension beside `extension_version`, the reader's. No receipt is
from a run on the stock package yet.)* *(Superseded 2026-12-29 for the last
sentence: six receipts are; see
[the receipts on the stock package](#receipts-on-the-stock-package-2026-12-28).)*
The table's delay is its own
when the drill's `--delay` sets one, and the instance's otherwise; the drill's
server sets none. While the drill's table is opted in, a cycle starts no later
after the one before than `publish_max_lag`, the instance's delay if that is
on, or the table's delay, and the sleep is never under one second, so the
drill's bound is `delay + max(1, min(publish_max_lag, delay, instance delay if on))`.
Another opted-in table with a shorter delay shortens the sleep further; the
bound does not count on that. The worker learns a table's delay at a scan
that sees the table ([what the age measures](#what-the-age-measures)), so when
`--delay` is shorter than the sleep the worker was in before the table
existed, the drill waits one such sleep and two seconds more before its first
insert; the bound describes the worker after that scan. The drill does not
observe the scan: it assumes a cycle that was running when the table was
created ends within that time. A first review of
this change showed the need: at the default lag of 30 s, `--delay 5` without
the wait failed a healthy publisher with a first lag of 29.8 s. The drill
refuses to run when the age rule is
off for its table, and checks after creating the table that
`lakehouse.publish_policy` reports the delay and the source it expects.
*(2026-12-24: the drill follows the values a table can set since this date.
The receipts below are older: they were taken when the instance's settings
were the only ones, the default delay was 60 s and the bound was
`publish_max_delay + max(1, min(publish_max_lag, publish_max_delay))`, which
is what the present rule gives for a table that follows an instance delay.
"The defaults" in this section are a delay of 60 s and a sleep of 30 s. No
run of the present drill is recorded.)* *(Superseded 2026-12-27 for "The
receipts below are older" and for the last sentence: the four receipts of
2026-12-23 are older, and two runs of the present drill are recorded; see
[the receipts of 2026-12-27](#receipts-under-the-verdict-of-2026-12-27).)*
*(2026-12-25: a publish deletes the ledger rows it published
([spec 15 §4.3](../15-staged-writes-and-caching.md)), so the drill copies each
one to a table of its own as it goes, by a trigger, and computes the lag from
the copy. The copy also has the start of the publishing transaction, and the
receipt reports how long each publish took.)*

A worker that finds a segment just short of its deadline wakes again one floor
second later, so on a healthy worker a segment can wait `publish_max_delay`
plus one second for the claim. What the bound leaves for the publish itself is
the sleep minus that second. **The bound has no term of its own for the time a
publish takes.** At a sleep of one second (`publish_max_lag` of 0 or 1) it
leaves nothing, and the drill refuses to run instead of failing a healthy
publisher. At a delay of 5 s and a sleep of 5 s it leaves about 4 s.
*(2026-12-27: the refusal stays under the verdict of that date, with its
reason restated. On a healthy worker the publication that takes a segment
can start `publish_max_delay` plus one second after the segment's staging,
and later by what the scan and the tables published before it take. At a
sleep of one second that is the whole bound. What the bound leaves beyond
that second is the sleep minus it, as before; it is no longer time for the
publish, which the verdict does not judge, but for the start.)*

The drill judges two measures against the bound: *(Superseded 2026-12-27:
the drill reports these two, each with its own answer on the bound, and
judges neither. Its verdict judges a segment's age at the start of its
publication.)*

- **Sampled age.** `oldest_age` from the status view, about once a second.
  The samples run in step with the inserts and miss what happens between
  them; each receipt of the drill of #603 from its second version on records
  its longest gap between two samples.
- **Ledger lag**, for every segment: the commit time of the transaction that
  marked it published (`pg_xact_commit_timestamp` of its ledger row, so the
  server runs with `track_commit_timestamp = on`) minus its `staged_at`.
  `staged_at` is the start of the inserting transaction, which overstates the
  lag a little. Other sessions stop seeing the segment as unpublished a few
  milliseconds after the commit's timestamp, which is taken before the
  commit's log flush; that understates the lag by as much. Probes on a
  loaded machine saw 3 to 12 ms, and nothing bounds it.

The drill also fails if the achieved rate is under 95% of the declared one,
if fewer than 95% of the expected samples were taken or none showed pending
work, if a published segment has no commit time, if an insert, a sample or a
publish failed, if an inserted row is still unpublished at the end, or if the
table does not return
exactly the inserted rows with their values. It reads the rows back through
the extension's own reader; it makes no independent read of the remote table.
It does not look for other tables with pending work in the database.
*(2026-12-27: this paragraph holds under the verdict of that date, with
"also" now beside the age at a publication's start and not beside the two
measures. One reason of the earlier verdict left with them: "no segment's
ledger lag could be computed". Its two cases stay covered: a run that
published nothing fails as "no segment was published", and published
segments without a commit time fail by the condition on commit times
above.)*
It refuses to run when an instance setting it reads comes from a role, a
database or the connection, or when it does not run as the worker's role (the
worker connects as the bootstrap superuser); it has only been run as that
role.

The receipts are local-runtime evidence against the emulator fixture stack
([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)), on a `cassert` build
of `34a4369d5be`, at 5 rows a second for 600 seconds (3,000 rows). The catalog
and the object store ran as containers on the same workstation, which other
work shared; each receipt records the one-minute load it saw. Two delays were
run: the default, and the shortest the setting allows (5 s), each with one
sleep. Sleeps of 2 to 4 seconds, which leave a publish less time, have no
ten-minute run.

| Run | Bound | Sampled age, p99 / max | Ledger lag, p99 / max | Load | Verdict |
|---|---|---|---|---|---|
| Delay 60 s, sleep 30 s, the defaults ([receipt](fixtures/publication-load-drill-defaults-receipt.json)) | 90 s | 60.0 s / 61.0 s | 60.2 s / 61.2 s | 4.5 to 25.7 | Pass |
| Delay 5 s, sleep 5 s ([receipt](fixtures/publication-load-drill-tight-receipt.json)) | 10 s | 6.0 s / 9.2 s | 6.1 s / 10.1 s | 9.0 to 27.0 | **Fail** |
| Delay 5 s, sleep 5 s, an earlier run ([receipt](fixtures/publication-load-drill-tight-earlier-pass-receipt.json)) | 10 s | 6.0 s / 6.2 s | 6.1 s / 6.9 s | 5.2 to 19.2 | Pass |
| Delay 5 s, sleep 5 s, the first version of the drill ([receipt](fixtures/publication-load-drill-tight-failed-receipt.json)) | 10 s | 8.2 s / 10.8 s | at least 10.0 s | 8.9 to 31.9 | **Fail** |

What they support, and what they do not:

- **At the default settings the age stayed within the bound** in the recorded
  run.
- **At a delay of 5 s with a sleep of 5 s it stayed within the bound in one
  recorded run and went over it in two.** Over its whole run the pass saw a
  load of up to about 19 and the failures up to about 27 and 32. The load at
  the moment of a failure is not recorded, so these ranges neither show nor
  exclude it as the cause.
- **In the failure of the second version of the drill** the largest ledger lag is 10.10 s,
  of a segment staged 12 s into the run; no sampled age passed 10 s (the
  largest is 9.2 s, 21 s into the run). Only one of the 102 publishes can
  hold a lag over 10 s; how many of its segments were over is not recorded,
  and neither is the machine's load at that moment. In
  that run the time from a publish's oldest staging to its first snapshot's
  stamp reached 10.05 s, and from the stamp to the ledger commit 0.07 s. The
  inserter's longest gap was 4.3 s. The drill does not record how long each
  inserting transaction was open, and the lag counts from its start, so an
  overstated lag cannot be excluded for that segment.
- **The first version's failure** holds two exceedances: one sampled age of
  10.8 s at 19:12:34Z (how many other samples were over 10 s is not recorded;
  the 99th percentile is 8.2 s), and a segment staged at 19:07:40Z whose
  snapshot's stamp is 10.02 s later. The stamp precedes the ledger commit, so
  that segment's lag was at least 10.02 s. That receipt names no fixture
  images, and the two fields it calls `wait_before_claim` and
  `claim_to_commit` rest on an assumption that does not hold and support
  nothing.
- The default run and the failing run of the second version were written by
  the drill of #603, before it gained its refusal of a setting that the
  worker may not have (one from a role, a database or the connection
  string); that check changes no figure. The drill cannot see a worker that
  still runs with a role or database setting since removed. The earlier pass was written by the revision before that. Its ages, lags and intervals are computed the same way; its achieved
  rate is taken over one insert period too few, and its two method texts on
  the stamp and on the milliseconds are superseded by this section.
- Three other runs of the first version at these settings were made the same
  day and are not kept: by their output at the time one stayed within the
  bound and two went over. Four more runs passed and were replaced by reruns
  as the drill changed: one at these settings and three at the defaults. No
  claim rests on any of them.
- **Why the runs went over was not measured.** Before the stamp of a
  publish's first snapshot lie the wait for the worker, the claim, the
  publish's catalog reads (four table loads) and the first data file's
  upload; after it the manifest uploads, the catalog commit, its
  verification, any further snapshots and the ledger commit. The two
  intervals the drill reports around that stamp do not tell a late worker
  from a slow catalog or a slow store, and they are wrong for a publish that
  adopts the snapshot of an earlier, interrupted attempt.
- One publish takes every pending segment and, on the build of these runs,
  wrote it as snapshots of at most 256 segments each, in one transaction (a
  snapshot takes thousands since 2026-12-23). At 5 commits a second and a
  delay of 60 s, 300 segments wait at each deadline: the default run made 10
  publishes and 20 snapshots.
- The achieved rate was 5.0 rows a second, and the longest gap between two
  samples 1.0 s, in the default run and in the failing run of the second
  version.

Not recorded: the cause of a failure, a run on a quiet machine, on a release
build, against a store on another machine, at a sleep under 5 s, and on a
managed table under bound capture.

*(2026-12-27: the drill has nothing to sample on a table under bound capture.
The worker's discovery leaves such a table out (`bound_capture_exclusion` in
[publisher.c](../../../src/backend/access/lakehouse/publisher.c)),
[`lakehouse.publication_status`](#status) does not count its segments, and
`lakehouse.set_table_option` refuses its row
([where a table's values come from](#where-a-tables-values-come-from)).
Its publication is a dispatch that a caller starts, and scheduling it is
behind the gate of [module 04b](04b-scoped-send-admission.md). The drill the
roadmap's R2 gate still owes on such a table cannot be run until that path
has a scheduler. Whether the item waits for it or leaves the gate is the
owner's decision and is not made here.)*

*(2026-12-27, the owner's decisions of that day: that drill leaves the R2
gate until the bound path has a scheduler. The run on a quiet machine stays
owed, at a delay of 60 s with a sleep of 30 s and at a delay of 5 s with a
sleep of 5 s.)* *(Superseded 2026-12-27 for the run on a quiet
machine: both runs were made that day under a quiet reservation; what is
known of the machine is in
[the receipts of 2026-12-27](#receipts-under-the-verdict-of-2026-12-27).)*

### Receipts under the verdict of 2026-12-27

Two runs were made on 2026-12-27 with the drill of that date, whose verdict
judges a segment's age at the start of its publication. They are
local-runtime evidence against the emulator fixture stack
([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)), on a `cassert` build
of the fork at `07b40b7b4f6` with extension 0.13 (assertions on, the C code
optimized with debug information, the Rust core in its release profile), at
5 rows a second for 600 seconds (3,000 rows, one segment each), one run at
each setting. The catalog
and the object store ran as containers on the same workstation; each receipt
names their images by digest. In the first run the drill set the delay of
60 s on the table; the instance's delay was 3,600 s.

| Run | Bound | Age at publication start, median / p95 / p99 / max | Publications, longest | Sampled age, max | Ledger lag, max | Load | Verdict |
|---|---|---|---|---|---|---|---|
| Delay 60 s, sleep 30 s ([receipt](fixtures/publication-load-drill-defaults-2026-12-27-receipt.json)) | 90 s | 30.63 s / 57.66 s / 60.06 s / 60.98 s | 10, 0.09 s | 60.85 s | 61.06 s | 0.23 to 2.29 | Pass |
| Delay 5 s, sleep 5 s ([receipt](fixtures/publication-load-drill-tight-2026-12-27-receipt.json)) | 10 s | 2.97 s / 5.68 s / 5.94 s / 6.00 s | 102, 0.11 s | 6.03 s | 6.09 s | 0.24 to 1.02 | Pass |

In both runs every one of the 3,000 segments was published and has an age
at its publication's start, nothing was unpublished at the end, and the two
earlier measures were within the bound as well. The wait for the last rows
after the inserts was 6.9 s and 4.8 s.

**What is known of the machine during the runs.** The runs were made under
one reservation of the workstation
([RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)).
The two other sessions that share it reported that none of their builds,
tests or server loads was running, one at 17:52:38 UTC and the other at
17:53 UTC (its second is not recorded), and the owner reported having
paused an agent that takes no reservations. The reserving session set its
quiet marker at 17:53:17 UTC, by its own account after both reports had
arrived, and counts the reservation from then; it is also the session that
grants reservations, and no separate time of a grant is recorded. The timed
part ran from 17:53:22 to 18:13:36 UTC, the first run until 18:03:30 and the
second from then, and the release was sent
at about 18:14 UTC (its second is not recorded). The receipt files hold
`started_utc` only; the drill has no fields for a reservation or for what
else ran, so both are recorded here.

A side log sampled the machine every 10 seconds, 61 samples a run. It
records the load averages and the processes whose command line matches
`cc1`, `cc1plus`, `rustc`, `cargo`, `ninja` or the CI runner's worker. The
script refuses to start while one is active; it checks that once, before
the first run, and not again before the second:

- No such process is in any of the 122 samples.
- The one-minute load was 0.23 to 2.29 in the first run and 0.24 to 1.02 in
  the second. It was 2.0 or more in one sample, the first (2.29, the tail
  of work before the run), and 1.0 or more in 9 of the 122: the first eight
  of the first run and one of the second.
- The one-minute load rose by 0.31 to 0.67 from one sample to the next seven
  times, three in the first run and four in the second (the largest from
  0.29 to 0.96); the cause is not recorded.
- The side log cannot show everything
  [RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)
  counts against quiet. A test binary run directly, a query load on another
  server, a reviewer or a script would not appear in it, nor would a
  compiler of another name, a linker on its own or `make`, and a build
  shorter than ten seconds can fall between two samples.
- Known to have stayed running, by the sessions' own reports: one idle
  PostgreSQL server of another session with no clients, scripts that ask
  GitHub for the state of checks, and reviewer agents of the reserving
  session that read files and logs.

**Runs made for this change and not kept.** The binaries were built from
17:17 to 17:18 UTC, and a setup server ran from 17:18:37 to 17:22:19 UTC
with two one-minute runs of the drill at a delay of 5 s: the first failed
on a setup error of the reserving session's (a wrong store endpoint, so the
store denied access and nothing was published), the second passed. A first
timed attempt at both settings ran from 17:27:08 to 17:47:22 UTC under an
earlier reservation. Both of its runs passed, with largest ages of 61.0 s
and 6.01 s, but build processes that the reserving session did not start
show in at least 17 of its 122 samples (12 in a row in the first run, 5 in
a row in the second, where the last of them also shows a second
`cargo test` beside a sandbox launcher), and its load was 2.0 or more in
36 samples. It was set aside and repeated. No claim rests on any of these
runs, and none is in the tree.

Whether these receipts close the drill's part of the roadmap's R2 gate, or
a run on another build or on the stock package is owed, is the owner's
decision and is not made here
([roadmap](../12-roadmap.md#release-trains)).

Not shown by these receipts:

- a release build, or the stock package: the build is the fork's, with
  assertions on, and the drill has not been run on stock PostgreSQL 19
  *(2026-12-28: it has, for one minute, as a proof that its form runs there;
  no receipt is from it)* *(Superseded 2026-12-29: it has been run for six
  receipts on the stock package; see
  [below](#receipts-on-the-stock-package-2026-12-28). A release build of the
  fork is still not shown.)*;
- a cloud catalog or store, or a store on another machine;
- a second run at either setting;
- more than one table, more than one writing session, more than one row a
  transaction, rows larger than a few bytes, or a rate other than 5 rows a
  second; the size target (128 MiB, from the instance) was never reached,
  so only the age rule published;
- the bound across a failed publication and its backoff: no publication
  failed in either run;
- a sleep under 5 s;
- an independent read of the remote table (the read-back is through the
  extension's reader).

### Receipts on the stock package (2026-12-28)

Six runs were made on 28 and 29 December with the drill as #759 merged it, on
the installed stock package for PostgreSQL 19, under the verdict of
2026-12-27. They are local-runtime evidence against the emulator fixture stack
([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)). The package is the
PostgreSQL 19 tarball in the `stock-package-pg19` artifact of CI's
stock-package run 52360210603, built from `3ba41c06280`: it includes #747 and
#753, and none of #742, #758 or #759. It is a release build without
assertions, with `lakehouse` 0.1-fdw and `lakehouse_managed` 0.16, run in a
fresh container for each setting, from PostgreSQL 19.0 at the digest named in
`stock/docker/pg-images`, on the workstation's own network. The catalog and
the object store ran as containers on the same workstation; each receipt names
their images by digest. The drill set the delay on the table through
`lakehouse.set_table_option`; the instance's delay was 3,600 s. The load was 5
rows a second for 600 seconds (3,000 rows, one segment each), three runs at
each setting. Each figure for the age is the median of the three runs with
their range.

| Run | Bound | Age at publication start, median / p95 / max | Publications | Longest publication | Verdict |
|---|---|---|---|---|---|
| Delay 60 s, sleep 30 s ([1](fixtures/publication-load-drill-stock19-defaults-2026-12-28-receipt-1.json), [2](fixtures/publication-load-drill-stock19-defaults-2026-12-28-receipt-2.json), [3](fixtures/publication-load-drill-stock19-defaults-2026-12-28-receipt-3.json)) | 90 s | 30.59 s (30.39 to 30.63) / 57.60 s (57.42 to 57.64) / 60.98 s (60.97 to 60.98) | 10 | 0.08 s (0.08 to 0.11) | Pass, 3 of 3 |
| Delay 5 s, sleep 5 s ([1](fixtures/publication-load-drill-stock19-tight-2026-12-28-receipt-1.json), [2](fixtures/publication-load-drill-stock19-tight-2026-12-28-receipt-2.json), [3](fixtures/publication-load-drill-stock19-tight-2026-12-28-receipt-3.json)) | 10 s | 2.98 s (2.97 to 2.98) / 5.69 s (5.68 to 5.69) / 6.00 s (6.00 to 6.00) | 102 (101 to 102) | 0.12 s (0.11 to 0.12) | Pass, 3 of 3 |

In every run every one of the 3,000 segments was published and has an age at
its publication's start, nothing was unpublished at the end, no insert, no
sample and no publish failed, and the table returned the 3,000 rows with their
values. The wait for the last rows after the inserts was 3.8 to 6.9 s and 0.8
to 6.9 s. The first three runs began at 23:30:02, 23:40:07 and 23:50:13 UTC on
28 December, the others at 00:00:23, 00:10:25 and 00:20:32 UTC on 29 December.
The fork's receipts of the day before hold one run at each setting; these
medians are within 0.06 s of them (30.63 / 57.66 / 60.06 / 60.98 s and 2.97 /
5.68 / 5.94 / 6.00 s).

**What is known of the machine during the runs.** One reservation of the
workstation
([RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)):
the coordinating session granted 70 minutes at about 19:33 UTC on 28 December,
to begin once #759 had merged. #759 merged at 23:23:15 UTC, so the
reservation ran from 23:23 UTC to 00:33 UTC on 29 December, and the other
session that shares the machine acknowledged before the first run. The timed
part ran from 23:30:00 to 00:30:38 UTC, and the end was sent to both at about
00:32 UTC. A side log sampled the machine every 10 seconds, 364 samples: the
load averages, and a count of the processes named `cc1`, `cc1plus`, `rustc`,
`cargo`, `ninja`, `meson`, `make`, `ld`, `clang` and `Runner.Worker`. None
of them is in any sample; the one-minute load was 0.09 to 3.37, and 2.0 or
more in 6 samples, between 23:47:52 and 23:48:42 UTC. The cause of those six
is not recorded. They coincide with the start of another session's 24-hour
run on another machine, which cannot have loaded this one. The second run of
the first setting was then in progress; its figures, 30.59 s / 57.60 s /
60.00 s / 60.97 s, are within 0.2 s of the other two (30.39 to 30.63 s /
57.42 to 57.64 s / 59.82 to 60.04 s / 60.97 to 60.98 s), and it is not the
worst of the three: its largest age is the lowest. The reservation was not
quiet to the letter: a reviewer of that session read files and ran unit
tests here, about a second of one core each, and
[RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)
counts a reviewer and tests against quiet. As with the receipts of 27
December, the side log cannot show everything that rule counts against
quiet.

No cost is claimed
([RULES §10.1](../RULES.md#101-benchmark-cost-reporting-2026-12-15)): the
store requests were not counted, and the machine has no priced shape.

Not shown by the receipts on the stock package:

- a release build of the fork, or a debug build with assertions on stock
  PostgreSQL;
- stock PostgreSQL 17 and 18, whose packages have the reader only;
- a cloud catalog or store, or a store on another machine;
- more than one table, more than one writing session, more than one row a
  transaction, rows larger than a few bytes, or a rate other than 5 rows a
  second; the size target was never reached, so only the age rule published;
- the bound across a failed publication and its backoff: no publication
  failed in any run;
- a sleep under 5 s;
- an independent read of the remote table (the read-back is through the
  extension's reader).

Whether they close the drill's part of the roadmap's R2 gate is the owner's
decision and is not made here
([roadmap](../12-roadmap.md#release-trains)).

## The mixed run

**2026-12-28.** [mixed_run.py](../../../scripts/qualification/mixed_run.py)
is the script of the R2 gate's 24-hour item, a mixed append, publish and
rewrite run on staged tables. Its unit tests,
[test_mixed_run.py](../../../scripts/qualification/test_mixed_run.py), run
in the `docs-sentinel` workflow. No 24-hour run has been made on any build.
*(Superseded 2026-12-30: one has, on the stock package, and it fails two
of its eight judged verdicts; see [below](#the-24-hour-run-of-28-and-29-december-2026-12-30).)*
The one-hour trial of 2026-12-27 was made by an earlier version of the
script, whose receipt is not in the tree; the script in the tree also starts
on the stock package, reads the lake with the store's own keys and judges
the manifests, which that version did not.

**The workload.** Writers insert one row per transaction into staged tables
with `auto_publish` on, each writer at a declared rate, and the worker
publishes. Each table is rewritten once per `--rewrite-interval` by
`lakehouse.rewrite_data_files` with `dry_run => false` and otherwise the
call's defaults. Before a rewrite
the script holds that table's writers and waits until the worker has
published what is pending, because the rewrite refuses a table with a
pending segment and takes its locks without waiting. Every setting goes
through `lakehouse.set_table_option` and none through `WITH`: the stock
package has no table options, so one form serves both builds.

**What it judges.** Each invariant has its own verdict in the receipt, with
what it does not show:

- rows: none lost or doubled at every check through the extension, and at
  the end the table and the lake hold exactly the inserted keys, the lake
  read by PyIceberg;
- publication_age: the [drill's verdict](#the-load-drill), a commit's age
  when its publication starts;
- rewrite: the row count and a checksum are equal before and after each
  rewrite, and the data-file count does not rise;
- errors: no insert fails, the status view shows no failed publish, and a
  rewrite fails only with a state the specs name and only until a retry
  succeeds;
- ledger: pending segments stay under a ceiling the script derives from the
  rate, the bound and the sample interval;
- manifests: the current snapshot of each table holds no more manifests than
  the bound of [module 05d](05d-parquet-emission.md#a-bounded-number-of-manifests--2026-12-28)
  for a table at the default properties of Iceberg's writer, which the owner
  chose as that gate item's limit. A reader of its own counts them at every
  row check and at the end.

Memory is sampled and reported. The run fails when it did less than 95% of
the rate, samples or checks it declares, when a sample or a check failed, and
when a thread of the run ended with an exception or was still running when
the verdict was made. An insert that has not answered in 300 seconds, or a
rewrite in 1800, is an error.

**Running it.** The script reserves nothing. It loads a machine for its
whole duration, so the machine is reserved first (RULES section 10.2),
and the request says whether the run needs quiet. By this module's
judgement a run of this kind should ask for quiet: its verdict on a
failed publish rests on the publisher and the catalog getting the
machine, and its verdict on a publication's age may. The run below was
reserved as one that could be shared, and failed `errors` in the
minutes of the machine's highest load; see its account below. The
reservation is given to the receipt with `--reservation-start`,
`--reservation-end` and `--also-ran`. On the stock package the server
preloads the library and names the database in
`lakehouse.publish_database`; the script refuses a database that has the
reader alone. `--lake-python` names a Python with PyIceberg that can reach
the store: it runs the same file as the lake reader, which opens the files
with the store's own keys and not through the catalog's signer. The reader
takes what it is asked, the store's key included, from its input and never
from its command line: no other process reads the key there, and a read
that did not answer repeats none of it in its message. A command that
starts a container keeps its input open (`docker run -i`); without it the
reader is asked nothing, and the run is refused at its first read. A key
that is not the fixture's public pair comes from the environment,
`MIXRUN_S3_ACCESS_KEY_ID` and `MIXRUN_S3_SECRET_ACCESS_KEY`, both or
neither; the script has no option for it, and the server is given it
through psql's input. A last read or a count that gives no answer is made
again, three times in all. One that never came fails the run, and the tries
are counted in the receipt.

### The 24-hour run of 28 and 29 December (2026-12-30)

One run has been made, and it fails: six of its eight judged verdicts
pass, and `publication_age` and `errors` do not. The receipt is
[mixed-run-stock19-2026-12-28-receipt.json](fixtures/mixed-run-stock19-2026-12-28-receipt.json),
local-runtime evidence
([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)). Whether it meets
this gate's sentence, or another run is owed, is the owner's decision and
is not made here ([roadmap](../12-roadmap.md#release-trains)).

**What ran.** The installed stock package for PostgreSQL 19, the
`stock-package-pg19` artifact of CI's stock-package run 52360210603, built
from `3ba41c06280`: it includes #747 and #753 and none of #742, #758 and
#759. A release build without assertions, with `lakehouse` 0.1-fdw and
`lakehouse_managed` 0.16, on PostgreSQL 19.0. The script was at
`281b3920e2a`, the head of #757 when the run started, with the load drill
module of #759. Two tables with one writer each at 2.5 single-row
transactions a second; a delay of 60 s and a sleep of 30 s, so a bound of
90 s; a rewrite every 900 s; a row check every 300 s and a sample every
5 s. From 23:48:49 UTC on 28 December to 23:49:36 UTC on 29 December:
432,000 rows inserted of 432,000 planned, and a drain of 26.8 s.

| Verdict | Result | What the receipt holds |
|---|---|---|
| rows | pass | 216,000 rows for each table; at the end the table and the lake, the lake read by PyIceberg, hold exactly those keys at the last read; 576 row checks were made before it |
| publication_age | fail | on one table a publication started 177.83 s after the oldest segment it took, on the other 148.55 s, over the bound of 90 s; the median age was 31.21 s on both tables, and the 99th percentile 59.64 s and 59.63 s |
| rewrite | pass | 96 rewrites of one table and 95 of the other, each replacing 8 to 16 files by one, with the row count and the checksum equal before and after |
| errors | fail | 11 of 17,286 samples showed a failed publish, with state 40003; no insert and no rewrite failed |
| ledger | pass | at most 420 and 399 segments pending, under the ceiling of 950 |
| manifests | pass | in 289 counts for each table, at most 13 and 16 manifests, under the bound of 100 |
| threads | pass | no thread ended early or was alive at the verdict |
| declared load | pass | the declared rate was kept, and at least 95% of the expected samples were taken |

Memory is reported and judges nothing: the backends' resident size was
93 MB at the first sample and 541 MB at the last, at most 724 MB; the
publisher's was 27 MB and 124 MB.

**The two failures.** The server's log, which is not in the tree, holds
one failed publication in the 24 hours, at 21:08:29 UTC on 29 December:
"lakehouse publisher: publish of 16943 failed, retrying after its
backoff", with the detail "The publish raised 40003: lakehouse: publisher
commit failed: lakehouse commit: catalog commit outcome unknown: error
sending request". The publisher could not send the catalog its commit,
did not know whether the commit had landed, and tried again after its
backoff. The status view showed that failure in 11 samples. By the
coordinating session's readings of the run's progress file every ten
minutes, which are not in the tree, no publish had failed in the file
written at 21:08:55 UTC, 11 samples had in the one written at 21:18:55
UTC, and no more to the end. The receipt does not time its ages, and
nothing places the two publications that went over the bound in time:
that they followed the failed one is consistent with these times and is
not shown. Every segment was published by the end, and no row was lost
or doubled.

**What else ran on the machine.** The reservation ran from 23:48:34 UTC
on 28 December, with an expected end of 00:48:34 UTC on 30 December
([RULES §10.2](../RULES.md#102-reserving-shared-machines-owner-2026-12-27)),
and it was made as one that needs no quiet. That was wrong for this run,
by this module's judgement: its verdict on a failed publish rests on the
publisher and the catalog getting the machine, its verdict on a
publication's age may, and the reservation should have been asked for as
one that holds the machine alone, with the other work on it put to the
owner before the run began. The receipt names what else it saw at the
start: the platform's containers, and two builds of another project, each
in a container allowed 12 CPUs. By the receipt's own samples, `cargo` ran
in 3,170 of the 17,286, `rustc` in 2,820, `cc1` in 27 and a CI runner's
worker in 43. The launcher's side log, which is not in the tree because
it lists command lines with local paths, sampled the machine every 10 s;
by UTC minute, its largest one-minute load and its count of build
processes are in
[mixed-run-stock19-2026-12-28-load.json](fixtures/mixed-run-stock19-2026-12-28-load.json),
a record the coordinating session derived from that log. That record
does not say which process caused a load. Its highest one-minute load
was 35.26 at 21:08:48 UTC, in a sample that counted 11 build processes
of another project; the load was 16 or more from 20:52 to 21:21 UTC and
from 21:35 to 21:43, and 8 or more in 491 of the log's 8,427 samples,
about 1.4 hours of the 24. Before 20:00 UTC sixteen windows were at 8 or
more and four at 16 or more, the two highest at 25.2 and 19.9, one of
them with 44 build processes counted; the server's log holds no failed
publish in them.

**Not shown by the receipt.** Why the request to the catalog could not be
sent; the catalog's own log was not read. Whether the catalog had
committed the first attempt. How long a publication ran: the gate sets no
bound on it. When the two late publications started. What caused a load.
A load at which a publish fails, or one at which it never does. A machine
held alone.

**Reported and not judged.** A publication took a median of 0.62 s in the
first quarter of the run and 2.46 s in the last, on one table, and a
rewrite 1.28 s and 3.72 s. The catalog's reply to a load of the table,
read at each rewrite, grew from 34,476 bytes to 6,104,115 on that table.
Each table had about 1,517 snapshots at the end, since no snapshot
expires in this run.

No cost is claimed
([RULES §10.1](../RULES.md#101-benchmark-cost-reporting-2026-12-15)): the
store requests were not counted, and the machine has no priced shape.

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
8. Each table by its own policy in one worker, under a scan interval of 30 s:
   a table at 5 s and one whose server says 5 s publish at their deadline, and
   one with the age off waits for its size.
9. Who drives the scan. A table with the age off and a table that did not opt
   in do not make the worker scan more often; the instance's delay bounds the
   scan while no table follows it; and a table locked against readers delays
   neither the worker nor the status view.
10. Each value finds its own source, and a foreign table on a server that
    carries the publish options is not refused on use (`publish_policy.sql`).
11. A role that may not SELECT a table learns its policy from no function, and
    the options are read safely while the caches are discarded at every
    chance (`publish_policy.sql`).
12. A timeout during the policy lookup ends the statement; it is not taken for
    options that cannot be read.

Cases 8, 9 and 12 are cases F to I of
[publisher-deadline-check.sh](../../../src/test/lakehouse/fixtures/publisher-deadline-check.sh).

## Superseded

On 2026-12-27 "No receipt under the new verdict exists yet" and "No receipt
holds the new field yet" stopped holding: two receipts of that date hold the
field and were judged by the new verdict
([the receipts of 2026-12-27](#receipts-under-the-verdict-of-2026-12-27)).
No build process is in any sample of their side log; a first attempt of
that day, in which such processes show, was set aside and is not in the
tree. With them "The run on a quiet machine stays owed", "No run of the
present drill is recorded" and, for the two receipts of that date, "The
receipts below are older" stopped holding. Of the list that begins "Not
recorded:" the item "a run on a quiet machine" has two runs under a quiet
reservation since that date, with the limits that subsection states; a
release build, a store on another machine and a sleep under 5 s are still
not recorded. Whether these receipts close the drill's part of the R2 gate
is the owner's decision ([roadmap](../12-roadmap.md#release-trains)).

On 2026-12-27 "The drill's verdict and the four receipts keep the earlier
measure" and "Its verdict still judges the two earlier measures" stopped
holding for the verdict: by the owner's decision it judges a segment's age
at the start of its publication. The four receipts keep the earlier measure.
"Its refusal of a sleep of one second" keeping the earlier measure, in the
entry of 2026-12-24 below, stopped holding too: the refusal stays, and its
reason is now stated for the start of a publication
([the load drill](#the-load-drill)).

On 2026-12-25 "the drill does not record when a publication starts" stopped
holding (#651): the drill's copy of each published ledger row carries the
start of the publishing transaction, and the receipt reports each publish's
duration. Since 2026-12-27 the receipt also reports a summary of the
published segments' ages at that start. The drill's verdict and the four
receipts keep the earlier measure.

On 2026-12-26 "the option store that the stock managed package introduces
replaces that one source" (the table's reloptions) stopped holding: the row of
`lakehouse.managed_tables` is a second store beside the table's options, which
win where both are set (extension 0.11).

On 2026-12-24 the roadmap's R2 gate stopped bounding the sampled age of the
oldest unpublished commit and bounds a commit's age when its publication
starts. The drill, its two measures, its refusal of a sleep of one second and
the four receipts keep the earlier measure; the drill does not record when a
publication starts.

On 2026-12-24 the load drill's bound stopped being
`publish_max_delay + max(1, min(publish_max_lag, publish_max_delay))` over the
instance's settings. A table's delay can come from the table since
2026-12-23, and the instance's delay shortens the worker's sleep whether or
not the table follows it. The four receipts keep the old rule.

On 2026-12-23 the instance-wide settings stopped being the only ones, and the
default age moved from 60 seconds to one hour. The old default wrote up to 1,440
small files a day for a table with a trickle of rows, and nobody could trade
latency for file size per table or let the size decide alone. The age was
limited to 300 seconds.

On 2026-12-23 the worker's scan and the status view stopped opening a table to
read its options. Both waited behind an `ACCESS EXCLUSIVE` lock on a table
with pending rows, and while the worker waited it published no other table.
Both read `pg_class` now. A cancel or a timeout during the read was taken for
options that cannot be read, and the predicate then answered false; it ends
the statement now.
