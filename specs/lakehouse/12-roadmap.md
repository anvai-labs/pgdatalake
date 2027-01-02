# 12 — Roadmap (M0 → M5)

Track reader optimization in the [predicate ledger](modules/06o-portable-advice.md#predicate-delivery).
Require [observed mask evidence](modules/06r-scan-predicates.md#shared-arrow-filtering-and-evidence)
on each adapter before attributing a reduction to Arrow filtering.
Qualify [published v2 masks](modules/06r-scan-predicates.md#published-v2-masks)
and then [verified mixed cuts](modules/06r-scan-predicates.md#mixed-v2-masks).
Keep wider conversions, protected masks and aggregate execution behind
independent error, authority and execution checks.

See the [cache delivery forecast](#cache-delivery-forecast) for RAM
dependencies, estimates and the distinction between tests and rollout.

The [release trains](#release-trains) set the order of work. The milestones keep each item's scope, gate and status.

The [capture-bound row security contract](modules/03c-managed-rls.md)
depends on managed visibility and capture binding. Qualify the fork’s
serial executor path against a heap. Run the [typed scan controls](modules/03c-managed-rls.md#typed-scan-hints)
on synthetic data alongside P3. Require recovery and performance gates
before rollout, new packages or other wrappers. Follow the [phase ledger](PROGRESS.md#capture-bound-row-security).

The [embedded reader work packages](modules/02d-embedded-published-reader.md#work-packages-and-integration-order) extend the serial read path from the tagged source checkpoint. The implementation path is E1 → E2 → E3. Fixture and host contract work can proceed alongside it. Each supported host has its own qualification gate.

The [file-reader delivery sequence](modules/02f-file-reader-dispatch.md#delivery-dependencies) gates new file encodings on exact visible rows and resource bounds. A host planner can cost a qualified codec independently of work on a second encoding.

Reader performance work follows two paths. The PostgreSQL extension validates
query rewrites before any cost-based selection, and the Rust reader qualifies
physical I/O policies before exposing them to embedded hosts. A future ML
selector depends on labeled execution telemetry and the L1 cost model.
ProximaDB and Python adapter qualification depends on the owned-stream
contract and can proceed independently of planner policy. [Dependency order
and acceptance evidence](modules/README.md#reader-performance-and-planner-dependencies)

**Anvai Lake I/O transition · 2026-12-14**

Follow the [dependency and switch gates](modules/06e-lake-io-transition.md).
Reader and Writer are sibling components of Anvai Lake I/O. Follow the
[format boundaries](modules/06e-lake-io-transition.md#component-and-format-boundaries)
to qualify direct immutable Parquet alongside existing Iceberg, then add
protocols such as Delta independently of each catalog and file codec.
First qualify identity after owner loss and isolate the portable Reader
from PostgreSQL callbacks in parallel. Then prove the same source and
fixture digest in two public hosts and both SQL packages. Rehearse
compatibility and rollback before proposing a separate repository.
Keep optional transport experiments, portable Writer qualification and
distributed execution on independent tracks. No service or source move
is a prerequisite for an embedded job.

**Portable planning · 2026-12-16**

Follow [06f](modules/06f-portable-planning.md) for the first independent
planning crate, embedded comparison and conditions for further extraction.
Keep release and source migration gated by 06e.

**Arrow DataFrames · 2026-12-16, layering 2026-12-17**

Follow [06g](modules/06g-arrow-transforms.md) for a streaming ProximaDB
DataFrame source, then [06h](modules/06h-lake-io-frame.md) for the Lake
I/O layers, Arrow contract, ScanUnit, host ports and the optional Frame
with shared typed kernels, iterator maps and retry-safe partition
actions. Keep the standalone Reader usable without DataFusion.

**SF10 performance qualification · 2026-12-13**

Use the [SF10 release sequence](modules/08c-tpcds-hotspots.md#sf10-release-sequence)
for the next reader and planner comparison. Reconcile results and rerun
on current builds first. Prioritize q15 plan selection and verifying
shipped runtime pruning independently of range reuse. Measure actual
worker availability before widening scans. Keep catalog freshness and
spill diagnosis in the host. The [thread experiment](modules/06m-scan-helpers.md#factor-the-comparison)
follows these controls. This work neither blocks packaging nor changes
runtime defaults.

**Reader delivery checkpoint · 2026-12-22**

On `lakehouse-dev` through #556, PostgreSQL's managed and foreign scans
share a read-planning model (#423), and public reader requests inherit
the kernel's budgeted read-window default (#401). Use these as the
baseline for the next pinned comparison. Record the effective window
policy and actual scan loops on each table face. Among the 68 archived
SF10 pairs with matching row counts and digests, q15 has the largest
elapsed-time gap against four-thread DuckDB (183.093 s versus 11.463 s).

**SF10 plan follow-up · #459**

The archive numbers SQL files. Its q15 is `query15.sql`, the statement
called q14b in the [q14 receipt](modules/fixtures/q14-reexplain-sf10.json).
Use the [pinned plans](modules/fixtures/sf10-gap/q15-current.md) for this
comparison. All four full plans recorded budgeted read-window growth.

The heap control's repeated aggregate did not recur in the scoped FDW
or managed repeat. Each of their three aggregates ran once. In each
plan one aggregate consumed 29,386,982 rows from an Append. The other
two took 209,205 and 211,696 rows from hash joins on the scoped FDW
and from sorts on the managed cut.

- All 24 scoped foreign scans ran once. Test whether authorized local
  statistics improve the sales estimates and reduce temporary writes
  with the same role, pins and resources.
- The catalog FDW reported one loop on ten foreign scans, two on one
  and three on thirteen. Account for parallel participation. All 24
  reported zero Iceberg rescans.
- All 16 managed sequential scans and eight custom scans ran once.
  Two materialized date inputs each served 27,690,393 iterations.
  Cost those replays separately from projection and pruning. Disabling
  nested loops was a diagnostic control.

The measured q31 improvement came from fetching fewer columns on each
of six scans. Each observation tests a different cause.
[Planning receipts](modules/fixtures/read-planning-faces.md) · [Window policy](modules/02e-read-window-policy.md) · [SF10 controls](modules/fixtures/sf10-gap/diagnostics.md) · [q31 receipts](modules/08c-tpcds-hotspots.md#original-q31-on-stable-v2-managed-cuts)

The joined-cut qualification extends projection to eligible inner joins.
On the original SF10 q15, ten additional scans applied projection at the
same 472 row groups. GETs fell from 58,282 to 16,631 with the same typed
result. Two semi-join branches still used full-width scans on that build.
The [follow-up qualification](modules/fixtures/sf10-gap/managed-semi-qualification.md)
isolates those aliases and qualifies positive semi joins at both scales.
Original q15 reached 274 GETs at SF1 and 1,125 at SF10. The
[consumer mapping](modules/06f-portable-planning.md#join-projection-across-lake-io-consumers)
tracks where each host supplies the fields. On scoped FDW, price
worker choices against signed requests, repeated bytes and actual launches
at fixed statistics. [Runtime evidence and follow-up](modules/fixtures/sf10-gap/managed-join-qualification.md)

In parallel, the helper pool that lets one backend decode several files at
once has landed with its C interface (#454 to #456), its PostgreSQL
admission, cancellation and rescan (through #551), and unordered delivery
from one shared queue (#556). An ordinary managed scan and a foreign scan
now use it when `lakehouse.scan_helpers` asks, which it does not by default.
`EXPLAIN (ANALYZE)` counts what the helpers did. Helpers read through
the same caches as the scan's own process. The comparison at SF10
remains. Budgeted scans keep refusing helpers until the plan, the
decoder, queued batches and retained results are all covered. [Status and rules](modules/06m-scan-helpers.md#status).
Then compare serial execution, PostgreSQL workers and helpers on the
same pins under equal CPU and memory limits. Use observed worker launches
and signed request counts to distinguish scheduling gains from changes
in pruning or range selection.
[Helper admission gates](modules/06m-scan-helpers.md#safety-and-admission-gates) · [Helper C interface](modules/06m-scan-helpers.md#scan-helper-c-interface-s3) · [Warehouse measurements](modules/06j-elastic-warehouse-execution.md#measurements-that-settle-the-open-choices)

The [milestone status](#milestone-status) tables give each item's state. The [foundation audit](20-foundation-audit.md) records the 2026-11-27 review they were measured against.

Each milestone has its own acceptance gate. Work can proceed concurrently once its prerequisites hold.

Use the [milestone TDD and smoke protocol](10-testing.md#milestone-tdd-and-smoke-receipts)
for each acceptance gate. The [progress tracker](PROGRESS.md) describes
what has landed and which evidence the current candidate still needs.

The [DML qualification gates](18-anvai-lake-dml.md#7-milestones-and-gates)
define the ordering for external reads, staged append, direct corrections,
and selective deferred mutations. The [core release gates](modules/08a-core-release-gates.md) add stock installation, tenant scope and independent consumer checks.

Use the [module briefs](modules/README.md) to plan implementation slices and
parallel work on short-lived changes. The
[shared contracts](modules/00-integration-contracts.md) and fixture vectors
define the seam tests that must pass before production wiring.

## Release trains

*(Added 2026-12-22.)* The milestones below group work by layer, and they stay
the record of scope, gates and status. The trains here group the same items by
what a user can install and rely on, and they set the order of work. R1 and
R2 each have one gate, sized for one developer. The gates of R3 and R4 are
set when their designs land, and R5 has an admission rule in place of a
gate. *(2026-12-27: R2b was added after R2 and takes one sentence of R2's
gate as its own.)* *(2026-12-27: R1.1 was added after R1 and takes as its
gate the AWS receipt that left R1's gate on 2026-12-24; no other train waits
for it.)* The trains land in order unless the table says otherwise. *(2026-12-27:
whether R3 and R4 wait for R2b is not decided; it is the owner's decision,
and their rows say so.)* *(Superseded 2026-12-27 for "whether R3 and R4 wait
for R2b is not decided": the owner decided that day that R3 does not wait
for R2b and that R4 follows it; the rows of R2b, R3 and R4 say so.)* Every
statement in this section is a target, and the milestone tables say what
has landed.

| Train | What a user gets | Depends on | Gate |
|---|---|---|---|
| **R1 Stock reader release** | Install the extension on released PostgreSQL 17, 18 or 19 and read Iceberg tables on AWS. *(2026-12-28, the owner's decision recorded in [module 06p](modules/06p-packaging-review.md): PostgreSQL 19 is the supported target; the reader's builds for 17 and 18 are kept and labelled secondary, with fixes and no new features. This row's gate is not changed by that.)* *(2026-12-27: R1's qualification is on emulators and fixtures only, and its release notes are to say so; the run against AWS is R1.1.)* | The M0 and M1 items, time travel by snapshot from M3, and the Glue catalog from M4. | On PostgreSQL 19, each of the 99 TPC-DS queries returns the row count and typed digest that native PostgreSQL tables return for the same pinned SF10 data on the Lakekeeper fixture, with order and ties at a `LIMIT` judged by the [result reference](modules/08c-tpcds-hotspots.md#returned-values-and-performance-qualification). On PostgreSQL 17 and 18 the stock fixtures pass with each omitted feature documented. One AWS S3 and Glue Iceberg REST receipt under the [cloud profile rules](modules/09-cloud-profiles.md), taken by a CI job that reaches AWS through OIDC federation ([RULES §6](RULES.md#6-secrets--data)) in an account the owner supplies. *(Superseded 2026-12-24: this receipt was part of the R1 gate. The owner deferred the run against AWS, and R1 ships without it. Only the run is deferred: the items the map below gives R1 for it (request signing, session tokens, vended credentials, AWS addressing, the Glue endpoint) stay items of R1, land on fixture evidence, and ship with the statement in the release notes that they were never run against AWS. What R1 has for object stores and catalogs is emulator and fixture evidence in the sense of [RULES §10](RULES.md#10-cloud-and-runtime-evidence), so R1 makes no claim about AWS. The receipt gates no train; the owner names one when an account exists.)* *(Superseded 2026-12-27 for "The receipt gates no train; the owner names one when an account exists": by the owner's decision of that day the run against AWS S3 and Glue is a named follow-up release, R1.1, whose gate is that receipt.)* *(2026-12-27, by the owner's decision of that day that names R1.1, R1 does not wait for the run against AWS: it ships when the rest of this gate is met, the release artifact included, on emulator and fixture evidence, with release notes that state plainly that it was qualified on emulators only. The other conditions of this gate are unchanged, and the decision meets none of them.)* An artifact with checksums and build provenance, a container image, and a quickstart that a clean machine completes on each of the three majors. |
| **R1.1 AWS receipt** *(added 2026-12-27)* | The R1 reader with a recorded run against AWS S3 and Glue. What else R1.1 holds, and when an account exists, are not decided. | R1, and an AWS account the owner supplies, reached by a CI job through OIDC federation ([RULES §6](RULES.md#6-secrets--data)). | One AWS S3 and Glue Iceberg REST receipt under the [cloud profile rules](modules/09-cloud-profiles.md), taken by that CI job. This is the receipt that left the R1 gate on 2026-12-24. No other train waits for it. |
| **R2 Operable append lakehouse** | Managed append tables on stock PostgreSQL 19 with a bounded publication delay and housekeeping. | R1 catalog authentication and packaging. From M2 the append items, from M3 the isolation contract for append, and from M4 binpack, snapshot expiry, orphan-file removal and table health. *(Superseded 2026-12-27: snapshot expiry and orphan-file removal moved to R2b. From M4, R2 takes binpack, the read-only [orphan candidate report](modules/retention.md#the-orphan-candidate-report) and table health.)* | PyIceberg reads a table this code wrote, in CI. In a load drill (inserts into one managed table at a declared rate for ten minutes, sampling the age of the oldest unpublished commit each second) that age stays within the per-table delay plus one worker sleep. *(Superseded 2026-12-24: the bound was on that sampled age, which includes the time the publication takes. By the owner's decision the gate now bounds a commit's age when the publication that takes it starts, sets no bound of its own on how long that publication runs, and asks that the duration be reported beside it. The drill does not record when a publication starts and does not report that duration yet. It still judges the earlier measure, which is the stricter one: a run that passes it meets this bound, and a run that fails it does not show this bound was missed. The dated notes that follow in this cell, the rule on sleeps under 2 s among them, and [module 04c](modules/04c-publication-scheduler.md#the-load-drill) speak of the earlier measure.)* *(2026-12-23: in a ten-minute drill on a staged table the age stayed within the bound at the default settings of that day, a delay of 60 s. At the shortest delay (5 s, with a sleep of 5 s) it stayed within it in one recorded run and went over it in two, for a cause not measured; see [module 04c](modules/04c-publication-scheduler.md#the-load-drill). The drill on a managed table under bound capture, and a run on a quiet machine, are still owed, so this part of the gate is not yet met.)* *(Superseded 2026-12-27 for "a run on a quiet machine" being owed: the note in this cell that says "both owed runs were made that day".)* *(2026-12-27: since 2026-12-25 (#651) the drill records when a publication starts and reports the publication's duration; since this date it also reports a summary of commits' ages at that start. That age is this bound's measure, so this note, unlike the other dated notes in this cell, does not speak of the earlier one. The drill's verdict still judges the earlier measure, and no receipt holds the new field yet. *(Superseded 2026-12-27 for the receipt: two receipts of that date hold the field.)* The drill on a table under bound capture cannot be run on the tip: the worker does not publish such a table, the status view does not count its segments and `lakehouse.set_table_option` refuses its row, so there is nothing to sample until that path has a scheduler; see [module 04c](modules/04c-publication-scheduler.md#the-load-drill). Whether that item waits or leaves this gate is the owner's decision and is not made here.)* *(2026-12-27, the owner's decisions of that day: the drill on a table under bound capture leaves this gate until the bound path has a scheduler, which is behind the gate of [module 04b](modules/04b-scoped-send-admission.md). The drill's verdict now judges a commit's age when its publication starts, the measure this bound has had since 2026-12-24; the sampled age and the ledger lag stay in the receipt, each with its own answer on the bound, and decide nothing. A publication that starts within the bound and then runs long therefore passes, and the receipt reports how long each publication ran. One limit of the drill's own stands beside that: it waits for the last rows no longer than the bound plus 30 s after the last insert, and a last publication still running then fails the run for its unpublished segments, not for a miss of the bound. The run on a quiet machine is still owed: one at a delay of 60 s with a worker sleep of 30 s, and one at a delay of 5 s with a sleep of 5 s. No receipt under the new verdict exists yet, so this part of the gate is not yet met.)* *(Superseded 2026-12-27 for the two runs being owed and for no receipt existing: both owed runs were made that day and their receipts, the first under the new verdict, both pass: the largest age at a publication's start was 60.98 s against a bound of 90 s and 6.00 s against a bound of 10 s ([the receipts of 2026-12-27](modules/04c-publication-scheduler.md#receipts-under-the-verdict-of-2026-12-27)). A side log sampled the machine every 10 s; no compiler, `cargo`, `ninja` or CI runner process is in any of its 122 samples, and the one-minute load was 2.0 or more in one of them, the first. That log sees build processes and load only, so it cannot show every kind of work; the module says what is known to have run. So the two runs that the note of 2026-12-27 names as owed have receipts, and both pass. They are from a `cassert` build of the fork (assertions on) at `07b40b7b4f6`, against the emulator stack, with one table and one writer at 5 rows a second, one run at each setting. This sentence of the gate names neither a build nor a package, and the train is managed tables on stock PostgreSQL 19, where the drill has not been run. Whether these receipts close this part of the gate, or a run on another build or on the stock package is owed, is the owner's decision and is not made here. The rest of this gate is not touched by them.)* *(Superseded 2026-12-27 for "Whether these receipts close this part of the gate, or a run on another build or on the stock package is owed, is the owner's decision and is not made here": the owner decided that day that this part of the gate stays open until the drill has run on the stock managed package, which is managed tables on stock PostgreSQL 19 and does not exist yet. The receipts of 2026-12-27 from the fork's build with assertions stand as proof of the publisher's behaviour and do not close this part.)* *(2026-12-29: the drill has run on the stock managed package, which exists since #745, and runs on it since #759. Six runs were made on 28 and 29 December on the package of CI's stock-package run 52360210603, a release build without assertions: three at a delay of 60 s with a worker sleep of 30 s, and three at a delay of 5 s with a sleep of 5 s, all within the bound. The largest age at a publication's start, the median of three with their range, was 60.98 s (60.97 to 60.98) against a bound of 90 s, and 6.00 s (6.00 to 6.00) against a bound of 10 s ([the receipts on the stock package](modules/04c-publication-scheduler.md#receipts-on-the-stock-package-2026-12-28)). A side log sampled the machine every 10 s; no compiler, `cargo`, `ninja` or CI runner process is in any of its 364 samples, and the one-minute load was 2.0 or more in six of them, of about a minute. The cause of those six is not recorded; they coincide with the start of a 24-hour run on another machine, which cannot have loaded this one. That log sees build processes and load only. In every run all 3,000 segments were published, and no publication failed. So the condition of the owner's decision of 2026-12-27 is met; whether these receipts close this part of the gate is the owner's decision. Not shown by them: a release build of the fork, stock PostgreSQL 17 and 18, a cloud catalog or store, more than one table or writer, a rate other than 5 rows a second, a failed publication, and an independent read of the remote table.)* The delay is the table's [`publish_max_delay`](modules/04c-publication-scheduler.md#where-a-tables-values-come-from), which a drill has to shorten, since the default is one hour (2026-12-23), and the sleep is `lakehouse.publish_max_lag`. *(2026-12-23: the worker sleeps the smaller of that and the delay, and never under one second. A healthy worker claims a segment up to the delay plus one second after its staging, so at a sleep of one second this bound leaves no time for a publish and cannot be met; the drill is judged at sleeps of 2 s or more.)* *(2026-12-24: the sleep is also no longer than the instance's delay when that is on; [module 04c](modules/04c-publication-scheduler.md#the-load-drill).)* Snapshot expiry and orphan-file removal each have a dry run and a verified execution. *(Superseded 2026-12-27: by the owner's decision this sentence left the R2 gate and is the gate of R2b. Neither removal exists; R2 keeps the read-only orphan candidate report, which is steps 1 and 2 of [retention](modules/retention.md#delivery-order) and today is in the fork package only, not in the stock one. Of step 3, the hold (#623) and the refusal `retention_lost` at the task open and the row read (#637) have landed, the refusal `retention_unproved` is open, and the inline expiry needs a removal and so belongs to R2b; whether R2 waits for the rest of step 3 is not decided. Until R2b lands, a managed table keeps every snapshot and file it has written. Whether expiry run from another engine is safe on such a table has not been checked.)* A 24-hour mixed append, publish and maintenance run ends with no invariant violation. *(2026-12-27: with expiry and removal out of this gate, maintenance in that run means the binpack rewrite only. By the owner's decision the run starts on the owner's word, after a one-hour trial has been shown.)* *(2026-12-27, later that day: the one-hour trial was made and shown, on the fork's build with assertions against the emulator stack; its receipt is not in the tree. The owner then decided that this run is made once, on the stock managed package, which does not exist yet; no 24-hour run has been made on any build.)* *(Superseded 2026-12-30 for "no 24-hour run has been made on any build": one has, on the stock managed package, and it fails two of its eight judged verdicts; see the note of that day that follows.)* *(2026-12-30: the run was made on the stock managed package, from 23:48 UTC on 28 December for 24 hours, and fails two of its eight judged verdicts. On each table one publication started more than 90 s after its oldest segment, 177.8 s and 148.6 s, and 11 of 17,286 samples showed a failed publish with the state 40003. The other six pass, rows among them: 216,000 rows for each of two tables, the table and the lake equal at the end. The coordinating session's reading of the server's log, which is not in the tree, places one failed publication at 21:08:29 UTC with the catalog's commit outcome unknown; the highest one-minute load of the run, 35.26, was measured in the same minute, in a sample that counted 11 build processes of another project. The reservation had been made as one that needs no quiet. Whether this run meets the gate, or another is owed on a machine held alone, is the owner's decision and is not made here ([the receipt and its account](modules/04c-publication-scheduler.md#the-24-hour-run-of-28-and-29-december-2026-12-30)).)* The number of manifests a table's current snapshot carries stays within a stated limit under append and rewrite. *(Added 2026-12-27 by the owner's decision. Nothing merges manifests today, so no limit is stated and this item is not met. The work follows the stock managed package and is not started.)* *(Superseded 2026-12-29 for "is not started": the work is #753, which made the commits leave out and merge manifests; what is not made is the 24-hour run that judges the item.)* *(Superseded 2026-12-30 for "what is not made is the 24-hour run that judges the item": the run has been made, and its verdict on the manifests passes; see the note of that day on the run in this cell.)* *(Superseded 2026-12-28 for "Nothing merges manifests today, so no limit is stated": since #753 a commit leaves out a carried manifest that has no live file, where one that the commit wrote itself stays, and, at the defaults, merges small manifests once there are 100 of them, by the rules and at the defaults of Iceberg's own writer, and the owner chose those defaults as this gate's limit ([module 05d](modules/05d-parquet-emission.md#a-bounded-number-of-manifests--2026-12-28)). After an append a table holds at most 99 manifests that are not merged yet, beside at most two for each 8 MB of its manifests, less one, with the exceptions module 05d states. *(2026-12-29: #758 holds that limit as a formula, by a test of the policy on random histories of appends, rewrites and deletions.)* The item is still not met: the [receipt of #753](modules/fixtures/manifest-bound-before-after.json) is from a fork build with assertions against the emulator stack, where each of three tables held at most 99 manifests in 120 appends, and each of three other tables at most 18 in 136 snapshots with 8 rewrites, and the 24-hour run, which judges this item on the stock package, has not been made.)* *(Superseded 2026-12-30 for "has not been made": the run has been made, and its verdict on the manifests passes, at most 13 and 16 against the bound of 100 in 289 counts for each table; see the note of that day on the run in this cell.)* *(Corrected in place 2026-12-29: three sentences of the note before this; the dated log's entry of that day says which.)* *(Superseded 2026-12-28 for "does not exist yet", in this cell's notes on the load drill and on the 24-hour run: since #745 the stock build on PostgreSQL 19 installs a second extension, `lakehouse_managed`, with managed tables ([module 06n](modules/06n-pg-compat.md)). Neither the load drill nor the 24-hour run has been made on it, and no release of it exists, so no part of this gate is met by that.)* *(Superseded 2026-12-29 for "Neither the load drill": the drill has been made on that build, six times, and every run was within the bound; see the note of that day on the drill in this cell.)* *(Superseded 2026-12-30 for "nor the 24-hour run has been made on it": the run has been made on that build, and it fails two of its eight judged verdicts; see the note of that day on the run in this cell.)* *(Superseded 2026-12-28 for "today is in the fork package only, not in the stock one", on the orphan candidate report: since #745 `lakehouse_managed` installs its function on the stock build for PostgreSQL 19. The reader alone does not have it, and no fixture runs it on a stock server.)* |
| **R2b Retention** *(added 2026-12-27)* | Snapshot expiry and the removal of orphan files on managed tables. | R2. Steps 4 to 6 of [retention](modules/retention.md#delivery-order): the publication key and durable reservations on every writer, the maintenance fence, expiry, and deletion with a proof that the swept paths belong to the table. Their design is not sliced yet. | Snapshot expiry and orphan-file removal each have a dry run and a verified execution. Whether R3 and R4 wait for this train is not decided. *(Superseded 2026-12-27 for "Whether R3 and R4 wait for this train is not decided": by the owner's decision of that day R3 does not wait for this train and R4 follows it.)* |
| **R3 Heap mirroring** | An existing heap table mirrored into an Iceberg table. | R2 publisher, receipts and retention. *(2026-12-27: snapshot expiry and orphan-file removal moved from R2 to R2b. Whether this train waits for R2b is not decided.)* *(Superseded 2026-12-27 for "Whether this train waits for R2b is not decided": by the owner's decision of that day this train does not wait for R2b. The reason given with the recommendation: its outbox only appends, so it needs no removal. "retention" in this cell now means what R2 keeps of it, which the R2 row states, not expiry or removal.)* | Set when its design lands in [module 07](modules/07-heap-cdc.md), which today is a candidate brief. Design starts now and code waits for the R2 gate. *(2026-12-24: the owner confirmed the source that module 07's design proposal recommends. The proposal covers the source mechanism only and sets no gate, so the design has not landed and no gate is set.)* |
| **R4 Mutations** | `UPDATE`, `DELETE` and `MERGE` through deletion vectors, and schema evolution on managed tables. | R2 maintenance, and slices V3 and V4 of [the v3 plan](14-v3-conformance.md). *(2026-12-27: snapshot expiry and orphan-file removal moved from R2 to R2b. Whether this train waits for R2b is not decided.)* *(Superseded 2026-12-27 for "Whether this train waits for R2b is not decided": by the owner's decision of that day this train follows R2b. The reason given with the recommendation: this train writes delete files, and expiry must understand them before either is trusted.)* | Set when its design lands. Design starts now and code waits for the R2 gate. *(2026-12-27: the owner's decision of that day orders the trains, and this one follows R2b. Whether this train's code may start before R2b lands was not part of that decision and is not decided.)* |
| **R5 Breadth on demand** | GCS, ADLS Gen2 and further catalogs. | The provider-neutral storage options that R1 adds with its S3 file IO row below. | No gate. A profile is admitted on a user's request and qualified under the [cloud profile rules](modules/09-cloud-profiles.md). |

```mermaid
flowchart LR
    M0[M0 build and CI] --> R1[R1 stock reader release]
    M1[M1 external reads] --> R1
    M3a[M3 time travel by snapshot] --> R1
    M4a[M4 Glue catalog] --> R1
    R1 --> R1_1[R1.1 AWS receipt]
    R1 --> R2[R2 operable append]
    M2[M2 append items] --> R2
    M3b[M3 isolation contract for append] --> R2
    M4b[M4 binpack, orphan report, table health] --> R2
    R2 --> R2b[R2b retention: expiry, orphan removal]
    R2 --> R3[R3 heap mirroring]
    R2b --> R4[R4 mutations]
    R1 --> R5[R5 breadth on demand]
```

### Before the final 0.1.0 tag

**2026-12-31 · Recorded on the owner's instruction of this date.**
The TPC-DS part of the R1 gate rests on the
[stock PostgreSQL 19 repeat][repeat] of #700. Before the final 0.1.0
tag, repeat that SF10 result on the candidate commit, or record in
this roadmap why the result of #700 still stands. Neither is done
yet. The repeat ran on extension source `9d6d8cb3fcc` (#685). From
that commit `lakehouse-dev` has taken 209 commits on its first-parent
line up to `273c48766d4`, the commit this entry was written on, 170
of them since the merge of #700. Among them, #870 removed the
workspace-level clippy
allows of the Rust core and moved code out of long functions, and #884
changed [when a file is ruled out by its manifest entry][identity884].

The same instruction says that the `image` job of the
[package workflow](../../.github/workflows/stock-package.yml) has
never run. Exercise it before the final release, on a release
candidate that holds #884. The job pushes only when the workflow is
started by hand on a release tag with `push_image` set, and the image
it pushes is public and cannot be withdrawn.

Neither `v0.1.0-rc.1` nor `v0.1.0-rc.2` holds #884, and the draft
release of `v0.1.0-rc.2` is not promoted. The
[notes for operators](../../src/backend/access/lakehouse/RELEASE-NOTES.md)
name the candidates that lack the fix.

**2027-01-01 · Recorded on the owner's instruction of this date.**
`v0.1.0-rc.3` holds #884 but not #915, which makes a timestamp beyond
the range of microseconds fail instead of reading as a wrong one. The
next candidate, `v0.1.0-rc.4`, is cut from a commit that holds both and
this entry. The SF10 repeat and the run of the `image` job, both still
owed, are to be done on that candidate. The draft release of
`v0.1.0-rc.2` was deleted on this date; its tag stays.

**2027-01-01, later · Recorded on the owner's decision of this date.**
`v0.1.0-rc.4` was cut from `45bcee8cf28`, and two things followed.

- The `image` job ran on it for the first time
  ([run 53114519874](https://github.com/anvai-labs/pgdatalake/actions/runs/53114519874))
  and pushed the images `0.1.0-rc.4-pg17`, `-pg18` and `-pg19`. The
  same day each was pulled by hand, with the digest that the job had
  printed, and the quickstart passed on it, also after a restart on the
  data it had kept, on PostgreSQL 17.12, 18.7 and 19.0. The record of
  that test is not in the tree.
  The registry created the package as private, so the sentence above that
  calls the image public does not hold yet. The owner keeps it private
  until the release.
- With `lakehouse.top_n_pruning = on`, `v0.1.0-rc.4` can lose rows on an
  unmodified PostgreSQL that the same query returns with the setting off.
  It takes a parallel `ORDER BY key LIMIT n` subquery that runs again with
  a larger `LIMIT` or `OFFSET`, or without a `LIMIT`. #930 fixes that, and
  the
  [notes for operators](../../src/backend/access/lakehouse/RELEASE-NOTES.md)
  name the queries and the candidates. The setting is off by default.

The next candidate, `v0.1.0-rc.5`, is therefore cut from a commit that
holds #930 and this entry. The SF10 repeat is still owed, and it is to be
done on that candidate instead of `v0.1.0-rc.4`. The `image` job is not
repeated on it.

[identity884]: modules/06r-scan-predicates.md#column-identity-in-manifests

### Where each milestone item goes

| Milestone item | Train |
|---|---|
| M0 · Fresh-install and upgrade receipts | R1 |
| M0 · Signed release artifact provenance | R1 |
| M1 · REST catalog client, OAuth2, SigV4 | R1. OAuth2 reaches SQL options and SigV4 signs REST requests for the Glue profile. |
| M1 · Metadata model, v2 and v3 | R1 |
| M1 · S3 file IO, range GETs, footer parsing | R1. Session tokens, vended credentials, AWS addressing and provider-neutral storage options are added here. |
| M1 · `lakehouse_fdw` | R1, with builds for PostgreSQL 17 and 18 and the features each omits. *(2026-12-24: the PostgreSQL 18 and 17 builds exist, [module 06n](modules/06n-pg-compat.md).)* |
| M1 · Type matrix, read side | R1 |
| M1 · Gate | Its TPC-DS part is the R1 gate above, and the conformance read half and the Trino-written table are R1. The hosted isolation and external TLS run belongs to the operator ([RULES §10](RULES.md#10-cloud-and-runtime-evidence)) and R1 does not wait for it. |
| M2 · `lakehouse` TableAM | R2, on stock PostgreSQL through explicit attachment. |
| M2 · Write path | R2 |
| M2 · `INSERT`, `TRUNCATE` | R2 |
| M2 · `UPDATE`, `DELETE`, `MERGE` | R4. The qualified direct-COW profile stays as it is. |
| M2 · Type matrix, `NOT NULL`, defaults | R2 |
| M2 · Schema evolution | R4 |
| M2 · Gate | R2 for the PyIceberg evidence, the append round trip and the crash-point suite over append and publication. R4 for the update half. |
| M3 · Isolation contract for append | R2 |
| M3 · `lakehouse.mvcc` models, RR and `SERIALIZABLE` conflict semantics for mutations | R4 |
| M3 · Mixed heap and Iceberg transactions | After R2 |
| M3 · Two-phase commit for non-REST catalogs | Frozen |
| M3 · ADLS Gen2 and GCS | R5 |
| M3 · Time travel by snapshot | R1 on stock through the table option. Native syntax stays a fork capability. |
| M3 · Time travel by timestamp and by tag | A fork capability today. On stock, after R2. |
| M3 · Branches, tags, rollback | Frozen |
| M3 · Logical-replication decision (clear error) | R3 |
| M3 · Gate | Isolation tests for commit races: R2 for append, R4 for mutations. The nightly run on real S3: R1, through the CI job of the R1 gate. *(Superseded 2026-12-24: that job waits with the deferred AWS receipt of the R1 gate, and so does this run; it belongs to no train until the owner names one.)* *(Superseded 2026-12-27 for "until the owner names one": the owner named R1.1 that day for the AWS receipt this run waits with. No train is named for this run; whether it is part of R1.1 is not decided.)* The four-store CI matrix and the nightly runs on ADLS and GCS: R5, one store at a time. |
| M4 · Binpack, snapshot expiry, orphan-file removal | R2, as explicit owner actions. *(Superseded 2026-12-27: binpack stays in R2. Snapshot expiry and orphan-file removal are R2b; R2 keeps the read-only orphan candidate report.)* |
| M4 · `ANALYZE` and planner statistics | R1, landed |
| M4 · Sort compaction, autovacuum integration | Sort compaction: R2, as an explicit owner action. Autovacuum integration: after R2. *(Until 2027-01-01 this row said "After R2" for both. 2027-01-01, recorded on the owner's decision of that day: #910 landed the sorted rewrite, `rewrite_data_files` with `strategy => 'sort'`, without a change to this row and with its [decision](ADR-sort-aware-rewrite.md) still marked proposed. The owner accepted that decision and named R2 for it, beside binpack: an explicit owner action that runs only when it is called. It gates no train. No release candidate up to `v0.1.0-rc.3` holds it; a package cut from a commit after #910 does. This record covers that one strategy.)* *(2027-01-01, on the owner's decision of that day: #923 adds `strategy => 'sort_tiered'` on the same terms, R2 and opt-in. It gates no train, and no release candidate up to `v0.1.0-rc.4` holds it. [Design](modules/08-tiered-sort.md).)* |
| M4 · `lakehouse.optimize` orchestrator | Frozen |
| M4 · `lakehouse.table_health` and publication status | R2 |
| M4 · The other `pg_lakehouse` views | After R2 |
| M4 · Glue catalog | R1, through the Glue Iceberg REST endpoint. |
| M4 · Nessie, Polaris, Unity, S3 Tables | R5 |
| M4 · Performance gates | The scan-throughput ratio to DuckDB is replaced by the bounded gate below, whose correctness part is the R1 gate. The other five metrics of [spec 10 §5](10-testing.md#5-performance-gates-block-release) stay gates of this milestone and are measured after R2. |
| M4 · oss-fuzz metadata targets | After R2 |
| M4 · Gate | After R2. The R2 gate's 24-hour run comes first, and the seven-day soak and the `small_files_pct` bound stay this milestone's gate. Its `optimize` proof waits on the frozen orchestrator. |
| M5 · Deletion vectors as a write mode | R4 |
| M5 · Deletion-vector reads | R1, landed. Bloom-filtered reads come after R2. |
| M5 · `count` from metadata | R1, landed. |
| M5 · Metadata cache tuning | After R2. Pull requests open on 2026-12-22 land under their own gates. |
| M5 · `min` and `max` from statistics | R1, off by default. *(2026-12-30: the owner moved the opt-in path from "After R2" that day. It gates no train. The default stays off until [a receipt against other writers](modules/06r-scan-predicates.md#aggregates-from-file-statistics).)* *(2026-12-31: [the receipt](modules/06r-scan-predicates.md#aggregates-from-file-statistics) is in. Files imported with another writer’s footer keep the default off.)* |
| No milestone item · Files beyond a top N cutoff (`lakehouse.top_n_pruning`) | R1, off by default. *(2026-12-31, recorded on the owner's instruction of that day: #871 landed the opt-in path without a row here and named no train. The R1 packages hold it from `v0.1.0-rc.2` on; `v0.1.0-rc.1` does not. It gates no train. [Rules](modules/06r-scan-predicates.md#files-beyond-a-top-n-cutoff). On a build without #884, keep it off.)* *(2026-12-31: from #901 on, which none of the release candidates up to `v0.1.0-rc.3` holds, the same setting also serves `NULLS FIRST`, the default of `DESC`. Still off by default.)* *(2027-01-01: on an unmodified PostgreSQL, a build without #930 can lose rows of [some parallel subqueries](#before-the-final-010-tag) with the setting on. Keep it off there.)* |
| No milestone item · Rows a distinct-value test needs (`lakehouse.membership_reduction`) | Off by default. The owner approved it on 2027-01-01 for managed and foreign tables. It gates no train. [Rules](modules/06r-scan-predicates.md#rows-a-distinct-value-test-needs) |
| M5 · Variant, `map` and `struct` types | Frozen |
| M5 · Logical decoding from the commit journal | Frozen |
| M5 · `lakehouse.migrate_table` | R3 |
| M5 · Upstream extraction of the core patches | Continuous. It gates no train. |

"After R2" means the item is in scope and starts, without a further
decision, once the R2 gate passes. "Frozen" means the item is not scheduled:
it restarts only when the owner names it.

Batch `count` and integer `sum` in the PostgreSQL adapter are new work that
no milestone row holds. They are scheduled beside R2 and gate no train
([the bounded performance gate](#the-bounded-performance-gate)).

### Frozen tracks

**2026-12-31 · Reader shadow diagnostics, recorded after the merge.**
#803 merged on 2026-12-30 UTC and added no entry here. It put six
diagnostic candidates behind existing PostgreSQL entry points. Four
run under `lakehouse.reader_shadow`. The filtered semi and anti joins
and the composite distinct overlap run in the existing join observer,
which is `lakehouse.join_count_mode = shadow` since #807. Both are
off by default. Three of them resume PostgreSQL planning observation
under the planning stop of 2026-12-28: filtered semi and anti joins on
two pinned inputs, composite distinct overlap, and grouped CTE ranking
([membership][member803]). The filter before slot conversion and the
scalar partials [observe][serial803] what the batch aggregates of 06q
would compute, and task geometry reports a hypothetical tile count
([scan observations][rows803]). The pull request names what it leaves
unchanged: no PostgreSQL core patch, new serving path, changed default
plan, worker assignment or validation policy; no preference wire
change; no new feature on PostgreSQL 17 or 18; no Python or ProximaDB
adapter activation. It establishes no latency, throughput, GET or
cost improvement. The delivery ledger says the owner reopened
observation for the six candidates. No entry in this section named
that restart. The owner had this entry recorded on 2026-12-31,
because the pull request carried none.
[Delivery ledger](modules/06o-portable-advice.md#2026-12-30-utc--postgresql-shadow-checks).

[member803]: modules/08d-join-cardinality.md#membership-observation
[serial803]: modules/06q-postgres-batch-aggregates.md#serial-observer
[rows803]: modules/06l-scan-controls.md#observing-selected-rows

**2026-12-31 · Adapter comparison.** The owner authorized an isolated
opt-in execution experiment on pinned read-only inputs. Keep production
behavior, the public ABI and release gates unchanged. The committed
[controls](modules/06o-grouped-controls.md#pinned-postgresql-controls)
exercise both default adapters and explicit grouping. Standalone
Parquet remains a separate Reader input.

**2026-12-31 · SIMD follow-up.** The owner requested
[vector comparisons](modules/06o-grouped-controls.md#simd-for-ordered-membership)
for ordered Arrow batches after #907. Keep this experiment in the Reader
test build. The separate gates for PostgreSQL execution and adoption remain.

**2026-12-31 · Adaptive Arrow follow-up.** After the first comparison,
the owner requested a review of the reducer and another offline test.
Keep [batch decisions](modules/06o-grouped-controls.md#adaptive-arrow-membership)
inside the test build. Host eligibility, release and live timing still
need separate gates.

**2026-12-31 · Arrow membership restart.** The owner requested the
[next reducer checks](modules/06o-grouped-controls.md#proposed-arrow-reduction-for-positive-membership)
after #904. Exercise the shared algorithm in the Reader test build
and compare with PostgreSQL offline. The owner subsequently granted a
[synthetic comparison](modules/06o-grouped-controls.md#manual-arrow-membership-comparison)
before publication. No serving, release, new public API or change to
the closed #724 diagnostics.

**2026-12-31 · Focused owner restart for foreign membership.** Extend
[entry 4](19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join)
to ordinary catalog-current PostgreSQL foreign inputs on the fork and
loaded stock FDW. Verify the existing auto decision and result with the
original SF10 statement. Other selector work, grouped experiments,
managed serving and release gates remain closed.

**2027-01-01 · Managed tables take the membership rewrite.** The owner
decided that managed and foreign tables share one query path, with
`lakehouse.grouped_membership` on `auto` for both
([rule and evidence](19-query-shape-taxonomy-and-cost-model.md#managed-membership)).
This ends the gate of the next entry. Row security still declines.

**2026-12-31 · Managed membership in shadow, recorded after the merge.**
#819 merged on 2026-12-30 UTC and added no entry here. With
`lakehouse.reader_shadow` on, one PostgreSQL matcher now visits both
producer aliases and every membership input, foreign or managed. For a candidate with a managed input it compares
costs after normal planning and rewrites nothing, also under `force`
([fixture and scope][pinned819]). This resumes the grouped membership
work of [spec 19][shadow819], which is PostgreSQL planning work under
the planning stop of 2026-12-28. In the pull request's words it is a
PostgreSQL planning observation that "does not authorize managed
execution, a selector restart, new adapter adoption or release". The
shared Arrow reader, scan preferences and serving defaults are
unchanged, and it makes no benchmark or latency claim. Serving grouped
plans for managed inputs stays gated. The owner had this entry
recorded on 2026-12-31, because the pull request carried none.

[pinned819]: modules/06o-grouped-controls.md#pinned-membership-in-shadow
[shadow819]: 19-query-shape-taxonomy-and-cost-model.md#managed-membership

**2026-12-31 · Capture-bound row security, recorded after the merge.**
#789 merged on 2026-12-29 UTC: opt-in PostgreSQL row security on
direct capture-bound reads. The server permission and the relation
opt-in are both off by default. It admits a narrow serial
invoker scan under active forced row security, keeps the metadata
count refused and adds no stock-server opt-in. It restarted no frozen
track: it is no item marked Frozen above and on none of the tracks
listed below. It is managed-table work under
[03c](modules/03c-managed-rls.md), which no train's row names; #789
added the paragraph near the top of this document and the
[phase ledger](PROGRESS.md#capture-bound-row-security), and no entry
in this section. By the last paragraph of this section such a track
starts only when the owner names it. Operational qualification and optimization remain
separate, as the pull request says. The owner had this entry recorded
on 2026-12-31, because the pull request carried none.

**2026-12-28 UTC · Managed replay.** The owner authorized one
untimed local [replay][arrival] after #740. Check the selected
partial refresh against a full recount at three worker counts and
all six delivery orders. Close after this fixture. No live data,
scheduler, serving change or external adapter work follows.

[arrival]: modules/06o-portable-advice.md#managed-refresh-replay

**2026-12-28 UTC · File 28 closed at preflight.** The owner allowed
one [PostgreSQL diagnostic][check28] to decide whether adding the
three date estimates to the overlap avoids remote rereads. Stop if
the three executions lack comparable evidence. The overlap-only plan
has no matching execution and the other caps differ. Keep runtime
qualification and serving changes frozen.

[check28]: modules/08d-join-cardinality.md#sf10-file-28-preflight

**2026-12-28 UTC · Filtered shadow closed.** The owner reopened
one local [observer check][filtered-hook] after #752. Can PostgreSQL
compare its row estimate with verified, filtered pairs before
ranking paths? At fixed date counts, the 08e controls changed
which sales scan was exposed. Check two pinned foreign tables with
a constant filter on each side. Measure acquisition separately.
Stop after a verified comparison or refusal. Keep plans, defaults,
multiway joins, shared runs and other hosts unchanged.

The observer matched the SQL counts, including zero. Acquiring the
inputs made more requests than one execution on this fixture.
No sizing change follows. Further planning work needs a new decision.

[filtered-hook]: modules/08d-join-cardinality.md#filtered-postgresql-shadow

**2026-12-28 UTC · Filtered overlap closed.** The owner reopened
one local [file 28 comparison][compact]. With the date inputs
fixed, PostgreSQL exposed catalog sales at 48 pairs and neither
sales scan at 12. Can a bounded filter plus exact verification
recover that count without retaining both frequency tables?
Stop at a match or a documented refusal. The check matched at
12 with a second pass over filtered returns. The planning stop
remains in force. No hook change or runtime qualification.

[compact]: modules/08d-join-cardinality.md#filtered-key-replay

**2026-12-28 UTC · Planning stop.** The owner closed experiments
at #743. Retain the replay in test support. Before any restart,
name the consumer and the specific decision it will change. Show
why the proposed evidence can change that decision and define the
exit before writing code. A prior experiment supplies no authority
to extend the track. The owner must name the restart.

**2026-12-28 UTC · Managed refresh shadow.** The owner authorized
one local [managed comparison][refresh] after #737. Can a change in
the staged overlay preserve the published contribution and change
only the affected segments? Compare the resulting joint frequencies
with a recount. Check refusals and a deterministic work comparison
on the same inputs. End there, including on a documented refusal.
No live collection, serving integration, scheduler, grouped work
or external engine restart. R1 and R2 gates are unchanged.

[refresh]: modules/06o-portable-advice.md#managed-refresh-shadow


**2026-12-27 · One bounded PostgreSQL observation.** Can the
[gate 2 hook][g2] report complete two-column equality counts
without changing the plan or adding reads during planning?
The owner retained the default-off superuser diagnostic in R1 on
stock 19 and in the fork. Stock 17 and 18 lack the hook.
The scalar control in #735 tests delivery. The SF10 q28 plan
controls in [08e][flip] motivate testing joint frequencies.

Closed after the local comparison and refusal controls in 08d.
The count reached the hook with the original plan intact.
A documented refusal also
ends the investigation. A wrong count or changed plan fails the
check. Neither outcome starts a new case. Further planner work,
grouped experiments and runtime qualification need fresh owner
approval. Keep serving estimates, production reuse and other
engines unchanged.

The [range model][acq] in #733 and [snapshot test][delta] in #734
are closed. Neither established a live saving.

[g2]: modules/08d-join-cardinality.md#gate-2-shadow
[flip]: modules/08e-iceberg-join-tiles.md
[delta]: modules/08d-join-cardinality.md#changed-sales-snapshots
[acq]: modules/08d-join-cardinality.md#bounded-acquisition-and-refresh

**2026-12-27 · Owner decision.** Of the [06f projections](modules/06f-portable-planning.md#filtered-references-to-a-grouped-producer),
only the producer group count feeds the hash-versus-sort assessment.
The later membership and overlap diagnostics never affected that choice.
**Extend a diagnostic only after showing that it changes the decision
it serves.** The owner closed the grouped experiment at #724.

**2026-12-27 · Offline gate 1 closed.** The final [q28 check][sparse]
counted 12 filtered pairs by both methods. The full summaries kept
nearly one entry per complete row. Keep the
[grouped fixtures](modules/06o-grouped-controls.md) for replay only.
With no second consumer, #729 moved the grouped key arithmetic
to PostgreSQL replay tests. The [scan experiment][scan] and
[offline join work][offline] are closed. The timed sweep and
spec 19 selector remain frozen. Release criteria are unchanged.

[sparse]: modules/08d-join-cardinality.md#sf10-q28-filtered-overlap
[scan]: modules/06o-portable-advice.md
[offline]: modules/08d-join-cardinality.md#implementation-gates

**2026-12-27 · Scan evidence.** The revised scope follows
[06o](modules/06o-portable-advice.md) in three steps. Archive the Q4
diagnostic, add one read-only evidence type under 06l and 08d, then
test PostgreSQL consumption in shadow mode. Keep Python and ProximaDB
adapter changes frozen until separately resumed and pinned. The
existing aggregation experiment remains independent. No serving
selector, distribution, release gate or default changes.

**2026-12-26 · Scoped restart.** The owner resumed
[06f](modules/06f-portable-planning.md#grouped-aggregation-shadow-assessment)
and [spec 19](19-query-shape-taxonomy-and-cost-model.md#shadow-aggregation-decision)
only for an offline, shadow-only aggregation decision. The working split
is a portable assessment plus host evidence from controlled experiments.
Serving plans, telemetry capture, defaults and other frozen work stay
unchanged.

**2026-12-28 · Reader platform design.** Follow the
[attachment decision][a12] and [delivery tracker][rt12] when
embedded work resumes. First name the consumer and pin, then qualify
the Reader build and binding for each supported route. Keep macOS
object reads independent of directory support. This opens no
implementation track and adds no R1, R2 or PostgreSQL batch
aggregate prerequisite.

[rt12]: modules/06e-lake-io-transition.md#reader-delivery-tracker
[a12]: modules/06h-lake-io-frame.md#reader-attachments-and-arrow-delivery

**2026-12-30 · Isolated cache ownership.** The
[Reader experiment](modules/21c-range-payloads.md#isolated-ram-ownership)
exercises the multi-extent oracle, independent grants and exact matches.
Continue [C2 qualification](modules/06o-portable-advice.md#order-of-work-and-stop-conditions)
before PostgreSQL shadow work. [C2d](modules/21d-payload-tests.md#host-table-replay)
replays a checkpoint through the host table after a simulated restart.
[C2e](modules/21c-range-payloads.md#admission-through-host-records)
checks host records during admission and synthetic receiver handoff.
Concurrent recovery, trusted authority, aggregate capacity, privacy
and separate approval still gate adoption.

**2026-12-30 · Scoped cache accounting.** [C2a](modules/21c-range-payloads.md#c2a--pricing-a-scoped-fill)
uses the existing Reader owner and independent scope boundaries.
Follow the [dependency order](modules/06o-portable-advice.md#order-of-work-and-stop-conditions)
before changing backing lifetimes. This leaves the sharing proposal,
elastic sizing and adapter rollout gated.

**2026-12-30 · Cache design only.** *(Superseded 2026-12-30 for
partitioned range accounting only. C2a fixes a charge overflow and
removes duplicate arithmetic without enabling sharing.)* Follow the
[range payload ledger](modules/06o-portable-advice.md#shared-range-payloads)
from an offline model to owner qualification and PostgreSQL shadow
checks. A RAM decision does not authorize disk sharing or a change to
first-read validation. This work leaves Reader Groups 3–5, deferred
Group 2 measurements, matched workload receipts, whole-wheel and
native SQL gates, and the separate q1 cancellation unchanged.

**2026-12-28 · Owner restart of Reader Groups 3–5.** Resume
[Reader B][rt12] to prove that the same Reader can enforce scan
identity and retention limits across hosts. Start with shared
contract vectors. Require the ports and host checks in the
[delivery order][groups12] before extraction. Preserve Group 2
baselines before refactoring. This changes no release gate.

[groups12]: modules/06h-lake-io-frame.md#revised-delivery-order

Outside the named restarts, no new work starts on the items marked
Frozen above, or on these tracks:

- the Reader distribution ([06e](modules/06e-lake-io-transition.md)), with the
  embedded reader hosts for Python and ProximaDB
  ([02d](modules/02d-embedded-published-reader.md)) and portable planning
  ([06f](modules/06f-portable-planning.md));
- new file encodings ([02f](modules/02f-file-reader-dispatch.md));
- elastic warehouse execution ([06j](modules/06j-elastic-warehouse-execution.md));
- Arrow DataFrames ([06g](modules/06g-arrow-transforms.md),
  [06h](modules/06h-lake-io-frame.md));
- the telemetry-backed plan selector of
  [spec 19](19-query-shape-taxonomy-and-cost-model.md);
- the [BI marketplace](modules/09a-bi-marketplace.md).

Pull requests open on these tracks on 2026-12-22 land under their own gates,
and measurements already owed are taken. So do the remaining pull
requests of the first wave of the Reader crate plan the owner approved that
day, whether they were open yet or not. What remained of that wave was a
closed list, and all of it has landed: the
ScanUnit v1 record and its checks (#578), memory admission (the
[admission port](modules/06h-lake-io-frame.md#admission-port), without a
Reader that uses it), a tidying of the Parquet, publication and managed
visibility modules that changes no behaviour, test evidence for finite work,
and a closing documentation change that records where the plan restarts.
Until the Reader restart above, the rest of the plan in
[06h](modules/06h-lake-io-frame.md#group-5-preparation-ports-and-module-order-2026-12-22)
was frozen, in particular the lease and credit ports among its
[internal ports](modules/06h-lake-io-frame.md#internal-ports) (`RangeLease`,
`CreditOwner`), and steps 3 and 4 of its
[order of work](modules/06h-lake-io-frame.md#order-of-work): a Reader that
executes ScanUnits, hosts that use the admission port, and the move of the
files to `anvai-io-reader`. This also applied to
[06e](modules/06e-lake-io-transition.md), whose step B Groups 3 to 5 of
06h refine. The owner allowed four exceptions by 2026-12-25, none of them a
restart of the track:
[preparing changes](modules/06h-lake-io-frame.md#where-the-work-stopped-2026-12-22)
that cut the Reader's links to the C interface and to the scan helpers, that
moved the helpers' converted columns out of the Reader, and that moved the
read half of the catalog client into it.
A frozen track restarts only when
the owner names it; the R2 gate passing is the occasion to ask.

[Scan helpers](modules/06m-scan-helpers.md) are not frozen: what has landed
stays, the comparison the roadmap above already asks for is taken, and
further helper work comes after R2.

The paragraphs above this section that direct those tracks, and the sentence
above that "work can proceed concurrently once its prerequisites hold",
describe what each track does when it runs. From 2026-12-22 the trains and
this list decide whether it runs. A track that this document directs, that
neither a train nor this list names and that this section places nowhere
else starts only when the owner names it.

### The bounded performance gate

A performance claim rests on results that equal native PostgreSQL tables over
the same pinned data ([result reference](modules/08c-tpcds-hotspots.md#returned-values-and-performance-qualification)).
DuckDB timings are a comparison and not a gate. The R1 gate asks for
correctness on all 99 queries. Beyond it there is a target that gates no
train: for each query that scans and aggregates one table, the ratio of this
extension's warm elapsed time to DuckDB's on the same pinned data and
hardware. The way to reach it is to aggregate decoded batches in the
PostgreSQL adapter, starting with `count` and checked integer `sum` as
[spec 16](16-release-reassessment-and-scale.md#execution-design-for-the-next-milestone)
proposes. Keep this independent of query identity. The
[module brief](modules/06q-postgres-batch-aggregates.md) sets out the
design and the profiles required before code. Set the target ratio
from the first pinned measurement after batch aggregation lands.

## Cache delivery forecast

**2027-01-01 planning baseline at [#948](https://github.com/anvai-labs/pgdatalake/pull/948).**
Use the [delivery tracker](modules/06o-portable-advice.md#cache-delivery-tracker)
for current gates and the [evidence log](PROGRESS.md#isolated-range-lifetimes)
for subsequent results. The estimates below assume one coordinated team,
parallel work on separate components and one review of the combined change.
They measure working time along the longest dependency chain. Parallel
rows overlap. Approval waits, machine reservations, CI queues and redesign
after a failed gate are excluded. Re-estimate at each gate.

```text
 C0 scope -> C1 model -> C2 Reader, offline
                          |
                 C2ac fixed budgets
                   +-- C2ad prefix, retry and spill --+
                   +-- C2ad exact grants and GETs ----+
                                                      |
                           handoff, queues and enrollment
                                         |
                           C2ae private controls + synthetic pairs
                                         |
                         owner approval + quiet reservation
                                         |
                         C2ae privacy study -> C2 exit audit
                                                | pass + shadow approval
                                                v
 C3 PostgreSQL shadow       trusted scope and protocol
                             +-- adapters and visibility ---+
                             +-- owner loss and recovery ---+--> stock + fork
                             +-- settings and rollback -----+         |
                                                                     v
 C4 RAM decision     privacy + provider costs + operations --> go / no-go
```

| Work and dependency | Estimated working time | Evidence needed to advance |
|---|---:|---|
| C2 from the baseline | 1–2 days | [Reader checks](modules/21d-payload-tests.md#remaining-cache-checks) and a decision on A9 |
| C2ac after C2ab | 1–2 h | Fund both tables, bound slots, separate eviction rights |
| C2ad after C2ac | 1–3 h | Compare both paths during pressure and after release. Check remaining recovery risks before timing |
| C2ae after owner approval | 2–5 h | Predeclare tolerances and controls, reserve quiet time, report uncertainty. Stop on inconclusive results |
| C2 exit after C2ae | 1–2 h | Reconcile A1–A9 and R1–R6 with the evidence. Identify every host-only check |
| C3 after C2 and owner approval | 4–8 days | Shadow only. Preserve behavior with observation disabled |
| Host boundary first | 1–2 days | Authenticate registration, bind scope and revision, reject stale or unsupported peers safely |
| FDW and managed paths | 1–2 days | Compare each opener, excluded paths and private fallback |
| Visibility alongside adapters | 1–2 days | Snapshot, role, mapping, portal, cursor and RLS controls |
| Owner lifecycle | 1–3 days | Shared memory, takeover, cancellation, lost receipts and draining |
| Operator controls | 1–2 days | Install, limits, reload, status privileges and rollback |
| Integration after the parallel checks | 1–2 days | Repeat host gates on stock and fork builds |
| C4 after C3 | 2–5 days | Review privacy and revocation, measure memory and CPU net of proof costs, compare provider requests, verify observability and rollback. Record the owner's RAM decision |

**2027-01-02 UTC checkpoint.** [#949](https://github.com/anvai-labs/pgdatalake/pull/949)
covered fixed allowances and both admission paths. The
[follow-up controls](modules/21d-payload-tests.md#domain-interruptions-and-queue-progress)
exercise interruptions without timing. The [C2ae preflight](modules/21d-payload-tests.md#a9-independent-reader-controls)
adds independent demand, denial and status checks. After
[#964](https://github.com/anvai-labs/pgdatalake/pull/964) a
[synthetic check](modules/21d-payload-tests.md#a9-bounded-regression-proposal)
exercises the order and scoring of a bounded comparison. The
[exit inventory](modules/06o-portable-advice.md#c2-exit-checks) now
separates the remaining evidence by ID. Both leave the
[measurement decision](modules/21d-payload-tests.md#c2ae-decision-before-measurement)
open. The remaining C2 estimates
sum to **3–7 working hours** for a qualifying study and exit audit
once the design, bounds and quiet window are approved. This assumes
conclusive results and excludes new engineering if a control fails.
Live takeover and scheduler qualification remain C3 work.

The baseline spans **7–15 working days through the RAM decision**.
There is no serving date. A positive decision still needs explicit
authorization for a trial. Keep these independent estimates outside
that total.

| Deferred work | Planning range | Separate entry condition |
|---|---:|---|
| Embedded Rust | 1–2 days | Pin the shared API and test adoption in the consumer |
| Python | 1–3 days | Separate restart, consumer pin and parity checks |
| ProximaDB | 2–4 days | Separate restart, consumer pin and parity checks |
| Disk | 3–7 days | C4 and separate R7–R8 spill and recovery qualification |
| First-transfer reduction | 3–7 days | Separate design, authenticated H5 witness and provider review. RAM equality alone preserves independent cold GETs |

## Milestone status

The pre-release extension versions became one version, 0.1, on 2026-12-17 (#418).
The tables were read on 2026-12-18. The four entries below
marked with a reference to the December 27 check were revisited
on that date. Other entries keep their own evidence dates.

Each milestone below keeps its scope and its gate. The table under it gives
every item one of three states, as the records support it:

- **Landed.** A pull request or receipt in the table records the item.
- **Partial.** Part of the item has landed, and the table names what has not.
- **Open.** No record was found that the item has landed. It stays planned.

A state may be narrowed by the words after it, as in "Landed for reads": the
item has landed to that extent and no further.

The states rest on the [2026-11-27 audit](20-foundation-audit.md#milestones-and-specification-conformance),
the pull requests merged into `lakehouse-dev` since it, and each work stream's
own record in the [progress tracker](PROGRESS.md). A gate passes only on the
evidence it names: a landed item is not a passed gate. "No record was found"
is a statement about those sources.

## M0 — Repo & build foundation (days) — DONE 2026-11-19, tag `milestone/m0`
- [x] `main` as fork base (upstream `master` at fork creation `61f6021b110`,
      merge-synced with upstream per RULES §1 amendment)
- [x] Branch `lakehouse-dev` for integration work
- [x] Rust workspace `src/backend/access/lakehouse/core/` with empty `pgdatalake-core`
      crate, `cbindgen` header generation, meson feature `-Ddatalake=auto`
- [x] CI: build PG with feature on (ubuntu, cargo toolchain pinned), S3-compatible fixture (SeaweedFS, see doc 10) +
      Lakekeeper docker-compose fixture
- **Gate**: `meson setup build -Ddatalake=enabled -Dcassert=true && ninja && meson test --suite
  regress` green on CI (meson-only tree: autoconf `make check` cannot coexist
  with meson in the same checkout, and the upstream `parallel_schedule` suite
  runs unchanged under `meson test`); `SELECT lakehouse.version()`
  returns from a stub catalog module.

| Item | State | Record |
|---|---|---|
| Install and upgrade receipts | Landed | [December 27 check][m01] |
| Signed release provenance | Partial | [December 27 check][m01] |

## M1 — Read path, external tables
- REST catalog client (config/loadTable, OAuth2 + token refresh, SigV4)
- Metadata model v2+v3 (schema, snapshots, manifests, partition specs)
- MinIO/S3 file IO (read only), range GETs, footer parsing
- `lakehouse_fdw`: `CREATE FOREIGN TABLE`, projection + basic qual pushdown
  (partition & metrics pruning), parallel scans, batch→slot conversion
- Type matrix read-side (doc 05) incl. v2 eq/pos delete application
- **Gate**: conformance suite read-half green on the S3 fixture + REST; Trino-written table
  queryable; TPC-DS subset (q1–q10) runs against a 10GB fixture-S3 table with EXPLAIN
  showing file/row-group pruning.

| Item | State | Record |
|---|---|---|
| REST catalog and request signing | Partial | [December 27 check][m01] |
| Metadata model, v2 and v3 | Landed for reads | Pinned v2 and v3 read through one scoped Rust interface (#131); managed v3 anchor reads (#137); deletion vectors across evolved specs (#251); v3 reads across identity partition evolution (#253). |
| MinIO/S3 file IO (read only), range GETs, footer parsing | Landed | The core builds the S3, HTTP and local filesystem transports ([workspace manifest](../../src/backend/access/lakehouse/core/pgdatalake-core/Cargo.toml)). Range receipts: bounded conditional ranges (#110), bounded prefetch (#169), coalesced reads (#114), ranges shared across workers and embedded scans (#314). |
| `lakehouse_fdw`: `CREATE FOREIGN TABLE`, projection and qual pushdown, parallel scans, batch to slot conversion | Landed | Projection (#106), cardinality and manifest page estimates (#111), parallel scans from the leader's plan (#172), bound integer predicate pruning (#307). `IMPORT FOREIGN SCHEMA` is implemented in [fdw.c](../../src/backend/access/lakehouse/fdw.c). |
| Type matrix, read side, with v2 equality and position deletes | Partial | Stock CI compares with Trino through position deletes and schema-only restore; fork and Rust fixtures cover more combinations, including v3 deletion-vector reads (audit). Delete keys bind to Parquet field IDs (#103), and equality deletes survive dropped columns (#298). Still missing: the supported delete and schema combinations at the release revision (audit). |
| **Gate** | Partial | [December 27 check][m01] |

### December 27 check on M0 and M1

**Install and upgrade.** The fork installs from 0.1 and updates
through 0.15 (#731). CI checks the installed chain under a
nondefault table access method (#422). The 1.48 to 0.1 bridge
remains. Older fork versions have no direct path in this build.
Stock uses 0.1-fdw with its own bridge from 1.5-fdw (#418).
The stock package and quickstart cover PostgreSQL 17, 18 and 19
(#711). See the [upgrade record][upgrades].

**Signed provenance.** The [package workflow][package] in #725
can sign and verify the tarball, source archive and checksums
for each major on an explicit manual request. A signing run
leaves a permanent public transparency log entry. A pull request
run does not sign. Workflow support alone does not establish
signed release artifacts or a published image.

**REST catalog.** Configuration and table loads (#99, #421)
and [OAuth token refresh][auth] have separate evidence from
[SigV4][profiles]. The signer (#627) reaches foreign reads
and schema import through server and mapping options (#659).
A fixture checks those requests. Managed tables refuse a
signing server. A live AWS receipt belongs to R1.1 (#722).

**M1 gate.** The [stock PostgreSQL 19 repeat][repeat] in #700
covers 99 query numbers in 103 SF10 statements. Of these, 102
matched unchanged native SQL, including the reruns of files 33
and 85. File 1 reached the native time cap. An equivalent rewrite
matched. Whether that satisfies R1 remains an owner decision in
the receipt. *(Superseded 2026-12-29 for the decision being open: on 28
December the owner decided that the equivalent query counts for file
1.)* *(2026-12-31: the result is from 2026-12-27; see
[before the final 0.1.0 tag](#before-the-final-010-tag).)*
The older [performance pairs][perf] answer a different question.
Hosted isolation and external TLS are operator work outside R1. The
[release trains](#release-trains) still require the other stock checks
and release artifacts.

[m01]: #december-27-check-on-m0-and-m1
[upgrades]: PROGRESS.md#publication-safety-and-extension-packaging
[package]: ../../src/backend/access/lakehouse/stock/README.md
[auth]: 04-storage.md#7-transport-policy-2026-11-20-13-review-blocker-6
[profiles]: modules/09-cloud-profiles.md
[repeat]: modules/fixtures/stock-results-sf10.md#repeat-on-2026-12-27
[perf]: PROGRESS.md#sf10-performance-qualification

## M2 — Managed tables, writes
- `lakehouse` TableAM: CREATE/ALTER/DROP; the access method is registered by
  the extension, and RULES §3 lists the core patches *(2026-12-17: this said
  "`pg_am` bootstrap row + allowlist patches". No bootstrap row is in the
  tree; spec 02 records how the access method is registered.)*
- Write path: batch accumulator, Parquet writer, snapshot commit protocol with
  requirements + retry (doc 07 §2), overlay for own-writes visibility
- INSERT, UPDATE (COW), DELETE (COW), TRUNCATE, MERGE
  *(2026-12-08: at a v3 anchor one DELETE is captured locally in WAL behind a
  superuser setting, and its publication is open — spec 18)*
- Managed type matrix incl. NOT NULL, defaults, schema evolution (add/rename/drop)
  *(2026-12-08: a managed table's column layout is fixed once it has an
  identity or any segment — `ADD` and `RENAME COLUMN` are refused there, and
  `DROP COLUMN` while unpublished rows exist — spec 22, #199)*
- **Gate**: PyIceberg reads our managed table (all types + partition transforms);
  round-trip write→read→update→read green; crash-point fuzz suite (doc 10 §4)
  shows zero partial-visibility violations.

| Item | State | Record |
|---|---|---|
| `lakehouse` TableAM: `CREATE`, `ALTER`, `DROP` | Landed | `lakehouse.lakehouse_tableam_handler` is defined by the extension script. `DROP TABLE` takes its legacy ledger rows (#214). |
| Write path: batch accumulator, Parquet writer, commit protocol with retry, own-writes overlay | Landed for staged append | Staged reads as published base plus unpublished delta under one snapshot (#164); `lakehouse.commit_retries` bounds every append commit (#229), except to a managed table with a published base, which is not retried (2026-12-26, [spec 15 §3.6](15-staged-writes-and-caching.md#36-update-delete-and-merge-on-a-staged-table-2026-12-26)); the writer's column-type check (#227); bounded staging for large appends (#239); the legacy publish's durable claim (#196; #150 is the issue that recorded the gap). |
| Managed writes and `MERGE` | Partial | [Write evidence][m24] |
| Managed type matrix, `NOT NULL`, defaults, schema evolution | Partial | A managed table's column layout is fixed once it has rows (#199). While a v3 tombstone is pending, the column changes that would change the capture source's schema are refused too (#219). Reads handle a file-absent optional column (#226) and an initial default (#273). The type matrix with partition transforms at the release revision has no receipt; the audit keeps write-mode qualifications specific to each path. |
| **Gate** | Partial | The audit found the core join qualified on the fixture: WAL-backed capture, exact send admission, one-shot dispatch and lookup-only recovery survive the reply-loss drill, and the fixture covers held RR and RC cases. Of the evidence the gate names, no record was found of PyIceberg reading a managed table *(2026-12-22: a fixture has PyIceberg read a staged append after its publication, [staged-publish-check.sh](../../src/test/lakehouse/fixtures/staged-publish-check.sh); three merges of 2026-11-21, #15, #17 and #26, record live runs of it before the audit; no CI job ran it and no later receipt was found; 2026-12-23: the `fork-tests` CI job runs it, and its worker guard, which never fired, is corrected)*, of the write, read, update and read round trip, or of the [doc 10 §4](10-testing.md#4-property-based--adversarial) crash-point suite. Still open per the audit: portal retention, the production scheduler, the provider credential lifecycle, backlog and restart objectives, promoted-primary recovery and user-facing receipts. |

## M3 — Semantics & cloud parity
- `lakehouse.mvcc` models, RR/SERIALIZABLE conflict semantics, journal two-phase
  commit for non-REST catalogs, mixed heap+iceberg transactions
- ADLS Gen2 + GCS IO paths, full auth chains (doc 09), Azurite + fake-gcs parity
- Time travel (`FOR TIMESTAMP/VERSION/TAG`), branches/tags, rollback
- Logical-replication decision implemented (v1: clear error) + doc finalization
- **Gate**: CI-matrix green on all four stores; isolation tests for commit races;
  nightly cloud run green against real S3/ADLS/GCS.

| Item | State | Record |
|---|---|---|
| `lakehouse.mvcc`, RR and `SERIALIZABLE` conflict semantics, two-phase commit for non-REST catalogs, mixed heap and Iceberg transactions | Partial | Exact pins, prepared-execution refresh and time-travel deparse exist, and local scan and publication cases qualify parts of the isolation contract (audit). The compatible-pin selector is qualified under three PostgreSQL snapshots (#80). Two-phase commit for non-REST catalogs: no record found. |
| ADLS Gen2 and GCS IO, full auth chains, Azurite and fake-gcs parity | Open | The core builds the S3, HTTP and local filesystem transports only ([workspace manifest](../../src/backend/access/lakehouse/core/pgdatalake-core/Cargo.toml)). The AWS Emulator is qualified in CI (#386). ADLS Gen2 and GCS remain proposed adapters ([04-storage](04-storage.md)). |
| Time travel (`FOR TIMESTAMP`, `VERSION`, `TAG`), branches, tags, rollback | Partial | Time-travel deparse and restore exist (audit). `lakehouse.write_to_branch` and `lakehouse.rollback` are designed in [02](02-sql-surface.md) and are not defined by the extension script. |
| Logical-replication decision implemented (v1: clear error), documentation finalised | Open | The decision is recorded in [07](07-transactions.md): a publication on an Iceberg table errors in v1. No implementation of that error was found in the lakehouse sources. |
| **Gate** | Open | The audit lists what is missing: the isolation, mixed-delete and evolution matrices; each production catalog; ADLS and GCS transports; one live governed row and column policy. The isolation suite that [10-testing §3](10-testing.md#3-postgresql-regression-suites) requires is not in the tree. |

## M4 — Maintenance & production hardening

[Sort-aware rewrite prerequisites and remaining work](TD-sort-aware-rewrite.md).
- Autovacuum integration, compaction (binpack+sort), expire_snapshots,
  remove_orphan_files, ANALYZE two-phase statistics
- `lakehouse.optimize` orchestrator (doc 08 §2.1, designed 2026-11-19):
  three modes — analyze (read-only stats: cardinality/skew/entropy/
  layout correlation per column), plan (dry run recommending tier,
  actions, partition transforms, zorder columns, estimated gains from
  measured data), exec (apply, observable outcomes) — with HBase-style
  minor (incremental binpack + delete application) and major (full
  re-layout) tiers; snapshot isolation + optimistic commit instead of
  table locks; auto mode off by default, policy-gated
- `pg_lakehouse` metadata views + table_health
- Glue catalog, Nessie native, REST profiles (Polaris/Unity/S3 Tables quirks)
- oss-fuzz metadata targets; perf gates (doc 10 §5) measured & passing
- **Gate**: 7-day soak with continuous mixed DML+maintenance on the S3 fixture — no
  invariant violations, compaction keeps small_files_pct < 30 under load; a
  major-tier `optimize` run on an intentionally de-optimized layout measurably
  restores pruning (files examined→tasks ratio ≥ 10×) and byte reduction.

| Item | State | Record |
|---|---|---|
| Compaction (binpack and sort), snapshot expiry, orphan-file removal, autovacuum integration, two-phase statistics | Partial | Pinned binpack replaces small files at a fenced snapshot (#308), as an explicit owner action, with receipts on the fork and the stock package. *(2027-01-01: #910 adds the [sorted rewrite](modules/08-sort-aware-rewrite.md#implemented-operator-slice) to the same function, with [a receipt](modules/fixtures/sort-rewrite-20261231.md). [Its train](#where-each-milestone-item-goes) is R2.)* Shared emission, marker isolation and the owner file inventory have local qualification (#304). [Record](PROGRESS.md#writer-and-maintenance). Snapshot expiry, orphan-file removal and repair remain separate milestones ([retention status](modules/retention.md)). ANALYZE samples across the whole table (#235), and dynamic planner statistics are the default (#238, #275, #415). Autovacuum integration: no record found. |
| `lakehouse.optimize` orchestrator with its analyze, plan and exec modes | Open | `lakehouse.rewrite_data_files` is defined by the extension script. `lakehouse.optimize` is designed in [08](08-maintenance.md) and is not. |
| Metadata views and table health | Partial | [SQL evidence][m24] |
| Glue catalog, native Nessie, REST profiles (Polaris, Unity, S3 Tables) | Open | Glue appears in local and emulated reader receipts (#343, #353), not as a qualified SQL catalog. The other profiles are proposals in the [provider matrix](modules/09b-catalog-integration-profiles.md). |
| oss-fuzz and performance gates | Partial | [SF10 evidence][m24] |
| **Gate** | Open | The seven-day soak, the `small_files_pct` bound under load and the major-tier `optimize` proof have no record. The audit also lists cancellation and memory accounting (an admission ledger landed since: #369, #377, #381), retention-aware expiry and compaction, telemetry attribution and ingest pressure, and the complete pinned comparison. |

### December 28 check on M2 and M4

**M2 writes.** Staged `INSERT`, opt-in foreign append (#223) and
transactional `TRUNCATE` (#167) have separate evidence. The direct
copy-on-write profile covers `UPDATE` and `DELETE`. For staged tables,
the [mutation fixture][mutations] in #679 compares a `MERGE` with
matched delete and update and unmatched insert against a heap.
[Spec 15](15-staged-writes-and-caching.md) §3.6 distinguishes
published rows from committed unpublished rows. Changing the latter
is refused with `55000`. The local v3 delete capture in #140 does
not establish publication. Deletion-vector mutations stay in R4.

**M4 views.** The fork's 0.1 script defines the `lakehouse.table_health`
function and the `lakehouse.publication_binding_descriptors` view.
The 0.5 to 0.6 update adds `lakehouse.publication_status` (#595).
The 0.6 to 0.7 update replaces its definition (#605). These views
do not complete the [metadata surface](02-sql-surface.md).

**M4 performance.** Keep the SF1 apparatus (#115). In the December 13
[SF10 archive][archive], 68 of 99 timed PostgreSQL and DuckDB pairs
matched on row count and digest. Those are historical timings.
The December 27 [stock PG19 check][repeat] compares results against
native PostgreSQL. See the [M1 record][m01] for the file 1 exception.
Neither closes the pinned performance gate. The oss-fuzz metadata
target remains unconfirmed.

[m24]: #december-28-check-on-m2-and-m4
[archive]: modules/fixtures/sf10-gap/README.md
[mutations]: ../../src/test/lakehouse/fixtures/staged-mutation-check.py

## M5 — The seamless layer (ongoing)
- Deletion vectors as managed write mode (merge-on-read), bloom-filtered DV
  reads *(v3 conformance slices V1–V5: specs/lakehouse/14-v3-conformance.md
  — V1 DV read and V2 fixture coverage landed; v2→v3 table migration rides slice V3 with the reader-first precondition)*
- `metadata_only` plans (count/min/max from Parquet stats), metadata cache tuning
- variant type read/write, `lakehouse.map`/`struct` domain types (doc 05 v2)
- Logical decoding from commit journal; `lakehouse.migrate_table` GA
- Upstream PR extraction of `[core-allowlist]` patches (the fork's exit strategy:
  everything that can move upstream, does)

| Item | State | Record |
|---|---|---|
| Deletion vectors as a managed write mode, bloom-filtered deletion-vector reads | Partial | Deletion-vector reads are qualified across evolved specs (#251), and v3 cut pruning at SF1 and SF10 (#259). One managed v3 `DELETE` is captured locally behind a superuser setting (#140); see M2. No record of deletion vectors as the managed write mode was found. |
| `metadata_only` plans (`count`, `min`, `max` from Parquet statistics), metadata cache tuning | Partial | A managed `count(*)` agrees with a scan of the table (#179) and costs nothing on the extension's schema (#197); the FDW's trivial `count(*)` keeps its path (#182). Table-wide manifest bounds (#234) feed the dynamic statistics (#238). Reader request reuse is [spec 23](23-reader-reuse.md) (#173 onward). `min` and `max` plans from statistics: *(2026-12-30)* an opt-in foreign path for integers, with `count(column)`, off by default ([06r](modules/06r-scan-predicates.md#aggregates-from-file-statistics)). |
| Variant type, `lakehouse.map` and `struct` domain types | Open | No record found. |
| Logical decoding from the commit journal; `lakehouse.migrate_table` GA | Open | No record found. `lakehouse.migrate_table` is not defined by the extension script. |
| Upstream extraction of the core-allowlist patches | Open | [RULES §3](RULES.md#3-core-allowlist-files-outside-the-lakehouse-directories) lists the changed PostgreSQL files, and `scripts/check_core_allowlist.py` keeps that list equal to the tree. |

## Out-of-roadmap backlog (documented, unprioritized)
- Hive/JDBC catalogs, Lake Formation credential vending, v1 table reads,
  envelope encryption (v3), `ALTER TABLE EXECUTE` syntax, zorder compaction,
  Spark-connect-style remote plan pushdown, foreign-data-wrapper write batching
  across servers, pg_dump of managed tables (metadata-only dumps), tiered
  storage (S3 + cache disk).

## Superseded

2026-12-28. Lift the December 22 hold on Reader Groups 3–5
to test the shared contracts and isolate the Reader. Keep the
separate holds on consumer changes, distribution and Frame.

2026-12-28. Narrow the planning stop for one file 28 comparison.
The two-input observer cannot test the multiway plan. The
comparison ended at the local evidence check.

2026-12-28. Allow one filtered observation because the two-column
refresh has no evidence for a separate filter column.

2026-12-28. Narrow the #743 stop for one offline check because the
complete filtered groups exceed the observer limit on both sides.

2026-12-28. Extend the stop after #740 by one test. A single
loaded segment cannot expose a delivery order error.

2026-12-28. Close the managed exception at #743 because no serving
consumer uses the comparison. Keep it with the tests. Update the
M2 and M4 evidence for staged mutations, both publication views
and the separate SF10 comparisons. No release gate changes.

2026-12-28. Allow the managed comparison after the foreign-only
observation closed. A foreign pin cannot test staged membership.

2026-12-27. Replace the open-ended observation in #735 with one
comparison. Scalar counts cannot establish joint overlap. Retain
the release and grouped holds after the bounded check.

2026-12-27. Refresh the four M0 and M1 entries on installation,
provenance, REST and results. The December 18 reading predates
the stock repeat, signing workflow and later extension upgrades.
Keep the original release gates.

2026-12-27. Narrow the gate 2 freeze after the local refresh
work. Observing existing counts can test the planner boundary
without changing the chosen plan. Release gates stay unchanged.

2026-12-27. Allow a bounded local test of changed snapshots
after #733. Recovering a missing count on unchanged inputs did
not establish whether reuse survives file changes.

2026-12-27. Allow one offline acquisition and refresh replay
after #730. The date and composite projections share a verified
inventory. This exception ends with the replay.

2026-12-27. The offline gate 1 restart ends at the bounded q28
comparison required by #728. Exact coverage resolved that edge.
The remaining economic and integration questions stay frozen.

2026-12-27. The independent aggregation experiment authorized on
26 December ends at #724. Additional overlap evidence could narrow join
bounds without changing the grouping choice. The restart left telemetry
capture unchanged and did not authorize #710’s test-only executor hook.

2026-12-27. The two pinned scan cases close the bounded shadow check.
Projection separated byte demand but left the date join errors.
The owner chose offline gate 1 next. Qualification stays separate.

2026-12-27. Narrow the same-day restart in #687. Scan evidence can
cross hosts. Join decisions depend on host plans, and new adapter
work needs separate consumer pins and owner direction.

2026-12-27. The aggregation-only restart of 2026-12-26 no longer
defines the entire planning scope. The owner requested common read
intelligence across native PostgreSQL, DataFusion and embedded hosts.
The earlier aggregation assessment retains its own offline boundary.

2026-12-18 · Milestones M1 to M4 carried estimates in weeks: two to four,
three to five, two to four and two to three. The audit carried a Gantt chart,
a PERT graph and completion ranges in working days that started on 2026-11-30.
This roadmap pointed at them for "current milestone status and estimates" and
said that "the current schedule states its staffing and access assumptions".
They were the November plan's illustrations and did not follow the merge
record: M1 was estimated at two to four weeks and is still partial. The
milestone status tables replace them with the state each record supports.

2026-12-18 · Status lived in three places: the dated notes inside the
milestone bullets, the audit's matrix and the progress tracker's pointers.
The table under each milestone is now the one status surface. The notes inside
the bullets stay as the record of what each bullet first said.

2026-12-22 · The milestones were also the order of work: cloud stores sat in
M3 and further catalogs in M4, behind managed writes, and a container image
and a quickstart were in no milestone. A review of fit for a single developer found that only M0 had
passed its gate while the items a first user needs depend only on M1. The
[release trains](#release-trains) now set the order. The milestones keep
their scope, gates and status tables. One performance gate of
[spec 10 §5](10-testing.md#5-performance-gates-block-release) was a
scan-throughput ratio to DuckDB; the bounded gate replaces it with results
equal to native PostgreSQL tables and treats DuckDB timings as a comparison.
The other five metrics of that section are unchanged.

2026-12-24 · The R1 gate asked for one AWS S3 and Glue Iceberg REST receipt
from a CI job in an account the owner supplies. The owner chose to ship R1
without it instead of waiting for an account. R1's release notes say that AWS
is not qualified, and the receipt gates no train until the owner names one.
The nightly run on real S3 of the M3 gate used the same job and waits with it.

2026-12-24 · The R2 gate bounded the sampled age of the oldest unpublished
commit, which includes the time its publication takes. The scheduler decides
when a publication starts and not how long it runs. The owner
moved the bound to a commit's age when its publication starts and asked for
the duration to be reported beside it. The drill still judges the earlier,
stricter measure.

2026-12-27 · "The drill does not record when a publication starts and does
not report that duration yet" stopped holding on 2026-12-25 (#651): since then
the drill records the start of each publishing transaction and reports each
publication's duration. Since 2026-12-27 it also reports a summary of commits'
ages at that start. Its verdict is unchanged.

2026-12-27 · The R2 gate held "Snapshot expiry and orphan-file removal each
have a dry run and a verified execution". Neither removal exists. Both need
step 4 of [retention](modules/retention.md#delivery-order), which changes the
commit path of every writer; steps 5 and 6 are the removals themselves. The
owner moved that sentence out of the R2 gate to a train of its own after R2,
R2b. R2 keeps the read-only orphan candidate report, which is steps 1 and 2.
The train diagram said "M4 binpack, expiry, orphan removal, table
health" for what R2 takes from M4; it now says "M4 binpack, orphan report,
table health" and shows R2b. Whether R3 and R4, whose rows name R2's
retention and maintenance, wait for R2b is not decided.

2026-12-27 · The R2 gate owed a load drill on a managed table under bound
capture. The worker does not publish such a table, so the drill has nothing
to measure there. The owner moved that drill out of the R2 gate until the
bound path has a scheduler.

2026-12-27 · "Its verdict is unchanged" and "The drill still judges the
earlier, stricter measure" stopped holding: by the owner's decision the
drill's verdict judges a commit's age when its publication starts, and the
two earlier measures are reported and decide nothing. The four receipts of
2026-12-23 were judged by the earlier measures and are unchanged.

2026-12-27 · The R2 gate holds "A 24-hour mixed append, publish and
maintenance run ends with no invariant violation". With expiry and removal
out of that gate, maintenance in that run means the binpack rewrite only. By
the owner's decision the run starts on the owner's word, after a one-hour
trial has been shown. No such run has been made. *(Superseded 2026-12-30:
one has, on the stock managed package, and it fails two of its eight judged
verdicts; see the entry of that date below.)*

2026-12-27 · "the run starts on the owner's word, after a one-hour trial has
been shown" was acted on: the trial ran for one hour that day on the fork's
build with assertions (`279a034c1c1`, extension 0.15), against the emulator
stack, with two tables, each written at 2.5 rows a second, a delay of 60 s
and a rewrite of each table every 15 minutes. Its receipt is not in the
tree, and neither is the script that made it. The script's verdict was a
pass. It reported, and did not judge, that a rewrite took 0.17 s on a table
of 9 snapshots and 0.48 s on the same table at 57, the four rewrites of that
table rising with the snapshot count; the current snapshot carried one
manifest for each snapshot at the end (64 and 63). One run, one build: this
is not a measurement of the stock package and sets no limit. The owner
decided two things on it. The 24-hour run of the R2 gate is made once, on
the stock managed package, and not on the fork's build first. The R2 gate
gains an item, "The number of manifests a table's current snapshot carries
stays within a stated limit under append and rewrite", whose work follows
the stock managed package. The limit is not chosen, and nothing merges
manifests today. *(Superseded 2026-12-28: #753 merges manifests, and the owner
chose the limit, the defaults of Iceberg's writer, as the gate cell now says.)*

2026-12-27 · "The run on a quiet machine is still owed", "No receipt under
the new verdict exists yet" and "no receipt holds the new field yet" stopped
holding, and so did the note of
2026-12-23 as far as it says "The drill on a managed table under bound
capture, and a run on a quiet machine, are still owed" of the run on a quiet
machine: two receipts of 2026-12-27 were judged by the new verdict and pass,
at a delay of 60 s with a sleep of 30 s and at a delay of 5 s with a sleep
of 5 s. They were taken under a quiet reservation. A side log shows no
compiler, `cargo`, `ninja` or CI runner process in any of the 122 ten-second
samples of the two runs; it sees build processes and load only. The receipts
are from a `cassert` build of the fork (assertions on) against the emulator
stack. A first attempt of the same day, in which build processes from
outside the reservation show in at least 17 of 122 samples, was set aside
and repeated; its receipts are not in the tree. The drill on a table the
publisher schedules has receipts at both settings; whether receipts from the
fork's assertion build close that part of the R2 gate, or a run on another
build or on the stock package is owed, is the owner's decision and is not
made here. The rest of the R2 gate is as it was.

2026-12-27 · "The receipt gates no train; the owner names one when an
account exists" stopped holding, and so did "until the owner names one" in
"it belongs to no train until the owner names one", which the M3 gate row
says of the nightly run on real S3: the owner named a train for the receipt
that run waits with, and none for the run. The entry of 2026-12-24 above
holds the statement about the receipt in its own words, "the receipt gates
no train until the owner names one", and stays as a record of its date. The
owner decided that the run against AWS S3 and Glue is a named follow-up
release, R1.1. R1 does not wait for that run: it ships when the rest of its
gate is met, the release artifact included, on emulator and fixture
evidence, with release notes that state plainly that it was qualified on
emulators only. The other conditions of the R1 gate are unchanged, and the
decision meets none of them. R1.1 has a row of its own after R1, and its
gate is the receipt that left the R1 gate on 2026-12-24. No other train
waits for R1.1. What else R1.1 holds, and when an account exists, are not
decided; nor is whether the nightly run on real S3 is part of R1.1. The
train diagram now shows R1.1 after R1 ("R1 --> R1_1").

2026-12-27 · "Whether these receipts close this part of the gate, or a run on
another build or on the stock package is owed, is the owner's decision and is
not made here" stopped holding, and so did "whether receipts from the
fork's assertion build close that part of the R2 gate, or a run on another
build or on the stock package is owed, is the owner's decision and is not
made here" in the entry of this date that opens with "The run on a quiet
machine is still owed". The owner decided that the load drill's part
of the R2 gate stays open until the drill has run on the stock managed
package, which is managed tables on stock PostgreSQL 19 and does not exist
yet. The receipts of 2026-12-27, from the fork's build with assertions,
stand as proof of the publisher's behaviour and do not close that part.

2026-12-27 · "whether R3 and R4 wait for R2b is not decided", "Whether R3
and R4 wait for this train is not decided" and, in the rows of R3 and R4,
"Whether this train waits for R2b is not decided" stopped holding, and so
did "Whether R3 and R4, whose rows name R2's retention and maintenance, wait
for R2b is not decided" in the entry of this date on R2b. The owner
decided that R3 does not wait for R2b and that R4 follows it. The reasons
given with the recommendation, which are reasons and not measurements: R3's
outbox only appends, so it needs no removal; R4 writes delete files, and
expiry must understand them before either is trusted. The decision orders
the trains; whether R4's code may start before R2b lands was not part of it
and is not decided. The train diagram drew R4 from R2 ("R2 --> R4"); it now
draws it from R2b. Whether R2 waits for the rest of retention step 3 is
still not decided.

2026-12-28 · "which is managed tables on stock PostgreSQL 19 and does not
exist yet" and "on the stock managed package, which does not exist yet"
stopped holding. Since #745 the stock build on PostgreSQL 19 installs two
extensions from one library: `lakehouse`, the reader, and
`lakehouse_managed`, which adds managed tables; the builds for 17 and 18
install the reader alone ([module 06n](modules/06n-pg-compat.md)). What has
not happened: the load drill and the 24-hour run of the R2 gate have not
been made on that build, and no release holds it. *(Superseded 2026-12-29
for the load drill: it has been made on that build, six times, and every
run was within the bound; see the R2 gate cell.)* *(Superseded 2026-12-30
for the 24-hour run: it has been made on that build, and it fails two of
its eight judged verdicts; see the R2 gate cell.)* Module 06n states a
limit of it: a managed table does not survive `pg_upgrade` until
`attach_table` repairs it, and "It has to close before there is a package
for the next major version". Whether that gates a train is not decided.
The stock README lists what else differs on an unmodified server.

2026-12-28 · "today is in the fork package only, not in the stock one", in
the R2 gate cell on the read-only orphan candidate report, stopped holding
with #745 as well: `lakehouse_managed` installs the function
`lakehouse.orphan_candidates` on the stock build for PostgreSQL 19. A
database with the reader alone, on any major, does not have it, and the
report's fixture runs on the fork only.

2026-12-28 · The owner decided how managed tables are packaged
([module 06p](modules/06p-packaging-review.md)): PostgreSQL 19 is the
supported target; managed tables are a second extension beside the reader
on 19; the reader's builds for 17 and 18 are kept and labelled secondary.
The R1 row says "Install the extension on released PostgreSQL 17, 18 or
19"; its gate still asks for the stock fixtures on 17 and 18 and is not
changed by the label. Neither the stock README nor the release notes carry
the label yet. *(Superseded 2026-12-28 for the stock README, which carries the
label since #754; the release notes do not.)* *(Superseded 2026-12-29 for
the release notes too: they carry the label.)*

2026-12-28 · The entry of 2026-12-27 on the one-hour trial says "a rewrite
took 0.17 s on a table of 9 snapshots and 0.48 s on the same table at 57".
The first of those rewrites replaced 8 files and the later ones 16. With
16 files each, that table's rewrites took 0.306 s, 0.397 s and 0.48 s at
25, 41 and 57 snapshots. In the R2 gate cell, "Nothing merges manifests
today, so no limit is stated" joins two facts that do not follow from one
another: nothing merges manifests, and no limit has been chosen.

2026-12-28 · The owner decided that the equivalent query counts for file 1
of the stock PostgreSQL 19 repeat ([the M1 record][m01]): 102 of the 103
statements match a native run of the unchanged statement, and file 1's
evidence is its equivalent statement. The M1 gate's sentence that called
this an open decision, and the receipt's, are superseded.

2026-12-29 · The release notes carry the label: PostgreSQL 19 is the
supported target, and 17 and 18 are secondary, the reader alone, with
fixes but no new features. The entry of 2026-12-28 on packaging said they
had not.

2026-12-29 · Four corrections to the R2 gate cell's note of 2026-12-28 on
the manifest limit. Three are what #756 said it owed to that cell's next
change: a manifest the commit wrote itself stays; the receipt's two figures
are each of three tables, not of one table; and "is not started", in the
note it superseded, is marked. The fourth follows #758, which corrected
module 05d's limit to two for each 8 MB, less one; the cell had copied
05d's earlier "and one more".

2026-12-30 · The 24-hour mixed run was made on the stock managed package,
from 23:48 UTC on 28 December, and fails two of its eight judged verdicts:
the age at a publication's start, 177.8 s and 148.6 s against a bound of
90 s, and errors, 11 of 17,286 samples with a failed publish (40003). The
other six pass. The coordinating session's reading of the server's log,
which is not in the tree, places one failed publication at 21:08:29 UTC
with the catalog's commit outcome unknown; the highest one-minute load of
the run, 35.26, was measured in the same minute, in a sample that counted
11 build processes of another project. The reservation had been made as
one that needs no quiet. The receipt and its account are in
[module 04c](modules/04c-publication-scheduler.md#the-24-hour-run-of-28-and-29-december-2026-12-30).
Whether the gate is met, or another run is owed on a machine held alone,
is the owner's decision.
