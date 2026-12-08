# HANDOFF (DRAFT — for Codex adversarial review before design/implementation)

**Reader performance: same-shape three-arm results, the q35 re-scan regression, and proposed fix lanes**
Date: 2026-12-03 · Author: Claude (session a846362e) · Status: claims + design notes for comparison — NOTHING HERE IS IMPLEMENTED

Status on 2026-12-07: the in-statement reuse this handoff asked for (the
mechanism of P0) is implemented, and its two settings are on by default
(spec 23, slices 1 and 2; see §13). C5, the regression that P0 presumed, is
closed as false: spec 21 §1 attributes the q35 amplification to plan
placement. P0's fingerprint was receipted below 1.9K on later commits
before the reuse existed (#141's rewrite, §10); no measurement of whether
the reuse itself moves q35 is recorded (§13). Sections 0 to 12 are the
record of 2026-12-03 to 2026-12-06 and stand as written.

---

## 0. How to read this document

Every number below is reproducible from committed artifacts or timestamped logs
(paths given). Claims are numbered C1..C9 with confidence and a falsifier.
Design proposals P0..P3 are sketched at the altitude of design notes — the
purpose of this handoff is to compare them against your (Codex's) independent
read of the same evidence BEFORE either of us writes code.

## 1. Environment and provenance

| rig | role | binary | data path |
|---|---|---|---|
| aiserver1 (WSL2, `:5601`, `/tmp/lh-shape/data`) | lakehouse same-shape arm | `0c1c4157cfd` (lakehouse-dev + #128 #129 #131 #133 #134 #136), extversion 1.27 | ds3 Lakekeeper `192.168.1.89:8181` + ds3 Garage `:19000` over LAN |
| ds3 (`:5595`, `/home/vsingh/ds-data`) | lakehouse reference arm | build22 = `2773933c05a` content (sha `a8c4bde7…`), extversion 1.27 | same Lakekeeper/Garage, localhost |
| aiserver1 (`:5598`, `/home/vsingh/pg19-emul`) | PG19 + pg_duckdb 1.2.2 arm | vanilla PG19 + pg_duckdb (rebuilt against PG19 headers) | ds3 Garage parquet globs over LAN (zero-copy views) |
| aiserver1 (duckdb python) | standalone DuckDB arm | duckdb 1.4.x | same globs |

Methodology: serial (1 worker), SAMPLES=1, CAP=900s, digests =
`md5(repr(rows))` over psycopg2 values (identical driver/types across the
lakehouse and pg_duckdb arms). 33 queries = q1–q35 minus the two ds3 DNFs
(q14, q15). Artifacts: `/tmp/lh-shape/{auto,sweep-rerun}.log`,
`specs/lakehouse/modules/fixtures/ds3-growth-arms-receipts.json` (committed),
`/tmp/pgduck-sweep/pgduck-sweep33.json`, `/tmp/duck-sweep99.json`.

## 2. Same-shape three-arm result (headline)

| arm | total | median | green |
|---|---|---|---|
| DuckDB standalone | 11.2 s / 32q | 0.29 s | 33/33 |
| PG19 + pg_duckdb | 16.1 s / 32q | 0.40 s | 33/33 |
| pgdatalake (AUTO growth) | 1017 s / 31q | 28.5 s | 32/33 (q35 DNF@900; q18 transient, green on re-run) |

- pg_duckdb integration overhead vs standalone: **+44% total, median 1.36×** —
  the "cost of the Postgres slot" is modest.
- standalone↔pg_duckdb digests match **33/33**; lakehouse↔pg_duckdb match 17/33
  (remainder = ordering ties / type formatting; GETs and row counts pin the
  workload — not evidence of wrongness, but see C9 proposal for
  sort-normalized digests).
- lakehouse vs pg_duckdb: median **69.6×**, total 67×.

## 3. Auto-vs-off verification (same rig, paired, 32 queries)

- **Zero digest mismatches** — growth mode changes read geometry, never results.
- GETs: 60,968 → 29,749 (**−51.2% total, −53.5% median**); wall median −5.3%
  (single-sample; ds3's 3-sample paired suite remains the authority at −36.9%
  median wall).
- Wall translation is bimodal: big wins where GET latency dominates (q31
  −73%, q6 −46%); GET collapse with flat wall where decode/CPU dominates
  (q23 −87% GETs → −5% wall) — the next lever there is decode-side
  (#129-owned-batches direction), not more GET work.

## 4. Host-factor ledger (aiserver1 rerun vs ds3 AUTO, GET/byte-pinned)

Median factor 1.2×; bands:

| band | queries | signature | read |
|---|---|---|---|
| 2.3–3.4× | q34 q9 q32 q5 q10 q23 q21 q8 | 33–206 ms/GET here vs 5–20 ms/GET ds3, same GETs | per-GET pipeline cost amplified by WSL2 stack; reader single-flight |
| ~1× | q1 q2 q3 q6 q12 q27 | balanced | — |
| 0.7–0.9× | q7 q13 q17 q19 q20 q29 q30 q33 | ds3 slightly slower | ds3 CPU weaker |
| 0.1× | q4 q28 | ds3 was 477s/628s under 3-worker contention | **ds3 "join pathology" severity revised down 6–9× when serial** |
| 34× | q22 | ds3 denominator 1.4s (≈2.6 ms/GET — cache-warm outlier) | small-denominator noise |

Raw-throughput control: DuckDB pulls ALL of catalog_sales (1.44M rows, every
column) from ds3-Garage over this same LAN in **1.3 s (~85 MB/s)** — the
network path is NOT the constraint; our reader's effective rate on the 2–3×
band is 0.3–1.1 MB/s. Reader-side fetch concurrency is the gap.

## 5. THE q35 FINDING — suspected re-scan reuse regression (P0)

Query shape (TPC-DS q35): correlated scalar subquery
(`cs_ext_discount_amt > (select 1.3*avg(...) where cs_item_sk = i_item_sk)`)
under a **Join Filter as an uncorrelated-looking SubPlan** — PG does not
decorrelate it; the correlation applies post-scan (`Filter: (cs_item_sk =
item.i_item_sk)` in EXPLAIN), so each SubPlan execution is a full
catalog_sales pass.

Measured (drill, statement_timeout=2400s, growth=auto, this rig):

| | ds3 build22 (`2773933c05a`), re-verified live 2026-12-03 | `:5601` (`0c1c4157cfd`) |
|---|---|---|
| range GETs | **1,944** | **53,727** |
| range bytes | 150.5 MB | **4.2 GB** |
| HEADs | 111 | **3,042** |
| wall | ~77 s | **>2400 s (timeout at cap)** |

Key facts:
- Same EXPLAIN plan on both rigs (SubPlan under Join Filter).
- All 32 single-pass queries have **byte-identical GET fingerprints** across
  the two binaries — single-pass behavior is unchanged.
- Only the *repeated in-statement scan* diverges: the old lineage serves
  re-scans from cache (1,944 GETs ≈ one pass), the new lineage re-fetches
  every re-scan (4.2 GB ≈ ~38 full-table fetches in 2400 s).
- Per-GET cost is comparable on both rigs (25 vs 44 ms/GET) — the 40-minute
  DNF is ~entirely the 35× GET explosion, not the host.
- Suspect ordering: **#128** ("Share scoped Parquet task opening across
  PostgreSQL and native Rust callers") is the refactor sitting exactly on the
  repeated-open path; #129 (owned batches), #131 (scoped v2/v3 reader),
  #133/#136 are lower-probability but in range.

### Falsification ladder (cheap → expensive)
1. Build `2773933c05a` locally, run the q35 drill on a scratch instance —
   expect ~1.9K GETs. If it shows ~54K, the divergence is host/config, not
   binary → this section gets rewritten before any fix is designed.
2. Bisect forward: `081c17516ae` (#128) → `2773933c05a` (#129) →
   `f051e6ef977` (#131) → `0c1c4157cfd`. Each step: q35 GET fingerprint.
3. Whatever commit flips 1.9K → 54K: diff its reader/task-opening code against
   the per-statement reuse expectation and write the red unit test from the
   flip.

## 6. Secondary findings

- **q18 transient**: one RUN_FAIL `REST catalog HTTP error … /v1/conf`
  mid-sweep (connection to ds3-Lakekeeper); green on immediate re-run with
  matching digest. Proposal: single idempotent retry on catalog-config
  connection errors (P3).
- **q4/q28 contention revision**: serial-on-aiserver1 = 63s/72s vs ds3
  3-worker 477s/628s — the join-shape lane's DNF-adjacent severity is
  largely contention. Re-baseline that lane serially before investing.
- **API gap**: `lakehouse.read_profile_reset()` does not exist (profiler
   accumulators returned zeros mid-session; only `read_profile()` observed).
   The profiler needs a documented reset contract for paired measurement.
- **GUC registration**: `lakehouse.*` GUCs register at library load
  (per-backend); `SHOW` fails in a bare session — set via `PGOPTIONS`.
  Documented in memory; belongs in the ops doc.
- **PR #134 merged** (`2fb4716c470`): default_version now tracks the chain
  top (1.27) — the fresh-install schema is complete for the first time; 19
  fixture calibrations landed with it. No perf interaction with any number
  above (GET fingerprints pre/post identical).

## 7. Claims register

| # | claim | evidence | confidence | falsifier |
|---|---|---|---|---|
| C1 | pg_duckdb PG-integration overhead ≈ 1.36× median at SF1 | three-arm totals | high | none needed (measurement) |
| C2 | lakehouse same-shape gap ≈ 67× total, 69.6× median | three-arm totals | high | measurement |
| C3 | growth mode halves GETs with zero result drift | paired auto/off digests+GETs | high | any digest mismatch |
| C4 | reader fetch is single-flight; network path supports ~85 MB/s (DuckDB control) | 1.3 s full-table COPY control | high | demonstrate existing parallel fetch |
| C5 | **q35 GET explosion is binary-lineage-specific (suspected #128..#136 regression in in-statement re-scan reuse)** | §5 table + fingerprint parity on 32 queries | **medium — needs ladder step 1/2** | old binary locally also showing 54K |
| C6 | q4/q28 ds3 severity was contention-dominated | serial vs 3-worker walls | high | serial ds3 run contradicting |
| C7 | decode/CPU is the residual wall floor where GET cuts don't translate | §3 bimodality | medium | read_profile phase data (blocked on reset API) |
| C8 | correlated-SubPlan shapes are unhandled by the planner (no decorrelation) | q35 EXPLAIN on both rigs | high | — |
| C9 | cross-engine digest mismatches are ordering/type artifacts | row-count + GET parity on mismatched queries | medium | sort-normalized digest diff |

## 8. Proposed fix lanes (design notes for comparison — NOT designs)

**P0 — Regression: restore in-statement re-scan reuse.**
First the falsification ladder (§5), then whatever targeted fix the flip
points to (likely: per-statement/task cache retention across repeated opens
in the #128 shared-opening path, respecting the #100/#114 per-handle auth
boundary and cache-identity law). Success metric: q35 GET fingerprint back
to ~1.9K on the current head; red unit test pinning repeated-open reuse.

**P1 — Planner: correlated-SubPlan decorrelation (spec 19 §5 registry entry).**
Matcher: scalar SubLink under Join Filter/upper qual, single correlation var
`inner.k = outer.k`, aggregate inner body, no volatile functions. Rewrite to
per-key aggregate + LEFT JOIN (q4-pivot-style equivalence table required;
SUM-all-false→NULL and empty-group semantics are the sharp edges). Success:
q35 = one aggregate pass (~1.5K GETs) regardless of cache state — this also
future-proofs against cache-cold re-scans and likely touches the ds3 DNF
family (q14/15/76/89 — verify by EXPLAIN during design).

**P2 — Reader: bounded parallel range GETs + pooled connections.**
Extends C.1/C.2; `lakehouse.read_parallelism` GUC (default conservative);
issues already-coalesced windows in flight — no new read geometry, so digest
invariants carry. Target: close the 0.3–1.1 MB/s → 85 MB/s gap's reader half;
collapses the 2–3× host band and hardens cold-cache re-scans. Interaction to
design: parallelism × per-handle auth (#100) × growth windows (#127) —
per-handle worker pools, not global.

**P3 — Resilience/doctrine**: catalog-fetch single retry (q18 class);
sort-normalized digests in sweep99 (C9); spec 21 §14 host-factor table
(aiserver1 is a correctness/shape rig, not a bandwidth proxy); read-profile
reset API contract.

### Sequencing recommendation
P0 (hunt + fix) → re-baseline → P1 (planner, biggest semantic win) → P2
(reader concurrency) → P3 opportunistically. Rationale: P0 restores parity
with the reference lineage before anything new lands on top; P1 removes the
amplification class entirely; P2 then buys throughput on the clean baseline.

## 9. Questions for Codex (please answer in review)

1. Does the #128 shared task-opening design intentionally drop per-statement
   re-scan reuse, or is retained reuse an implicit invariant elsewhere
   (block cache? per-handle session cache) that #129/#131 moved?
2. Is there an existing unit/red test for repeated opens of the same file
   within one statement we can point the bisect at?
3. For P1: do you read the q35 inner aggregate as safely rewriteable given
   `i_item_sk` correlation (per-key GROUP BY + LEFT JOIN), and does the
   spec-19 matcher table have prior art for SubLink-under-JoinFilter?
4. For P2: where should the parallelism boundary live given #100's per-handle
   authorization (per-handle pool vs executor-side gather)?
5. Any disagreement with the C5 confidence level or the falsification ladder
   ordering?

---

## 10. Reconciliation update (2026-12-04, after #141/#143/#144/#146)

Status of the claims and lanes against what has since landed on lakehouse-dev:

| item | status |
|---|---|
| C5 (re-scan reuse regression) | **Practically resolved for q35 by #141** (decorrelation: 53,727 → 248 GETs, digest byte-stable, verified in the r3 sweep on `96335e9e7b0`). The underlying in-statement reuse question remains un-laddered — #143's reader-admission bounding changes the file-open landscape, so the §5 falsification ladder should be re-based on `38188a1718e` before anyone bisects the old range. |
| C8 (correlated-SubPlan unhandled) | **Partially resolved by #141** for the foreign-table re-scan family (q1/q6/q35 shapes). Remaining: the CTE-tuplestore variant (q85 DNF, q33) — matcher extension proposed in the PR-139 follow-up comment. |
| P1 (decorrelation) | Landed (#141) with the NULL-on-empty guard and numeric-shape restrictions. |
| P2 (parallel fetch) | #141 shipped `lakehouse.parallel_small_ranges` (default off, unevaluated here); #143 added `reader_admission.c` bounding + file-open benchmark fixture. The lane is being built — evaluation receipts still needed. |
| P3 (resilience) | #144 hardened catalog discovery and added full-sweep result validation. |

The r3 verification table and the suite-wide beneficiary scan live in the
PR-139 follow-up comment (issuecomment-7395044278). The r4 measurement run
(targets `38188a1718e`) checks whether #143/#146 moved GETs, bytes, or
elapsed on the 33-query same-shape suite; its table will be appended here
when complete.

### r4 results (2026-12-04, `38188a1718e` = #143/#144/#146 on top of r3's base)

33/33 green. **GETs, bytes, HEADs: byte-identical to r3 on every query; zero
digest drift; wall total +0.1%.** Two notable movements, both at pinned
geometry:

- **q35: 46.1s → 9.96s (−78%) at identical 248 GETs / 17.8 MB** — a
  compute-side win attributed to #146's runtime join pruning (fewer rows
  decoded per fetched byte). Cumulative q35 arc across this engagement:
  DNF@2400s (53,727 GETs) → 46.1s (248 GETs, #141 decorrelation) →
  9.96s (identical geometry, #146 pruning).
- Small-query wall variance widened (q26 0.8→13.1s, q33 3.0→17.2s,
  q31 22→55s, q22 32→58s) with identical geometry/digests — consistent
  with the run-to-run noise these queries have shown across all four
  runs (q27: 0.8→2.9→1.8→8.0→14.1s), but q27's monotonic creep warrants
  one 3-sample re-run before dismissing it as noise.

Conclusion: #143/#144/#146 are geometry- and correctness-neutral on the
33-query suite, with one attributable compute win (q35 via #146). No
falsification-ladder impact — §5's re-based ladder on `38188a1718e`
stands.

---

## 11. Reconciliation #2 (2026-12-04, dev @ 7a3a6ca31fd + parallel parity branch)

Environment: the /tmp/wt-relsize worktree was eaten by the tmp-cleaner
(all state was pushed; receipts under /tmp/lh-shape survived). Worktree
recreated at dev tip. The same-shape rig's postmaster (:5601) still runs
on deleted-but-open inodes — it must be STOPPED before any rebuild;
restarting requires reinstalling binaries from the new worktree first.

New on lakehouse-dev since r4:
- #157 shadow estimates for integer joins + full-pass reads (planner
  stats lane — directly relevant to open-queue item 5, the q14/15/72/92/
  94 join-bound DNF family)
- #158 ambiguous literal predicates kept local + STRICT > pruning fix —
  a pruning-semantics change: GET fingerprints on date-predicated queries
  may legitimately move at the next measurement run; digests must not
- #148 timestamptz UTC-zoned array writes (write path)

Parallel line (not ours, respect it): origin/feat/managed-fdw-parity
@ 82f2bbb5152 stacks spec 22 (managed-vs-FDW shape parity matrix) on our
r4 base — managed CustomScan pushdown (Slice 4), managed ANALYZE
(Slice 1), parity regress tests. Do not build conflicting planner work
without checking that branch.

Open-queue status after reconciliation:
1. q85/q33 CTE-tuplestore matcher extension — unchanged, still the top
   reader/planner item; Codex silent on PR #139.
2. Small-query creep re-sample (q26/27/31/33/22, SAMPLES=3) — pending;
   rig needs stop/rebuild/restart first (deleted binaries).
3. parallel_small_ranges paired on/off — pending, same rig constraint.
4. C5 ladder — unchanged, low priority.
5. DNF join family — now ALSO has #157's shadow estimates to evaluate:
   re-EXPLAIN q14/15 on 7a3a6ca31fd before investing further.
New: 6. r5 run on 7a3a6ca31fd checking #158's pruning change for GET
   movement on date-range queries (q35/q8/q21 class) — digest-invariant
   must hold.

---

## 12. Reconciliation #3 (2026-12-06, dev @ 3a96b89fa90)

Two-day delta while this rig was parked (a competing measurement from the
`anvai-pr139-reconcile` tree saturated shared ds3 and invalidated our first
full-suite attempt; conditions re-verified clean: competitor exited, ds3
back to ~1.5 ms responses):

- **spec 23 (`23-reader-reuse.md`) exists — slices 0–1 implemented** (#173
  measure reader requests before reuse, #176 statement-scoped observation
  sharing). This is the systematic answer to this handoff's C5/P0: the spec
  names the root cause ("every scan open is a full cold walk and nothing is
  reused, not even between two scans of the same table inside one SQL
  statement") and ladders the fix behind default-off GUCs. C5 status:
  **designed + partially landed**; our §5 falsification ladder is now
  subordinate to spec 23's slice plan.
- #167 spec-22 follow-ups, #171 upstream PG sync (catalog version likely
  bumped — rig re-init performed), #174/#175 portability/guard fixes.
- The competing measurement itself was Codex reconciling THIS handoff
  (PR #139) against the same commit — the protocol worked, just
  collision-prone on shared infra. Future runs: coordinate via the PR
  thread before launching same-commit measurements.

First full-suite attempt (invalidated at 24/103) still yielded one durable
lead: **q14 and q15 completed green (~97s/~93s) for the first time on any
rig** — likely #157 shadow join estimates. Re-verification pending in the
clean rerun.

---

## 13. Reconciliation #4 (2026-12-07, dev @ `6421a080c7`)

What has landed since reconciliation #3, and what the tree holds, against
this handoff's claims and lanes. Each statement is read from the tree at
`6421a080c7`, from the history behind it, or is the absence of a record in
it or on #139. The clauses that point at the note of 2026-12-07, and that
note itself, are read at `9bedccb757`. Nothing here was measured on a rig.
Paths are relative to `specs/lakehouse/`.

- **C5 is closed as false.** No record of the §5 ladder being run as a
  bisect is in the tree: a control answered what its first step asked.
  With date-first placement the newer binary reproduced the reference's
  1,944 range GETs, 150,516,417 bytes and 111 HEADs, while the inner scan
  ran 17 times and the block cache never hit (spec 21 §1, recorded with
  #141 on 2026-12-03; the method is in
  `19-query-shape-taxonomy-and-cost-model.md`). The control's figures have
  no receipt of their own in the tree. The reference arm's range GET and
  range byte counts are entry 35's `auto_range_gets` and `auto_range_bytes`
  in `modules/fixtures/ds3-growth-arms-receipts.json`; the 111 HEADs of
  that run are the `ds3-auto` row for q35 in
  `modules/fixtures/tpcds-hotspots/sweeps.csv`. The amplification follows
  plan placement, not a lost reuse. There was no in-statement reuse to
  lose: `StorageIo::open_inner` mints a fresh `scope_id` on every remote
  open, as it has since #100 (2026-11-30) restored the per-open scope that
  #55 (2026-11-22) introduced and #97 replaced for four days; that block
  is the same in both lineages the handoff compared.
  Spec 23 §1 calls the per-open design deliberate, since it is how spec
  21's I1 is enforced. The control therefore contradicts §5's reading of
  the reference lineage, that it served re-scans from cache, and with it
  the C5 entry in §7 and the C5 statuses of §10 and §12; the §11 queue's
  item 4 is closed by the same control.
- **P0's mechanism is implemented.** Spec 23 adds reuse that did not
  exist. #176: scans of one table inside one statement share one
  observation (spec 23 §4). #178: one storage handle per scan under that
  scope (§4). #177: a Parquet file opens at the length its manifest
  declares, with no HEAD (§5). #184: both settings on by default, by the
  owner's decision on §9's evidence. #189: `lakehouse.reuse_metadata =
  validate`, off by default; the `root` mode of §6 is planned and not
  implemented. Evidence in the tree: against both settings off, the
  defaults take a three-scan statement of one table from 27 requests to 8
  and a twelve-file scan from 54 to 42
  (`modules/fixtures/reader-reuse-defaults-paired.json`; emulator or fixture
  class, an in-process loopback origin at 10 ms per request). The defaults
  remove from the guarded q9 of spec 21 §3 only the HEAD of each open, 56
  of its 1,057 requests with window growth on
  (`modules/fixtures/parquet-window-receipt.json`; local runtime, SF10).
- **What is not measured.** q35 is receipted on later commits, with fewer
  requests than the reference. Two LAN sweeps that predate the reuse each
  measured 248 range GETs on q35: its sample in
  `modules/fixtures/tpcds-join-cardinality/lan-sweep.json`, taken at r4
  (`38188a1718e`), and the `lan-sweep-r3` row for q35 of
  `modules/fixtures/tpcds-hotspots/sweeps.csv`, the r3 that receipt's
  scope names (`96335e9e7b0`). #169's
  `modules/fixtures/parquet-group-policy-qualification.json` predates the
  defaults, shows its HEADs, and measured 253. Those meet P0's
  fingerprint (§8) by #141's rewrite (§10), not by reuse. No receipt of
  q35 on a commit that carries the defaults was in the tree at
  `6421a080c7` or on #139. One landed with #208 since; the note of
  2026-12-07 below says what it holds and what it does not. Spec 23 §9
  records that a paired run of the defaults on the SF10 data remains to be
  taken. Of P0's two success criteria, the unit test exists; whether the
  reuse itself moves q35 has not been measured.
- **§9's questions.** Question 1 is answered by spec 21 §1 and spec 23 §1
  together: #128 dropped nothing; the per-open design predates it and is
  deliberate. Question 2: there are now tests for a file reopened inside
  one statement, in the core's `ffi.rs`,
  `a_file_reopened_in_a_statement_reads_its_footer_from_the_block_cache` and
  `a_file_reopened_in_a_statement_reaches_the_provider_zero_times`; the
  second's commit message in #184 records a failing run. The reader-reuse
  smoke drill holds a three-scan statement to its request shape on the
  wire. Questions 3 and 4 are unchanged by this line; question 5 is moot,
  since C5 is closed as false and no record of the ladder being run is in
  the tree.
- **P2 (parallel fetch).** `lakehouse.parallel_small_ranges` exists and is
  off by default. #169 landed the bounded Parquet prefetch and
  continued-group policy with its receipts under `modules/fixtures/`:
  `parquet-gap-default.json`, `parquet-prefetch-default.json`,
  `parquet-group-policy-qualification.json` and
  `parquet-group-policy-sf10.json`. No receipt of a paired on/off
  evaluation of `parallel_small_ranges` was in the tree at `6421a080c7`.
  #208 landed one since; the note of 2026-12-07 below says what it covers.
- **P3 (resilience and doctrine).** `lakehouse.request_stats()` and
  `lakehouse.request_stats_reset()` exist (#173), beside
  `lakehouse.origin_stats()`. `lakehouse.read_profile_reset()`, the name
  §6 asks for, does not; the reset is the `true` argument of
  `lakehouse.read_profile(boolean)` (spec 21 §3), so §6's gap is one of
  naming, not of behavior. Why §6's accumulators returned zero on that rig
  is not recorded; spec 21 §3 has the setting off by default and asks for
  one serial diagnostic backend.
- **The open queue of §11.** Item 1: `modules/08d-join-cardinality.md`
  finds q33 and q85 already on the grouped `agg_pullup` path and asks for a
  measurement of the remaining CTE work before any matcher is extended; no
  extension is recorded. That supersedes §10's "remaining" for the CTE
  variant. Item 3 is the receipt named under P2: none was in the tree at
  `6421a080c7`, and the note of 2026-12-07 below records the one #208
  landed. Item 4: closed, above. Items 2, 5 and 6: this reconciliation
  does not record their status.

**Note of 2026-12-07 (tree `9bedccb757`).** #208 landed on 2026-12-07,
after this reconciliation was read and before #139 merged:
`modules/fixtures/flag-matrix-receipts.json`, local runtime class: ten
cells, 102 queries with one sample each per cell, serial with one worker,
on binary `f0b51671b8b` (#197), which carries both reuse defaults. The
cells are named for the settings they vary, window growth of `off`, `auto`
or `budgeted`, alone or with `transport_pool` and
`parallel_small_ranges`, each or both; the file records no setting per
cell. It holds a row for q35 in every cell: 128 range GETs in six cells
and 444 in the four whose names begin with `off`, with 9 whole GETs and
no HEAD in any. By their names and #208's description no cell varies a
reuse setting, so this is not the paired run of the defaults that spec
23 §9 names, and it does not say what the reuse itself moves. By their
names, `par` against `auto` and `offpar` against `off` are a paired on/off
of `parallel_small_ranges`, the receipt open-queue item 3 asks for; under
`budgeted` only the cell with both flags exists. Spec 21 §3, under
"Demand-grown window candidate", records both flags inert there and keeps
them default-off pending parallel-scan qualification. The receipt
supports that for request counts; its wall times under `off` growth differ
by 6 to 8% between the flag's off and on cells, which one sample per cell
cannot settle. Qualification under parallel scans is still pending in
spec 21 §3.
