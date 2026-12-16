# RULES.md — Fork Discipline

Binding rules for all work in this repository.

## 1. Git layout

- `main` holds the released fork, its specs and PostgreSQL syncs.
  Changes arrive by milestone promotion, documentation PR or sync PR
  (including the sync checks themselves). Keep feature work on branches
  off `lakehouse-dev`.
  *(Superseded 2026-11-19: originally `main` was to be an exact ff-only mirror
  of `upstream/master`, but the fork was created with a default `master` branch
  that already carried the specs commits. Renamed `master` → `main` instead of
  maintaining a separate mirror branch; HANDOFF.md delegated this decision.)*
- `origin` = `anvai-labs/pgdatalake` (public open-core repository). `upstream` = `postgres/postgres`.
- `lakehouse-dev` = integration branch. Carry each upstream sync from
  `main` into it before starting the next milestone.
- Feature work: `feature/<milestone>-<topic>` off `lakehouse-dev`
  (e.g. `feature/m1-rest-catalog`). Rebase onto `lakehouse-dev` before merge;
  land it through a pull request, squash-merged (§1a).
  *(Superseded 2026-11-21, corrected 2026-12-06: the merge was `--no-ff`,
  so integration commits were visible; pull requests are now the only way
  in, §1a.)*
- Tags of upstream releases: keep `REL_19_RC2` etc. as fetched from upstream —
  never re-tag.

### 1a. Branch & promotion discipline (amended 2026-11-20 — the binding graph)

*(Born from an incident: work on feature branch `cf5631-port` was pushed for
days while only upstream's no-op CI ran, because `datalake-ci` triggered on
`lakehouse-dev`/`main` only — and edits were nearly cross-pasted between
branches. The graph below shows content flow.
Each landing uses a squash PR.)*

```mermaid
gitGraph
    commit id: "fork point"
    branch upstream/master
    commit id: "PostgreSQL changes"
    checkout main
    commit id: "released fork"
    branch lakehouse-dev
    commit id: "integration"
    branch feature/x order: 2
    commit id: "slice work"
    commit id: "slice work"
    checkout lakehouse-dev
    merge feature/x tag: "pull request, squash, datalake-ci GREEN"
    checkout main
    merge lakehouse-dev tag: "milestone PR"
    merge upstream/master tag: "weekly sync PR"
    checkout lakehouse-dev
    merge main tag: "integration PR"
```

| Rule | Statement |
|---|---|
| B1 | `upstream/master` merges ONLY into `main`. Never into feature branches. |
| B2 | `main` merges into `lakehouse-dev` after each upstream sync and at milestone boundaries. |
| B3 | Feature branches (`cf5631-port`, `feature/*`) merge ONLY INTO `lakehouse-dev`, through a pull request. **Never cherry-pick or paste between feature branches** — if two branches need a shared fix, it merges to `lakehouse-dev` first and both rebase. |
| B4 | A feature branch lives until its slice lands in `lakehouse-dev`, then it is deleted. Long-lived parallel work streams are forbidden — they are how the CI gap (below) and merge rot happen. |
| B5 | Promotion = merge, never rebase, across branch tiers. Rebase is only for a feature branch onto `lakehouse-dev` before ITS OWN merge. |
| B6 | Before landing an upstream sync on `main`, verify the latest integrated PR on `lakehouse-dev` passed `datalake-ci` and its post-merge contract smoke passed. Resolve outstanding failures first. |

**GitHub enforcement (2026-12-13).** Both protected branches require PRs.
Admins follow this project rule even though GitHub allows them to bypass
it. No force pushes or deletions. Keep squash-only
merges and linear history on `lakehouse-dev`. A target-branch rule cannot
reserve merge commits for sync sources alone. The independent review in
§5 applies even with zero required GitHub approvals.

**CI validity.** First run `export GH_REPO=anvai-labs/pgdatalake` in
the verification shell so all `gh` commands here target the fork. On both
branches require `sentinel` and the `datalake-ci` checks `changes`,
`rust-checks` and `build-and-test` on the current PR head. The last check
requires success from `aws-storage-contract`, `fork-tests` and
`stock-tests` when integration is selected (doc 10 §1a). Verify the PR
run, including the actual build for syncs, with
`gh run list --workflow datalake-ci`. Upstream's
`CI for PostgreSQL` and push smoke tests cannot certify the integration.

## 2. Upstream sync cadence

The full SHA in [postgres-base](../../.github/postgres-base) records the
last PostgreSQL master revision incorporated into **this branch**. Git
ancestry alone misses squash imports. The initial baseline comes from
#286 and #287 (`5338f870722f5d65934c5a57643f1d64bef82854`).

1. Check drift daily on the default branch. Fetch both fork tips and
   `upstream/master` and run `scripts/check_postgres_sync.sh upstream/master
   origin/main origin/lakehouse-dev` locally to reproduce. Review overlapping
   paths even when the textual merge is clean. Resolve a missing, invalid or
   unreachable pin before importing anything. The daily check fetches
   512 upstream commits. If the pin falls outside that window, run with
   full history locally before advancing it.
2. Sync at least weekly, before each milestone and promptly for critical
   fixes. Branch `sync/postgres-<sha>` from current `origin/main`. Freeze the
   upstream tip. Compute the candidate with Git 2.40+ using
   `git merge-tree --write-tree --merge-base=<old-pin> HEAD <new-pin>`.
   On success restore that tree into the clean sync branch, record the full
   new pin and inspect the diff against both parents. On conflict reconcile
   only the new upstream range against the fork, document each resolution,
   check §3 and add regression coverage for local adaptations. Never apply
   the whole historical diff from the graph merge base.
3. Land through a PR into `main`. Record both pins, the tested tree,
   compatibility checks and any catalog-version implications. The companion
   PR from `lakehouse-dev` uses the same explicit-base calculation with
   the parent of the landed sync as base and the landed sync as input.
   A draft may test the projected tree in parallel. After the main squash,
   verify the actual parent, landed tree, pin and conflict resolutions
   against that projection before marking the companion ready.
   Complete this pair before another sync or promotion. Rebase open feature
   branches onto updated `lakehouse-dev`, never rewrite published tiers.
4. On failure stop promotion. If a landed sync must be undone, revert the
   change and its pin together through a tested PR on each affected branch.

## 3. Core-allowlist (files outside the iceberg feature dirs)

The ONLY core/upstream files we may modify. Each modification is its own commit
prefixed `[core-allowlist]` with a rationale line and a `Spec: specs/lakehouse/…`
reference.

| Area | Files |
|---|---|
| bootstrap catalogs | `src/include/catalog/pg_am.dat` (+ catversion bump) |
| grammar | `src/backend/parser/gram.y` (iceberg `FOR … AS OF` clause, `USING lakehouse FORMAT iceberg`), `src/backend/nodes/*` if a new node needed |
| grammar plumbing | `src/include/parser/kwlist.h`, `src/backend/parser/parse_clause.c` (+ `.h`), `src/backend/parser/parse_relation.c`, `src/backend/parser/analyze.c`, `src/include/nodes/parsenodes.h` (one RTE field), `src/include/nodes/primnodes.h`, `src/include/catalog/catversion.h` (bump with parsed-tree changes) — lakehouse time travel `FOR … AS OF` resolution only (slice 19 amendment 2026-11-19); keep each touch to a small, commented hook |
| reloptions | `src/backend/access/common/reloptions.c`, `src/include/utils/rel.h` |
| GUCs | *(superseded 2026-11-20)*: extension-defined GUCs via `DefineCustom*Variable` in `_PG_init` are the sanctioned seam — no core edit exists or is permitted for lakehouse GUCs. The historical `guc_tables.c`/`postgresql.conf.sample` allowlist entry is RETIRED before first use (spec 15 P2). |
| autovacuum dispatch | `src/backend/postmaster/autovacuum.c` |
| storage hooks | `src/backend/catalog/storage.c` (relfilenode-less rels), `src/include/storage/smgr.h` |
| meson/build | `meson.build`, `src/backend/access/meson.build`, `config/` |

**Anything else must be solved with extension hooks** (TableAM, FDW API,
`planner_hook`, `ProcessUtility_hook`, `ExecutorStart/Run/End_hook`,
`object_access_hook`, smgr API v2). If you find yourself needing a core edit
outside the table, stop and redesign — or raise it in a spec revision first.

## 4. Code style

- C code follows upstream postgres style exactly (`src/tools/pgindent/` before
  every commit touching C; `--build` with typedefs file regenerated).
  **Enforced locally by the `.githooks/pre-commit` gate** (activate once:
  `git config core.hooksPath .githooks`) — it aborts commits whose staged
  lakehouse C is not pgindent-clean (via `scripts/pgindent_lakehouse.sh`,
  which supplies the fork typedefs that plain pgindent lacks and repairs
  the known UTF-8 string-literal mangling) or whose staged Rust fails
  `cargo fmt`/`clippy` workspace lints (pedantic). Verification only, never
  auto-rewrite; `--no-verify` is the emergency bypass. CI re-checks the
  Rust side; the C side has no CI formatter — the local gate IS the
  enforcement.
- Rust code: `cargo fmt`, `cargo clippy -D warnings` on
  `pgdatalake-core`; `#![forbid(unsafe_code)]` everywhere except the single
  `ffi.rs` boundary module; no panics across the FFI boundary — every exported
  fn returns `Result<_, PGError>`-shaped C structs with message buffers owned by
  the caller-allocated arena.
- Error discipline: core-side uses `ereport(ERROR, (errcode(ERRCODE_…),
  errmsg(…)))` with new SQLSTATE class `LD0` (lakehouse) — register via
  `errcodes.txt` addition (allowlist: `src/backend/utils/errcodes.txt`).
- SQL-visible names: schema `lakehouse` (functions), `pg_lakehouse` (views),
  extension and TableAM `lakehouse` (`USING lakehouse FORMAT iceberg`), GUC
  prefix `lakehouse.`, SQLSTATE class `LD0`. Nothing else may add
  `lakehouse*` or `datalake*` names (collision discipline with future
  extensions); per-format identifiers stay inside the core and its FORMAT
  layer — `iceberg*` SQL-visible names are reserved until a concrete need
  arises, and must not appear ad hoc.
  *(Amended 2026-11-19: originally the schema/extension/GUC surface was
  `iceberg*`-named; generalized to `lakehouse`/`datalake` so Delta, Parquet,
  Avro and engine integrations (DataFusion, Polars) can share the surface.
  Supersedes the naming in the original docs; see 01-architecture.md.)*

## 5. Commit & PR rules (this repo)

- Short imperative subjects: `iceberg: add REST catalog token refresh`,
  `[core-allowlist] gram.y: FOR VERSION AS OF clause`.
- Every commit that changes behavior includes or updates the relevant spec
  section in `specs/lakehouse/` — specs are living docs, not artifacts; a code
  change that contradicts a spec must update the spec in the same commit.
- CI must be green before merge into `lakehouse-dev` (fast tier, doc 10 §1) —
  verified via `gh run list --workflow datalake-ci` (§1a CI validity rule).
- **Adversarial review gate (binding, amended 2026-11-23 and 2026-12-06).**
  Every PR or merge candidate into `lakehouse-dev` gets an **adversarial
  review by a clean-context subagent at xhigh effort** before it can
  merge. The reviewer must attempt to falsify the diff's claims against
  the code, run the affected fixtures/suites empirically, and report a
  verdict ("CLEAN — merge approved" / "NOT CLEAN — findings") with
  numbered, file:line findings. **Merge only when the verdict is CLEAN
  and CI is green on the head. Otherwise address EVERY identified item —
  code, spec, or doc — rerun the affected verification, and repeat review
  until both gates hold.** The author does not review their own diff;
  review context must not include the author's reasoning. Merge
  mechanics: a pull request into `lakehouse-dev`, squash-merged with the
  `(#NN)` title convention once both gates hold (§1a). *(Corrected
  2026-12-06: a text of 2026-11-23 said the repository had pull requests
  disabled and merged by a local squash. §1a's settings date from
  2026-11-21; every landing since 2026-11-27 has come through a pull
  request of this repository.)*
- **A CLEAN verdict outlives a rebase that changes no patch (amended
  2026-12-06, by the owner's decision: a rebase that changes nothing gives
  a reviewer nothing to exercise; a `git range-diff` test of that day gave
  way to the tree test below).** A verdict is given to a change, not to a
  commit hash. Before the merge, after `git fetch origin`, take
  `<old-head>` as the head the latest CLEAN verdict named and `<new-head>`
  as the branch's head. Let `<old-base>` be the output of
  `git merge-base origin/lakehouse-dev <old-head>` and `<new-base>` that
  of `git merge-base origin/lakehouse-dev <new-head>`. When `<new-base>`
  is not `git rev-parse origin/lakehouse-dev`, the tip has moved from
  under the branch, and the protection does not require an up-to-date
  branch: rebase first, so that the `pull_request` run tests the tree
  that lands, then take `<new-head>` and `<new-base>` again. If either
  base is empty or equals its head, the verdict does not carry.
  `git merge-tree --write-tree --merge-base=<old-base> <new-base>
  <old-head>` (git 2.40 or later) must exit 0, and the first line of its
  output must equal `git rev-parse <new-head>^{tree}`. The new head is
  then exactly what git makes of the reviewed change on the new base,
  and the verdict carries. Anything else gets a review, under this gate.
  When the command exited 0 or 1, that review is of what differs:
  `git diff <the tree it printed> <new-head>` shows it (read past the
  conflict markers when it exited 1; a binary file is only named, so
  read its blobs with `git cat-file -p`), and
  `git range-diff <old-base>..<old-head> <new-base>..<new-head>` pairs
  the patches but cannot see inside a binary file either. When the
  command printed no tree, when the two trees are equal, or when a
  reviewed patch is gone and nothing stands in its place, that review
  covers the whole diff the merge will produce, `git diff <new-base>
  <new-head>`. A NOT CLEAN verdict never carries: its findings stay
  open, and once they are addressed the gate above applies again in
  full. **CI does not carry.** `datalake-ci` must be green on the new
  head: every run GitHub waits for, at least the `pull_request` run (a
  dispatch when there is no PR). On a docs-only head its `build-and-test`
  is skipped and the `sentinel` job of `docs-sentinel` is the test, which
  `gh run list --workflow datalake-ci` does not show. This is needed
  because that is the first tree holding the change and the new base
  together, and that git could apply the change says only that no two
  edits met: one change can alter a default, a function's signature or a
  spec passage that another change relies on without touching the same
  lines (on 2026-12-06 two merges, #169 and #184, each changed the
  defaults of two settings under branches that were open on the same
  base).
- Never force-push `main` or `lakehouse-dev` after they're shared.

## 6. Secrets & data

- No credentials in specs, code, fixtures, logs, or commit messages. Fixture
  buckets use fake creds; real cloud credentials only via CI OIDC federation.
- Don't copy data files or metadata.json from real lakes into the repo —
  generate fixtures with `scripts/gen_fixtures.py` (M1).

## 7. Spec amendment process

Material deviations from specs/lakehouse require: update the doc, note the old
decision as superseded with date and reason in a `## Superseded` section (never
delete history of a decision), reference in the commit message.

## 8. TDD discipline (mandatory, every feature/bugfix — no exceptions)

The Red–Green–Clean loop is the unit of work. Religious observance:

1. **RED** — write the failing test FIRST: a `src/test/regress/lakehouse/*.sql`
   + `.out` pair, an isolation test, a TAP test, or a `cargo test` case. Run it,
   watch it fail, paste the failure into the commit branch notes.
2. **GREEN** — the *minimum* implementation that makes it pass. No speculative
   abstractions, no drive-by refactors.
3. **CLEAN** — `pgindent` the C, `cargo fmt && cargo clippy -D warnings` the
   Rust, re-run the full fast CI tier.
4. **Commit rule**: test and implementation live in the SAME commit. A commit
   that changes behavior without a test in the same diff does not get pushed to
   `lakehouse-dev`. Bug fixes get a test that reproduces the bug first.
5. **Verification oracles**: avoid using Trino or DuckDB as reference oracles
   for verification. Use Iceberg-provided mechanisms directly — Iceberg Java
   reference implementations or PyIceberg combined with Arrow / DataFrames —
   wherever feasible so tests and parity checks do not pull in unnecessary
   external query-engine dependencies.

Exceptions (documented, not silent): build/bootstrap scaffolding (M0 meson
files, docker fixtures) may ship without tests, but each milestone gate (§9)
must close the coverage.

## 9. Smoke-test ceremony (mandatory at EVERY release / milestone checkpoint)

Nothing is "done" until this ceremony runs, in order, and its transcript is
committed. It happens at each roadmap gate (M0–M5 in `12-roadmap.md`) and at
every tagged release.

1. **Cold-room smoke test** — from a FRESH clone, no warm caches:
   - `git clone` the repo, check out the release/branch ref
   - `make lakehouse-up` (SeaweedFS S3 + Lakekeeper + Azurite + fake-gcs fixtures)
   - `meson setup build -Ddatalake=enabled -Dcassert=true && ninja`
   - upstream regress suite via `meson test --suite setup && meson test
     --suite regress` (must stay 100% green — a fork that breaks upstream
     behavior fails the smoke test even if iceberg tests pass).
     *(Superseded 2026-11-19: originally this step ran autoconf `make check`;
     the autoconf and meson builds cannot coexist in one source tree — meson
     setup errors on configure-generated files — and meson is the primary
     build system. The upstream `parallel_schedule` suite runs unchanged
     under `meson test --suite regress`; a legacy autoconf tree can still run
     `make check`.)*
   - `make lakehouse-check` + the milestone's conformance subset (`doc 10`)
   - one MANUAL psql transcript per milestone's headline feature (M1: attach +
     query a fixture-S3 table; M2: CREATE USING lakehouse FORMAT iceberg + round-trip DML; …) —
     humans see the feature work, not just CI.
2. **Acceptance-gate audit** — walk the milestone's gate checklist from
   `12-roadmap.md` item by item; each item gets PASS/FAIL with evidence
   (command output, test counts, perf numbers vs the `doc 10 §5` gates).
3. **Spec sync** — reconcile code vs `specs/lakehouse/`: every deviation becomes
   either a code fix or a §7 amendment in this checkpoint. Specs that say what
   code doesn't do are treated as bugs.
4. **Upstream drift check** — `git fetch upstream`, count new upstream commits,
   note any that touch allowlist files (§3); record rebase risk for next cycle.
5. **Tag & release notes** — tag `milestone/mN` (pre-M5) or `vX.Y.Z`
   (releases); release notes MUST state: what works, known gaps, perf-gate
   table, upstream base commit, and the smoke-test transcript hash.
6. **Retrospective** — write `specs/lakehouse/retro/mN.md`: decisions kept vs
   superseded, core-allowlist patch count (target: never grows without a
   §3 review), test counts, what the TDD loop caught late, process changes for
   the next milestone. Commit all artifacts in one
   `checkpoint(mN): smoke ceremony + retro` commit.

Skipping any step voids the checkpoint: the milestone is not done, the release
does not ship, and the next milestone does not start.

## 10. Cloud and runtime evidence

Classify each claim in a test receipt by where the behavior was observed.
A CI job that runs several kinds of checks records the evidence for each
separately.

| Evidence | What it can establish |
| --- | --- |
| Emulator or fixture | API, request/response and configuration behavior exercised against the named fixture and version. An accepted desired replica or task count establishes control-plane request behavior only; scaling claims additionally require the observed ready count. |
| Local runtime | Actual PostgreSQL and extension startup, SQL results, routing, drain and replica changes exercised against the named local topology. |
| Live provider | Service startup, identity and policy enforcement, network paths and capacity observed on the named provider and deployment profile. Provider-specific release claims require this evidence for that profile. |

- Pin emulator versions (by digest where the registry allows) and verify
  their distribution before CI execution; existing fixture images move to
  digest pins as their receipts are refreshed. Use isolated fixture
  endpoints and synthetic credentials. Record the fixture version, tested
  artifact identity and observed results. Keep any provider claims tied to
  their original receipt.
- For a scale milestone (the performance milestone defined in
  [the release reassessment](16-release-reassessment-and-scale.md)), count a
  reader as useful when an authorized client returns the expected rows and
  multiplicities at the fixed Iceberg pin within the workload budget that
  milestone declares. Record, in addition to that milestone's own
  measurements, time to the first successful query, queue and completion
  counts, origin requests, drain outcomes and sample counts; report p95 and
  p99 where samples support them. The receipt itself follows
  [the milestone TDD and smoke receipt format](10-testing.md#milestone-tdd-and-smoke-receipts).
- The core supplies the data-plane conformance tests and versioned artifacts.
  Operators own deployment and live-provider qualification.
  [Cloud profile contract](modules/09-cloud-profiles.md) ·
  [Core release receipts](modules/08a-core-release-gates.md)

### 10.1 Benchmark cost reporting (2026-12-15)

Every new rig or harness comparison, including alternate engines, must
publish elapsed time and an [execution cost receipt](../../scripts/perf/aws-cost.md)
for the same scope, or name missing inputs and withhold the corresponding
claim. Use the same dated, undiscounted regional rates and configured
vCPU and memory shape. Record each actual or modeled launch separately.
Apply the minimum once per start and charge the entire running interval,
including idle, warm-up, failure, retry and teardown time. Never substitute
a sum of medians, parallel worker durations or one minimum per SQL statement.
Report Spot and On-Demand separately, GET, HEAD and LIST attempts by class,
storage and network assumptions, and unpriced components. Preserve partial
coverage and result failures. Compare cost per correct result only with
the same workload, resource limits and verification criteria. Local timings
at public prices remain a model under §10.

## Superseded

2026-12-14 · §1a specified “all three `datalake-ci` jobs” when the
three protected checks were the entire workflow. Name them explicitly
because two independent jobs now feed the same required build check.

2026-12-13 · §§1–2 previously described `main` as upstream plus specs,
prescribed `git merge upstream/master`, then rebasing `lakehouse-dev` and
editing the original allowlist commit. Milestone promotions now put code
on main. Squash imports lose parent links and rewriting a published tier
conflicts with B5. Keep that history intact and reconcile on sync PRs.
The former every-branch heavy push gate duplicated PR work against a
different base. PR checks now test the combined tree.
