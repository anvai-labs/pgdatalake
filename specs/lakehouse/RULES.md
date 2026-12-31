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
- `origin` = `anvai-labs/pgdatalake` (public open-core repository).
  `upstream` = `postgres/postgres`.
- `lakehouse-dev` = integration branch. Carry each upstream sync from
  `main` into it before starting the next milestone.
- Feature work: `feature/<milestone>-<topic>` off `lakehouse-dev`
  (e.g. `feature/m1-rest-catalog`). Land through a squash PR (§1a).
  Apply [§5](#reusing-green-ci-and-a-clean-review) when the target moves.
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
| B3 | Feature branches (`cf5631-port`, `feature/*`) merge ONLY INTO `lakehouse-dev`, through a pull request. **Never cherry-pick or paste between feature branches** — if two branches need a shared fix, land it on `lakehouse-dev` first, then apply §5 to each PR. |
| B4 | A feature branch lives until its slice lands in `lakehouse-dev`, then it is deleted. Long-lived parallel work streams are forbidden — they are how the CI gap (below) and merge rot happen. |
| B5 | Promotion = merge, never rebase, across branch tiers. Only feature branches may rebase onto `lakehouse-dev`. Use §5 to decide whether a rebase is needed. |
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
requires success from `aws-storage-contract`, `fork-tests`,
`stock-tests`, `stock-pg18-tests` and `stock-pg17-tests` when integration is selected (doc 10 §1a). Verify the PR
run, including the actual build for syncs, with
`gh run list --workflow datalake-ci`. Upstream's
`CI for PostgreSQL` and push smoke tests cannot certify the integration.
A job skipped by the successful path classifier is expected for unaffected
paths. Check `sentinel` separately for documentation changes. For a
previously qualified head, follow [§5](#reusing-green-ci-and-a-clean-review)
before requesting another run.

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
   Complete this pair before another sync or promotion. Apply §5 to open feature
   PRs against the updated target. Never rewrite published tiers.
4. On failure stop promotion. If a landed sync must be undone, revert the
   change and its pin together through a tested PR on each affected branch.

## 3. Core-allowlist (files outside the lakehouse directories)

The only PostgreSQL files the fork may change. Each modification is its own
commit prefixed `[core-allowlist]` with a rationale line and a `Spec:
specs/lakehouse/…` reference.

| Area | Files | What the change does |
|---|---|---|
| catalog version | `src/include/catalog/catversion.h` | The bump a parse-tree change requires. |
| grammar | `src/backend/parser/gram.y`, `src/include/parser/kwlist.h` | `FOR TIMESTAMP`, `FOR VERSION` and `FOR TAG`, each `AS OF`, in the locking-clause position, and the keyword `TAG` ([spec 02 §4](02-sql-surface.md#4-time-travel--refs-both-table-kinds)). |
| grammar plumbing | `src/backend/parser/parse_clause.c`, `src/include/parser/parse_clause.h`, `src/backend/parser/parse_relation.c`, `src/backend/parser/analyze.c`, `src/include/nodes/parsenodes.h`, `src/backend/nodes/outfuncs.c`, `src/backend/nodes/readfuncs.c`, `src/backend/utils/adt/ruleutils.c` | Resolve the time-travel clause to one snapshot pin on each foreign table of the query, carry the pin in the parse tree, and emit the clause again when a view definition is deparsed. |
| table AM reloptions | `src/include/access/tableam.h`, `src/backend/access/common/reloptions.c`, `src/include/access/reloptions.h`, `src/include/utils/rel.h`, `src/backend/utils/cache/relcache.c`, `src/backend/commands/tablecmds.c`, `src/backend/catalog/index.c`, `src/backend/commands/vacuum.c` | A table access method parses its own `WITH (…)` options and may keep the standard options as a prefix ([upstream proposal](upstream/PROPOSAL-table-am-reloptions.md)). `tablecmds.c` validates a relation's options when it is created and when its access method changes; `index.c` and `vacuum.c` stop reading them as the standard struct without that check. |
| table AM reloptions docs | `doc/src/sgml/tableam.sgml`, `doc/src/sgml/ref/alter_table.sgml` | Document the callbacks and the option check of `SET ACCESS METHOD`. |
| table AM reloptions tests | `src/test/modules/dummy_table_am/`, `src/test/modules/Makefile`, `src/test/modules/meson.build` | A test table access method, and its registration. |
| build | `Makefile`, `meson_options.txt`, `src/backend/access/meson.build` | The lakehouse make targets, the `datalake` build option and the lakehouse subdirectory. |
| error codes | `src/backend/utils/errcodes.txt` | Register the Lakehouse retention class ([retention, "Proof and loss"](modules/retention.md#proof-and-loss)): `LD001` `retention_lost` for a required object that is absent, whose version differs, or whose version precondition the provider definitively refused, and `LD000` `retention_unproved` for an object a cut opens without the version proof it must give. |
| parallel rescan bound | `src/backend/executor/execParallel.c`, `src/backend/executor/nodeGather.c`, `src/backend/executor/nodeGatherMerge.c`, `src/include/executor/execParallel.h`, `src/test/regress/sql/select_parallel.sql`, `src/test/regress/expected/select_parallel.out` | Carry the [upstream fix](https://postgr.es/m/2701c83e33f3fe66320291fb5d1b74ca2cb90bd7.camel@j-davis.com) for wrong rows when a parallel subquery repeats with another `LIMIT`: each rescan passes its workers the current tuple bound. Remove the entry with the sync that brings the fix. |

An entry is a file, or a directory ending in `/`, and the table must match
the tree in both directions. The table keeps its plain form: the header line
above, after a blank line, and the delimiter line straight after it, each at
the start of its line, then one row per line up to a blank line. A row has three cells: the area, the
backticked paths separated by commas, and what the change does; no cell holds
a pipe, backslash, angle bracket or tab. The check refuses any other line
with a pipe in this section, rather than read a shape GitHub might render
differently. This section does not govern the lakehouse
directories (`src/backend/access/lakehouse/`, `src/test/lakehouse/`,
`src/test/regress/lakehouse/`) or this repository's own files (`specs/`,
`scripts/`, `.github/`, `.githooks/`, `.gitignore`, `AGENTS.md`,
`CLAUDE.md`, `GEMINI.md`), which are not PostgreSQL source. `docs-sentinel`
diffs the tree with the commit in [postgres-base](../../.github/postgres-base)
and fails when a changed PostgreSQL file has no entry, or an entry matches
no changed file (`scripts/check_core_allowlist.py`). Add a file's entry and
its rationale in the change that needs it, and remove an entry with its
last change.

*(Superseded 2026-11-20: the table allowed a core edit for GUCs
(`guc_tables.c`, `postgresql.conf.sample`). Extension-defined GUCs via
`DefineCustom*Variable` in `_PG_init` are the sanctioned seam; no core edit
exists or is permitted for lakehouse GUCs (spec 15 P2). The entry was
retired before first use.)*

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
  an `errcodes.txt` addition, a core change that needs a §3 entry.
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

### Shared Arrow boundary

**2026-12-29 · Design and review rule.** Apply the
[architecture](01-architecture.md#shared-arrow-boundary) to new work
and to paths changed for performance. Implement reusable decoding,
projection, batching, buffering, lookup reuse and I/O coalescing once
in Anvai Lake I/O. Use typed Arrow record batches for tabular data.
Keep PostgreSQL conversions at its adapter boundary.

For each change identify the shared implementation, the host decisions
and any host-specific constraint that requires local work. Test reusable
behavior without PostgreSQL and verify adapter parity, including failure
and resource cleanup where applicable. Review for duplicate processing
and per-row calls across the boundary. State which consumers actually
use the change. Existing compatibility and consumer gates still apply.

## 5. Commit & PR rules (this repo)

- Short imperative subjects: `iceberg: add REST catalog token refresh`,
  `[core-allowlist] gram.y: FOR VERSION AS OF clause`.
- Every commit that changes behavior includes or updates the relevant spec
  section in `specs/lakehouse/` — specs are living docs, not artifacts; a code
  change that contradicts a spec must update the spec in the same commit.
- CI must be green before merge into `lakehouse-dev` (fast tier, doc 10 §1) —
  verified via `gh run list --workflow datalake-ci` (§1a CI validity rule).
- **Adversarial review gate (binding, amended 2026-12-20).**
  Every PR or merge candidate into `lakehouse-dev` gets an **adversarial
  review by a clean-context subagent at high effort** before it can merge.
  This effort level applies to all artifacts, including source code, tests,
  workflows, contracts, agent instructions, documentation and receipts.
  The reviewer must
  attempt to falsify the diff's claims against the code, run the
  affected fixtures/suites empirically, and report a verdict
  ("CLEAN — merge approved" / "NOT CLEAN — findings") with
  numbered, file:line findings. **Merge only when the verdict is CLEAN
  and CI is green on the head. Otherwise address EVERY identified item —
  code, spec, or doc — rerun the affected verification, and repeat review
  until both gates hold.** The narrow fixture exception below defines when
  a preventive guard finding counts as addressed. The author does not review their own diff;
  review context must not include the author's reasoning. Merge
  mechanics: a pull request into `lakehouse-dev`, squash-merged with the
  `(#NN)` title convention once both gates hold (§1a). *(Corrected
  2026-12-06: a text of 2026-11-23 said the repository had pull requests
  disabled and merged by a local squash. §1a's settings date from
  2026-11-21; every landing since 2026-11-27 has come through a pull
  request of this repository.)*
- **The verdict on the pull request (2026-12-17).** The reviewer also
  posts its verdict and findings on the pull request it reviewed. The
  first line is exactly `VERDICT: CLEAN — merge approved` or
  `VERDICT: NOT CLEAN — findings`; the body names the reviewed head and
  diff base by full SHA and keeps every numbered `file:line` finding. Name
  the repository on every command: a clone has an `upstream` remote for
  postgres/postgres, which `gh` may pick otherwise. Read the pull
  request's `headRefOid` just before posting. If it is the reviewed head,
  post one comment review with
  `gh pr review <n> -R anvai-labs/pgdatalake --comment --body-file <file>`,
  which attaches it to the head at the moment of posting. If the head
  has moved, post the body as a plain comment, which is tied to no
  commit, with
  `gh pr comment <n> -R anvai-labs/pgdatalake --body-file <file>`.
  Authors and reviewers share one GitHub account here, and GitHub does
  not let a pull request's author approve it, so the review is a
  comment. The comment is a record, not a gate: the merge still follows
  the gate above. It certifies only the head and base its body names,
  whatever commit GitHub shows it against; its verdict reaches any other
  head or base only through the proof under
  [Reusing green CI and a CLEAN review](#reusing-green-ci-and-a-clean-review),
  which takes `review_head` and `review_base` from the SHAs in the
  verdict's body, never from the commit GitHub shows. Only a body that
  begins with that line, posted by the reviewer or by the coordinator
  below for it, records a verdict. A note that a verdict carries under
  that proof is a plain comment (`gh pr comment`) whose first line begins
  `Carry note:` and holds no verdict; it names the reviewed head and base
  by full SHA and points at the verdict's comment, and it is never itself
  the source of `review_head` or `review_base`. A later review round reads
  earlier verdict comments as claims to check, never as evidence about
  the code, and reads no carry note. The repository is public. Never
  post a credential (§6); if the diff holds one, report it without
  quoting it. Post no local paths, local or cloud user names, email
  addresses, host names, IP addresses, account IDs, private resource
  names or other private details beyond those the repository already
  holds, and put `@` names in backticks. A reviewer that cannot post
  says so with the error and hands the session that launched it (the
  coordinator) the comment body as text fit for a public repository.
  The coordinator checks it for private details and posts it as above,
  reading `headRefOid` first, without changing its verdict or findings
  and marking each removal; if the post was refused by the user or by a
  permission check, it posts only with the user's consent. If nobody
  posts, the merge still follows the gate, and the pull request's
  description, or failing that the coordinator's report, says the
  record is missing.
- **A running review on a serving path (owner, 2026-12-31).** For a
  change to serving paths, which is code that decides which rows or
  files a query reads, do not merge while a review that was started on
  the pull request is still running. Wait for its verdict, even when
  another CLEAN verdict and green CI on the head are already there.
  The case: #871 merged on a CLEAN verdict while a second review of the
  same head was still running; that review then reported a High finding,
  a top N that returned wrong rows once old schemas had left the table's
  metadata, which #884 fixed where the missing schema leaves a gap in
  the numbering.
- Never force-push `main` or `lakehouse-dev` after they're shared.

### Read-planning guard ratchet (2026-12-19)

For the preventive lexical guard in PR #423 only, a Medium or Low finding
about a **synthetic C spelling** counts as addressed when independently
verified and enrolled in the [fixture tiles](../../scripts/read_planning_tiles/).
This is not a waiver for a failing real-tree check, an existing regression,
a Critical or High finding, or a production correctness, security, data
integrity, parity or performance issue. Those remain blocking at any
severity. No diagnostic is suppressed in the guard itself.

Each exception needs a stable ID, severity, reason, tracking issue and an
executable reproducer paired with a passing control in
[the ratchet tests](../../scripts/test_read_planning_ratchet.py). Reviewers
must verify the classification, the exact current and desired diagnostics,
and that neither real face depends on the limitation. A new finding is not
automatically deferred. Before initial enrollment, additions require explicit
triage and independent review. Once landed, PR CI compares to the base and
permits only `deferred` → `promoted` for existing IDs. New categories and
subcases must start promoted. No new exemptions, removals, fixture or
expectation substitutions, or resets. A changed failure, unexpected pass
or regression fails CI. Promote a fixed
case in the same commit and retain it as a permanent test. Follow
[issue #443](https://github.com/anvai-labs/pgdatalake/issues/443) through retirement.
The independent exact-head CLEAN verdict and required green CI still apply.

Each tile is a titled JSON map of related subcases. The file stem and subcase
key form the stable ID, e.g. `RP06-member`. Each ordered edit appends to or
creates a top-level C/header fixture, or replaces one exact fragment. Shared
setup uses `text`; paired spellings use `control` and `probe`. `known` records
the prior failure, `desired` the required result. The dispatcher rejects
ambiguous keys and enumerates IDs in sorted order without loading plugins.
The tiles run only in Python tests, never in the database. List them with
`python3 -B scripts/check_read_planning_ratchet.py`; run one category with
`python3 -B -m unittest discover -s scripts -p test_read_planning_ratchet.py -k RP06 -v`.
Omit `-k RP06` to run the full suite, as CI does.

### Check overlap before publishing

**2026-12-30.** While local tests run, check for overlap before opening
a PR into `lakehouse-dev` or pushing a replacement head. Compare your
changed paths with other open PRs targeting that branch. Use each
head's diff from its merge base with the target. Include both names
of a rename, deletions and shared specs. For local refs, use
`git diff --no-renames --name-only -z origin/lakehouse-dev...HEAD`
and substitute the other head for `HEAD` to get its paths.

Use local refs and cached PR data first. Batch any GitHub status
queries with the next scheduled poll. Keep one poller across agents
and at least 300 seconds between polls. Treat stale or incomplete
lists as uncertain. Do not add a poll or hold publication just to
refresh the list.

If paths overlap, flag the PRs and files to the coordinator. When a
related PR is about to land, agree on landing order where practical.
Keep testing locally and consolidate pending changes into one push
after reconciling the landed base. Leave unrelated PRs moving in
parallel. A shared path alone requires no delay, rebase or CI rerun.

This check is advisory. Keep all merge holds, required head checks,
independent review and the
[full delta comparison](#reusing-green-ci-and-a-clean-review).
A clean textual merge alone cannot establish reuse.

### Reusing green CI and a CLEAN review

**When only the target branch advances, keep the feature head unchanged.**
For a PR into `lakehouse-dev`, reuse its successful CI run and independent
CLEAN review if the merge is conflict-free and the change it would land
matches the reviewed and tested change under the comparison below.
Squash-merge the existing
PR without rebasing, pushing an empty commit or rerunning CI solely for
base movement. This rule leaves promotion and upstream sync gates intact.

1. Verify the live PR head, target and checks under §1a. Record the green
   PR run URL, its head SHA and the exact merge SHA checked out by
   `actions/checkout` in that run's logs. The live PR merge ref and base
   can change afterward. Record the independent CLEAN verdict with its
   own diff base and head. A failed, pending, cancelled or missing required
   check cannot be replaced by an older success. A NOT CLEAN verdict
   never carries.
2. Compare four changes with the commands below. The reviewed diff, the
   PR diff, the change CI checked out relative to its **actual first
   parent**, and the proposed change relative to today's target must
   match. Identical means the same changed paths, modes and full
   before/after object IDs, including binary files, additions and
   deletions. The only exception for different object IDs is the
   concurrent ledger edit rule below.
3. Record the target SHA, candidate tree and delta digest. Recheck the
   remote target, PR head, required checks and mergeability immediately
   before merging. If the target advances again, repeat the proof. Pin the
   merge to the verified head with `--match-head-commit`. Respect explicit
   holds and branch protections. Verify the squash parent and tree against
   the recorded target and candidate, and check the push smoke after merge.
   Investigate any mismatch before further promotion. Post a note that a
   verdict carries only as a plain comment whose first line begins
   `Carry note:`, as "The verdict on the pull request" above says.

**Concurrent ledger edits · 2026-12-30.** For an unchanged, reviewed
head, let GitHub decide whether two ledger edits conflict. The only
eligible paths are `specs/lakehouse/PROGRESS.md` and
`specs/lakehouse/modules/06o-portable-advice.md`. If GitHub reports
`MERGEABLE`, allow different before and after blob IDs on these paths
for ordinary text edits. Require UTF-8 without NUL throughout each
eligible file, including beyond Git's binary detection sample.
Keep the full comparison everywhere else,
including other specs. Keep the same path set and modes. Additions,
deletions, renames and mode changes get no exception.

Use the live PR's `mergeable` value for the verified head and target
as the shell variable of the same name. A missing or unknown value
cannot authorize the exception. Recheck it at merge. Inspect both
ledger entries in the candidate for missing or contradictory content
and check its spec links. Preserve the original CI checkout record.
If GitHub reports a conflict, resolve it on the feature branch.
Keep the earlier review and PR deltas identical even on the ledgers.
The exception cannot transfer approval to an edited head. Run the
[local cases](../../scripts/test_ledger_merge.py) with Python 3
to exercise these checks against synthetic Git histories.

Use Bash and Git 2.40+ from the repository root. Supply full commit IDs.
`head` comes from the live PR, `tested_head` and `ci_merge` from the
successful run, and `review_head` and `review_base` from the CLEAN review.
Fetch any missing commits by SHA (e.g. `git fetch origin "$ci_merge"`).
Check each distinct checkout used by the required runs. Run the block
as a standalone script. A nonzero exit stops reuse.

```bash
set -euo pipefail
git fetch origin refs/heads/lakehouse-dev
tip=$(git rev-parse FETCH_HEAD)
test "$head" = "$tested_head"
ci_target=$(git rev-parse "$ci_merge^1")
test "$(git show -s --format=%P "$ci_merge")" = "$ci_target $head"
git merge-base --is-ancestor "$ci_target" "$tip"
tested_base=$(git merge-base --all "$ci_target" "$head")
git cat-file -e "$tested_base^{commit}"
test "$(git merge-base --all "$tip" "$head")" = "$tested_base"
test "$tested_base" != "$head"
git merge-base --is-ancestor "$review_base" "$review_head"
git merge-base --is-ancestor "$review_base" "$tested_base"
test "$review_base" != "$review_head"
reviewed=$(git merge-tree --write-tree --merge-base="$review_base" "$tested_base" "$review_head")
test "$reviewed" = "$(git rev-parse "$head^{tree}")"
candidate=$(git merge-tree --write-tree "$tip" "$head")
test "$candidate" != "$(git rev-parse "$tip^{tree}")"
delta_digest() {
    git diff-tree -r --raw --no-commit-id --no-renames --no-abbrev \
        --ignore-submodules=none -z "$1" "$2" -- "${@:3}" |
        git hash-object --stdin
}
review_delta=$(delta_digest "$review_base" "$review_head")
pr_delta=$(delta_digest "$tested_base" "$head")
tested_delta=$(delta_digest "$ci_target" "$ci_merge")
landing_delta=$(delta_digest "$tip" "$candidate")
test "$review_delta" = "$pr_delta"
if test "$pr_delta" != "$tested_delta" ||
   test "$tested_delta" != "$landing_delta"; then
    test "${mergeable:-}" = MERGEABLE
    test "$review_head" = "$head"
    test "$review_base" = "$tested_base"
    test "$(git merge-tree --write-tree "$ci_target" "$head")" = \
         "$(git rev-parse "$ci_merge^{tree}")"

    # Only ignore content IDs for ordinary edits in all three diffs.
    exclude=()
    for path in specs/lakehouse/PROGRESS.md \
                specs/lakehouse/modules/06o-portable-advice.md; do
        ordinary=yes
        for tree in "$tested_base" "$head" "$ci_target" "$ci_merge" \
                    "$tip" "$candidate"; do
            entry=$(git ls-tree "$tree" -- "$path")
            if [[ $entry != '100644 blob '* ]] ||
               ! git cat-file blob "$tree:$path" | python3 -c '
import sys
text = sys.stdin.buffer.read().decode("utf-8")
sys.exit(int(chr(0) in text))
'; then
                ordinary=no
            fi
        done
        for pair in "$tested_base $head" "$ci_target $ci_merge" \
                    "$tip $candidate"; do
            read -r before after <<< "$pair"
            delta=$(git diff --no-renames --no-textconv --numstat \
                        "$before" "$after" \
                        -- "$path")
            [[ $delta == [0-9]* ]] || ordinary=no
        done
        if test "$ordinary" = yes; then
            exclude+=(":(top,exclude,literal)$path")
        fi
    done
    test "${#exclude[@]}" -gt 0
    outside=$(delta_digest "$tested_base" "$head" "${exclude[@]}")
    tested=$(delta_digest "$ci_target" "$ci_merge" "${exclude[@]}")
    test "$outside" = "$tested"
    test "$outside" = "$(delta_digest "$tip" "$candidate" "${exclude[@]}")"
    printf 'ledger exception %s\n' "${exclude[@]}"
fi
printf 'head=%s ci_merge=%s target=%s tree=%s delta=%s\n' \
    "$head" "$ci_merge" "$tip" "$candidate" "$landing_delta"
```

**When the proof fails.** Resolve conflicts or a changed delta on the
feature branch and run CI on the new head. Every new head needs its own
required checks. An earlier CLEAN review carries only if its delta stays
identical and replaying it on the new diff base produces the new head
tree exactly. Otherwise obtain fresh independent review of the changed
portions, including binary
contents and conflict resolutions. Review the full diff if the comparison
is ambiguous, a reviewed change disappeared, or the prior verdict was
NOT CLEAN. Missing evidence must be recovered or replaced before merge.

Identical file changes do not test interactions with new dependencies,
defaults or interfaces. Inspect the intervening commits for such changes
and exercise affected paths when warranted. Report which head CI tested
and which target was checked locally. Never label an untested combined
tree as having passed CI.

## 6. Secrets & data

- No credentials in specs, code, fixtures, logs, or commit messages. Fixture
  buckets use fake creds; real cloud credentials only via CI OIDC federation.
- Don't copy data files or metadata.json from real lakes into the repo —
  generate fixtures with `scripts/gen_fixtures.py` (M1).

## 7. Spec amendment process

Material deviations from specs/lakehouse require: update the doc, note the old
decision as superseded with date and reason in a `## Superseded` section (never
delete history of a decision), reference in the commit message.

A superseded section is one whose heading begins with `Superseded`, after an
optional section number (`## Superseded`, `## 9. Superseded · 2026-12-13`); it
runs to the next heading of the same or a higher level. An inline note opens
with `*(Superseded` and its date on the same line (`*(Superseded 2026-12-17:
…)*`) and closes with `)*`, before the next blank line, heading, code fence or
HTML comment. All that stands between its marks is the note, whatever Markdown
makes of it. A note does not open in a heading or a fenced code block.

A spec cites a repository path only where the path exists in the tree, or in
superseded text, which may name a former one. Each relative link must resolve
everywhere, in superseded text too: when its target goes, keep the name and
drop the link. This holds for the Markdown files under
`specs/lakehouse/` except the session records (`retro/`, `handoffs/`,
`HANDOFF-*.md`) and the upstream proposals and patches (`upstream/`), which
describe their own moment or another repository.

The check does not work out which links GitHub shows. It checks the target
after every closing bracket that a `(` or a colon follows, wherever it stands
outside fenced code, so no Markdown rule can hide a dead link from it.
Write what it can read:

- spaces and tabs as the only whitespace on a line, without control characters
  or a byte order mark;
- in a superseded section, no indented or HTML heading, and a blank line above a
  run of hyphens or equals signs, which may otherwise be a heading's underline;
- each link and each definition on one line, with a plain target: letters,
  digits and the punctuation of a path or URL, without spaces, parentheses,
  backslashes or angle brackets. A title stands in double quotes;
- a link in Markdown, not as an HTML `href` or `src` attribute;
- code that holds a bracket pair and then `(` or a colon in a fenced block;
- no setext headings, carriage returns or HTML blocks
  other than comments, and each heading, fence, comment and block quote at
  column 0. The check refuses what it finds of these and names the line.

Text in an HTML comment is checked too.

The check lists the few exceptions, each with its reason: a planned path, a
former name, a path in another repository, or a name that is not a path.
Outside them, a former path appears only in text marked superseded.
`docs-sentinel` checks this with
[`scripts/check_spec_paths.py`](../../scripts/check_spec_paths.py); the
[decision record](ADR-spec-path-tiles.md) says why it reads no Markdown.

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

**Third-party notices (owner, 2026-12-24).** A release artifact and a
container image carry one file of third-party notices: the licence text and
attribution of every third-party crate the shipped module is built from,
generated in CI from the locked dependency set (`Cargo.lock`) and never
written by hand. A release that ships a built artifact or an image does not
ship without it. This rule adds to the
notices [module 06a](modules/06a-release-contract.md) asks an artifact to
retain and replaces none of them. *(Superseded 2026-12-25: "one file" is two, since
the Rust standard library's notices are not in the locked set and come from
the toolchain; and neither the generator nor a check for it existed, both
owed before the next release that ships a built artifact or an image.)* The stock package's build
writes the crates' notices and copies the toolchain's notices of the Rust
standard library
([third_party_notices.py](../../src/backend/access/lakehouse/third_party_notices.py)),
and `scripts/stock_package.sh collect` refuses a tarball without both. Still
owed before such a release: the same for the fork's own build, which installs
no such files; notices of the crates that the toolchain builds into the
standard library, that its own file does not name and that the crate list
does not hold either (`addr2line` and `object` for 1.100.0); and a judgement
that the files are sufficient.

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
  p99 of those operational observations where their count supports them. The receipt itself follows
  [the milestone TDD and smoke receipt format](10-testing.md#milestone-tdd-and-smoke-receipts).
- Record **at most three timed samples per arm** in a benchmark or
  qualification run (2026-12-17). A sample is one timed execution of one
  query or workload under one setting; an arm is one setting of a paired
  comparison, and a canary with no pair counts as one arm per query.
  Warmups and analyzed-plan executions are not samples. Three matched
  samples report a median and a min–max range; per-arm timing samples
  support no p95/p99 claim. Operational distributions, such as commit
  latency or pending age over a sustained load, are observations rather
  than samples and keep the percentile reporting of the bullet above; so
  are the load waves of `scripts/perf/memory_budget/matrix.py`.
  The runners in `scripts/perf`, `scripts/qualification` and the timing
  fixtures in `src/test/lakehouse/fixtures` default to three or fewer;
  `lakehouse_perf.py`, the `published_join*` runners, the reader-reuse
  fixtures and `managed-cut-pruning-scale.py` refuse more, and
  `scripts/perf/test_sample_caps.py` checks their refusals, acceptance
  and defaults (`lakehouse_perf.py`'s are checked in
  `test_pinned_receipt.py`). Three runners keep a larger count because
  their order design needs it, and each is a named exception:

  | Runner | Count per arm | Why |
  | --- | --- | --- |
  | `scripts/perf/embedded_pairs.py` | six alternating pairs after one warm-up pair | the two arms go first equally often; the 06f embedded comparison contract |
  | `src/test/lakehouse/fixtures/managed-projection-latency.py` | twelve pairs | two full rotations of the six case-position-order combinations (three cases × two orders) |
  | `src/test/lakehouse/fixtures/managed-cut-pruning-scale.py --profile-slots` | one block of four rounds (slot and ANALYZE controls) | four conditions balanced by position and predecessor |

  Paired runners alternate the first arm by attempt index; over an odd
  count one arm goes first once more often, which the fixed order makes
  reproducible. Three-arm runners use the three cyclic orders. A
  comparison between receipts states each side's sample count; receipts
  recorded earlier keep their counts, and their validators accept them.
  Where a runner still accepts the original count, reproducing a
  recorded receipt at that count (such as `--pairs 5` for the compaction
  `measured.json`, or seven passes for the 2026-12-14 inventory record)
  checks that record and is not a new benchmark run. Capped runners
  refuse counts above three, so their older receipts are checked by
  their validators, not by a replay.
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

### 10.2 Reserving shared machines (owner, 2026-12-27)

A shared machine is one that more than one session or agent, or the
owner's own services, use. The coordinating session is the one session
the owner has named to coordinate the others; it is not the coordinator
of §5, which is whichever session launched a reviewer. Where the owner
has named none, or it does not answer, ask the owner. No answer is no
reservation, and no other session grants one.

Reserve a shared machine with the coordinating session before a
benchmark or any other run whose times go into a receipt or a claim, and
before a large data load or a run meant to load the machine for more
than an hour. On a machine other than the one the session runs on,
reserve it also before a full build or a full test suite. Other builds
and tests on the machine the session runs on, however long they run,
need no reservation; they wait while a quiet reservation that the
session knows of is active there. A session, or an agent that no
session launched, that starts working on a shared machine asks once,
before its first build, test, server load or reviewer there, whether a
quiet reservation is active; it need not wait for the answer, and with
none it knows of no reservation.

- The request names the machine, what runs, what it reads or writes, the
  expected disk use and duration, and whether it needs quiet. A run that
  can pause between its steps, to give the machine to another
  reservation, says where; none of those points lies inside a paired
  comparison.
- A reservation that needs quiet holds its machine alone; reservations
  that need none may share one. Quiet means that no other session or
  agent builds, tests, loads a server or starts a reviewer on that
  machine. The coordinating session grants a reservation with a start
  and an expected end, and tells every session it knows of. For a quiet
  reservation each session it told confirms that it has paused, or says
  that it does not work on that machine, before the timed part starts.
  The coordinating session reports to the owner one that does not
  answer, and the timed part waits for that session or for the owner's
  word. The coordinating
  session reserves its own runs by telling the others in the same way.
- The holder says when the run ends, also when it fails or stops early.
  A reservation that has not reported by its expected end is checked
  with its holder by the coordinating session. If the holder does not
  answer, the coordinating session or the owner releases it and tells
  the others; nobody else takes it over.
- A reservation covers time on a machine and nothing else. It gives no
  access to credentials and no merge, which keep their own rules (§5,
  §6). It does not let the holder stop, restart or start a service
  that belongs to the owner or to another session or agent; those need
  the owner's word. A service whose origin the holder cannot tell
  counts as the owner's.
- The receipt of a reserved run names the reservation's start and end in
  UTC and what else the holder saw running on the machine. Receipts
  recorded earlier keep their form.
- A request, an answer or a receipt that is posted or committed here
  follows §5's limits on private details: it names a machine only by a
  name the repository already holds or by its role, and gives no local
  paths, addresses, user names, credentials or private resource names.
  Details that cannot be public go to the owner.
- An agent that cannot reach the coordinating session itself asks
  through the session that launched it. An agent working for the owner
  that no session launched, and that cannot reach the coordinating
  session either, asks in a comment on its own open pull request; one
  with no pull request, or one that posts from an account other than
  the one the sessions share, asks the owner. The coordinating
  session or the owner answers a comment there, from the account the
  sessions share, with a comment whose first line begins `Reservation:`
  and that either grants, with a start and an expected end, or refuses.
  A comment from any other account is neither a request nor an answer,
  and without a grant there is no reservation.

There is no list of reservations in the repository. Ask the coordinating
session.

## Superseded

2026-12-30 · §5 previously required identical file IDs even for
independent updates to the two progress ledgers. That repeated
CI on unrelated changes. Limit the exception to clean concurrent
text edits there and keep the original proof on all other files.

2026-12-27 · §10.2 as first merged by #690 stood for part of that day
and was corrected from that pull request's third review round. A holder
needed the owner's word to stop or restart any service "that its run did
not start", which by the letter covered a server its own session had
started earlier; the limit now holds only for a service of the owner or
of another session or agent. The trigger named "a run meant to last
hours" and exempted "builds and tests on the session's own machine"; it
now names a run meant to load the machine for more than an hour and
exempts other builds and tests there, however long they run, so a
benchmark is not exempt for being a test. Quiet bound sessions only, and
every session the coordinating session knew of confirmed a pause; quiet
now binds agents too, and a session may answer that it does not work on
the machine. An agent that posts from another account was told to ask in
a comment, which did not count as a request; it now asks the owner.

2026-12-20 · §5 distinguished prose-only and recorded-receipt PRs that no
code consumed (`high`) from all other changes (`xhigh`). All artifacts
now use `high`, so the required effort does not depend on file type,
workflow path filters, or whether code reads a document. The independent
adversarial review, empirical verification, CLEAN verdict, and green CI
requirements are unchanged.

2026-12-19 · §5 previously required fixing every preventive lexical edge
case before merge. For #423 only, the ratchet above replaces that requirement
for tracked synthetic Medium/Low limitations: extending a lexical guard into
a C compiler is not the acceptance criterion for shared read planning.

2026-12-17 · §3's table listed patches that are not in the tree, and
omitted the ones it carries. Of the 36 PostgreSQL files that then differed
from `postgres-base` outside the lakehouse directories, 26 had no exact
entry: 24 if the table's `src/backend/nodes/*` wildcard is counted. Removed:
a bootstrap `lakehouse` row in `pg_am.dat`, a `primnodes.h` field,
autovacuum dispatch in `autovacuum.c`, relfilenode-less relations in
`storage.c` and `smgr.h`, the root `meson.build` and `config/`. None of
those files differs from `postgres-base` on `lakehouse-dev`, and no commit
in its history put lakehouse content into them; the access method is
registered when the extension is installed, and the grammar never parsed
`FORMAT iceberg` (spec 02). Added: the table AM reloptions patch with its
docs, its test access module and the two files that register it,
`ruleutils.c`, `parse_clause.h`, `reloptions.h`, `outfuncs.c` and
`readfuncs.c` in place of the wildcard, the root `Makefile` and
`meson_options.txt`. `docs-sentinel` now reads the table against the diff
with `postgres-base` (`scripts/check_core_allowlist.py`), in both
directions. The GUC entry retired on 2026-11-20 moved out of the table
into a note.

2026-12-17 · §5's review gate required xhigh effort for every PR. A PR
whose every changed file is Markdown prose or a recorded receipt that no
`datalake-ci` path filter matches and no test, script, kit builder or
workflow opens now gets a high-effort review: its claims are checked
against receipts, links and the tree, which does not need the deeper
search a code change does. Every other change keeps the xhigh review.

2026-12-17 · §10's scale bullet reported p95 and p99 "where samples support them". With timing samples capped at three per arm, it now reports them for operational observations only.

2026-12-16 · §§1, 1a, 2 and 5 previously required a rebase and another
CI run whenever the target moved, even if the reviewed change stayed
identical. Repeated runs on busy branches cancelled successful work.
Reuse both gates under §5 when the qualified head and exact delta survive
a conflict-free merge. After an actual rebase, require the 2026-12-06
tree proof and identical review delta for reuse of the CLEAN verdict.
Changes to defaults under #169 and #184 illustrate
why independent file changes can still interact.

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
