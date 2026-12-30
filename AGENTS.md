# Lakehouse contribution rules

## Shared Arrow boundary

Follow the [Anvai Lake I/O rule](specs/lakehouse/RULES.md#shared-arrow-boundary).
Implement reusable data processing and I/O optimizations once in Anvai
Lake I/O. Exchange typed Arrow batches. Convert to PostgreSQL values
only in its adapter. Keep visibility, policy and execution in the host.
Test the shared path without PostgreSQL and check adapter parity.
Distinguish a reusable API from adoption by each wrapper.

## Portable planning

Follow the [scan ledger](specs/lakehouse/modules/06o-portable-advice.md)
and update it with each slice. Extend the existing 06l evidence input and
08d gates. Export scoped scan facts with uncertainty. Keep join advice,
visibility, costing and scheduling in the host. Preserve the existing
preferences wire. Start with PostgreSQL shadow checks. Python and
ProximaDB adapter work awaits separate restarts and consumer pins.

## GitHub polling

Wait at least five minutes (300 seconds) between GitHub status polls
to conserve API quota and tokens. Use one poller across agents, batch
PR and CI checks, and report only changes or blockers. Set any watch
interval to at least 300 seconds. Keep the required one-time checks
immediately before posting a verdict or merging.

## Landing

Before opening a PR or updating its head, [check for overlapping
paths](specs/lakehouse/RULES.md#check-overlap-before-publishing)
during local tests. Use cached information or the scheduled poll.
Flag shared paths and coordinate landing order where practical.
This advisory check leaves the merge gates below unchanged.

Follow [the repository rules](specs/lakehouse/RULES.md) for this fork.

When `lakehouse-dev` advances, keep the PR head unchanged. Reuse green
CI and the independent CLEAN review when GitHub reports a clean merge
and the delta check passes. Only concurrent text edits to
`PROGRESS.md` and `06o-portable-advice.md` can use the ledger exception.
Keep the full comparison for code and all other files. Follow the
[verification and fallback procedure in §5](specs/lakehouse/RULES.md#reusing-green-ci-and-a-clean-review)
before merging. Avoid a rebase or CI rerun solely for base movement.
A new head needs its own required checks. Respect merge holds.

An adversarial reviewer also posts its verdict and findings on the pull
request: a first line of exactly `VERDICT: CLEAN — merge approved` or
`VERDICT: NOT CLEAN — findings`, the reviewed head and base by full SHA,
then the numbered findings. While the head is the reviewed head, post a
comment review with
`gh pr review <n> -R anvai-labs/pgdatalake --comment --body-file <file>`;
once it has moved, post a plain comment with
`gh pr comment <n> -R anvai-labs/pgdatalake --body-file <file>`. Always
name the repository: `gh` may otherwise pick the `upstream` remote. The
repository is public: post no credentials, local paths, private host
names or other private details, and put `@` names in backticks. The
comment records the review and does not replace the gate; see
[the verdict on the pull request](specs/lakehouse/RULES.md#5-commit--pr-rules-this-repo).
