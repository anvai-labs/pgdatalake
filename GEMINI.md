# Lakehouse contribution rules

Follow [the repository rules](specs/lakehouse/RULES.md) for this fork.

When `lakehouse-dev` advances, keep the PR head unchanged. Reuse green
CI and the independent CLEAN review when a conflict-free merge preserves
the exact reviewed and tested delta. Follow the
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
