# Lakehouse contribution rules

Follow [the repository rules](specs/lakehouse/RULES.md) for this fork.

When `lakehouse-dev` advances, keep the PR head unchanged. Reuse green
CI and the independent CLEAN review when a conflict-free merge preserves
the exact reviewed and tested delta. Follow the
[verification and fallback procedure in §5](specs/lakehouse/RULES.md#reusing-green-ci-and-a-clean-review)
before merging. Avoid a rebase or CI rerun solely for base movement.
A new head needs its own required checks. Respect merge holds.
