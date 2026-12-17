# Anvai Lake integration qualification

Start each new qualification run from the [core release gate matrix](08a-core-release-gates.md). It names the independent oracle, exact multiplicities, failure point and expected recovery evidence.

**Read** [shared contracts](00-integration-contracts.md) and the [milestone smoke protocol](../10-testing.md#milestone-tdd-and-smoke-receipts). **Own** shared test fixtures, stateful catalog fake, deterministic barriers, CI orchestration, cold-room receipts and `scripts/perf/`. Each provider/consumer owns its own unit and SQL regression changes.

## Test layers

| Layer | Required output |
|---|---|
| Shared fixture | Versioned inputs and exact expected outputs for both provider and consumer, based on [contract-v1.json](fixtures/contract-v1.json). Add large ID/null/error vectors before wire changes. |
| Isolated module | Failing test on the parent, passing module test, and a stub using the same shared interface as production. Fake clocks for scheduling and deterministic barriers for races. |
| End to end | Assertion build with SQL, Lakekeeper, actual Iceberg files, and an independent reader. Include a stock package test where supported. Compare ordered rows or typed multiset results and specific snapshot IDs. Gate unsupported input with a negative case. |
| Milestone | Clean build, fresh install and upgrade where relevant, repeated smoke checks and separately measured release-build performance. Archive exact SHA, dataset, toolchain, engine/catalog versions and raw test/measurement receipts. |

## First integration scenarios

1. Resolve one snapshot and independently verify exact FDW and managed published results. Use old and new pins, schema mapping, existing delete files and empty projection.
2. Verify managed current view with concurrent publish and backend failure between catalog and local finalization. Exercise both overlay directions and the 65-relation regression. Assert exact logical rows and exactly one published operation.
3. Prove COW fail-closed and then delete-safe rewriting. Verify a still-live file with changed deletes forces rejection or correctly qualified replan. Check that historical rows stay intact.
4. Start the qualification benchmark only after datasets and digests match. Collect planning/first-row and full query latency, CPU, HEAD/GET count, bytes, decoded groups, peak RSS, FFI transport, foreground commit, publication lag and external visibility. Record real timeouts. Compare with optimization disabled and include controlled cache states.

Only one change modifies the shared fixture vocabulary and CI integration while modules consume it. Treat capability receipts as PASS, FAIL or NOT RUN. A green component suite permits integration. Release qualification requires the positive path and failure cases for the advertised capability.

## Pinned performance receipt

The [canary runner](../../../scripts/perf/README.md#pinned-tpc-ds-qualification)
accepts a trusted independent-engine oracle for either the default TPC-DS
q1–q3 canaries or the q1/q9/q10 read-I/O workload. Both use version 1
oracles. The default requires its existing eight table bindings. The
read-I/O workload requires ten bindings, including the q9 `reason` table
and q10 `customer_address` and `customer_demographics`. Missing or floating
bindings fail before timing. The oracle records the dataset, engine
version, locators and explicit Iceberg snapshot IDs, bound REST/S3 server
identities, exact result multiplicity, typed row digest and SQL hashes.
Use PREPARE to hold relation locks before inspecting local attachments
without starting an FDW scan. Run
against a fixed catalog/profile, server mapping and fixture schema. Validate
every timed result against the same oracle. Keep raw elapsed samples and the
first mismatch or SQLSTATE per query in a fresh JSON output file. Bind the surrounding
deployment receipt to the supplied source SHA and package digest.

Use the median and range of three verified samples per arm ([RULES §10](../RULES.md#10-cloud-and-runtime-evidence)); per-arm timing samples support no p95/p99 claim.
A missed or failed sample prevents a passing canary. Keep CPU, RSS, I/O,
network request counts and independently established cache state in the
deployment receipt. The runner captures PostgreSQL settings and client wall
clock. Record warmup separately from observed cache behavior. When the
backend exposes its block counters, report the change in hits, misses and
fetched bytes for each completed attempt, including mismatches and
timeouts recovered through a savepoint. A lost connection or failed
savepoint cleanup leaves the final counters unavailable. Keep the
original failure and omit the delta in those cases.

## Superseded

2026-12-17 · The canary summary took the median after five verified samples and nearest-rank p95/p99 after 100. RULES §10 now caps a run at three timed samples per arm; the runner reports median and range from three.
