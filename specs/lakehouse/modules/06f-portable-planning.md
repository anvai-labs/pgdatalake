# Portable planning and embedded comparison

**2026-12-16 · Decision under [06e stage B](06e-lake-io-transition.md).**
Extract file grouping inside the existing workspace first. Keep the
[02d public interface](02d-embedded-published-reader.md#file-tiles-for-host-scheduling)
and one source of truth for both PostgreSQL paths and embedded plans.

```text
 FDW / managed published base        Rust plan.tiles (optional native host)
              |                                       |
              +--- pgdatalake-core: admitted tasks ---+
                                |
                 slice, start, size accessor, limits
                                v
                     anvai-io-plan (std only)
                                |
                  ordinal interval + known bytes
                                v
         existing host dispatch, live checks and per-file reads
```

The host authenticates and grants. The Reader validates the exact input,
applies deletes and owns object leases. The planner accepts no credentials,
catalog client, file paths or permission decisions. It cannot create a task
or authorize a read. Python can drain a serial plan without scheduling tiles.
Neither a faster serial scan nor new parallelism follows from this extraction.

## Experiments and choices

[Local extraction and mutation evidence](fixtures/portable-plan.md)

| Thought experiment | Failure to prevent | Decision and check |
|---|---|---|
| A consumer builds both workspace members together | Cargo unifies host features, including mutation support | Keep separate locked invocations and the [installed API checks](reader-conformance.md). Check the selected graph. Splitting the policy out does not isolate the whole Reader. |
| A 5-byte target receives 2, 3, 8, unknown, 1 | A draining iterator can consume and lose the first rejected file. A global bin pack can reorder tasks. | Borrow the slice. Return intervals `[0,2)`, `[2,3)`, `[3,4)`, `[4,5)`. Advance only by the accepted prefix. One lookahead is legal inside the file cap. |
| Two files total more than u64, or an empty suffix is requested | A wrapped total admits more work. A zero-length tile can spin. | Stop before overflow. Unknown or nonpositive size and oversized files travel alone. Out-of-bounds starts return no tile. A zero byte target still advances. |
| A grant changes after grouping or a deletion vector refers to absolute positions | Treating coverage as authorization or splitting a file changes visible rows | Keep [02f](02f-file-reader-dispatch.md) and [23](../23-reader-reuse.md) checks at open and delivery. Coverage carries neither grants nor row positions. |
| A stock operator edits only the new crate | A stale static library survives an incremental build | Track the crate's manifest and Rust inputs in PGXS. Meson already invokes Cargo on each build. Check both detached source bundles. |

A module-only split has no dependency check at the compiler boundary.
A separate repository now would require simultaneous source, lockfile and
packaging changes before a portable release has qualified. Use one private
workspace member with no dependencies or optional host features. Preserve
the public type paths through re-exports. Keep the current 32-file and
64 MiB limits. Whole-file size guides assignment only. It cannot cap
compressed ranges, decoded memory, worker count or spill.

## Order and stop conditions

1. Keep a baseline build from the exact parent, retain the existing snapshot
   vectors, compare coverage, and check detached stock and workspace builds.
   Stop on changed coverage, altered ABI, lost capability checks or missing
   packaging inputs. Exercise both sides of an exact byte boundary.
2. Run the installed wheel against the same local immutable input before
   and after extraction. Separately exercise a caller that actually requests
   tiles. Record the resolved features and artifact identity. Keep the
   ProximaDB pin unchanged until its own locked adapter and host pass.
3. After host admission stabilizes, separate a storage interface only when
   two independent consumers can use it. Keep [21a](21a-instance-ranges.md)
   owner lifecycle and PostgreSQL callbacks outside portable code. Preserve
   per-open validation, cancellation, retained memory and spill accounting.
   Test owner loss and revocation before moving range policy.
4. Qualify Reader and Writer independently under [06a](06a-release-contract.md)
   and [05d](05d-parquet-emission.md). The host retains commit and recovery.
   Rehearse rollback before considering an origin move. Never install a new
   Reader in a running comparison.

### Parquet range planning after #381 · 2026-12-16

**Decision.** Move only the deterministic grouping of touching projected
chunks into the existing private planner. Both queued and synchronous
opens can reach the same Parquet reader. Keep a single calculation for
the PostgreSQL and standalone callers. This step leaves the storage
interface in place. Crossing the process boundary to plan a handful of
offsets would add a service dependency to every local job.

```text
 admitted open -> reader validates footer, projection, deletes, page indexes
                         |
                 eligible single row group
                         |
                 ranges + window allowance
                         v
              anvai-io-plan::parquet
                         |
                 runs + residual allowance
                         v
 reader retains bytes, checks grant and cancellation, issues requests
```

* Keep [02c](02c-parquet-range-delivery.md) eligibility and all reads
  in the caller. In particular, an active #381 read budget bypasses this
  speculative path. Moving the memory ledger or opening storage inside
  the planner would bypass host admission or duplicate authority.
* Accept at most 64 ordered, positive projected ranges from one object,
  within the data interval after the four-byte magic and before the
  footer. Reject malformed geometry or an invalid allowance atomically.
  Declining the optimization leaves the reader's original windows intact.
* Try each touching extension in order. Stop at the first gap or failed
  extension, even if a later chunk could release more slots. Two or more
  chunks may share at most 2 MiB. Reserve 256 KiB per remaining ordinary
  slot when extending. Charge whole runs, including any suffix already
  received with the footer. Never enlarge the remaining ordinary windows.
  Total planned retention cannot exceed the offered budget or 4 MiB.
* A one-byte gap can hide an unprojected value. Never bridge it to save
  a GET. A footer prefix can save transfer but cannot be spent twice.
  A rejected plan conveys no authority to fetch any offset. Keep the
  validator, actual retained memory, prefetch queue and owner lifetime
  in the reader. No new callback, format claim or read default.

## Embedded demonstration contract

Use the same immutable Iceberg snapshot, projected IDs, physical layout
and complete predicate for the installed Python Reader and Python DuckDB.
Include metadata opening in both timed arms and drain owned Arrow batches
to the same consumer. Check typed results with an independent Iceberg and
Arrow oracle outside timing. Reject wrong snapshots, missing rows,
multiplicity or NULL changes, early stops and mismatched types. Predicate
evidence permits skipping work. The host still evaluates the exact filter.
Record any unsupported operation rather than falling back to raw Parquet.

Start with local SF1 correctness and a nullable narrow projection. Then
vary projection width and selectivity on SF10 and SF100. Compare one CPU
first, then equal ceilings of four and sixteen with actual utilization and
memory recorded. Separate a process restart, a warm process and a warm OS
page cache. Fresh processes alone do not prove cold disk. Alternate paired
order with at least five successful measured pairs per cell after warm-up.
Retain all failures and individual samples. Report wall time through EOF,
CPU time, peak RSS, time to first batch, bytes, requests by class, spill,
cache state, build hashes and [cost coverage](../RULES.md#101-benchmark-cost-reporting-2026-12-15).
Keep replay, rollout and comparison results distinct. Withhold performance
and cost claims for correctness-only trials, contention, incomplete
metering or unequal inputs. An embedded scan cannot establish SQL engine,
distributed execution or service performance. PostgreSQL and ProximaDB
each require a separate experiment with their own matching frontend.

### First correctness control · 2026-12-16

The [projection control](../../../scripts/perf/embedded_projection.py)
opens a trusted, immutable local Iceberg v2 publication. Run separately
in each installed wheel environment. Supply a JSON object keyed by
`store_sales`, with the approved directory `root`, matching file URI
`published_root`, `metadata_uri` below its metadata directory, lowercase
`metadata_sha256`, `table_uuid`, decimal string `snapshot_id` and integer
`schema_id`. Use the current snapshot and its current schema. This fixture
expects an optional long column named `ss_sold_date_sk` of low cardinality.
The binding, manifest hierarchy, file locations and content must be trusted
and frozen by the operator. An in-process test grant and a metadata digest
alone cannot establish that property. Never use untrusted tables as input.

```sh
python scripts/perf/embedded_projection.py "$bindings" --duckdb
```

Use PyIceberg and Arrow for the reference. DuckDB and its preinstalled
Iceberg extension are optional. The two consumers drain the projected column
and compare every value count, including NULL, against the reference.
Memory for the histogram grows with distinct keys. This control cannot
test row order, general joins, parallel scheduling or remote cache reuse.
It reports elapsed time for the combined verification run including imports
of the readers, hashing and the oracle. It cannot rank engines or establish
a speedup. See [local records](fixtures/embedded-projection.json).

## Superseded

**2026-12-16 · Single-crate packaging.** The historical
[detached Cargo probe](fixtures/reader-conformance/README.md) extracted
only pgdatalake-core. That route no longer works. Cargo removes path
dependencies when packaging a crate for a registry. A version string
alone would refer to an unpublished planner. Use the [complete workspace
ZIP](reader-conformance.md#verify-and-run) or the full pinned Git source.
Preserve sibling paths and lock the actual consumer graph. Reconsider
registry publication only at the 06a release gate. Moving the planner
back into a second copy of the core would undermine the shared policy.
