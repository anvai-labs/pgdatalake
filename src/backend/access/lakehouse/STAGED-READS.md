# How to control memory and temporary files for staged reads

**Start with the plan.** A managed table can have unpublished rows in its
PostgreSQL ledger and published data in Iceberg. This guide covers the
unpublished rows on the fork. A sort, hash join or materialization above
either scan has its own PostgreSQL memory and spill behavior.

## Where the bytes go

```text
PostgreSQL chooses visible segments and required columns
  -> Anvai Lake I/O validates the payload and builds projected Arrow batches
       -> whole batches that fit stay in memory for rewind
       -> from the first batch that cannot fit, the suffix goes to Arrow IPC
            -> PostgreSQL writes temporary storage and handles cleanup
  -> replay retained buffers, then decode overflow in order
  -> convert to PostgreSQL values when the executor asks for rows
```

A narrow projection can save space. A LIMIT still requires validating every
stored value in the selected segments. The reader can share the buffers of
a retained batch on replay. Overflow already incurred serialization by the
time it reaches the PostgreSQL tuplestore. The tuplestore therefore has a
zero payload allowance. Giving it another `work_mem` allowance would
duplicate the budget and still require IPC decoding. Temporary buffers,
schema, scratch space and other executor work still consume memory.

## Which setting should I use?

| Symptom | Control | Scope and tradeoff |
|---|---|---|
| Staged batches spill | `work_mem` | Session or transaction, 4 MiB PostgreSQL default. Caps each staged prefix. Also changes workspace for every applicable operation in each process. |
| Owner refuses retention | `lakehouse.memory_budget` and `lakehouse.memory_total_kb` | Preloaded Linux fork. Tracking defaults off. Choose a nonzero total before enabling at server startup. Reload to adjust the total. Zero under tracking permits no new bytes. |
| Other reads need guaranteed headroom | `lakehouse.memory_execution_reserve` | Server reload, 0 to 0.9, default 0.25. Increasing it protects more tracked execution capacity and leaves less space for retention. It cannot supply a PostgreSQL sort. |
| A hash or sort spills | `work_mem` and `hash_mem_multiplier` | Test a scoped change on the affected query. The multiplier only applies to hashes. Count simultaneous operators, workers and clients before raising defaults. |
| Temporary disk use must be bounded | `temp_file_limit` | Privileged setting per process. The default of -1 is unlimited. Zero can fail a spilling query with SQLSTATE 53400. Private and instance range caches have separate limits. |

With tracking enabled, a completed Arrow batch can trigger a reservation.
The reader starts with a target of up to 1 MiB and doubles as needed,
bounded by `work_mem`. A larger batch can raise a step to the size needed
for that batch. The owner can offer fewer bytes from the space still free
under both the total and the retention ceiling. Only a confirmed grant
covers a batch. A smaller offer allows one follow-up request. If another
reader wins that space, overflow starts. Previous batches stay available.

Grants live across rewinds and parallel claim changes. Closing a scan
queues their release. This can reserve unused bytes, add ledger records
and require extra local owner calls on large scans. A refused request can
be followed by a successful smaller grant. Check temporary writes as well
as refusal counters. There is no guaranteed equal division among readers.

## Check a query

Run these checks in the workload session. The second query requires the
preloaded fork and access to its statistics. The owner reports tracked
allocations across clients. Compare the live values with the settings
after a reload.

```sql
SELECT name, setting, unit, context, source, pending_restart
FROM pg_settings
WHERE name IN ('work_mem', 'hash_mem_multiplier', 'temp_file_limit',
               'lakehouse.memory_budget', 'lakehouse.memory_total_kb',
               'lakehouse.memory_execution_reserve')
ORDER BY name;

SELECT lakehouse.cache_memory_stats()->'owner'->'memory';
```

For an existing staged table, substitute a representative read below.
`EXPLAIN ANALYZE` executes it. Compare the original and changed runs
with the same visible rows and projection.

```sql
BEGIN READ ONLY;
SET LOCAL work_mem = '8MB';
EXPLAIN (ANALYZE, BUFFERS, TIMING OFF)
SELECT sum(id), sum(length(val)) FROM staged_example;
ROLLBACK;
```

Count the root's temporary blocks once. Parent totals include child
activity. Look for external sorts, multi-batch hashes and temporary
writes on the scan. A pure aggregate over an unpublished fixture helps
isolate the staged path. Multiply blocks by `SHOW block_size` for bytes.
A file's size at close can differ from cumulative bytes written.

## Reproduce the spill boundary

The [spill check](../../../../scripts/perf/staged_spill.py) starts and
removes a private socket-only PostgreSQL cluster with publication disabled.
On Linux, use Python 3.11 or newer with psycopg2, run as a non-root
user and pass the installation prefix of a trusted fork build with
8 KiB blocks. Use the same script for each build.

```sh
python3 -B scripts/perf/staged_spill.py --prefix "$FORK_PREFIX" > spill.jsonl
```

The first record identifies the server and extension binaries by SHA-256.
The next 42 records cross three execution reserves and 14 workspace limits.
Three records hold a cursor open while a second connection reads. The last
records a deliberate failure at zero temporary file capacity. Check the
exit status as well as the output. The driver verifies live limits, sums,
row counts, release after closing the readers and recovery after failure.

The following local results compare
[reader.2](https://github.com/anvai-labs/pgdatalake/releases/tag/v0.1.0-reader.2)
with demand-based growth on a disposable Linux fork. Six inserts of 2,000
rows each supplied a bigint key and 128 ASCII characters per row. Both
columns were read. The tracked total was 16 MiB, with no other readers
in the first four cases. Counts are temporary **blocks written** from
the root plan for the aggregate.

| Execution reserve | Workspace per scan | Earlier build | Demand-based growth |
|---:|---:|---:|---:|
| 25% | 8 MiB | 0 | 0 |
| 75% | 4 MiB | 0 | 0 |
| 75% | 4 MiB + 1 KiB | 208 | 0 |
| 90% | 8 MiB | 208 | 3 |
| 75%, second reader with a cursor already open | 4 MiB | 208 | 0 |

At 75%, retention could use at most 4 MiB. The earlier build asked for
the whole workspace. Increasing it just beyond 4 MiB therefore sent every
batch to disk. With two readers at 4 MiB each, the first held all 4 MiB
on the earlier build. It held 2 MiB with growth, leaving room for the
second. Both returned all 12,000 rows. A 64 KiB limit still forced spill,
and disabling temporary files then raised the expected error.

These results check storage behavior for one synthetic shape. Different
row widths, projection, ledger pressure, allocator behavior or concurrency
can change the boundary. This check measures neither latency nor cloud
cost. Published Iceberg scans and the PostgreSQL workspace used by sorts
and joins require separate measurements.

See the [settings reference](../../../../specs/lakehouse/modules/02i-settings-reference.md)
and [memory accounting rules](../../../../specs/lakehouse/modules/21a-instance-ranges.md#memory-budget--2026-12-15).
