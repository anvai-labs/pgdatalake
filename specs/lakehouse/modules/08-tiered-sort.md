# Tiered sorted rewrite

**Proposed · 2027-01-01. Not implemented.** Extends the
[sorted rewrite](08-sort-aware-rewrite.md#implemented-operator-slice) ·
[Technical debt](../TD-sort-aware-rewrite.md)

## Problem

`strategy => 'sort'` takes every file. After an append of 0.8 MB it
[wrote about 50 MB](fixtures/sort-rewrite-20261231.md#cost-of-a-repeated-sort).
The cost of a repeated sort follows the size of the table, not of the change.

Taking only the files whose key ranges overlap does not solve this. New rows
that are spread over all keys overlap every file, so the whole table is taken
again.

## Decision proposed

Add `strategy => 'sort_tiered'`. It merges new data into a larger sorted group
only when the new data weighs at least a quarter of what would be rewritten.
Until then a key may be in a few files instead of one. `sort` and `binpack`
stay as they are.

| New rows, 0.1% of the table each time | Sort | Written / appended | Files per key, mean (worst) |
|---|---|---:|---:|
| over all keys | whole table | 1075.5 | 1.00 (1.0) |
| | overlapping files | 1075.5 | 1.00 (1.0) |
| | tiers, 1/4 | 7.5 | 3.26 (5.0) |
| in the same 5% of the keys | whole table | 1075.5 | 1.00 (1.0) |
| | overlapping files | 125.5 | 1.00 (1.0) |
| | tiers, 1/4 | 8.2 | 1.08 (1.1) |
| rising keys | whole table | 1075.5 | 1.00 (1.0) |
| | overlapping files | 1.0 | 1.00 (1.0) |
| | tiers, 1/4 | 3.6 | 1.00 (1.0) |

These figures come from a [model](../../../scripts/perf/compaction/sort_selection_model.py),
not from a table: 100 sorted files, then 150 appends with a sort after each.
Over all its patterns and both append sizes, a quarter writes at most 8.4 times
the new data and leaves a key in at most 5 files. A half writes less (6.5) and
leaves 6. A tenth writes up to 17.3 and leaves 3. The ratio is fixed at first.
A setting can follow when a real workload asks for one.

## Selection

All inputs come from the manifests at the pin: size, data sequence number,
`sort_order_id`, and the bounds and NULL count of the first key.

1. **Range.** The closed range of the first key. NULLs extend it to the end
   where the order puts them. Without bounds or a NULL count that end is open.
2. **Run.** Files that carry the order ID, share a data sequence number and do
   not overlap form one sorted run. They may share an end point, since a key can
   continue in the next file. Any other file is a run of its own.
3. **Start.** All files without the order ID. If there is none, the smallest run.
4. **Merge.** Go through the other runs, smallest first. Take the files of a run
   that overlap the range taken so far, if the bytes taken are at least a quarter
   of those files. Stop at the first run that is too large.
5. **Neighbours.** Take the next file below or above under the same ratio if one
   output file can hold the result and no other file lies in the gap. This keeps
   rising keys from leaving a trail of small files.
6. **Nothing to do.** If a start from a sorted run joins nothing, try the next
   larger run. If none joins anything, the status is `noop`.

Equal sizes are ordered by sequence number and then by path, so the same pin
always gives the same selection. `max_input_file_bytes` removes files before
step 2. `min_input_files` and `min_input_bytes` apply to the result.

## What stays true

- **Order claims.** An order ID speaks about one file. Files that are not taken
  keep their entries, and each new file is checked by the encoder as today. No
  claim about the whole table is made, and none may be derived.
- **Wrong statistics.** Bounds and order IDs of other writers only steer the
  choice. If they are wrong the choice is worse. The rows are sorted and checked
  again, so the result is still correct.
- **Identity and recovery.** The operation ID names `sort_tiered/v1`, the ratio
  and the limits. A retry derives the same selection from the pinned snapshot.
  The child check already proves that all other files are unchanged.
- **Limits.** A merge into a large run can need more memory or spill than the
  calls before it. It then fails with `53400` before the first upload. It does
  not quietly take less.
- **Refusals.** Row security, deletes, partitions and unsupported orders stay
  refused. Governed maintenance stays closed.

The new value needs no change of the SQL function and no extension version.

## Limits of the design

- A read of one key touches up to about five files where a full sort leaves one.
  A full `sort` remains the way back to one.
- Only the first key steers the selection. If it has few values, most files
  overlap. The tiers still bound the writing, but reads gain little.
- The cost depends on sorting often. One call on a table with many unsorted
  files takes all of them, as `sort` does.
- Old files stay until snapshots expire. Less is written, so less is retained.

## Gates

| Gate | Witness |
|---|---|
| Selection | Rust tests without PostgreSQL: order independence, ties, NULLs at both ends, missing and wrong statistics, shared end points, one key over many files, limits of `bigint` |
| Agreement with the model | The Rust selection and the model choose the same files over the model's patterns |
| Correctness | `sort-rewrite-check.py` with the new strategy: rows, order, claims, untouched files, replay, lost reply, refusals. `rewrite-crash-check.py` with one tiered case |
| Cost | On a real table, 30 appends of 1%, over all keys and in one range: at most 10 times the new data written and at most 5 files per key |
| Reads | Bytes and row groups for one key after each step, against `sort` and no sort |

## Alternatives

- **Overlapping files only.** Cheapest for rising keys. As costly as a full sort
  when new rows are spread out.
- **Limit by overlap depth.** Merge once a key is in more than N files. It says
  nothing about the size of the files, so one small file can still pull in a
  large run.
- **Partitions.** Bound the cost by splitting the table. They need transforms and
  layout changes, which this writer refuses today.
