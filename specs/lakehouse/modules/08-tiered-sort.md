# Tiered sorted rewrite

**Implemented · 2027-01-01** for explicit calls by the owner, opt-in, in
[train R2](../12-roadmap.md#where-each-milestone-item-goes). Extends the
[sorted rewrite](08-sort-aware-rewrite.md#implemented-operator-slice) ·
[Technical debt](../TD-sort-aware-rewrite.md)

## Problem

`strategy => 'sort'` takes every file. After an append of 0.8 MB it
[wrote about 50 MB](fixtures/sort-rewrite-20261231.md#cost-of-a-repeated-sort).
The cost of a repeated sort follows the size of the table, not of the change.

Taking only the files whose key ranges overlap does not solve this. New rows
that are spread over all keys overlap every file, so the whole table is taken
again.

## Decision

```sql
SELECT * FROM lakehouse.rewrite_data_files(
  'sales.orders', snapshot_id => 123456789, strategy => 'sort_tiered',
  min_input_files => 1, dry_run => false);
```

`strategy => 'sort_tiered'` merges new data into a larger sorted group
only when the new data weighs at least a quarter of what would be rewritten.
Until then a key may be in a few files instead of one. `sort` and `binpack`
stay as they are.

| New rows, 0.1% of the table each time | Sort | Written / appended | Files per key, mean (worst key) |
|---|---|---:|---:|
| over all keys | whole table | 1075.5 | 1.00 (1) |
| | overlapping files | 1075.5 | 1.00 (1) |
| | tiers, 1/4 | 7.5 | 3.26 (5) |
| in the same 5% of the keys | whole table | 1075.5 | 1.00 (1) |
| | overlapping files | 125.5 | 1.00 (1) |
| | tiers, 1/4 | 8.2 | 1.08 (4) |
| rising keys | whole table | 1075.5 | 1.00 (1) |
| | overlapping files | 1.0 | 1.00 (1) |
| | tiers, 1/4 | 3.6 | 1.00 (1) |

These figures come from a [model](../../../scripts/perf/compaction/sort_selection_model.py),
not from a table: 100 sorted files, then 150 appends with a sort after each.
Over its four patterns with appends of 0.1% and 1%, a quarter writes at most 8.4
times the new data and leaves a key in at most 5 files. A half writes less (6.5)
and leaves up to 7. A tenth writes up to 17.3 and leaves 3. The ratio is fixed at
first. A setting can follow when a real workload asks for one.

Both costs grow slowly as appends get smaller against the table. With appends of
0.01% over all keys, a quarter wrote 9.9 times the new data and left up to 6
files per key after 1,000 appends, and 11.3 times and 7 files after 3,000.

## Selection

All inputs come from the manifests at the pin: size, data sequence number,
`sort_order_id`, and the bounds and NULL count of the first key.

1. **Range.** The closed range of the first key. NULLs extend it to the end
   where the order puts them. Without bounds or a NULL count that end is open.
2. **Run.** Files that carry the order ID, share a data sequence number and do
   not overlap form one sorted run. They may share an end point, since a sort can
   split a key over several files. Any other file is a run of its own.
3. **Start.** All files without the order ID. If there is none, the smallest run.
4. **Merge.** Go through the larger runs, smallest first. Take the files of a run
   that the range taken so far covers, if the bytes taken are at least a quarter
   of those files. Stop at the first run that is too large. A file is covered if
   it shares more than an end point with the range or lies within it. A file that
   only begins where the range ends stays, or each call would pull in the next.
5. **Neighbours.** Take the next file below or above under the same ratio if one
   output file can hold the result and no other file reaches into the gap between
   them, or across the point where they meet. This keeps rising keys from leaving a trail of small files.
6. **Progress.** A start from a sorted run counts only if it gains something.
   Otherwise start from the next larger one, and if none counts the status is
   `noop`. There are two gains:
   - It takes at least two runs whole.
   - The taken files together span at least a quarter more keys than the range
     they cover. NULLs count as the next key beyond the values of the table.

   The start is used up and the output is one run, so no call without new data
   adds a run. The first gain leaves fewer. The second lowers the sum of all
   spans, since the output covers its range at most once. So such calls come to
   an end. A start never takes a smaller run: that would rewrite much for little.

Equal sizes are ordered by sequence number and then by path, so the same pin
always gives the same selection. The code is `select_tier` in
`anvai-io-writer`, without PostgreSQL. Each start looks up the files near it in an
index instead of reading all files, and a cancel can end the search. After two
million looks it leaves out more and more starts. A very large table of sorted
files can then get a `noop` although some start would have counted. `max_input_file_bytes` removes files before
step 2. `min_input_files` and `min_input_bytes` apply to the result.
The default of three files leaves a single new file alone.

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

- A read of one key touches several files where a full sort leaves one: up to five
  in the cases above, and more when each append is a smaller part of the table. A
  full `sort` remains the way back to one.
- Only the first key steers the selection. If it has few values, one value can
  fill many files and reads gain little.
- One call after each append is the intended use. To clean up many groups that
  overlap in part, call `sort` once. Repeated tiered calls get most of the way, but
  each is a commit and there can be hundreds. In a simulation, 2,513 files took
  217 calls until `noop`, which wrote 0.94 times the table in all.
- Sorted groups that overlap only a little stay as they are until new data comes.
  A few keys far from all others can hide a larger overlap, because spans are
  measured in key values.
- The cost depends on sorting often. One call on a table with many unsorted
  files takes all of them, as `sort` does.
- Old files stay until snapshots expire. Less is written, so less is retained.

## Gates

| Gate | Witness |
|---|---|
| Selection | Rust tests without PostgreSQL: order independence, ties, NULLs at both ends, missing and wrong statistics, shared end points, one key over many files, limits of `bigint`. Random tables agree with a plain reading of the rules. Tables of 1 to 10 keys keep each key in at most 6 groups over 60 appends, and more over longer series. Groups that overlap in part are merged. Calls without new data end |
| Agreement with the model | `tiers_tests.rs` repeats the model with the real selection for three of its four patterns, without the random one. Cost and files per key agree within 6% |
| Correctness | `tiered-sort-check.py`: rows, order, claims, untouched files, lost reply, replay, stale call, managed tables, row security. `rewrite-crash-check.py` crashes a tiered sort at every request |
| Cost | 30 appends of 1% to a real table: at most 10 times the new data written and at most 5 files per key. [Result](#measured) |
| Reads | `sort_read_cost.py`, by hand: files, row groups and bytes for one key, against `sort` and no sort. [Result](#reads-of-one-key) |

## Measured

`python3 src/test/lakehouse/fixtures/tiered-sort-check.py 30` on one arm64 macOS
machine with the local smoke stack. 100,000 synthetic rows, 110.8 MB in sorted
files of 32 MB, then 30 appends of 1% with a tiered sort after each. CI runs 10.

| New rows | Appended MB | Written MB | Written / appended | Most files for one key |
|---|---:|---:|---:|---:|
| over all keys | 33.3 | 156.2 | 4.7 | 4 |
| in the same 5% of the keys | 33.3 | 153.7 | 4.6 | 3 |
| rising keys | 33.3 | 168.4 | 5.1 | 1 |

A full sort writes the whole table each time, at least 110.8 MB for 1.1 MB of new
rows. Times were not measured, and no real workload was run.

### Reads of one key

`python3 scripts/perf/compaction/sort_read_cost.py 30 all`, then `same` and
`rising`, on the same stack and with the same rows. Each figure is the mean of 8
keys. A lookup has `WHERE scope = <key>`, a serial plan, a new session and no
cache between backends. It reads either the wide text column too, or only the two
integer columns. A relay in front of the object store counted the bytes of data
files, footers included. Row groups hold 5,000 rows, about 5.5 MB, and nothing is
compressed. "Never sorted" is one file of 20 row groups and then the 30 appends.
The other layouts start with the sorted files.

| New rows, and the key read | Layout | Files read | Row groups | Wide MB | Narrow MB |
|---|---|---:|---:|---:|---:|
| over all keys, any key | never sorted | 31.0 | 50.0 | 144.1 | 2.486 |
| | sorted once, then 30 appends | 31.0 | 31.0 | 38.0 | 1.011 |
| | tiered sort after each append | 4.0 | 4.0 | 9.5 | 0.281 |
| | full sort at the end | 1.0 | 1.0 | 5.1 | 0.072 |
| in the same 5%, a key there | never sorted | 13.0 | 32.0 | 124.1 | 1.929 |
| | sorted once, then 30 appends | 13.0 | 13.0 | 17.6 | 0.454 |
| | tiered sort after each append | 2.0 | 2.0 | 7.4 | 0.120 |
| | full sort at the end | 1.0 | 1.0 | 4.7 | 0.045 |
| rising, a key among them | never sorted | 1.0 | 1.0 | 1.1 | 0.016 |
| | sorted once, then 30 appends | 1.0 | 1.0 | 1.1 | 0.016 |
| | tiered sort after each append | 1.0 | 1.0 | 4.7 | 0.083 |
| | full sort at the end | 1.0 | 1.0 | 4.7 | 0.083 |
| in the same 5% or rising, another key | never sorted | 1.0 | 18.4 | 101.8 | 1.433 |
| | each of the other three | 1.0 | 1.0 | 4.7 | 0.082 |

- With new rows over all keys, a lookup after tiered sorts reads a quarter of the
  bytes that it reads when the appends are left alone, and 1.9 times those after a
  full sort. A narrow lookup reads 3.9 times those after a full sort. Most of that
  is the integer columns of one more row group in each file. Footers and indexes
  are the smaller part.
- With rising keys a sort makes a lookup of a new key read more, 4.7 MB instead of
  1.1. Each append is a small file with its own keys already, and its row group is
  smaller. A sort only lowers the number of files there.
- A file is read if its range holds the key, also when no row does. Of the 13 files
  in the second group, 7 hold the key.
- A parallel plan reads the same files and row groups, but the bytes can differ. The
  7.4 MB above were 8.9 MB with one.
- Larger ranges and joins were not measured. Bytes are not time.

## Alternatives

- **Overlapping files only.** Cheapest for rising keys. As costly as a full sort
  when new rows are spread out.
- **Limit by overlap depth.** Merge once a key is in more than N files. It says
  nothing about the size of the files, so one small file can still pull in a
  large run.
- **Partitions.** Bound the cost by splitting the table. They need transforms and
  layout changes, which this writer refuses today.
