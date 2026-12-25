# 05e · Auxiliary data in written Parquet files

2026-12-25 · Proposed. Nothing here is built. It extends the
[emission contract](05d-parquet-emission.md) and serves the reader rules of
[02g](02g-predicate-evidence.md).

## Request

A reader skips a file, row group or page only on evidence the file carries.
Our writer should leave that evidence in the standard places of Parquet and
Iceberg, so that any engine can use it. Our reader should use it from any
writer, and read the file just as correctly where it is missing.

## The contract between writer and reader

The [Parquet format](https://github.com/apache/parquet-format) is the only
contract. Neither side may count on a habit of the other.

**The reader**

1. Every optional section may be absent, in a whole file, one row group or one
   column. The scan then reads more and returns the same rows.
2. A section is used because it is there and valid, never because of who wrote
   the file. The name of the writer may only switch a section *off*, for a
   release known to have written it wrong.
3. A section that is malformed, or of a kind the reader does not know, counts
   as absent. A read that fails is an error of the scan, not an absence.
4. Limits on size and place are about cost. They may leave a section unused,
   and say so in the documentation. They never change an answer.
5. A section decides only what the format says it means. A bound may be shorter
   than the value it stands for. A sort order and a distinct count are hints. A
   Bloom filter proves absence, never presence.

**The writer**

1. What it writes is valid for every reader of the format: the standard fields,
   the standard hash, and the column order that goes with the bounds.
2. It leaves a section out rather than write one that is doubtful, for example
   bounds of a floating-point column that holds only NaN.
3. No file of ours needs a reader that knows its optional sections.

"Fully" means each section of the format has a line below with a decision. It
does not mean each one is built.

| Section | We write | We read | Gap |
|---|---|---|---|
| Bounds in the footer, whole numbers, booleans, dates, timestamps | yes | yes, any writer | none |
| Bounds in the footer, text | yes, marked exact up to 64 bytes | only when marked exact | **R2** |
| Bounds in the footer, decimals stored as bytes | yes | only when marked exact | kept: older releases of one writer got them wrong |
| Bounds in the footer, floating point | yes | no | NaN needs the newer order and counts first |
| Null counts | yes | yes, a missing count is unknown | none |
| Column index, offset index | yes | no | step 6 |
| Bloom filters, whole numbers and text | no | step 4c, one read for a file | **W2**, **R1** |
| Sorting columns | no | no | **W3** |
| Page checksums | not checked | not checked | a separate decision on integrity |
| Size statistics, histograms, distinct counts | not checked | no | estimates only |

**R2 is the largest gap for files of others.** The writer that Spark and
Iceberg Java use, parquet-java, fills `min_value` and `max_value` and does not
set the newer marks that say they are exact. PyArrow 20 does not either. The
reader's library takes a missing mark as "not exact" for text and bytes, and
our rule then drops the bounds. Measured with one file of four groups in order,
for one value:

| Written by | Groups skipped by a `bigint` | By a text |
|---|---:|---:|
| our writer's library | 3 of 4 | 3 of 4 |
| PyArrow 20 | 3 of 4 | **0 of 4** |

The format defines `min_value` and `max_value` as limits of the values in the
column's own order, whether shortened or not. So for a text column they can
exclude a group without the mark, on three conditions: the file declares that
order, the values come from these fields and not from the older `min` and
`max`, and an upper bound cut in the middle was raised, which the format
requires. This changes a rule the reader has kept on purpose, so it is a step of
its own, with files of each writer below as its test.

## What a file of ours carries today

Measured 2026-12-25 on `bf5c1e206da` with the in-tree writer and its default
policy: 1,048,576 rows, five columns, one file of 27.8 MB, four row groups.

| Data | Written | Used by our reader |
|---|---|---|
| Minimum and maximum of each column in the manifest | yes | files |
| The same in the footer, exact up to 64 bytes of text | yes | row groups |
| Null counts in both | yes | files and row groups, by `IS NULL` and `IS NOT NULL` |
| Column index and offset index (minimum and maximum of each page) | yes, 12 KB for the file | no |
| Bloom filters | no | row groups, for other writers' files |
| Declared sort order | no | no |

So page skipping needs no change of the writer. The library writes both page
indexes unless told not to, and only our reader ignores them.

The writer takes three [Iceberg properties](05d-parquet-emission.md#policy)
and passes over the ones for Bloom filters without a word. A table whose owner
asked for filters loses them in every file we write or rewrite.

## What Bloom filters cost

The same file with a filter on every column, sized for the 262,144 rows of a
group at one wrong answer in 100:

| Column | Payload | Filters | Share |
|---|---:|---:|---:|
| `uuid`, text, all distinct | 12.6 MB | 2.1 MB | 17% |
| `id`, `bigint`, all distinct, no order | 9.4 MB | 2.1 MB | 22% |
| `fk`, `int`, 100,000 values | 3.2 MB | 0.5 MB | 16% |
| `cat`, text, 50 values | 0.4 MB | 320 bytes | 0.1% |
| `seq`, `bigint`, in order | 2.1 MB | 2.1 MB | 100% |

The file grows by 25%, and the encoder needs 0.26 s instead of 0.22 s (best of
three, optimized build, other work on the machine). A column in order gains
nothing: its bounds already decide. Filters on every column are therefore no
option, and neither is a fixed size.

What one saves, on another file, is measured with the reader's own change
(step 4c of the filter work): an equality on a text that is in no group reads 3
ranges and 1.1 MB instead of 322 and 45.6 MB. One that is in every group reads
one range and 2% more.

## Decision proposed

1. **Standard structures only.** No private sections, side files or
   key-value entries. [15 §6.3a](../15-staged-writes-and-caching.md#63a-layer-2a-parquet-page-indexes--bloom-filters-through-the-same-cache-parquet--60)
   already refuses a side store, which would need its own invalidation.
2. **Page indexes stay on,** and a test holds that. Today they depend on a
   default of the library.
3. **Bloom filters per column, off unless asked for.** Take Iceberg's own
   properties, and a local option for tables that have none.
4. **The writer stays within the reader's limits.** Both take them from one
   place, so no file of ours carries a filter too costly to read. The reader
   uses any valid filter within the limits, whoever wrote it.
5. **A sort order is declared only when the writer saw it hold.**

### Options

| Local name | Iceberg property | Default | Domain |
|---|---|---|---|
| `parquet_bloom_columns` | `write.parquet.bloom-filter-enabled.column.<name>` | none | flat columns of `int4`, `int8` and text types |
| `parquet_bloom_fpp` | `write.parquet.bloom-filter-fpp.column.<name>` | 0.01 | 0.0001 through 0.1 |
| none | `write.parquet.bloom-filter-ndv.column.<name>` | rows of a group | 1 through the rows of a group |
| none | `write.parquet.bloom-filter-max-bytes` | 1 MiB | 32 bytes through 1 MiB |

They resolve field by field in the order of
[05d](05d-parquet-emission.md#policy). A column that is unknown or of another
type is an error when it comes from the local option. From a table property it
is passed over, because another engine may support more, and `EXPLAIN` or a
notice names it.

### Rules for a filter

- **Place.** Behind the last row group. The library's default is behind each
  group, which our reader does not use: the filters would lie one group apart.
- **Size.** At most a quarter of the column's compressed payload, the limit of
  the reader. The library shrinks a filter to the values it holds. If a column
  still exceeds the limit in the first group, which is
  [the probe](05d-parquet-emission.md#group-and-file-boundaries), later files
  of the same writer leave it out.
- **Whole file.** The filters of one column take at most 8 MiB in a file, the
  largest read the reader makes. A target of 4 GiB has more groups than that
  allows. Resolve this when the file is opened, since a filter cannot be
  dropped later.
- **Memory.** Filters at the end stay in memory until the file closes. Charge
  them to the writer's bound, which 05d lists.
- **Rollover.** The encoded size of the open file does not show them. Add them
  to the estimate, or a file misses its target by up to a quarter.
- **Bytes hashed.** The plain value in Parquet's physical form: little endian
  for integers, the bytes without a length for text. In a database that is not
  UTF-8 the text is converted first, as 05d requires.

### Several columns with filters

The library puts the filters of one group side by side, for all columns. One
read for one column then spans the filters of the others as well. In the
measured file that is 6.8 MB for `id`, far above a quarter of its payload, so
the reader would use none of them. The reader has to fetch each group's filter
alone when the whole span is too large and a filter is large enough to be worth
a request. That belongs to the reader and comes before the writer offers more
than one column.

### Sort order

A file in order makes every page and group decide by its bounds, which costs
nothing. Three facts are kept apart:

1. The order the owner wants, an Iceberg sort order of the table.
2. The order of the rows in this file, which the writer can observe while it
   encodes. It writes `sorting_columns` per group only when that held.
3. `sort_order_id` in the manifest, only when the whole file held to an order
   of the table.

Sorting the rows is work for
[compaction](../08-maintenance.md), not for the encoder. PostgreSQL's collation
and Parquet's byte order agree only for some collations, so a text column
counts as in order by its bytes alone.

## Not proposed

- **Filters chosen by the writer itself.** It could pick columns with many
  distinct values in no order. That changes file sizes without anyone asking,
  so it needs its own measurements first.
- **Distinct counts** in the footer. They serve estimates and never exclude a
  row. Iceberg has its own place for them, in statistics files.
- **Filters for dates, timestamps and decimals.** The reader does not probe
  them. Bounds serve such columns better in most tables.
- **New encodings.** They follow the rule of 15 §6.5 by themselves.

## Steps

| Step | Content | Needs |
|---|---|---|
| W1 | A test that page indexes, null counts and exact bounds are in every file, from each write path | nothing |
| R1 | The reader fetches filters group by group when the span is too large | step 4c merged |
| R2 | The reader uses text bounds without the exact mark, on the three conditions above | nothing |
| W2 | Bloom filters by property and option, with the rules above | R1 |
| W3 | Observed sort order in the footer and manifest | a reader that uses it: top N |

R2 comes first: it needs no new file and helps every table that Spark or
Iceberg Java wrote. Reading the page indexes is step 6 of the filter work and
independent of the five.

## Acceptance

1. **Same rows.** For each write path (direct write, managed copy-on-write,
   publication): the rows with and without filters are equal in PyIceberg with
   Arrow and in Iceberg Java. This is the gate of
   [15 §6.5](../15-staged-writes-and-caching.md#65-migration-guardrails-from-the-parquetarrow-60-bump-2026-11-21).
2. **Any writer, any section.** One set of rows written by our writer, by
   Iceberg Java and by PyArrow, each with a section present, absent, present in
   some groups only, cut short, and of an unknown kind. All give equal rows. A
   file of ours with every optional section removed gives them too. The counts
   of files, groups and requests show which sections were used.
3. **No false absence.** Every value written is found through its filter: each
   type, the extremes, empty text, text beyond ASCII, NULL beside values,
   several groups and files.
4. **Used.** Our reader skips a group on a filter our writer made. A second
   implementation of the filter, not the library that wrote it, checks the same
   bytes.
5. **Bounded.** The limits hold for one distinct value, all distinct values, a
   group of one row, a narrow `int4` column, and a 4 GiB target. File sizes stay
   within the tolerance 05d has today.
6. **Off is off.** Without the option, files are byte for byte what they were.
7. **Kept.** A rewrite of a file keeps the filters the table asks for.
8. **Cost.** Encoding time, peak memory and file size with 0, 1 and 4 filters,
   at most three samples per arm, on the hosts 05d names.

## Open questions for the owner

1. Is off by default right? Recommended: yes. The cost is certain and the gain
   depends on the queries.
2. Should a table property we cannot honour be an error instead of a notice?
   Recommended: a notice, so that tables of other engines stay writable.
3. Does W2 go before page skipping (step 6)? Recommended: no. Page indexes are
   already in our files, so that work pays without a change of format.
