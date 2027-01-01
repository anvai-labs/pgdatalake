# 05e · Auxiliary data in written Parquet files

[21b](21b-parquet-metadata.md) applies the same optional-section
checks to repeated reads. The [writer tests](../../../src/backend/access/lakehouse/core/anvai-io-writer/src/sections_tests.rs)
exercise both page indexes. External files can omit either.

2026-12-25 · Direction decided, nothing here is built. It extends the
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
2. It leaves a section out rather than write one that is doubtful, by the rule
   of the column order it declares. A floating-point column that holds only NaN
   has no bounds under the older type-defined order. Under the IEEE 754 total
   order, which our library declares, the format requires the smallest and
   largest NaN, and our files have them.
3. No file of ours needs a reader that knows its optional sections.

Each optional section of a flat table has a line below. A line is a decision,
not a promise that it is built.

| Section | We write | We read | Gap |
|---|---|---|---|
| Bounds in the footer: whole numbers, booleans, dates, timestamps, decimals stored as integers | yes | yes, any writer | none |
| The same, text | yes, cut at 64 bytes, exact when not cut | only when marked exact | kept: other bounds cannot be relied on (**R2**, dropped) |
| The same, decimals stored as bytes | yes | only when marked exact | kept: older releases of one writer got them wrong |
| The same, floating point | yes, in the IEEE 754 total order | no | the reader must know the order and the count of NaN, and keep the group of a file without them |
| The same, time, binary, UUID | yes | no | no condition on these types is pushed |
| Null counts | yes | yes, a missing count is unknown | none |
| Column index, offset index | yes | whole numbers, booleans, dates, timestamps and decimals stored as integers; of every other type the null counts | bounds of text pages |
| Bloom filters | by local option or table property | whole numbers and text, up to 8 MiB for a file | done, **W2** |
| Sorting columns | by a sorted rewrite only | no | **W3** |
| Statistics in page headers | no | no | none, the page indexes replace them |
| Page checksums | no | no | the library cannot write them, and checking those of others needs a feature we do not build; integrity is a decision of its own |
| Encoding statistics, size statistics and their histograms | yes | no | estimates and buffer sizes only |
| Distinct counts | no | no | see "Not proposed" |

[02g](02g-predicate-evidence.md) states which filters the reader takes and which
it does not trust. They come from a short list of writers, and from Spark and
other engines where Iceberg Java wrote the file.

**Text is the largest gap for files of others.** The writer that Spark and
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
column's own order, whether shortened or not. Step R2 was to use them for text
without the mark. **It was tried and dropped on 2026-12-25**: a bound that a
value passes makes the scan lose that row, such bounds exist, and a file does
not show them.

| Writer | Text bounds that were wrong |
|---|---|
| Polars before 1.37 | a maximum of `zz` beside `zzq` in another page. Releases before and after write the same name, `Polars` |
| Apache Arrow for Go | before 18.7.0, bounds from [memory it had given back](https://github.com/apache/arrow-go/pull/917); before 18.9.0, a minimum that [skips empty texts](https://github.com/apache/arrow-go/issues/1524) |
| `github.com/parquet-go/parquet-go` 0.17 to 0.20 | 0.18 to 0.20 forget the first page if it holds an empty text; 0.17.0 takes bounds from memory that the next page overwrites |
| Arrow C++ | a minimum that [leaves out an empty text](https://github.com/apache/arrow/issues/47995) handed over with a null pointer. PyArrow does not do that |

**The name of the writer does not help.** The footer's `created_by` says who
wrote the footer, not who computed the bounds. parquet-java (`appendFile`,
`ParquetRewriter`), Iceberg Java (`Parquet.concat`) and `parquet-concat` of the
Rust library copy whole row groups with their bounds and put their own name on
the file. A row group of Polars 1.32.3 copied by any of them has the wrong
maximum under a name that writes right ones itself. So neither a list of faulty
writers nor one of tested writers is safe. For Bloom filters 02g does use a list.
It leaves out the libraries that copy filters without a trace, except for files
that carry the marks of Iceberg Java, asks for both bounds in the filter, and
names the risk that remains.

A bound marked exact counts from any writer. That trusts the mark: Arrow C++
24.0.0 marks the minimum of the last line above as exact, and our reader then
loses that row.

[`text_bounds.py`](../../../scripts/qualification/text_bounds/text_bounds.py)
compares the bounds a release writes with its values, in 120 files with texts
that begin alike, empty texts and NULLs over many pages. It found none wrong in
eight releases of parquet-java (1.10.1 to 1.18.2) and eight of PyArrow (6.0.1 to
27.0.0), and finds those of Polars 1.32.3. It says nothing about copied row
groups. For equality on text, a Bloom filter in the file can take the place of
the bounds.

## What a file of ours carries today

Measured 2026-12-25 on `bf5c1e206da` with the in-tree writer and its default
policy: 1,048,576 rows, five columns, one file of 27.8 MB, four row groups.

| Data | Written | Used by our reader |
|---|---|---|
| Minimum and maximum in the manifest | whole numbers, floats, dates, times, timestamps and text; not booleans, decimals, binary or UUID | files, by whole numbers, dates, timestamps and text |
| The same in the footer | every column | row groups, by whole numbers, booleans, dates, timestamps, text and decimals |
| Null counts in both | yes | files and row groups, by `IS NULL` and `IS NOT NULL` |
| Column index and offset index (minimum and maximum of each page) | yes, 12 KB for the file | pages, by whole numbers, booleans, dates, timestamps and decimals stored as integers, and by null counts |
| Bloom filters | no | row groups of files of the writers named in [02g](02g-predicate-evidence.md), by whole numbers and text |
| Declared sort order | by a sorted rewrite only | no |

So [page skipping](02g-predicate-evidence.md#implemented-page-skipping) needed
no change of the writer. The library writes both page indexes unless told not
to.

At that time the writer passed over the properties for Bloom filters without a
word. Since W2 it takes them, as described below.

### Held by a test since W1 (2026-12-29)

A test in the writer's crate writes every type the writer takes, by each of its
four ways of writing, and reads each file with the reader's library:

- Every column chunk has bounds and the count of its NULLs. The test checks
  exact extrema through 64 bytes of ASCII text. At 65 bytes and for longer
  text it checks both bounds cut at 64 bytes and both marked inexact.
- Of a float column the bounds are those of the values that are not NaN, with
  the count of NaN beside them; of a column of NaN alone they are NaN.
- The column index and the offset index are there, the counts of NULLs in the
  pages add up to that of the chunk, and for whole numbers the bounds of the
  pages are those of the chunk.
- In the manifest the counts of every column, and the bounds of whole numbers,
  floats, dates, times, timestamps and text, are those of the rows.

`bloom-writer-check.py` checks both page indexes and the count of NULLs in
each column chunk through SQL. It requires bounds for every nonempty integer
and text column in each group and compares every visible bound to the rows.
It checks five column types before and after rewriting the files. It covers
inserts into foreign tables, managed tables that write straight to the lake
and managed tables that publish staged rows, each with and without local
options. PyArrow 27 shows the bounds of every column but the float one.

**The bounds of a float column are in an order that not every reader knows.**
Our library declares the IEEE 754 total order for a float column. The format
tells a reader that does not know the order of a column to ignore its bounds.
PyArrow 27.0.0 does so: it shows the count of NULLs and both page indexes of
such a column of ours, and no bounds. On such a reader no row group and no page
of ours is skipped by a float condition.

## What Bloom filters cost

The same file with a filter on every column, sized for the 262,144 rows of a
group at one wrong answer in 100:

| Column | Payload | Filters | Share |
|---|---:|---:|---:|
| `pair`, text of 33 bytes, all distinct | 12.6 MB | 2.1 MB | 17% |
| `id`, `bigint`, all distinct, no order | 9.4 MB | 2.1 MB | 22% |
| `fk`, `int`, 100,000 values | 3.2 MB | 0.5 MB | 16% |
| `cat`, text, 50 values | 0.4 MB | 320 bytes | 0.1% |
| `seq`, `bigint`, in order | 2.1 MB | 2.1 MB | 100% |

Each `pair` shares its second half with the next row, so it compresses better
than an identifier would. The review of this module measured random 128-bit
values in the form of a UUID instead: 21.0 MB of payload, filters of 10%, and a
file 19% larger.

The file above grows by 25%, and the encoder needs 0.26 s instead of 0.22 s (best of
three, optimized build, other work on the machine). A column in order gains
nothing: its bounds already decide. Filters on every column are therefore no
option, and neither is a fixed size.

The writer of W2, 2026-12-27, with 4,194,304 rows of two `bigint` and two text
columns of 32 bytes, all distinct and in no order, at the defaults:

| Columns with a filter | Files | Encoding, median of 3 |
|---:|---:|---:|
| 0 | 214.9 MB | 0.95 s |
| 1, a `bigint` | 223.3 MB, 4% more | 0.95 s |
| 4 | 248.4 MB, 16% more | 1.17 s |

This is encoding alone, in an optimized build without PostgreSQL or an upload.
Peak memory was not separated from that of the rows.

What one saves is in [02g](02g-predicate-evidence.md#implemented-optional-bloom-strategy):
on a file of 45.6 MB an equality on a text that is in no group reads 3 ranges and
1.1 MB instead of 127 and 45.6 MB. One that is in every group reads one range and
2% more.

## Decision proposed

1. **Standard structures only.** No private sections, side files or
   key-value entries for evidence. The entry `ARROW:schema`, which the library
   adds to every file, stays. [15 §6.3a](../15-staged-writes-and-caching.md#63a-layer-2a-parquet-page-indexes--bloom-filters-through-the-same-cache-parquet--60)
   already refuses a side store, which would need its own invalidation.
2. **Page indexes stay on,** and a test holds that. Today they depend on a
   default of the library.
3. **Bloom filters per column, off unless asked for.** Take Iceberg's own
   properties, and a local option for tables that have none.
4. **The writer knows the reader's limits.** Both take them from one place. The
   writer leaves out a filter that is too large for its column, group by group.
   The reader uses a filter within the limits if it trusts the writer
   ([02g](02g-predicate-evidence.md)).
5. **A sort order is declared only when the writer saw it hold.**

### Options

| Local name | Iceberg property | Default | Domain |
|---|---|---|---|
| `parquet_bloom_columns` | `write.parquet.bloom-filter-enabled.column.<name>` | none | flat columns of `int4`, `int8`, `text` and `varchar` |
| `parquet_bloom_fpp` | `write.parquet.bloom-filter-fpp.column.<name>` | 0.01 | 0.0001 through 0.1 |
| none | `write.parquet.bloom-filter-ndv.column.<name>` | rows of a group | 1 through the rows of a group |
| none | `write.parquet.bloom-filter-max-bytes` | 1 MiB | 32 bytes through 1 MiB |

`parquet_bloom_columns` holds SQL identifiers separated by commas, so a name
without double quotes is folded to lower case. The two are options of a foreign
table, options of a managed table, or since extension 0.14 settings in a managed
table's row (`lakehouse.set_table_option`). They are the table's only, with no
session setting.

They resolve field by field in the order of
[05d](05d-parquet-emission.md#policy). The local list replaces the whole list that
the properties give, and a local rate applies to every column with a filter,
wherever the list comes from. A local rate alone asks for no filter. The two
fields without a local name always come from the properties. For these options the way to treat what we
cannot do differs from 05d, by the owner's second decision below:

| Case | From the local option | From a table property |
|---|---|---|
| Unknown column, or one of another type | error before upload | passed over, with a notice |
| Number outside the domain | error before upload | the nearest value inside, with a notice |
| Not a number | error before upload | passed over, with a notice |

Another engine may support more, and its tables stay writable. A notice names
the property and comes once for a write session: that of a transaction's direct
writes to one table, of a publication, or of a rewrite. "Unknown" is a column
that the PostgreSQL table does not declare, also when the Iceberg table has it.
Iceberg's `write.parquet.bloom-filter-adaptive-enabled` is passed over in the
same way: the library shrinks each filter by itself.

**When the local columns are checked.** `CREATE` and `ALTER` check the list's
grammar and the rate. `lakehouse.set_table_option` also checks that the table has
each column with a type from the domain. A writer checks that again when it
opens, because column changes can invalidate a list: for a direct write before
its first row, for staged rows at their publication, so those wait until the
option is corrected. `lakehouse.table_health` and
`lakehouse.rewrite_data_files` refuse such a list too.

The scoped publication send
(`lakehouse.prepare_managed_publication_send`,
`lakehouse.dispatch_managed_publication_send`) follows these options and
properties and the others of 05d too. An option, or a property of 05d, that cannot
be followed stops the send before a file is stored, and the error names it. It does
not stop a claim that needs no file, because `main` already holds its rows (05d). A
Bloom filter property that cannot be followed is passed over, without a notice there.

The local options do not take `char(n)`. Its values are stored with their padding, while
PostgreSQL ignores that padding when it compares. No comparison on it is pushed,
and a probe with an unpadded constant would be a false absence. The catalog calls
such a column a string, so a table property can still name it. The filter is
then right for the bytes in the file, and our reader does not ask it.

### Rules for a filter

- **Place.** Behind the last row group. The library's default is behind each
  group, so the filters lie one group apart. Unless one read
  can span the groups, our reader needs one for each, and makes it only where
  the column holds at least 1 MiB in the group.
- **Size.** At most a quarter of the column's compressed payload in the same
  group, the limit of the reader. The library shrinks a filter to the values it
  holds. The writer decides after a group is encoded and before it is written,
  where the library's `ArrowColumnChunk::close_mut` gives the compressed size and
  lets the caller clear the filter. The third review of this
  module tried this with one column in order and one in none: no group kept a
  filter for the first, all kept one for the second, and the file had 10.2 MB
  instead of 11.8 MB.
- **Small groups.** 32 bytes and a header are the least a filter takes, so a
  group with a small payload has none by the rule above.
- **No filter at all.** Some columns never pass the rule: an `int4` column with
  all values distinct has filters of 33% at the defaults. If no group of a file
  keeps the filter its table asks for, a notice names the column, once for a
  write session and after its commit. It comes only when the column holds at least 1 MiB in the file,
  since a small file does without filters. A larger `fpp` makes the filter smaller.
- **Whole file.** 64 MiB for all columns, because filters wait in memory. The
  groups after that have none. A quarter of the default target is half of that,
  so only a larger target can reach it. The second review wrote a file with the default
  target of 128 MiB and a filter on `id` alone. It had 19 groups and 10.0 MB of
  filters, more than the 8 MiB the reader takes for a file.
  The writer could stop at that sum, but another reader may use the rest, and
  ours takes a part, as described below.
- **One group.** A file with a single group gains from a filter only if the
  reader asks for it. It asks for a single one whose column holds at least
  1 MiB. Below that the filter is not read.
- **Several columns.** Filters of one group lie side by side, so with two or
  more columns the reader mostly needs a request for each group, and makes it
  only for a column with at least 1 MiB in it. Small row groups and filters on
  several columns do not go together.
- **Memory.** Filters at the end stay in memory until the file closes, up to the
  limit above. While a group is encoded, each column with a filter takes up to
  1 MiB more.
- **Rollover.** The encoded size of the open file does not show them. The writer
  adds them to the estimate, or a file would miss its target by up to a quarter.
- **Bytes hashed.** The plain value in Parquet's physical form: little endian
  for integers, the bytes without a length for text. In a database that is not
  UTF-8 the text is converted first, as 05d requires.

### When one read does not cover the filters

The library puts the filters of one group side by side, for all columns. One
read for one column then spans the filters of the others as well. In the
measured file that is 5.6 MB for `id`, far above a quarter of its payload, so
one read cannot take them. Many groups have the same effect, as the 19 above
show.

Since R1 the reader then uses several reads, or a part of the filters.
[02g](02g-predicate-evidence.md#implemented-optional-bloom-strategy) gives the
limits. A group whose filter was not read stays undecided and is read.

The same holds for a group that has no filter. By the size rule above a small
last group can have none, and the reader still decides the others.

This amends the rule "never issue one speculative GET per group" of
[02d](02d-embedded-published-reader.md): a request for one group's filter is
allowed when it passes that comparison of costs. The rule stands for all others.

### Sort order

A file in order makes every page and group decide by its bounds, which costs
nothing. Three facts are kept apart:

1. The order the owner wants, an Iceberg sort order of the table.
2. The order of the rows in this file, which the writer can observe while it
   encodes. It writes `sorting_columns` per group only when that held, with the
   direction and the place of the NULLs as they were seen. The library takes this
   from properties set when the file is opened, the same for every group. An
   order seen while encoding needs another way into the footer, which W3 has to
   find first.
3. `sort_order_id` in the manifest, only when the whole file held to an order
   of the table.

A [sorted rewrite](08-sort-aware-rewrite.md#implemented-operator-slice) knows
its order when it opens the file. It sets the property then, and the encoder
fails if a row breaks the order. W3 remains for rows that merely arrive in order.

Sorting the rows is work for
[sort-aware compaction](08-sort-aware-rewrite.md), not for the encoder. PostgreSQL's collation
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
| W1 | Done 2026-12-29: a test that page indexes, null counts and exact bounds are in every file, from each way the writer has and from each path in SQL that writes one | nothing |
| R1 | Done 2026-12-26: the reader fetches filters in several runs, and decides a part of the groups, when one read is too large or a group has no filter | text and larger filters in the reader |
| R2 | Dropped 2026-12-25: text bounds that are not marked exact, as described above | |
| W2 | Bloom filters with the rules above, under a writer name that [the reader's list](02g-predicate-evidence.md#implemented-optional-bloom-strategy) takes. By table property and by local option (extension 0.14): done 2026-12-27 | R1 |
| W3 | Observed sort order in the footer and manifest | a reader that uses it: top N |

Reading the page indexes, to skip pages, was reader work independent of these
steps ([02g](02g-predicate-evidence.md#implemented-page-skipping)). The column
index has no exact marks at all, so the bounds of text pages have the same
problem as those above, and text needs an answer of its own first.

## Acceptance

1. **Same rows.** For each write path (direct write, managed copy-on-write,
   publication): the rows with and without filters are equal in PyIceberg with
   Arrow and in Iceberg Java, the oracles of [the rules](../RULES.md), section 8.
2. **Any writer, any section.** One set of rows written by our writer, by
   Iceberg Java and by PyArrow, each with a section present, absent, present in
   some groups only, cut short, and of an unknown kind. All give equal rows. A
   file of ours with every optional section removed gives them too. The counts
   of files, groups and requests show which sections were used.
3. **No false absence.** Every value written is found through its filter: each
   type, the extremes, empty text, text beyond ASCII, NULL beside values,
   several groups and files. A `char(n)` column and one with a nondeterministic
   collation are never probed.
4. **Used.** Our reader skips a group on a filter our writer made. A second
   implementation of the filter, not the library that wrote it, checks the same
   bytes.
5. **Bounded.** One distinct value, all distinct values, a group of one row, a
   narrow `int4` column, and targets of 128 MiB (the default) and 4 GiB. No
   group, the first of the first file included, has a filter above a quarter of
   its column's payload. With the default target and a filter on a `bigint` in no
   order, the reader skips groups by it. The filters count toward the target
   size as the groups do.
6. **Off is off.** Without a filter option, W2 leaves files byte for byte what
   they were. W3 changes files whose rows are in order, and only their footer
   and manifest entry.
7. **Kept.** A rewrite of a file keeps the filters the table asks for.
8. **Cost.** Encoding time, peak memory and file size with 0, 1 and 4 filters,
   at most three samples per arm, by the two-host procedure 05d links.

## Decisions of the owner, 2026-12-25

1. Bloom filters are off unless a table asks for them. The cost is certain and
   the gain depends on the queries.
2. A table property we cannot honour gives a notice, not an error, so that
   tables of other engines stay writable.
3. Page skipping goes first, then W2. *(Superseded 2026-12-25: R2 was to go
   before both. It was dropped when its second review showed that copied files
   carry wrong bounds under the name of a writer that is right.)*
