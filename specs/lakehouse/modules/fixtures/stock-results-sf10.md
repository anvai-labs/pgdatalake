# Stock reader results against independent heaps at SF10

[Receipt](stock-results-sf10.zip) ·
[Input list](stock-native-inputs-sf10.json) ·
[Result rules](../08c-tpcds-hotspots.md)

## Scope

All 103 foreign statements returned results. **100 matched** the
independent native results, including observed sequence digests.
For files 1, 33 and 85 the native execution reached the cap. Each
has a correlated aggregate over a grouped CTE. Their foreign results
have no complete comparison in these passes. The
[repeat of 2026-12-27](#repeat-on-2026-12-27) on a later commit gives
files 33 and 85 a complete native result.

| Pass | Files | Outcome |
|---|---|---|
| Original heaps | All | 97 matches, six native cancellations |
| Foreign only | 1, 6, 33, 35, 85, 96 | Six complete |
| Indexed heaps and foreign | 6, 35, 96 | Three matches |

In files 63 and 69 the native order checks returned 147 and 101
rows respectively when including ties. Both original 100-row
pairs matched exactly.

Use file ordinals in [queries99](../../../../scripts/perf/tpcds/queries99).
The 99 TPC-DS query numbers occupy 103 files. These are local
correctness observations on the stock PostgreSQL 19 foreign reader.
R1 stays open. This run used an opt-in planner setting and provides
no timing evidence or result for managed tables.

## Repeat on 2026-12-27

The extension source is `9d6d8cb3fcc38588dbdc28d7cbf4bba51de0f136`,
again on stock PostgreSQL 19.0 with the settings of the first pass.
The record is `repeat.json` in the receipt.

| Check | Files | Outcome |
|---|---|---|
| Foreign against the archived native results | All | 100 equal in rows, types, values and fetch order. Files 1, 33 and 85 had no native result, and equal the earlier foreign results |
| Original statement on new native copies, single pass, two-hour cap | 33, 85 | Two matches, `full_key` |
| Same | 1 | Native execution cancelled at the cap, no comparison |
| Equivalent statement on the same copies | 1, 33, 85 | Three equal to the foreign results, including fetch order |

So 102 files match a native run of the unchanged statement. **File 1
does not have one.** Its evidence is the equivalent statement, which
joins the average, computed once per group, in place of the correlated
subquery. Both forms drop a row whose group key is NULL, and the join
finds at most one average per row. The archive holds the three
rewritten statements, and the offline test derives them again from the
corpus. Whether this satisfies the R1 gate for file 1 is the owner's
decision. *(Superseded 2026-12-29 for the decision being open: on 28
December the owner decided that the equivalent query counts, so file 1
satisfies R1 by it.)*

Files 18, 25, 26, 58 and 70 return no rows on either side.

**Inputs.** The 24 foreign tables were bound to the snapshots of the
input list, and their options and column types were read again after
the last statement. The seven tables that files 1, 33 and 85 read were
loaded anew with the independent loader. Their PyIceberg identities
before and after the load, column types and row counts equal the input
list. The other 17 identities were not read again through PyIceberg.
The archived native results come from the loads of the first passes.

**Machine.** The storage and catalog are shared. The run held two
[reservations](../../RULES.md#102-reserving-shared-machines-owner-2026-12-27),
neither of them quiet: 2026-12-27 07:54:35 to about 08:07 UTC for the
foreign statements, and 08:08:36 to about 10:10 UTC for the load and
the native statements. Builds and test servers of other sessions and
the usual services ran beside it. There is no timing claim.

**Not covered.** Managed tables, files written by the extension's own
writer, and PostgreSQL 17 and 18.

## Reproduction

These steps describe the first passes of 2026-12-25.


1. Use stock PostgreSQL 19.0, UTF8 and C locale. The extension
   source is `d3e56f857a78a133fc7910577aea4f2715e22bd6`. The
   receipt hashes the server executable and loaded module file.
   Repeat the [independent load](stock-native-inputs-sf10.md)
   into `r1_native`. The run checked both identity lists, all
   435 column declarations and the per-table counts against the
   input list, totaling 191,496,668 rows.
2. In the same database create a separate `candidate` schema.
   For each native table create a foreign table with LIKE, pointing
   at the corresponding Iceberg table in the same catalog. Set
   the table option to `tpcds.<name>` and snapshot_id to the pin.
   Analyze both schemas. Keep the data fixed throughout.
3. Before and after each pass recheck all 24 PyIceberg identities
   against the input list, both foreign table options and the
   ordered column names, type OIDs, modifiers and collations on
   both sides. The before and after maps record an additional
   check via `lakehouse.table_health`. It resolved 22 pins and
   returned SQLSTATE 0A000 for inventory and ship_mode. Those
   two lack this additional confirmation. The observations cannot
   establish continuous catalog stability.
4. Use Psycopg 3.3.11 with fresh autocommit connections per file,
   automatic preparation disabled and read-only transactions.
   Set work_mem to 256 MB, temp_file_limit to 4 GB, at most two
   workers per gather, JIT off and a 180-second statement cap.
   On native discourage nested loops and leave the module unloaded.
   On foreign load it with `lakehouse.version()`, leave nested loops
   enabled and set `lakehouse.cte_pivot=on`,
   `lakehouse.cte_predicate_pushdown=off` and
   `lakehouse.stats_source=dynamic` for the entire corpus.
5. With [the comparator](../../../../scripts/perf/stock_results.py)
   on the import path, run the following loop. Have connections()
   supply the pair above. Save each result before advancing.

```python
from stock_results import corpus, compare

for number, (query, order) in corpus().items():
    with connections() as (native, foreign):
        result = compare(native, foreign, query, order,
                         "r1_native", "candidate")
        save(number, result)
```

The first pass runs native, foreign and then, for ordered queries,
a native order check. A database error stops that file and records
its phase and SQLSTATE. In the second pass run only the foreign SQL
skipped after a native error. Use the same settings and call
`_fetch(foreign, query, "candidate")` inside a transaction. Keep
its metadata separately. No foreign-only result establishes equality.

For the third pass, add the four native B-tree indexes listed in
indexed.json and run VACUUM ANALYZE on those four tables. Repeat
the comparison for 35, 96 and 6, in that order. Each has a correlated
aggregate on a base table. The foreign results matched the second
pass too. The run does not isolate the effect of any one change.

## Result contract

The original statements run unchanged. Compare fully fetched
rows using the [typed encoding](../../../../scripts/perf/pinned_receipt.py)
and require identical output type OIDs and modifiers. Preserve
duplicates and NULLs. Compare finite decimals exactly after removing
insignificant fractional zeros. Keep separate multiset and fetch
sequence digests. A different sequence alone can be valid.

For the 93 ordered files, express the outer sort keys by output
position. Review this map whenever SQL changes. A combined digest
pins the 103 inputs. In the native companion query, expand each of
the 81 ordered limits with FETCH FIRST 100 ROWS WITH TIES. Rank
the projected rows with dense_rank using the same keys. PostgreSQL
defines peer groups including direction, collation and NULL placement.

Check each original sequence against the groups in order. Require
the full multiset of every uncut group. At a cut, require exactly
the remaining number of rows within the available multiplicities.
A valid different selection there is TIE_VARIANT and earns no exact
match. An inconsistent native sequence invalidates the comparison.
For unordered SQL compare multisets. Reject a reached unordered
limit because there is no boundary proof.

### Full ordering keys

For files 1, 33 and 85 the outer ORDER BY lists every output
column in position order, ascending with NULLs last. A tie at the
limit can only substitute another copy of the same typed row on
these inputs. Avoid repeating the correlated aggregate just to
expand that group. In the loop above pass `single_pass=True` to
`compare` for these three files only. This option was added after
the first passes. The repeat used it with a two-hour cap.

Use the same verified bindings. The option requires the pinned SQL
and key list, UTF8 with libc C or POSIX ordering, and no nondefault
column collation in either schema. The caller must still verify
the input types and pins. Check the returned OIDs and modifiers
for equality and accept only text, integer, bigint and numeric.
The typed encoding rejects nonfinite decimals. UTF8 byte order on
these text columns agrees with Unicode code point order. Compare
integers and decimals exactly and put NULL after every value.

Check that the native sequence is sorted and compare both fetched
sequences row for row with duplicates intact. Record `full_key` as
the order check when this comparison runs. Keep the expanded native
check for partial keys, where different values may tie. The PG19
fixture exercises each of the three original statements with 101
tied qualifying rows and compares both methods at the 100-row limit.

## Offline checks

Run `python3 -B scripts/perf/test_stock_results.py -v`. The archive
contains results.json for the first pass and extra.json for the
foreign follow-up, indexed.json for the third pass and repeat.json
for the repeat of 2026-12-27.
Tests check the input and SQL hashes, status,
binding observations and result summaries. The archive omits raw
rows. Rechecking peer membership requires a live replay. With
`R1_TEST_DSN` set to a disposable PostgreSQL 19 database, tests also
plan the corpus and companions on empty tables and exercise the
comparison on small fixtures.
