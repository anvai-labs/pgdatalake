# 06r · Shared scan predicates

Proposed design. The [delivery ledger](06o-portable-advice.md#predicate-delivery)
owns implementation state. A shared interface alone establishes no host support.

## Requirements and dependencies

| Requirement | Input contract | Required result |
| --- | --- | --- |
| Preserve row identity, duplicates, errors and snapshot | [Managed visibility](03-managed-visibility.md) | Validate the capture, field mapping, deletes and overlay before narrowing work |
| Preserve authority | [Protected reads](03c-managed-rls.md) | PostgreSQL checks permissions and RLS on each execution, including cached plans |
| Share portable work | [Embedded reader](02d-embedded-published-reader.md) | One predicate vocabulary across the fork and stock FDW and managed reads |
| Measure actual savings | [Scan evidence](06l-scan-controls.md#scan-evidence) | Distinguish unavailable, attempted and observed savings by stage |
| Bound dynamic work | [Join gates](08d-join-cardinality.md#implementation-gates) | Consume a complete eligible build once, preserve the exact join |

## Proposed execution

```text
 PostgreSQL adapter
    FDW (stock / fork)    managed published + cut    protected managed
           |                        |                       |
    scan clauses             pinned capture          policy + quals
           +------------------------+-----------------------+
                                    |
                     admit complete safe expressions
                                    |
 Anvai Lake I/O                     v
           ordinary decode     OR     strict schema-bound hint
                                    |
                           ScanPredicate tree
                                    |
                +-------------------+-------------------+
                |                   |                   |
           file bounds       Parquet groups       required fields
                              pages / Bloom       + conversions
                +-------------------+-------------------+
                                    |
                  Arrow masks only on eligible paths
                                    |
 PostgreSQL adapter                 v
                 reconcile staged rows and visibility
                     exact quals, RLS and joins
```

The boxes describe capabilities. No scan must use every box. Retain
existing exact execution proofs separately. A pruning hint never grants
authority to remove a host check. A missing mandatory object, invalid
capture or revoked grant fails even if no row could qualify.

## Where to apply a predicate

The host describes semantics, snapshot, required fields, error obligations
and permitted exclusions. Anvai Lake I/O owns physical placement. Reuse
a typed predicate at every eligible layer where the expected work avoided
pays for acquiring the evidence. Keep uncertain candidates for the next
layer. The residual runs after conversion, while policy and exact SQL
checks remain mandatory wherever the host requires them.

```text
  authorized snapshot + typed predicate + required conversions
       |
  partition / file bounds  -> skip a whole object when permitted
       |
  footer statistics/Bloom  -> skip whole row groups
       |
  page and offset indexes  -> skip aligned row ranges when supported
       |
  decode filter columns    -> select candidates before wider decoding
       |
  Arrow batch mask         -> avoid converting rejected rows
       |
  host                     -> residual, exact checks and policy
```

Projection acts across these layers. Read only output, predicate,
identity, delete, policy and conversion dependencies. A row-group Bloom
miss can exclude a group. A hit still needs evaluation. A page index
can cost more requests than it saves. Count file opens, requests,
bytes and decoded rows separately from mask rejections.

### Column identity in manifests

Bounds, null counts and partition values in a manifest belong to a field ID.
An unbound scan reads a data file without field IDs by column name. After a
column is dropped and another takes its name, the file still holds the old
column's values while the manifest describes the new one. A filter compared
with that evidence can leave out the file that holds the matching row.

Planning therefore compares the current schema with every schema the metadata
keeps. A condition cannot rule out a file when another field had its name, or
when a schema uses the name or the ID twice. The other parts of an `AND` still
can, and one such part leaves an `OR` undecided. A renamed column whose name no
other field had keeps its conditions. They can leave out files from before the
rename, which a read by name refuses to open. For the range of a join or a top N,
a renamed column counts as undecided. Exact aggregates read the files then.

Struct fields, list elements and map keys and values share the field ID
space. A nested name is local to its parent. A nested ID matching a current
root, however, leaves that root's metrics undecided. An ordinary scan falls
back to the file. [Bound admission](06b-scoped-read-handoff.md) rejects a
selected root ID also used below a root in any retained schema before
opening the manifest list, with or without pruning.

The comparison needs the whole history. Iceberg numbers schemas from 0, and
expiry can remove unused ones while their files live on. With a number missing,
no condition rules out a file by its manifest. A missing schema after the last
one kept leaves no gap, so this check cannot see it.

| Read | Evidence it needs |
| --- | --- |
| Unbound | The whole history, because it can read a file by name |
| Bound, one schema in v2 | The same: that schema must be number 0 |
| Bound, several schemas or v3 | Physical IDs after bound admission |

Manifests do not say whether a file has field IDs. Planning keeps the files it
cannot decide. Each open then decides from the footer:

```text
 planning             opening the file           reading it
 --------             ----------------           ----------
 names proved  -----> manifest rules files out
 not proved  -------> every field has its own ID?
                        yes, and the manifest rules it out -> no rows
                        otherwise ------------------------> read it, PostgreSQL
                                                            checks every row
```

The open decides before it resolves a column or checks a type, so it skips a
file that the read would refuse. This holds for bound reads too. Such a file
costs its footer. A filter admitted for file exclusion after planning, as in
base-only enrolled and published reads, follows the same steps, and so does
the range of a join or a top N. A mixed enrolled v2 predicate remains
task-only. Every file must pass the full
schema check before that predicate can filter rows. The task checks ignore
the undecided parts of a condition. A schema that uses a name or an ID twice
proves nothing at the open either. In the file, every field at any depth needs
its own positive ID, and no nested field may have the ID of a root of the
schema. The repeated group inside a list or a map is no field. A file that
fails this still uses its own row group and page statistics once it is read.

In an unbound read, the state of a column decides what each operation may do
with a file that the manifest rules out:

| State of the column | Filter | Range of a join or top N, key pairs | Exact aggregates |
| --- | --- | --- | --- |
| Proved: whole history, own name and ID in every kept schema | Skipped without an open | Skipped without an open | From statistics |
| Renamed, and no other field had the name | Skipped without an open | Each open decides | Read the files |
| Another field had its name, a nested one its ID, or an older schema used its ID twice | Each open decides | Each open decides | Read the files |
| History incomplete | Each open decides | Each open decides | Read the files |
| Its name or ID is there twice in the current schema | File is read | File is read | Read the files |

The last column is about `lakehouse.metadata_aggregates`, which only an unbound
foreign table can use. An ordinary managed table follows the filter column. In
`cow` mode it also follows the range column while the transaction has not
changed the table. In staged write mode it takes no range. It never uses key
pairs.

In a bound read and in a table enrolled for managed capture, the read decides
about a filter, a range or key pairs, not the column:

| Read | A file that the manifest rules out |
| --- | --- |
| Bound, several schemas or v3 | Skipped without an open |
| Bound, one v2 schema with number 0 | Skipped without an open |
| Bound, one v2 schema with another number | Each open decides |
| Enrolled v2, no staged rows | As the bound read, where the enrolled read admits the condition for skipping files |
| Enrolled v2, staged rows | Read |
| Enrolled v3 | Read, unless the enrolled read admits the condition for skipping files. Staged rows are refused with `55000` |

An enrolled table in staged write mode takes no range either, with or without
staged rows. Two states are refused before any of this, with or without
pruning. A bound read returns `08000` and an enrolled one `55000` for a nested
field with a selected root's ID. A bound read also returns `08000` if any
kept schema has a top-level name or ID twice.

Any other undecided file is read. Skipping it used to hide whatever stops the
reader from reading it, also where its values could not match. Every such
refusal now fails the query. Those known are:

| Refused | When |
| --- | --- |
| Before the open | The manifest declares another format than Parquet. A v3 deletion vector, which planning loads for each kept file, is missing or denied |
| Footer | The object is missing or denied |
| Any read | A column it needs has no field ID and is missing, has an older name or stores a type that does not convert. An unbound read also refuses an older name with an ID, if another field of the file has none. An equality delete cannot be applied to a partitioned file |
| Bound read | A column it needs has no field ID while another one has, or the file has no field IDs and the table sets a name mapping |

A file that its footer rules out is not checked for the last two rows. A read
needs its selected columns and the key columns of the file's equality deletes.
A read of an enrolled table needs every column.

A top N has no cutoff until its Sort is full. Until then it opens files that a
filter would leave to their footer, and reads them, so an unbound read can
refuse one under an older name although it has IDs. In a parallel plan this
depends on timing.

A column that a file without IDs holds and no kept schema lists is not seen
here.

Parquet row groups and pages keep their own check, because the footer describes
the values it stores.
[Checks](../../../src/test/lakehouse/fixtures/metadata-aggregates-check.py).

### Decimal bounds before decoding

Compare signed unscaled integers at the column scale. Never compare
encoded bytes lexicographically or round a literal to force a match.
The following are reader capabilities when the caller can admit the
predicate. Managed PostgreSQL numeric cuts retain full storage coverage under
[scalar conversion parity](#scalar-conversion-parity).

| Layer | Evidence and action |
| --- | --- |
| Iceberg data file | Schema-bound lower and upper metrics can rule out the object before a data GET |
| Parquet footer | Exact column bounds for a row group can exclude that group. Decode INT32, INT64 and supported signed big-endian bounds |
| Parquet page index | The footer locates optional column and offset indexes. Check page locations, NULL counts and agreement with the group. Use INT32 and INT64 decimal bounds when admitted. Byte-encoded page bounds may be shortened, so use only NULL evidence there |
| Arrow | Compare surviving Decimal128 arrays at the correct scale. Preserve unknowns for the host |

For `amount > 100.00` at scale 2, an upper bound of 9000 excludes
the region. A bound of 12000 keeps it for finer evaluation. Computing
a minimum after decoding cannot avoid reading those bytes. SQL
`MIN` and `MAX` results separately require exact snapshot, predicate,
delete, NULL and policy semantics.

**Future storage admission.** A shared reader could consume trusted
validation tied to immutable object identity, physical field ID, logical
precision and scale, and the exact covered ranges. It must cover all
values the host would have converted in each skipped range. Never infer
that proof from a type tag, cache hit or statistics alone. A missing,
stale or partial proof keeps the conversion. An adapter still supplies
the target type, rounding and error rules. No such proof is used today.

## Shared Arrow filtering and evidence

The shared compiler consumes the existing typed predicate tree. Host
adapters supply the snapshot, authorized fields and permitted operations.
Anvai Lake I/O applies one rule per expression kind in both filter-first
decoding and the final Arrow batch pass. Keep this in the portable reader
until [reader extraction](06h-lake-io-frame.md) qualifies a crate split.
Do not put Arrow dependencies in the contracts or planning crates.

| Decision | Reason | Test |
| --- | --- | --- |
| Use array comparisons and bitmap composition | Batch operations share work across physical rows. CPU SIMD depends on the kernel, build and hardware. | Compare masked results with exact SQL including sliced arrays, NULLs and incompatible types |
| Use typed membership strategies | Text lookup and longer integer lists still use per-value hash or binary search. A batch interface alone proves no SIMD. | Keep unsupported OR alternatives, admit independent safe AND terms |
| Keep pruning-only expressions out of row masks. Streams for a host that rechecks every row are [the one exception](#arrow-text-comparisons) | A file exclusion proof grants no authority over individual rows. | No final mask from a join domain, protected hint or coverage-only cut |
| Apply one execution switch to ordinary scans | Operators need a reliable off control even on a reused plan. | Compare the same prepared restriction on FDW and plain managed scans with pruning off and on |
| Report observed final masks separately | A predicate may reach a reader without matching an Arrow kernel. Filter-first work, deletes and page skips have different denominators. | Count physical input bits and clear bits before deletes, including a partially consumed open file |
| Apply deletes as [one mask per batch](#one-keep-mask-per-batch) | Every row that the conditions kept was looked up in the deleted positions, one at a time, also where a walk over the deletes of the batch costs less. | Compare the live rows, the counts and the hidden batches with the row by row check on generated batches, sliced ones among them, and count which way each batch took |

```text
    host permissions and typed expressions
                    |
             shared compiler
                    |
     +--------------+----------------+
     |                               |
  bounds only                  row rules allowed
  files / groups                  Arrow array
  pages / Bloom                       |
     |                        final mask bits
     |                        before deletes
     +--------------+----------------+
                    |
        preserve physical positions
        resolve deletes and overlays
        recheck SQL and policy in host
```

An executed mask is a batch of candidate rows, never a count of authorized
results. Report only observed work. Omit unavailable observations rather
than synthesizing zeros. Count a final mask once even when the same
predicate was used for late materialization. Count every cleared bit before deletes,
including a row also covered by a delete. Neither applying a delete nor
skipping a page adds any mask exclusions. The [aggregate observer](06q-postgres-batch-aggregates.md)
has no authority to return SQL results. No change to aggregate execution.

**Superseded 2026-12-30.** Plain managed scans previously applied ordinary
static predicates even when the pruning switch was off. Honor the setting
at executor start, as on FDW. Keep the cut's demand-time admission.
The old fixed FDW projection-only label cannot describe actual delivery.

### One keep mask per batch

**2026-12-31.** The reader forms the rows of a decoded batch to hand over
as one mask, one bit per physical row. There is no mask when no
condition gave one and no delete cleared a row. A mask that a condition
gave stays a mask, also with every bit set. It applies these steps in
this order:

1. The final mask of the scan's conditions. Only this step is counted as
   a final mask, as above, and a mask with every bit set is still one.
2. Conditions found while the scan runs: [the cutoff of a top
   N](#rows-beyond-the-cutoff). The ranges and keys of a late join do not
   take part. The step has a count of its own and adds nothing to that of
   the final mask. A mask of another length than the batch ends the scan
   with an error, and nothing of that batch is counted.
3. Position deletes and the deletion vector. Positions are 64 bits wide.
   How they are found depends on the rows that steps 1 and 2 left and on
   the number of deletes: nothing is done when they left none; each row
   is looked up when [the counts](#lookups-or-a-walk) say that this costs
   less; otherwise the deleted positions of the batch are walked once,
   and that is the case without a mask.
4. Equality deletes, compared only for rows that the earlier steps left.

The row list is the set bits of that mask. It still reserves one slot
per physical row, and the reservation is made before the mask, so a
batch that is refused adds nothing to the final mask's count. For
deletes, the rows, the errors and their order are those of the row by
row check, which the row cursor keeps. That cursor applies neither step
1 nor step 2. Steps 3 and 4 build at most one mask between them. That
mask is outside the reservation: one bit per physical row, 1 KiB for a
batch of 8,192 rows. So are the few masks of that size that step 2
builds and combines. The final mask count of a batch is complete when
the batch is handed over. No count is carried to a later batch.

#### Lookups or a walk

**2027-01-01.** A walk takes one step per delete in the batch. Step 3
compares that with the lookups that the kept rows need, by counts alone.
Both ways clear the same rows.

| Deletes of the file | Deletes counted for the batch | Each row is looked up when |
|---|---|---|
| A deletion vector | Those it holds in the batch. The vector counts them without a walk | 3 × kept rows ≤ 2 × deletes |
| Position deletes | At most all of the file, and at most one per row. They cannot be counted in a batch without a walk | 8 × kept rows ≤ that count |

The factors are estimates of what a lookup costs in steps of a walk, and
no benchmark in the tree measures them. The true costs depend on the
machine, and a wrong choice costs time, never a row. So a
file with few deletes is walked unless a filter keeps hardly a row, and a
batch that a vector deletes almost whole is looked up unless a filter
keeps most of it. Position deletes that are sparse in the batch and many
in the file are still looked up where a filter keeps at most one row in
eight.
*(Superseded 2027-01-01: the rule went by the kept rows alone, one in
eight.)*

An empty batch is skipped unless its source gave it a place of its own.
A batch that deletes cover in every physical row stays hidden. Any other
batch is handed over even without a row, so that the host can poll. An
empty mask does not tell the last two apart: a condition may have
dropped the rows, and step 4 did not look at those. The reader asks
only for a batch without a row to hand over, of every physical row,
with one more walk, and stops at the first row that no delete covers,
as it did before.

The owned batches of the [embedded reader](02d-embedded-published-reader.md)
take steps 2 to 4, as the scan has no conditions there. The positions and
the vector of a file stay two structures, walked as one. How position
deletes reach theirs is in [06-execution](../06-execution.md#loading-position-deletes).

## Published v2 masks

*(Superseded 2026-12-30: all cut predicates were coverage-only. SP10a
allows one static scan to omit rows after the host proves the full
integer descriptor, certified pin and absence of overlays.)*
Use the same typed binder and Arrow compiler as the other adapters.
The host chooses the permitted operation at each open, including execution
of a cached plan. Never strip a pruning-only wrapper from a received hint.

```text
ordinary static SELECT + certified base-only pin + pruning enabled
                 |
    v2 single unpartitioned spec, exact descriptor
    and full proof of eligible scalar types
                 |
      bind_typed_filter (whole tree)
                 |
      existing coverage and Arrow rules
                 |
        PostgreSQL exact recheck
```

| Decision | Reason | Control |
| --- | --- | --- |
| Require an eligible type for every field | Selected or residual columns can require conversions too | Other schemas keep the existing coverage contract |
| Keep both binder entry points | A guarded read can supply an identical descriptor | Compare the same typed expression under both contracts |
| Use the published reader's mask | Preserve physical positions and NULL candidates without another evaluator | Compare equality, ranges, OR, LIMIT and pruning off |
| Recheck pin and overlay on every open | A prepared plan can acquire staged duplicates | Reuse a plan across an append and check both copies |

Apply no new mask to protected hints, local overlay rows, count shortcuts,
dynamic domains or v3. Keep membership leaves coverage-only. An OR needs
a usable rule on every arm. Schema mismatches, deletes, absent fields
and name mappings still fail the full projection proof or fall back.
A failure to validate the pin or mandatory input remains an error.
The [security matrix](03c-managed-rls.md#typed-scan-hints) and
[aggregate contract](06q-postgres-batch-aggregates.md) remain independent.

## Mixed v2 masks

*(Superseded 2026-12-30: SP10a admitted only integer fields without
an overlay. A verified overlay is a separate input and Boolean fields
have total conversion. The following rules extend the published path.)*

```text
 original statement snapshot + certified pin
                 |
    complete overlay IDs and verified payloads
                 |
    +------------+-------------------+
    |                                |
 all published tasks           every staged row
 validate schema                     |
 shared Parquet and Arrow rules      |
    +------------+-------------------+
                 |
         PostgreSQL recheck
```

| Strategy | Admission | Work allowed |
| --- | --- | --- |
| Published only | Existing base-only proof | Existing file pruning, shared reader filters |
| Mixed | Same stable unpartitioned v2, full descriptor and field proof, complete selection and verified ledger | Attach the static predicate to published tasks without removing or renumbering files. Keep full projection and every local row |
| Guarded | Separate protected entry point | Existing metadata guard only, even with the same descriptor |

Ordinary scans can mask rows before conversion when every field is int,
long, Boolean or an [exact floating type](#scalar-conversion-parity).
Adding a decimal requires [validation of the decoded batch](#decimal-batch-validation).
Test true, false, negation, NULL and disjunction against
the pruning-off control. Keep coverage-only lists out of masks. An
unsupported mixed schema retains the original read. Decimal payloads
outside the declared precision could otherwise disappear before an
unrelated SQL conversion error. No new dynamic, v3 or count path.

`Lakehouse Cut Pruning Applied` records admission. File counts and
observed mask counters independently establish work at each stage.
Keep the original snapshot and verified inputs across cursor rescans.
Check the [visibility proof](03-managed-visibility.md) before issuing
tasks. An overlay-only match must survive empty published results.
A missing published input must still fail a full scan. Reuse only
[physical metadata](21b-parquet-metadata.md), never the selection
or mask from a previous query.

## Scalar conversion parity

*(Superseded 2026-12-30: the original mixed mask allowlist stopped at
Boolean. Exact float and double transfers are total. Decimal metadata
alone was also treated as proof that converted values would fit.)*

Use the same scope and typed tree as [mixed v2 masks](#mixed-v2-masks).
Preserve all existing visibility, file retention and recheck requirements.

| Declared type | Allowed on an ordinary proven v2 cut | What must still reach PostgreSQL |
| --- | --- | --- |
| Exact float or double | Arrow validity masks and masks on other eligible fields | Every floating comparison, including NaN, infinities and signed zeros |
| Numeric | Read all numeric columns. Only a fully validated batch can apply an ordinary mask | Every candidate and the entire batch on validation failure |

A disjunction or conjunction with an unsupported floating comparison
cannot supply a partial cut predicate. Compare SQL results against
pruning disabled on published and mixed inputs. Verify signed zeros
using PostgreSQL binary output. This does not enable protected masks.

A malformed Decimal128 value may exceed the declared precision even
when the field tags agree. A projected-away column or a skipped region
can then hide SQLSTATE `22003`. Check both failures independently with
a value of 100.00 under decimal(4,2), plus valid boundary controls.
Removing this restriction requires a payload-level proof before omission.

### Decimal batch validation

*(Superseded 2026-12-30: all numeric cuts previously disabled final
masks because a descriptor alone could hide a conversion error. The
reader can validate the actual decoded values before filtering.)*

SP10b.3a admits an ordinary static v2 predicate after the complete
descriptor check. Its final mask saves host conversions only. Keep
every task, row group and numeric column. No page index selects rows
for a decimal mask. Keep every overlay row. Exclude protected reads, deletes, absent
fields, v3 and count shortcuts. A pruning-only root grants no mask.

```text
  scoped file, exact IDs and types, all decimal fields projected
                         |
                  decoded Arrow batch
                         |
       all non-null decimal values fit their precision?
            | yes                         | no or uncertain
       apply final mask                  pass whole batch
            +--------------+--------------+
                           |
                host conversion and SQL
```

Validate the exact arrays being filtered, including other decimal
columns outside the predicate. The check never raises a SQL error or
survives the batch. Decline the mask on overflow so the host still
controls when a row is reached, including under LIMIT. Recheck after
a rescan or a change in file, batch or projection. Legacy files without
IDs use ordinary conversion. The plan round trip carries a separate
optional predicate and no validation result. Capture-bound PostgreSQL
scans remain serial. Decline both range and key offers before a late
join can narrow coverage. Keep the same SQL operator admission. An integer condition or
a decimal NULL test can qualify on its own. A numeric comparison that
the adapter cannot translate keeps the complete cut expression local,
including any otherwise eligible sibling.

### Reading decimal columns first

SP10b.3c uses the same batch proof in the shared filter-first reader.
The reader may defer only columns whose conversion cannot fail. It must
decode all decimal fields alongside the filter, including decimal
fields the predicate never mentions. Keep physical columns unique
even if output positions repeat.

```text
  filter columns + all decimal columns, in physical order
                          |
             validate this decoded batch
             /                        \
    invalid or incomplete            valid
             |                          |
     join with other columns       evaluate Arrow filter
      in original row order          /                \
                              sparse matches      dense or over budget
                                     |                  |
                              defer other reads    ordinary batch join
                                     +--------+---------+
                                              |
                               final mask and PostgreSQL recheck
```

Use the existing first-batch, run-count, memory and group-size limits.
A missing proof in lookahead must retain the held rows and continue in
order. Never skip the invalid row or raise its conversion error early.
The same rule governs the first pull under LIMIT. If every projected
column is required up front, stay with the ordinary decoder. Count
avoided payload decoding separately from final mask rejections.
Protected reads and overlays gain no new admission.

SP10b.3b remains open for [earlier exclusions](#decimal-bounds-before-decoding).
A batch check proves nothing about unread bytes. Measure requests and
bytes separately from rejected rows before enabling earlier exclusions.

## Interface and alternatives

Keep C expression admission in `lakehouse_build_predicate_json`. Preserve
the existing wire, ownership and FFI errors. In `anvai_io_contracts::predicate`
expose `ScanPredicate::from_json` for the ordinary expression vocabulary.
Keep the reader's existing function as a compatibility entry point.
Use `bind_typed_pruning` for pinned typed hints and `bind_integer_pruning`
for the narrower integer contract. Share comparison construction through `ComparisonOperator`. Parse
typed hints directly from bytes so duplicate members cannot disappear
through a JSON value round trip. A decoded expression alone proves
neither schema compatibility nor permission to execute a mask.

| Choice | Benefit | Cost and decision |
| --- | --- | --- |
| One permissive decoder for all paths | Less surface area | Loses units and duplicate-key checks. Reject |
| Separate engine per host or datatype | Local control | Divergent semantics and duplicate tests. Reject |
| Shared tree with explicit admission and exhaustive type matching | Reuse without virtual dispatch per row | Maintain adapter-specific refusal tests. Adopt |
| Push partial AND terms indiscriminately | More skipping | Can hide errors in a sibling. Require a complete safe tree for bound hints |

Compare signed widths with checked narrowing. Keep decimal scale, epoch,
timezone and timestamp precision explicit. Require byte-compatible string
semantics. Preserve PostgreSQL regex errors, collation and NaN ordering.
Keep unsupported conversions local. Test every admitted type and its
nearest rejected representation. Include malformed tags, nested and
unknown types. For AND a single impossible child suffices to skip. For OR
all children must be impossible. Never negate a may-match result.

### Arrow text comparisons

For ordinary masks under a byte-compatible host contract, use the same
comparison operators for UTF-8, large UTF-8 and UTF-8 views. Compare
in the original array representation. Group equality alternatives on a
column into one membership lookup. Keep NULLs for the host. Slices,
inline and out-of-line text, embedded zero bytes and Unicode must agree
with byte comparison. Unsupported types and pruning-only hints cannot
discard rows. This adds no SQL regex or collation translation.
*(2027-01-01: one exception. A stream for a host that rechecks every row
[leaves out single rows by its integer hints](02d-embedded-published-reader.md#python-recorded-coverage--2026-12-14).
It compiles them apart from the hint, which still cannot discard a row by itself.)*

## Aggregates from file statistics

**2026-12-30 UTC.** A whole foreign table's `min` and `max` of an integer
column and its `count(column)` need no data file when the manifests of the
pinned snapshot prove them. The fork and the stock package share
[one path](../../../src/backend/access/lakehouse/fdw_aggregate.c). The core
[proves a column](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/stat_bounds.rs)
without PostgreSQL.

```text
 Foreign Scan (one row)  -- asks -->  session of the scan below
        |                                   |
        |  every file proves every aggregate: answer, nothing below runs
        |  anything open: run the plan below and return its row
        v
 PostgreSQL's own aggregate, with its workers -> foreign scan
```

| Fact | What every live file must show |
| --- | --- |
| No deletes | The snapshot has no delete file or deletion vector |
| `count(column)` | A value count equal to the record count, and a NULL count within it |
| `min`, `max` | The above and, unless the column is all NULL there, both bounds, decodable and in order |
| Declared type | [Every value of the field converts](02d-embedded-published-reader.md) without an error or rounding, so a scan has no conversion error to report |
| Column name | No schema kept in the metadata gives the field another name, or its name to another field. Metrics go by field ID and [the scan by name](../05-types.md), which refuses a renamed column |

The planner offers the path for an unrestricted scan of one foreign table
without grouping, `HAVING`, `DISTINCT`, `FILTER` or an aggregate `ORDER BY`.
The target may compute with its aggregates. `count(*)` may stand beside
them and alone keeps its own path. One aggregate outside the list leaves
the whole statement to the scan.

A writer may drop old schemas from the metadata. If the kept numbers do not
run from 0 without a gap, [no column is proved](#column-identity-in-manifests)
and the scan answers, with its error for a renamed column. Only a schema removed
after the last one kept goes unseen. The statistics can then answer by field ID
where the scan reports an error or, in files without field IDs, reads other
values. As with `count(*)`, a proved answer opens no data file, so it does not
report one that is missing or damaged.

The proof runs at every execution on the snapshot the scan below has
pinned, so an answer never mixes two snapshots and a cached plan never
serves an old one. Starting the plan below also leaves relation, column and
aggregate privileges to PostgreSQL.

**What a bound is.** The Iceberg specification asks a bound only to enclose
the values. Iceberg's own engines answer `min` and `max` of fixed-width
types from it, and so does this path: a writer has nothing to shorten in an
integer. A writer that records wider bounds makes these answers wrong, and
nothing in the manifest shows it.

So `lakehouse.metadata_aggregates` is **off by default**. The
[writer check for Bloom filters](02g-predicate-evidence.md) cannot stand in
for it. That check reads the writer's name in the footer of each data file,
which this path exists to leave unread, and
[a name does not say who computed a bound](05e-parquet-auxiliary-data.md).
Turning it on by default needs a receipt first: the bounds in manifests of
Iceberg Java and PyIceberg compared with the values of their files.
*(Superseded 2026-12-31 for the receipt being owed: it follows, and the
default stays off.)*

**The receipt · 2026-12-31.**
[`integer_bounds.py`](../../../scripts/qualification/integer_bounds/integer_bounds.py)
compares the row, value and NULL counts and both bounds of each manifest entry
with the values of its file, for an `int` and a `long` column. The files hold
NULLs alone, both ends of the types and extremes in a late row group, under
several page, dictionary, row group and metrics settings.

| Files | PyIceberg 0.8.1, 0.9.1, 0.10.0, 0.11.1, 0.12.0 | Iceberg Java 1.7.1, 1.8.1, 1.9.2, 1.10.2, 1.11.0, 1.12.0 |
| --- | --- | --- |
| Written by the library from values | exact | exact |
| Imported, right footer | exact | exact (1.9.2: only with field IDs) |
| Imported, widened footer | **copied** | **copied** (1.9.2: only with field IDs) |
| Joined by row groups from right files | not offered | exact |
| Joined by row groups from widened files | not offered | **copied** |

Iceberg Java 1.9.2 records nothing for an imported file without field IDs, so
such a file is scanned. PyIceberg before 0.11 refuses to import a file that has
them; 0.11.1 and 0.12.0 import it like any other.

PyIceberg appended, overwrote, deleted rows and widened `int` to `long`. Java
wrote generic records and joined files by row groups. PyIceberg 0.8.1 to 0.10.0
gave 376 exact comparisons of a column in a file each, 0.11.1 and 0.12.0 gave
400. Java releases gave 368, and 1.9.2 gave 344 with 24 left out. The check finds every widened file.

So integers that a library encodes itself are not the risk. A copied footer is:
`add_files` takes its word, and a join by row groups carries it into a file that
Iceberg wrote. A manifest shows neither. A table is safe for this setting if
every value in it was written, or rewritten row by row, through Iceberg, or came
in files whose tool is known to record exact bounds. Only the owner of the table
can know that, so the default stays off. Not covered: engines with a writer of
their own, such as Trino and DuckDB, and releases other than these.

Left to a scan: floating point (NaN has no place in a bound), text and
binary (bounds may be shortened), decimals, dates, timestamps and `sum`.
`count` of a date, timestamp or text column is too, since a scan can refuse
such a value. Managed tables keep their own aggregates.
[Checks](../../../src/test/lakehouse/fixtures/metadata-aggregates-check.py).

## Files beyond a top N cutoff

`lakehouse.top_n_pruning`, off by default, serves `ORDER BY key LIMIT n`.
A bounded Sort directly above a scan keeps the best n rows. The scan keeps the
n best keys among the rows it passed up, after its own filter. Once it holds n,
the worst of them is the cutoff. A file or row group whose bounds lie strictly
beyond it holds, NULLs aside, no row of the result, since n rows at least that
good are in the Sort already. A file that touches the cutoff is read: a later
sort column may prefer its row.

| Case | Rule |
| --- | --- |
| Key | The first sort column, a plain `smallint`, `integer`, `bigint` or `date` column in its type's own order |
| `NULLS LAST` | A NULL never counts, and no file is kept for one. A file of NULLs alone has no bounds, so it is read |
| `NULLS FIRST`, the default of `DESC` | A NULL is better than every key and takes one of the n places. A file or row group is left out only if its metadata also proves that it holds no NULL. Once NULLs hold all n places, that proof alone leaves it out, whatever its bounds. A file's proof is a null count of zero and a value count equal to its rows. Without the proof it is read |
| Bound | The Sort's own, `OFFSET` included, read again in each pass. More than 10,000 rows, or `WITH TIES`, take no cutoff |
| Scan | The rules of a join's probe: no expression or filter that can fail, no row security, no other role |
| Identity | Bind the key to the same field the reader converts. Decline a name or ID that the schema uses twice, even when the physical type matches |
| Workers | Each has its own Sort. They [share the tightest cutoff](#one-cutoff-for-all-workers), and use one only where the leader admitted it |
| Rescan | Starts without keys and without a cutoff |
| A `LIMIT` that can change between passes | On an unmodified PostgreSQL a parallel scan below it takes no cutoff and keeps the order of the plan. [Why](#a-new-limit-on-an-unmodified-postgresql) |
| Order of the files | The one whose best key is better comes first, so that the cutoff is tight early. See below |

The cutoff changes as the scan goes on, as a range that replaces the last one. A
file already open keeps the range it opened with for its row groups and pages.
Its rows follow [the newest cutoff](#rows-beyond-the-cutoff). The core's range over file
and row group bounds is the one a join build installs. With `NULLS FIRST` it is
"NULL, or in the range", for pruning alone. No PostgreSQL scan has both a cutoff
and a join's range. Another host can use both, if it knows the join's range
before it offers the first row.
For a scan that can resolve a missing file ID by name, check the retained
schemas before admitting a dynamic range. A dropped column's name may now
refer to another field. The old file can still supply the original column
while the manifest bounds describe its replacement. A worker must inherit
the same decision. [Which reads need this](#column-identity-in-manifests)
includes a bound read of a single schema.

The work is split so that another host can build on it:

| Part | Owner |
| --- | --- |
| Which reads qualify, n, the order, and which rows count | The host. PostgreSQL offers a key only after its own filter kept the row, in batches |
| The n best keys, the places NULL takes, the cutoff | [`anvai-io-plan`](../../../src/backend/access/lakehouse/core/anvai-io-plan/src/top_n.rs), which knows no storage and no host. Keys are 64-bit integers |
| The cutoff as a condition on files, row groups and pages, beside the ranges and keys of a join | [`LateCoverage`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/late_coverage.rs) in the core, in builds with and without the PostgreSQL parts |
| The cutoff as a condition on rows | The reader, with the same code for every host. Each open file shares one cutoff with its pass |
| The order of the files | [`VisitOrder`](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/visit_order.rs) in the core. The host says that it wants one, and how the processes of one read agree on it |
| The result | The host's own sort |

Text, timestamps, decimals and floating point keys take no cutoff and read every
file.

A host without PostgreSQL gives the same conditions to a planned read through
[`VisibleBatchStream`](02d-embedded-published-reader.md#late-conditions-of-a-stream).
The step that leaves out a whole file, and the checks that refuse a name or ID
used twice and keep a file whose column is not proved, are the same code for
both. The key pairs of a semi join still exist only in builds with the
PostgreSQL parts. PostgreSQL and the [Python
package](02d-embedded-published-reader.md#python-late-filters--2027-01-01) use this.

At admission, the reader compares current IDs and names against retained
schemas. A scan with a static predicate takes the result from planning.
Keep the conflicting IDs in the plan. Helpers share the plan
and workers import the list. An empty list means the comparison succeeded
without conflicts. Missing evidence, or a missing schema, leaves a late range on
a scan that can read by name to each open. So do the key pairs of a semi join.
A date range names its unit, because a file read by name can store timestamps
under that name. Reject a range or key set
without replacing an earlier valid hint. Exact aggregates reuse the same
identity check and still require their own opt-in and complete metrics.
A change to one column leaves stable columns eligible.

[Exercise the reused name](../../../src/test/lakehouse/fixtures/metadata-aggregates-check.py)
with pruning off and on in both serial and parallel plans.

`EXPLAIN ANALYZE` reports whether any participant installed a cutoff in
any pass. Keep this fact separate from the count of files skipped. A worker alone
may prune row groups even when every file opens. Report that case with
the cutoff active and zero files skipped. Never feed this observation
back into another participant's Sort.

The result has the same keys. Rows that tie on every sort column can come in
another order, or another of them can fill the last places, as SQL allows. An
error that only a skipped file would raise, such as a date outside PostgreSQL's
range, does not appear. Join pruning has the same effect.

### A new LIMIT on an unmodified PostgreSQL

A parallel subquery can run again with another `LIMIT`, for example in a
`LATERAL` join. An unmodified PostgreSQL does not tell its workers. They keep
the `LIMIT` they were set up with, and pass up no more rows than that. If it is
too small, rows of the result can be missing, over any table and with this
setting off. Which ones depends on the process that reads each file.

The setting changes who reads what, and so could lose rows that the same query
returns without it. A worker with a small old `LIMIT` skipped the files it had
claimed almost at once, and then claimed files that the leader needed to read.
Reading the best files first could give it the ones that matter. Turning both
off for the later pass is not enough, since each process has other files in its
cache after a first pass with them.

So the decision is made once, when the statement starts. On an unmodified
PostgreSQL a parallel scan takes no cutoff, and keeps the order of the plan, if
its `LIMIT` or `OFFSET` can change between passes: if it holds a value from
another part of the statement, a subquery, or a function that is not immutable.
A constant, or a parameter of a prepared statement, stays the same. Every pass
of such a scan runs as with the setting off, and PostgreSQL's own error remains.

The fork sends the workers the new `LIMIT`
([#872](https://github.com/anvai-labs/pgdatalake/pull/872), a proposed patch
that no PostgreSQL release had when this was written), so it needs no such rule.

### Rows beyond the cutoff

A file that is read can still hold many rows that no longer count. The reader
leaves them out of each decoded batch, as step 2 of its [keep
mask](#one-keep-mask-per-batch), so the host never converts or sorts them.

- **When.** Before each batch, the file asks for the newest cutoff of its pass.
  The host offers the rows of a batch before it asks for the next one. The first
  batch of a pass has none, unless a worker takes [that of another
  one](#one-cutoff-for-all-workers). Helpers decode ahead, so theirs can be older.
  Within a pass, an older one only leaves out less.
- **Which rows.** Those strictly beyond the cutoff. A tie stays. With `NULLS
  LAST` a NULL goes once n keys are known. With `NULLS FIRST` it stays.
- **Which column.** The values compared are the ones the host would get, so no
  metadata has to prove the field. A file that stores another type under the
  name, or a read without the key, leaves out no row.
- **Across passes.** Each pass has its own cutoff. A file of an earlier pass
  never sees a later one's.
- **Errors.** A row that is left out is not converted and not filtered by the
  host, so a value that would raise an error there no longer does.
- **Counts.** A scan that ends may not have handed over every row. [Join count
  capture](02j-settings-guide.md) takes no scan that left out a row.

`EXPLAIN ANALYZE` counts them as `Iceberg rows skipped by top N`, over all
workers, helpers and passes. Rows that a condition of the scan dropped are not
among them. Deleted rows beyond the cutoff are. The ranges and keys of a join
still leave out only files, row groups and pages. They are on by default, so a
mask for them needs a measurement first.
[Checks](../../../src/test/lakehouse/fixtures/top-n-pruning-check.py).

### One cutoff for all workers

Each worker sorts the rows it read and passes its n best up. If one worker's
Sort holds n rows at least as good as a key, the sort above the workers gets
them, or the query fails. So no row beyond that key is in the result, whichever
worker reads it. A worker that starts late, or holds a file of poor keys, uses
the cutoff that another one found.

- **One word.** They share a single 64-bit word for each pass. A smaller word is
  a tighter cutoff, so a worker replaces it only by a smaller one, with no lock.
  The largest word means that there is no cutoff yet, and zero that NULLs hold
  all n places. The reader turns a cutoff into a word and back. At the ends of
  the 64-bit range a word can be one key looser, and never tighter.
- **The same n.** What a worker knows of 3 rows says nothing about 90. The fork
  gives every worker the n of the pass. An unmodified PostgreSQL does not, so a
  scan whose `LIMIT` can change [takes no cutoff
  there](#a-new-limit-on-an-unmodified-postgresql), and no word.
- **When.** A worker reads the word and lowers it before each batch and before it
  decides on a file. It can do so before it has a row of its own. A batch it
  waits for keeps the cutoff of the moment it asked.
- **Never the rows.** A worker counts only its own rows. Counting those of another
  one would count a row twice and leave out rows of the result.
- **Passes.** The leader resets the word before the workers of a pass start, when
  those of the pass before have ended.

Which rows a worker leaves out now depends on how fast the others are. The
result does not, except for rows that tie on every sort column, and for an
error that only a row left out would raise. A scan without workers has no word.

Another host does the same with
[`share_cutoff`](02d-embedded-published-reader.md#late-conditions-of-a-stream).

### Best files first

The scan reads files by the best key that their manifest entries give: the
lower bound going up, the upper bound going down. The other bound and then the
plan break ties. A file without that bound comes after those with one. With `NULLS
FIRST`, the files that may hold a NULL come before all others, with or without
bounds. In plan order, a table with its worst
keys first tightened the cutoff in every file and skipped none.

A task keeps its number in the plan, so a managed row keeps its `ctid`, and a
deletion vector its file. A scan whose Sort has no usable bound keeps the order
of the plan. So does a key of a type without a cutoff. A serial scan that runs
again takes the order at its first pass with a bound and keeps it from then on.
A parallel scan chooses anew each time its workers start. Every order reads each file once, so an entry
that describes another column can cost time but no row.

Workers count places in the order with one shared counter. Two orders in one
scan would read a file twice and miss another. So the leader chooses before the
workers start, and shares the column, the direction and a fingerprint of the
order. Each process builds the order from its own copy of the plan, and raises an
error if the fingerprint differs. It never goes on in another order.

Rows that tie on every sort column can therefore come from other files than
in plan order. An error that depends on reading one file can come, go or name
another file.

A file without bounds can hold the best keys all the same. With `NULLS LAST` it
is read late, also where the plan had it first. With `NULLS FIRST` that happens
only if its null count is zero: a file that may hold a NULL is read in any
order. The scan can then read files that it skipped before. If one of those
cannot be read, a query fails that had succeeded.

`EXPLAIN ANALYZE` says `Iceberg top N best files first`. It is false where no file
had to move.
[Checks](../../../src/test/lakehouse/fixtures/top-n-pruning-check.py).

## Rows a distinct-value test needs

`lakehouse.membership_reduction`, on by default since 2027-01-01, serves
`GROUP BY k HAVING count(DISTINCT v) > 1`. Any two rows of a key with different
values decide it. So in each decoded batch the reader keeps, for each key, the
first row and the first one with another value. A key with two values keeps
two, also when they come from different batches or files. The step follows all
others of the [keep mask](#one-keep-mask-per-batch): a deleted or filtered row
is never kept in place of a visible one.

| Case | Rule |
| --- | --- |
| Statement | A sorted aggregate over one key. That test, or `>= 2`, is its only HAVING condition. It returns the key and constants |
| Columns | `integer` or `bigint`, compared in full width. The plan proves the key not NULL, by `k IS NOT NULL` or a NOT NULL column |
| Scan | Below the aggregate's own sort, and alone there. In a parallel plan a Gather stands between them, or a Gather Merge above the sort. It hands up these two columns and has no condition other than a NULL test on them. No row security, no other role |
| Managed table | No row that this transaction staged, deleted or truncated, checked again at the first read. No test covers the second check, since a cursor does not see such rows anyway. [Otherwise the same path](06o-grouped-controls.md#host-contract) as a foreign table |
| Batch | If at least half of its first 128 rows repeat the key before, it is reduced only if its keys run in one direction, up or down. Otherwise it is reduced only if all its keys lie in a range shorter than a quarter of its rows, and of at most 4,096 keys. Any other batch passes whole, and so does one with a NULL key or value, a gap from a deleted or filtered row, fewer than 128 rows, or no scratch memory |
| Workers | Each process reduces [the batches that it reads](#leaving-out-rows-in-workers) |
| Scan helpers | Read in full |
| Another scan of the table | Keeps every row, such as the outer side of `k IN (SELECT ...)` |

A Sort reads all its input before it returns a row, and a Gather Merge waits for
every sort below it. So no statement of a cursor can change the table between two rows of the scan. A scan that runs again
starts from the first row and decides each key anew.

`EXPLAIN ANALYZE` gives the rows read and kept, the batches reduced and
declined, the first reason for declining, and the peak scratch memory. The
plan's cost does not change, so the setting never selects a plan.

As with a top N, a row that is left out is not converted. A stored `bigint`
that an `integer` column cannot take raises an error only if its row is kept.
Of the filters that are on by default, this is the only one that can hide such
an error in a row that no condition rejects.
A plan that only a grant ties to the role keeps this filter, as after the
[`grouped_membership`](../19-query-shape-taxonomy-and-cost-model.md#entry-4-positive-membership-in-a-self-join)
rewrite or with `lakehouse.group_estimates` on. One that reads a table under row
security through an inlined function is read in full.
[Rules](02d-embedded-published-reader.md#plans-that-depend-on-the-role).
*(Until 2027-01-01 both kinds were read in full, and without the keys of a join
build and a top N cutoff.)*
[Checks](../../../src/test/lakehouse/fixtures/membership-reduction-check.py).

**What it saves and costs · 2027-01-01.** The owner approved the default of on
that day. One backend of an unmodified PostgreSQL 19 read foreign tables of
6,000,000 rows in six files, serially, with all data in the cache and the sort in
memory. Medians of three samples for each setting, in the order off, on, on, off,
off, on:

| Keys | Off | On | Elapsed | CPU |
| --- | --- | --- | --- | --- |
| Runs of 12, half with one value | 1.060 s | 0.229 s | −78.4% | −79.0% |
| Runs of 200, one value | 0.856 s | 0.061 s | −92.9% | −94.0% |
| 200 keys, shuffled | 3.398 s | 1.108 s | −67.4% | −67.5% |
| Each key once, in order | 1.267 s | 1.288 s | +1.7% | −1.0% |
| Far apart, shuffled | 2.591 s | 2.583 s | −0.3% | −0.3% |
| Runs of 2, every row needed | 1.142 s | 1.163 s | +1.9% | +1.9% |
| In order, but for a step back at the end of each batch | 0.963 s | 0.964 s | +0.1% | +0.1% |
| 200 keys, with a far one at the end of each batch | 3.116 s | 3.159 s | +1.4% | +0.8% |
| 1 key in 100 twice | 1.245 s | 1.254 s | +0.7% | +1.0% |

So it costs up to about 2 percent where nothing can be saved. The limit was set
before the first run: no median with the setting on may exceed the other by more
than the larger spread of the two settings. All nine shapes passed.

The workstation was shared. A pair of samples counted only if the one-minute load
was below 7, with at most three compilers running, before its first sample and
after its second. Between the two it was not tested, and one sample that counts
started beside four compilers. Three pairs were taken again. A stricter rule came
first, a load below 4 and no compiler. It was loosened when two of the nine shapes
had finished, both with a saving, and then all nine ran anew. Managed tables use
the same path and were not timed. Nor were files in an object store.

The coordinating session had asked the others for quiet from 16:00 UTC, without a
fixed end. The run took from 16:11:58 to 16:28:30 UTC. Other builds kept
running, so the machine was not held alone. No execution cost receipt (RULES
§10.1): a local workstation run with no billed or modeled launch, so its vCPU and
memory shape, rates and running interval are missing inputs, and no cost is
claimed.
[Samples](fixtures/membership-reduction-cost-20270101.json).

### Leaving out rows in workers

*(2027-01-01. Before, a scan that workers share was read in full.)*

The rule holds for any split of the rows: each batch keeps what shows one or two
values of a key, and one aggregate above all processes counts them. But the plan
of a worker starts below the Gather and has no aggregate. So a worker proves
nothing. The leader proves the whole plan and publishes the two columns in the
shared state of the scan, or none. A worker follows only that.

```text
 leader   aggregate > Gather Merge > Sort > scan    proof
             |
             v   key and value column, or zero
          shared state of the scan, written anew for each run of the Gather
             |
             v
 worker   Sort > scan    zero: read in full, else reduce its own batches
```

| Case | Result |
| --- | --- |
| The leader only gathers, or no worker is free | The processes that read reduce |
| A Gather that runs again | The leader publishes again, and every batch is decided anew |
| Two scans below one Gather, as with `UNION ALL` | Read in full: neither is the whole input of the aggregate |
| A table with rows that this transaction changed, or row security | Read in full, as in a serial plan |
| `EXPLAIN ANALYZE` | One set of counters for all processes. Which process reads which file differs from run to run |
| A cancel, a timeout or an error | PostgreSQL releases the shared state before the scan closes its file. So a close counts in its own process only. A worker adds its counters to the shared ones when its scan runs dry, which the sort above it makes certain |

**What it saves and costs.** An unmodified PostgreSQL 19 read 7,200,000 generated
rows in 12 files, with the shape of TPC-DS query 99's self-join. Medians of three
samples of the processor time of all processes, with 2 and 4 workers:

| Rows | Off | On | Written to disk, `work_mem` 4 MB | 64 MB |
| --- | --- | --- | --- | --- |
| Sorted by key in the files | 2.43 to 2.60 s | 0.80 to 0.90 s, 64 to 68 percent less | 359 to 64 MB | 164 to 179 MB to none |
| The same rows, not sorted | 3.32 to 4.11 s | 3.43 to 4.22 s, −1.5 to +3.3 percent | The same | The same |
| Three shapes where nothing can be saved | 2.35 to 2.85 s | 2.43 to 2.75 s, −3.5 to +4.8 percent | The same | The same |

The limit, set before the first run, asked for 10 percent less time in the first
row or nothing written to disk any more, and for no case more than 2 percent worse
beyond its spread. Every case
passed. The spread was 2 to 11 percent on a busy machine, too wide to show a small
cost. So the instructions were counted as well, with 2 workers and two
samples for each setting. By the medians they were 66 to 67 percent fewer in the
first row, and −1.3 to +1.9 percent in the eight other cases, 0.6 percent more on
average. Equal runs differ by up to 5 percent. The place where workers add their
counters changed after these runs, which were not repeated.

This is the self-join's part of query 99 and no measurement of the query. Managed
tables were not timed. No machine was reserved. No execution cost receipt (RULES
§10.1): a local workstation run with no billed or modeled launch, so its vCPU and
memory shape, rates and running interval are missing inputs, and no cost is claimed.
[Samples](fixtures/membership-reduction-parallel-20270101.json).

## Adapter boundaries

| Face | Allowed optimization after proof | Required control |
| --- | --- | --- |
| Stock and fork FDW | Ordinary predicates and eligible dynamic coverage | Compare both builds with hints disabled, inspect files and exact results |
| Managed published | Only the selected snapshot and supported schema | Disjoint bounds, schema drift, absent metrics and error-producing siblings |
| Managed cut | Eligible bounds and [published v2 masks](#published-v2-masks), [mixed](#mixed-v2-masks) keeps all files | Validate all retained inputs and compare mixed and published-only results |
| Protected managed | Opt-in safe projection and group coverage on eligible v2 reads | Keep every required footer and exact policy. No Arrow row mask or metadata count. Preserve v3 fallback |

For count(*) retain all policy, filter and conversion dependencies. With
none, read a safe narrow field and include NULL rows. Whole-row targets,
filtered aggregates and count(column) need their own dependency checks.
Static bounds come from literals. Dynamic bounds come from a completed
build. Both require eligible types, safe operators and useful statistics.

### Dynamic join budget

[Finite semi join keys](02d-embedded-published-reader.md#finite-semi-join-keys)
defines a 16 KiB retained-value ceiling per probe. Keep the same shared
serial observer for FDW and plain managed scans. Use up to four OR
branches for scalar membership, retaining the existing 64-value wire
limit on each list. Preserve the 8,192 pair-visit bound between interrupt
checks by shrinking the file window. Apply no dynamic join filter to a
managed cut until the separate cut proof passes.

### Composite file coverage

A positive two-column EXISTS needs evidence for the same build row.
The exact host join decides membership. The shared test asks a weaker
question about the file, whether its two intervals can contain any
complete pair. For example, independent lists keep this disjoint file.

```text
 build rows            file bounds          row can match both?
 (250,   50)      k in [200,299]            yes on k, no on v
 (450, 2050)      v in [2000,2099]          no on k, yes on v
                                            -----------------
                                            no pair, skip file

 build EOF -> serial direct FDW semi join + exact projection?
                   | no -> existing scalar coverage
                  yes
                   v
       two intact arrays <= 1,000 observations, no NULLs?
                   | no -> existing scalar coverage
                  yes
                   v
       both file bounds known, decoded and ordered?
                   | no -> keep scalar candidate
                  yes
                   v
       any aligned pair in both closed intervals?
                   | yes -> keep for exact join
                  no
                   v
               skip file
```

`complete_pair_keys` checks build lifetime in the PostgreSQL adapter.
`pg_datalake_join_next_paired_task_before` borrows both slices during
one serial task window. `paired_file_check` resolves field identities
once for that window. `integer_pairs_may_match` compares exact signed
values in Anvai Lake I/O. No key pointers escape to file opens, page
selection or Arrow. For scoped file opens, limit the request to a
contiguous prefix of compatible tasks before the first pair exclusion.
The reader may retain an ordinal limit until the next open, never key
pointers. The existing scalar scan may still reject a file
independently. Clearing or retiring its bound also disables pairing.

## Acceptance and rollback

Use sorted and overlapping layouts with identical logical rows. Compare
heap results, errors and multiplicity with each optimization off and on.
Count manifest exclusions, footer reads, group and page ranges, fetched
columns and rows rejected by Arrow separately. A group skip cannot prove
a page skip. Test missing metadata, missing objects, concurrent opens,
revocation and rescans. Never log policy literals or identity values.

For positive strict semi joins retain key pairs together. Exercise 64/65 and 256/257
non-NULL observations and 999/1000/1001 distinct tuples with duplicates,
NULLs and independent-list false positives. A single eligible direct FDW
build can use 1,000 paired observations under the [probe budget](02d-embedded-published-reader.md#finite-semi-join-keys).
Duplicates count toward that limit. Scalar lists still stop at 256. On overflow discard the
prefix and use complete bounds or the normal scan. Never rerun a correlated
inner query to build the hint. Exclude anti joins from this optimization.

Keep protected hints off by default. Withdraw a hint on uncertain evidence,
keep the pinned read and rerun the exact host checks. A rollback must
restore the baseline result and error surface. Require separate evidence
for resource costs, recovery and rollout. No change to the preferences
wire, planner costs or other consumer pins follows from this design.
