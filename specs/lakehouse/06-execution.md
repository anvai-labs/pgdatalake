# 06 — Parquet Execution: Scans, Pushdown, Parallelism

The [physical batch and owned-stream contract](modules/02d-embedded-published-reader.md) governs consumers of a pinned published scan. It distinguishes a filtered physical batch, a visible result and terminal EOF.

## 1. Scan planning pipeline

```
SQL query
  → FDW planner: use local statistics, project columns and translate safe quals
  → FDW executor: authorize and resolve one statement snapshot (doc 07)
      prune manifests and files using partition bounds and metrics
      emit ScanTask entries with data files, delete files and residual quals
      walk the task list and prune row groups using Parquet footer statistics
      decode projected Arrow batches and fill PostgreSQL slots
      evaluate residual quals in PostgreSQL
```

For the proposed runtime join-bound path, the extension admits a legal join
and exposes the complete build on execution demand. The Anvai Lake kernel
derives the bound, prunes the probe, and schedules reads for surviving groups.
The same contract applies to an FDW pin, the published arm of a certified
managed cut, or an embedded scan. PostgreSQL retains the exact join, visibility
checks and residuals. [Kernel and host responsibilities](modules/02d-embedded-published-reader.md#physical-tile-selection)

**Never trust, always re-check**: any predicate handed to the core (metrics/
row-group pruning) is re-evaluated on returned rows.

*(13-review #4 correction, 2026-11-20.)* The earlier claim — "pushdown bugs
degrade performance, never correctness" — is **wrong** and was demonstrated
live: a pushed predicate that mis-prunes eliminates FILES before any local
recheck can run, and re-checks only see surviving rows. Pushdown bugs can
silently lose rows. The pushdown path therefore admits only operators,
types, and collations whose semantics the byte-order pruner can model:

- **Operator identity, not spelling**: only pg_catalog operators push
  (`OPEROID` → `oprnamespace`); a user operator that shares the name
  `=`/`<` has different semantics and stays local.
- **Literal types.** The SQL translator currently admits `int2`, `int4`,
  `int8`, `text`, `varchar` and `name` where the operator and collation
  qualify. An integer literal is admitted only against an `int2`, `int4` or
  `int8` column: `xid` compares unsigned. A `date` column against a finite
  `date` constant is admitted as `{"date": N}`, days since 1970-01-01, so that
  no layer can read it as a plain number. Identity partitions
  and file bounds decide by it for a `date` field only. Row-group statistics and
  the row filter decide where the file itself stores the column as a date,
  whatever the type of the field. `infinity` and `-infinity` stay local,
  and so does a date compared with a timestamp. A `timestamp` or
  `timestamptz` column against a finite constant of its own kind is admitted
  as `{"timestamp": N}`, microseconds since 1970-01-01. Identity partitions
  and file bounds decide by it for a `timestamp` or `timestamptz` field only:
  not for `timestamp_ns`, whose bounds count nanoseconds, and not by a
  partition value a manifest holds in milliseconds, or in days from before the
  field became a timestamp. The statistics of a row
  group and the row filter decide where the file counts the column as a
  timestamp, in any unit. The reader gives PostgreSQL microseconds and cuts a
  nanosecond value toward zero; each layer applies the same rule before it
  compares. `infinity` stays local, and so does a comparison of one kind with
  the other, which goes through the session's time zone, and a constant later
  than 294247-01-10 04:00:54.775807, the last moment 64 bits can count from
  1970. A column declared with fewer than six digits behind the point keeps
  its comparisons local too: PostgreSQL rounds each of its values to that
  many digits before it compares.
  *(Superseded 2026-12-23: timestamp comparisons stayed local until the contract conveyed
  their units and rounding.)* A `numeric` column against a finite `numeric`
  constant of at most 38 digits, a zero before the point not counted, is
  admitted as `{"decimal": "D"}`, the text PostgreSQL prints. A column declared with a scale sends it along as
  `"column_scale"`: PostgreSQL rounds each value to that scale before it
  compares, so nothing decides where the file counts another scale. File
  bounds decide by it for a `decimal` field, and the statistics of a row group
  and the row filter where the file stores the column as a decimal. Each
  compares unscaled integers, and only when the constant fits the scale of the
  stored values without rounding. A row group's bounds in bytes count
  only when the writer calls both exact: some older writers, pyarrow before
  4.0 among them, ordered them wrongly and never call them so. File bounds are
  trusted as the manifest gives them, as for every type: where a tool copied
  such a footer into the manifest, as `add_files` of PyIceberg does, a pushed
  comparison can skip a file with matching rows. Partition values of a `decimal` field decide
  nothing. `NaN`, the infinities and a column of negative scale stay local.
  *(Superseded 2026-12-24: decimal comparisons stayed local.)* A capture-bound
  managed table still admits integer comparisons alone.
  *(Superseded 2026-12-23: date comparisons stayed local too.)* Floating
  predicates remain with the host. Iceberg and Parquet finite bounds can omit NaNs, and hosts can use
  different rounding and ordering rules. The shared Rust predicate path
  therefore retains floating partitions, files, row groups and rows even
  if a caller passes comparison JSON directly. This includes an integer
  JSON literal applied to a floating column. Floating data can still be
  projected normally.
- **More than one comparison.** `OR` is admitted as `{"or":[…]}` when every
  part of it can be sent, and `AND` below it when at least one can. A part is
  a comparison, a list, a NULL test, or another `OR` or `AND`. An `OR` skips a
  file, a row group or a row only when each part of it excludes it, so one
  part the reader cannot decide for a file or a column keeps it. `IN` and
  `= ANY` against a constant list are the `OR` of their equalities, and `ANY`
  with another comparison, such as `< ANY`, is the `OR` of those. Each follows
  the rules of the element type, but a list of booleans is not sent. A NULL in
  the list is left out, as it can never make the condition true, and a list
  without any other item stays local, like `ALL`. An equality list of `int2`,
  `int4` or `int8` items against an `int4` or `int8` column also goes as a
  membership, by which Bloom filters decide, when it has one dimension, 1 to 64
  items, no NULL, and no item outside the type of the column. Bloom filters
  also decide by an equality on a text column and by a list of texts
  ([limits](modules/02g-predicate-evidence.md#implemented-optional-bloom-strategy)).
  Any other list
  that is sent, one against an `int2` column included, goes as its comparisons
  only. An `OR` or a list of more than 64 parts is not sent, and neither is a
  condition with more than 16 levels of `OR` and `AND`. The
  JSON parsers of the reader and of a worker stop at 128 levels, of which each
  of these takes two and the plan around them some; 16 leaves a wide margin. `IS NULL` and `IS NOT NULL` of a column are admitted as
  `{"op":"is_null"}` and `{"op":"not_null"}` for a column of any type but a
  composite one, whose test asks about its fields. A file
  is skipped by the counts of its manifest entry: no NULL, or nothing but
  NULL. Its value count has to equal its record count, or the counts do not
  speak of every row. Like the bounds, the counts are trusted as the manifest
  gives them: a NULL count that is wrong beside a value count that is right can
  lose rows. A row group is skipped by its own NULL count in the same way. A
  missing count, a nested column and a column the file lacks decide nothing,
  and neither do partition values. The row filter reads what the column gives
  each row, the initial default included. A `boolean` column alone or below
  `NOT`, which is how PostgreSQL writes a comparison with `true` or `false`,
  goes as an equality. The row filter stops at the part that settles every row
  of a batch; an `OR` of many parts that leaves a few rows open tries each part
  on the whole batch, and one that then drops next to nothing costs more
  processor time than it saves. `NOT` of anything else, `<>` and `NOT IN` stay
  local. *(Superseded 2026-12-24: only a comparison and a list of integers were
  admitted, and that list decided no rows.)* A capture-bound managed table
  admits none of these but the list of integers.
- **Values a statement fixes when it starts.** A parameter of a prepared
  statement, `now()`, `current_date`, and what built-in functions that are not
  volatile make of them and of constants, are evaluated once when the scan
  begins, and the condition is then sent with them as constants. So a generic
  plan skips most of what a plan for the values would. It skips less where that
  plan would fold more: a comparison with a NULL, and what `greatest`, `least`,
  a `CASE`, an element of an array or the cast of an array to another type
  makes of parameters, tell the reader nothing. Neither does a text of more
  than 64 KiB, be it such a value or a constant. Of a condition that turns out
  false the reader is told what the plan knew. `AND` and `OR` within a
  condition stop at the part that decides them. The conditions that the `AND`
  of the `WHERE` clause joins are each worked out, also when one of them is
  false. A part that is NULL counts as false there, but not where an expression
  asks for the truth of the `AND` or `OR` itself, as `(b OR $1) IS NULL` does.
  A condition with a value that raises an error is not sent with its values:
  PostgreSQL raises the error if it comes to it, which it does not behind a
  guard or in a scan that is not run. A scan that begins in parallel mode, such
  as that of a function the leader of a parallel statement calls, cannot catch
  the error. There only a condition whose values are constants and parameters
  is sent with them. A parameter without a value, such as a field of a PL/pgSQL
  record that is not assigned, counts as one that raises an error. A value that
  depends on a row, a join or a subquery, a volatile function, a function that
  is not built in and a value of a type that is not built in, such as a domain,
  stay local. A built-in function can still call a function that is not:
  `pg_input_is_valid` that of a domain check, `table_to_xml` that of a view,
  and `to_jsonb` a cast to `json` of a type in a record. The values are those
  of the start. A boolean column compared with a parameter (`f = $1`) stays
  local, though `f = true` is sent. PostgreSQL works a value out again for each
  row it checks. A cursor reads its rows in later statements, when a setting,
  the current user or the time of the statement may be another. In a cursor,
  that of a PL/pgSQL `FOR` loop over a query included, only what cannot change
  is therefore sent: parameters, `now()` as a `timestamptz`, and what immutable
  functions make of them whose arguments and result are whole numbers,
  `numeric`, `date` or `boolean`. Some functions of other types read a setting
  although PostgreSQL calls them immutable, as `quote_ident` does.
  `current_date` depends on the time zone and is not sent either. A statement
  in a function that the query of a cursor calls counts as part of the cursor,
  although it may be run whole. The unnamed portal of a client counts as a
  plain statement, and there a limit remains: where the client changes a
  setting or the user between the `Bind` and the last `Execute` of that portal,
  rows that match only with the new value can be missing.
  `statement_timestamp()` stays local everywhere. A managed table with such a
  condition may be planned as a `CustomScan` even where the condition turns out
  to be one that is not sent. `EXPLAIN` without `ANALYZE` shows the predicate
  of a managed table as planned; for a foreign table it shows none.
  Capture-bound managed tables and a scan with a restriction pushed from a
  shared CTE keep the planned predicate.
- **Beginnings of texts.** `LIKE` and `^@` against a constant are sent as the
  range of the texts that begin with what stands before the first `%` or `_`:
  from that text up to the same text with its last character raised by one
  code point. A pattern without a wildcard is an equality. This needs a
  deterministic collation and a UTF-8 database, but not a byte-ordered one:
  both operators compare characters by their bytes. A pattern that begins with
  a wildcard, a `char(n)` column, `NOT LIKE` and `ILIKE` stay local.
- **`varchar` columns.** PostgreSQL compares them as `text` through a cast that
  changes no byte, and the reader sees through it. A column declared with a
  length stays local: a stored text that is longer is an error of the scan,
  which a comparison in the reader could hide. *(Superseded 2026-12-24: the cast kept every comparison of such a
  column local.)*
- **Collation rules**: ordering (`< <= > >=`) pushes only under collations
  PostgreSQL itself compares by bytes: those whose locale is `C` or
  `POSIX` (the built-in ones and a named one under the libc provider),
  every collation of the builtin provider, and the default collation of a
  database under the libc provider with `LC_COLLATE` `C` or `POSIX`, or under
  the builtin provider. Equality (`=`) pushes only under deterministic
  collations. Each rule reads the comparison's own collation, which a
  constant's explicit `COLLATE` can set, and asks PostgreSQL for the locale's
  own flags, which loads a named collation's locale while the statement is
  planned: one the server cannot load fails there. A comparison with a value
  the statement fixes at its start loads it when the scan begins, and fails
  there even if PostgreSQL would never have come to the comparison. One whose
  collation PostgreSQL cannot determine stays local and raises its error.
  Otherwise the qual stays local — locale ordering (ICU en-US, the libc
  locale `C.UTF-8`) and non-deterministic equality (case-folded) match rows
  byte comparisons reject.
- **The file's own type.** Row-group statistics decide a text comparison
  only for a column the file annotates as text, and for a decimal column,
  whose statistics are unscaled, only a decimal comparison. A `text` declaration over a
  decimal, binary or uuid field compares rendered values, whose order is not
  the order of the stored bytes. *(Superseded 2026-12-23: any byte-array
  statistics decided a text comparison, so such a column could lose rows.)*
- **Collation acceptance.** The
  [text order fixture](../../src/test/lakehouse/fixtures/text-order-pushdown-check.py)
  pins each case. *(Superseded 2026-12-23: ordering pushed only for a column
  declared with the built-in `C` collation, so a database created with
  locale `C` pushed none; and both rules read the column's collation alone,
  so a constant's explicit `COLLATE` was not seen.)*
- **Safe encoding**: values and field names are JSON-encoded with a
  growable buffer (quote, backslash, `\b\f\n\r\t`, other control bytes
  as `\u00XX`) — control characters in a constant previously produced
  JSON the Rust decode rejected outright.
- **Live acceptance** (Lakekeeper + S3 fixtures, ground truth via
  identical heap tables, two disjoint-range files with real bounds):
  inverted same-named operator, ICU ordering, non-deterministic eq and
  control-char eq — each previously returned wrong results or failed
  the scan; all now equal ground truth, while deterministic-eq and
  C-ordered pushdowns still prune correctly.

## 2. Admitted reader operations

| Operation | Current boundary |
|---|---|
| Projection | Parquet decodes admitted physical columns. Include any columns needed for residual checks and applicable deletes. |
| Identity-partition equality | Prove the schema source ID and partition member through the active spec. Decline floating fields. |
| File and row-group pruning | Use supported exact comparisons, conservative bounds and exact NULL counts. Keep candidates when type, statistics or delete ordinals are uncertain. |
| Join-key bounds | Use complete integer build keys for qualified execution paths and preserve the original join and its residuals. [Join-bound contract](modules/02c-parquet-range-delivery.md#r5-prune-with-a-complete-join-key-bound) |
| Metadata `COUNT(*)` | Qualified paths prove the visible count from the selected pin and applicable overlay, or fall back to ordinary visible rows. [Managed visibility](modules/03-managed-visibility.md) |
| Correlated existence | PostgreSQL can rewrite qualified `COUNT(*) > 0` shapes to SQL `EXISTS` and choose the execution plan. [Count-existence contract](19-query-shape-taxonomy-and-cost-model.md#count-existence-planning-and-telemetry) |

Generic metadata `MIN`/`MAX`, sort-order-based `LIMIT` and co-partitioned
execution remain proposed capabilities. *(Superseded 2026-12-24: null-count
filters stood in this list; NULL tests now skip files and row groups.)* Ordinary
executor `LIMIT` can stop future pulls. The host still evaluates the
original predicates on retained rows.

## 3. Deletes strategy (UPDATE/DELETE/MERGE)

| Mode | Write | Read | When |
|---|---|---|---|
| `copy_on_write` (default for managed) | rewritten files per affected data file | plain reads, fast | OLTP-ish, few files touched |
| `merge_on_read` | v3 **deletion vectors** (Puffin DV blobs) for position deletes; equality deletes from other engines: read-side apply | reads apply DVs (bitmap build, bloom-filter assisted by file stats) | ETL-heavy, wide rows, many small updates |
| `equality_delete` (write-only) | emitted on UPDATE via `MERGE`-style when `write_mode = mor_eq` | read applies eq-deletes (slowest read) | interop with engines that expect eq-del semantics |

Default by table DDL; overridable per statement via `SET LOCAL
lakehouse.write_mode`. v1 reads must apply **v2 position deletes, v2 equality
deletes, and v3 deletion vectors** from foreign tables (that's what other engines
produce); v1 managed writes produce DVs (v3) or COW only.

*(Slice 20 amendment, 2026-11-19 — read-side v2 delete application implemented
in pgdatalake-core.)* Plan separates delete files (manifest `content` 1/2)
into `delete_tasks` — they are never planned as data scans. Delete files
load at scan planning (eager; small relative to data) into
`LoadedDeletes`, sliced per data file at row-read time:

- **Position deletes** use absolute row positions and an exact data URI.
  The data sequence must be at most the delete sequence. Check any
  declared target, the partition spec ID and matching partition values.
  If the manifest declares a single target, every position row must name
  it. Reject conflicting paths before file pruning, sequence checks or
  vector supersession can discard a row. An omitted reference permits a
  position-delete file with multiple data paths.
  Ignore a position row for a different partition or an older delete.
  A partition value stored as a date counts in that comparison.
  *(Superseded 2026-12-23: it was left out, so a position delete filed under
  another day still applied.)* So does one stored as a timestamp in
  microseconds, the unit Iceberg writes, beside another one. A value in
  milliseconds is left out, as it was, and a moment beside a day is no evidence
  of a mismatch.
  A matching row outside the file's declared row count is an error.
  Keep the pruned target's sequence, count and bound partition for this
  check when position rows exist. Do not open the skipped data file or
  retain its positions. An applicable live vector still supersedes inherited
  positions for that target, even when the bitmap itself need not be read.
  Ordinary and scoped v2 reads compare the common values bound by field
  ID. A missing opaque value provides no evidence of a mismatch.
- **Equality deletes** use strict data sequence inequality. The supported
  delete spec is unpartitioned. Scoped reads can apply these global keys
  to partitioned data. The ordinary path rejects partitioned data with
  equality deletes. The manifest's `equality_ids` name the key, and a file
  without them is an error. Every read finds the key in the delete file by
  these field IDs, or by the table's present names if the file has no field
  IDs. Tests: `an_equality_delete_finds_its_columns_by_id` and
  [`equality-delete-binding-check.py`](../../src/test/lakehouse/fixtures/equality-delete-binding-check.py).
- **v3 deletion vectors** use the manifest selection and visibility rules
  in [v3 conformance](14-v3-conformance.md). An applicable vector already
  includes inherited position deletes. A contradictory manifest reference
  is an error, a vector filed under another partition value than its data file
  included. Only the historical ordinary single-vector fallback reads a
  complete container and it checks the declared object length.

**Predicate pruning.** Data files can be excluded by partition evidence or
column bounds. Retain delete descriptors through predicate pruning. The
data predicate alone cannot prove that a delete is unnecessary. Validate
named vector targets against the live inventory, including pruned targets,
before loading blobs for the surviving files. See the
[reader contract](modules/02g-predicate-evidence.md#apply-only-the-live-deletion-vector).

*(13-review #4 planner amendment, 2026-11-20 — loud metadata errors and
field-ID partition matching.)*

- A manifest-list entry naming a partition spec the table no longer lists
  is a **loud decode error**. The old silent fallback to the default spec
  could prune against the wrong spec (evolved partitions), and local
  rechecks cannot recover what the planner already eliminated. Tolerance:
  a table with NO partition specs at all is unpartitioned — its spec-0
  references resolve to the implicit empty spec (provably cannot
  mis-prune).
- With a predicate and no current schema, planning **errors loudly**. The
  old per-file `continue` silently discarded every file, producing a
  plausible empty result.
- Identity-partition matching **proves the spec field's `source-id` equals
  the predicate column's schema field ID** before comparing values. A
  display name reused across schema evolution (drop + re-add with a new
  ID) must not compare the new column's values against the old column's
  partition member. Inconclusive cases keep the file.

For v2/v3 manifest entries, inherit a **null `snapshot_id`** from the
manifest list's `added_snapshot_id` for that manifest. Scoped v1 reads
require explicit IDs. Standalone and legacy v1 reads retain the historical
container fallback. Missing required inheritance evidence fails decoding.
Schema list/map models retain **nested field IDs** (`element-id`,
`key-id`, `value-id`) and requiredness flags — required on the wire;
their absence fails the parse loudly since columns bind by ID through
schema evolution.

Interop note: PyIceberg 0.12 `table.delete()` performs COW rewrites (no
delete files); MoR delete fixtures for live verification come from
Spark/Trino in the M1 conformance gate, or from our own M2 writer.

*(M2 slice 28 amendment, 2026-11-20 — managed UPDATE/DELETE shipped as COW.)*
Managed-table DELETE/UPDATE record tombstones (base file + row index) and
PRE-COMMIT rewrites each affected file into the overwrite snapshot; the
originals become DELETED entries carried via MANIFEST REWRITE (doc 07 §2 —
pyiceberg ≤0.12 does not apply cross-manifest deletions, so a DELETED entry
in the new manifest alone resurrects the file for independent readers).
Live acceptance: mixed INSERT/UPDATE/DELETE transaction with in-transaction
read-your-writes, pyiceberg agreement after commit, subxact-rollback
tombstone pruning, and time-travel snapshots intact.

DV write format: Puffin blob with `deletion-vector-v1` spec (v3), referenced from
snapshot summary → manifest entries. Bloom-filter acceleration (table property
`write.dv.filter.bloom`), default on for tables > 1GB.

## 3a. Typed batch read ABI (M3-R1, DONE 2026-11-20)

*(13-review perf #3 landed: the per-cell hot path — one CString per cell
in Rust, one `InputFunctionCall` per value in C — is gone from both scan
consumers.)*

- `pg_datalake_rows_batch_next` advances one Arrow batch and returns
  typed per-column views (`Bool` u8, `Int64`/`TimestampUs`/`Date32` i64,
  `Float64` f64, since 2027-01-01 `Int32`/`Date32Days` i32 and `Float32`
  f32 ([32-bit values as stored](23-reader-reuse.md#32-bit-values-as-stored)),
  and `Decimal128` i128, `Time64Us` i64 and `Bytes16` for a uuid
  ([as values](23-reader-reuse.md#uuid-time-and-wide-decimals-as-values)),
  zero-copy `Text`/`Bytes` spans, `Rendered` spans for a type without a kind
  of its own) plus a live-row list and a byte-per-row null
  map. Deletes (position/equality/DV) stay applied in Rust via the live
  list; the C side never sees dead rows.
- `batch_fill.c` maps each `(kind, atttypid, typmod)` to an exact fast
  Datum constructor; anything not provably identical to the old
  render+parse path (bpchar padding, name truncation, timestamp
  precision < 6 rounding, numeric widths, the float4 double-rounding edge of
  a 64-bit float)
  falls back to `pg_datalake_rows_batch_cell_text` + `InputFunctionCall`
  — byte-identical text to the old renderer. Never a misread.
- The timestamp fast path is `timestamp_in`'s rule on the file's value
  (#186): the epoch shift with its overflow check, `IS_VALID_TIMESTAMP`
  (the not-finite sentinels, a value that shifts onto one, and anything
  outside PostgreSQL's range are refused with `22008`, as the text path
  refuses them), then `AdjustTimestampForTypmod`'s rounding ON THE
  POSTGRESQL-EPOCH value — away from zero, so an exact half second before
  2000 rounds down and one after 2000 rounds up; the rounding cannot leave
  the range for a value a file can hold. Rounding the file's 1970-epoch
  value once disagreed by one
  unit on every exact half of 1970..2000, and a value that shifted onto
  `DT_NOBEGIN` once read back as `-infinity`. `batch-pull-check.c` pins the
  two pure steps; `timestamp-fast-path-check.py` reads lower-precision
  columns over files written at full precision, against PostgreSQL's own
  cast.
- The date fast path is `date_in`'s range (`IS_VALID_DATE`) in the file's
  epoch (#204): its upper bound was once the Datum's `INT32_MAX`, 2,451,699
  days past the last valid date (5874897-12-31), so a file value for a later
  date passed where the text path errors; the lower bound is checked before
  the epoch shift, so the shift cannot overflow. `batch-pull-check.c` pins
  it.
- **Row identity law:** `live_idx` is batch-LOCAL (a buffer index); the
  tombstone/TID identity is `start_abs + live_idx[k]` (position deletes
  are file-scoped, doc 07). Conflating the two silently retargeted
  tombstones at wrong rows in every batch after the first — caught by
  live multi-batch DML verification in this slice (see the incident
  note in 13-review §Perf-3); the ABI now carries `start_abs` and the
  consumers split local/absolute by construction.
- Lifetimes: batch pointers are valid until the next batch call or
  close. The by-reference values of a row live in the row builder's own memory
  context (`row_builder.c`) until the next row is asked for, on both faces. So
  the memory of a scan does not grow with the rows it reads.
  *(Superseded 2026-12-25: a managed scan allocated these values for each row in
  its caller's context, as the input functions did. In a custom scan that
  context lives as long as the query, so every row's values were kept.)*
- A managed `CustomScan` without a condition whose target list is distinct
  columns of the table fills the plan's result row itself, in the order of the
  target list (`lakehouse_row_builder_set_out`). Every other managed scan
  fills a row of the table's shape, and core projects it when the plan needs
  another one.
- Measured (500K×4-col managed table, same hardware): aggregate scan
  465 → 145 ms (~3.2×); full row materialization 0.69 → 0.31 s; FDW
  aggregate process-wall 0.51 → 0.18 s (~2.9×). Remaining hot-path cost
  is heap_form_tuple + executor work, not transport.

### Loading position deletes

**2027-01-01.** The loader reads `file_path` and `pos` as Arrow columns,
one decoded batch at a time, and takes the rows in runs that name one data
file. Each run in a batch needs one decision on the path, and its positions
are stored together. A run that goes on in the next batch is stored once.
Writers sort a delete file by path and then by position, so runs are long.
The loader does not rely on that order: an unsorted file has shorter runs
and gives the same positions.

The rules above hold for every row, and the first row that breaks one gives
the error. Within a row the order is: the path is a string, the position is
a row number, the path is the declared one, the row applies, the position
is within the row count. Rows that do not apply still need a valid path and
position.

The file is fetched whole, under the same memory admission as before, and
each batch is decoded when the loader asks for it. So one decoded batch is
held at a time. A file that is damaged further on fails the load when the
loader gets there, and nothing of a failed load is kept. Of several faults
in a file, the first in its order gives the error.

The positions of a run wait in a list, from which a sorted file builds the
set of each data file in one pass. The list starts with room for 65,536
positions (512 KiB). When it is full, it is sorted and freed of repeated
positions, and its limit doubles only if it stays more than half full. So a
list holds at most 65,536 positions, or four times the different positions
of its run if that is more, however often the file repeats them. A run of
another data file starts with the first limit again. The list, like the
sets, is not charged to the reader's memory admission.

Cancellation is checked before each batch and before a list is compacted or
stored, through the token or the host's probe that the read carries.
PostgreSQL gives its probe to the delete files when it scans a foreign table
that is bound to a storage root. A scan of any other table, `ANALYZE` of any
table, `lakehouse.column_stats_view` and a rescan that opens its session
again load them without one, so a cancel takes effect after the load.
Equality deletes are read by the same cursor, batch by batch.
*(Superseded 2027-01-01: a read without a token decoded the whole file
before its first row, and was not interrupted while it did.)*

The format defines `file_path` as a string, so its stored type decides only
how it is read, with and without field IDs:

- A `BYTE_ARRAY` is the path if it is valid UTF-8, whatever its annotation
  says of it: `STRING`, `UTF8`, `JSON`, `ENUM`, `BSON` or none, since a writer
  may leave the mark out. Every row that is loaded is checked. Other bytes are
  an error. The Parquet library does not check `JSON`, and it checks the values
  of a `DELTA_LENGTH_BYTE_ARRAY` page joined together, so two paths could share
  a character. The reader takes all but the other `STRING` and `UTF8` columns as
  bytes and checks each value itself.
- Any other type is an error, when the file is opened. So is a decimal.

Each error of such a file names it, and those of the reader about the path
name the column as well. A path is never turned into other text, which would
name no data file and drop the delete without a word. `pos` of another integer
type is read cell by cell, where a read without field IDs admits one.

The shared core does this for every caller: the foreign data wrapper,
managed tables and the batch stream of the embedded reader.

## 4. Slot & memory model

- Scan fills **virtual TupleTableSlots** from Arrow RecordBatches: per-column
  `Datum` extraction with Arrow→PG conversion kernels (zero-copy for by-reference
  types where layouts match: `int32/64`, `float32/64`, `bool`, `date32`,
  `utf8→text` pointer handoff only when Arrow buffers outlive the slot — they
  don't, so `text` is copied to PG palloc'd memory; acceptable v1, convert to
  batch-scoped detoast-style arena in v2).
- Batch size: `lakehouse.scan_batch_rows` = 16384 default. Each batch is one
  `CHECK_FOR_INTERRUPTS()` window; long row-groups chunk at batch boundary.
- Worker memory bounded by `lakehouse.scan_batch_rows × max_row_width` estimate;
  executor resource queue (`lakehouse.work_mem_reserve`) optionally reserves
  `work_mem` per worker like a sort node (v2).
- Writers accumulate batches in `lakehouse.write_buffer_mb` (default 256MB/backend)
  then spill-free roll files. Large single transactions targeting one file-set are
  streamed: no full-rowset materialization ever (this is the key difference from
  naive FDW INSERT loops).

## 5. Parallelism & EXPLAIN

One PostgreSQL backend drives the scan cursor. Stock and fork FDWs can
overlap Parquet file opens within an authorized tile. The fork TableAM uses
the same limit and opener for a managed cut's selected base. Local overlay
rows stay with the backend that owns the statement snapshot.
[File-open limits and observability](modules/02d-embedded-published-reader.md#setting-scope-and-capacity-across-connections)

One backend resolves the FDW snapshot
and reuses its task list for the statement. A ref-movement test appends
after the catalog response has been captured for a table with an existing
snapshot and one awaiting its first snapshot. Each scan keeps the exact
original result with one catalog LOAD, even when the planner is configured
to favor workers.

FDW parallel paths are restored (2026-12-05, spec 22 follow-up Slice 2) on
the terms they were gated on: the leader publishes its authorized task list
and an explicit no-snapshot result in per-node DSM state before workers open
data. Qualification holds — exact serial/parallel multiplicities with leader
participation both on and off, including ref movement, two foreign scans in
one statement, and rescan. The work description is the exported plan, bounded
by the manifest inventory and sized by `EstimateDSMForeignScan`; worker
storage access uses each process's own `USER MAPPING` credentials, because the
export carries none; and every task is opened by exactly one process through
the shared task counter. The serial foreign path is parallel-unsafe, so a
worker never loads a foreign table on its own: one snapshot per foreign scan
per statement. To keep small dimension tables (below
`min_parallel_table_scan_size`) from starving `Parallel Hash Join` on larger
fact scans, both the FDW and managed `CustomScan` still offer a 1-worker
`parallel_aware` partial path when the effective scan worker limit is positive and
`rel_parallel_workers != 0`, dividing `rows` by `lakehouse_parallel_divisor`
for exact hash-table sizing while keeping `total_cost` undivided so standalone
scans and aggregates on small tables remain serial. Partial execution never runs in parallel: core
forces a plan that was already executed or is asked to stop early to run
without parallelism. On the managed face an `ExecutorRun` hook applies the
same lever — a statement that holds a managed table with state only
the leader can see (staged rows, tombstones, a truncate intent) or a
bound cut at execution time, runs without parallelism for that execution (the
committed rows of a staged table are no such state: workers claim its ledger
segments as they claim files, spec 15); inside a parallel-aware parent the
leader is merely one participant, so no "workers idle, leader serial"
fallback exists. A serial managed read outside every `Gather` is not a reason
to run without workers, in the main plan, an init plan or a sub plan. It may be
a `CustomScan` or a plain scan (the access method's sequential or sample
scan). It opens
at its first fetch, inside the parallel section, and the leader alone reads it
while the workers read the parallel part. One that execution never reaches is
never opened. An init plan whose value the parallel part uses is evaluated
before the workers start, needed or not, as core does for any table. The open
reads the capture policy itself, under a catalog snapshot, which core grants in
parallel mode. Inside a parallel section a capture-bound table is refused with
`0A000`. So is any managed scan a worker begins without the leader's plan, for
example in a function labelled `PARALLEL SAFE`. A statement nested in another
one's parallel section follows the same rules. The walk that decides reaches every managed read
of the plan, those under a managed node included, and keeps a statement
serial that has a plain scan, or an init plan or sub plan with a managed read,
below a `Gather`, where a worker would begin it. That is rare: the paths of a
managed table but the parallel twin are parallel-unsafe, and core makes a
parallel-safe one only for a member of a parameterized `Append`, for example in
a view that unites an indexed heap table with a managed one. A parallel-aware managed `CustomScan` opens at executor start. See the
[reader contract](modules/02-iceberg-reader.md#fdw-scan-ownership).

### Lakehouse scan budget · 2026-12-13

For FDW and managed partial scan paths, count the leader in
`lakehouse.scan_parallelism`. The session setting defaults to 4.
Reserve one available logical CPU for the OS, retain at least one
participant for the query and ask PostgreSQL for the remaining workers.
Use 0 to remove the four-participant ceiling and 1 to select serial
execution. Positive values set a total participant ceiling.

| Available vCPUs | 1 | 2 | 3 | 4 | 5 | 8 |
|---|---:|---:|---:|---:|---:|---:|
| Default workers beyond leader | 0 | 0 | 1 | 2 | 3 | 3 |
| Automatic workers beyond leader | 0 | 0 | 1 | 2 | 3 | 6 |

Use the backend's available parallelism estimate at planning time.
A failed estimate admits only the leader. This is a planning budget,
not CPU isolation. Count the leader even when it only gathers tuples.
PostgreSQL can plan fewer workers for small relations, and pool pressure
can reduce launches. Record both EXPLAIN counts. Replan after a change
in CPU allocation or settings. Prepared plans retain their earlier shape.

Apply explicit PostgreSQL `max_parallel_workers_per_gather` settings
as additional ceilings in worker units, even when explicitly set to two.
PostgreSQL zero always disables parallel plans. Only the built-in default
of two is superseded for lakehouse paths. The single-worker small
dimension exception above requires a positive effective worker budget.
Keep the planner cost model, shared task ownership, serial safety gates
and per-backend I/O limits. Other PostgreSQL relations and embedded readers
retain their own planning policies.

Parallel Append or a join may raise the degree above a scan's estimate.
Recheck the nearest Gather or Gather Merge containing a parallel lakehouse
scan at executor startup. Narrow the execution-local node only, including
when a prepared plan is reused with a lower budget. Never raise a cached
degree or modify a cached plan. The limit applies per Gather, with no
global CPU reservation across concurrent statements.

- Skew handling: repartition pass re-enqueues tasks when a worker finishes 80% of
  its claimed set (v2).
- EXPLAIN (ANALYZE on scans):

```
Iceberg Scan on analytics.events  (snapshot 8995…317, branch main)
  Files: 412/1500 planned, 38 row-groups pruned by stats
  Partition pruning: 88/120 manifests kept
  Pushdown: cols [at,uid], quals [uid = $1 → partition col: no, metrics: yes]
  Deletes: 3 DVs, bloom-filtered, 12k rows suppressed
  Batches: 2048 × 16384 rows
```

## 6. Indexes

There are no B-tree indexes on Iceberg tables. The substitutes exposed as
"indexes" for the planner:
- **partition columns** (planner-aware, auto-detected from spec),
- **Parquet column statistics** (NDV/min/max/null-count), and the bounds of
  single pages ([02g](modules/02g-predicate-evidence.md#implemented-page-skipping)),
- **Iceberg SortOrder** (range-scan benefit, merge-friendly compaction),
- **Parquet Bloom filters** in the data file, for equality on whole numbers
  and text
  ([02g](modules/02g-predicate-evidence.md)); writing them is proposed in
  [05e](modules/05e-parquet-auxiliary-data.md). *(Superseded 2026-12-25: filters
  per column in Puffin side files. A side file needs its own invalidation, and
  the standard place in the data file serves every engine.)*

`CREATE INDEX` on a USING lakehouse FORMAT iceberg table → ERROR with hint listing the above.
`ANALYZE` refreshes pg_statistic from Parquet metadata + sample rows (doc 08).

## Superseded

On 2026-12-23 the rule that a plain managed scan, or a managed read in a sub
plan, keeps its statement out of parallel mode was superseded. It guarded
against a worker beginning such a read, which can only happen below a `Gather`.
Above every `Gather` the leader begins it. The rule cost the workers of every
statement with such a read.

On 2026-12-23 the rule that a managed read in an init plan keeps its statement
out of parallel mode was superseded, and with it the rule that the
`ExecutorRun` hook opens the serial managed scans of the main plan before a
parallel run. Both rested on a third, that no managed scan may begin inside a
parallel section, because the capture policy was read under a latest snapshot.
A catalog snapshot is as current and core grants it there, so the scan now opens
when it is read. The old rules cost the workers of every statement with such an
init plan, could open a table the statement never read, and refused every
managed read nested in another statement's parallel section.

On 2026-12-13 the lakehouse participant budget superseded direct use
of PostgreSQL's built-in per-Gather default. The old small-dimension
gate allowed a `parallel_aware` partial path when
`max_parallel_workers_per_gather > 0` and `rel_parallel_workers != 0`.
That first check alone ignored the leader and the CPU allocation. The
new gate uses the effective worker budget while preserving explicit
PostgreSQL ceilings and the relation opt-out.

On 2026-12-04, the admitted reader operations replaced the original v1
pushdown table. The old table listed temporal and floating literals as
eligible and included generic null-count filters, metadata aggregates,
sort-aware LIMIT and co-partitioned joins. The current contract keeps
temporal conversion and floating comparisons with the SQL host and lists
the metadata optimizations with implemented eligibility checks.
*(Superseded 2026-12-24: dates, timestamps and NULL tests are pushed again, by
the rules of section 1.)*
