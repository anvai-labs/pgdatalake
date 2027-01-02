# 05 — Type Mapping & Schema Evolution

## 1. Mapping table (canonical)

Iceberg types per v3 spec. Postgres mapping is **bidirectional**: every Iceberg
type read must map to exactly one PG type, and every PG type must either map or be
rejected at DDL with a suggestion.

| Iceberg | → Postgres | Postgres → Iceberg | Notes |
|---|---|---|---|
| `boolean` | `boolean` | `boolean` | |
| `int` (32-bit) | `integer` | `integer` | |
| `long` | `bigint` | `bigint` | |
| `float` | `real` | `real` | IEEE754 both sides; NaN payloads not preserved |
| `double` | `double precision` | `double precision` | |
| `decimal(P,S)` | `numeric(P,S)` | `numeric(P,S)` | Iceberg max P=38 = PG numeric unscaled base-10000 compatible; enforce precision match, reject unconstrained `numeric` (suggest explicit P,S). On read, an Arrow `Decimal128` column with `scale >= 0` whose non-null values in the batch's live rows (those the reader's row filter and the deletes leave) all fit in `int64` is delivered as `BatchKind::Decimal64` (unscaled `int64` plus the scale). It becomes a `numeric` through `int64_div_fast_to_numeric` when the column is an unconstrained `numeric`, or a declared `numeric(P,S)` with `1 <= P <= 18`, `S` equal to the column's scale and every value in the live rows below `10^P` in absolute value. *(Superseded 2026-12-23: every row of the batch counted, live or not.)* Since 2027-01-01 a declared precision above 18 takes the same way, and a batch with a live value outside `int64` is `BatchKind::Decimal128`, whose values reach an unconstrained `numeric` or one with `P > 18` and the same scale [without text](23-reader-reuse.md#uuid-time-and-wide-decimals-as-values). Another scale, or a value that a precision of 18 or less excludes, goes through `numeric_in` instead, which keeps rounding and the `22003` error identical to the text path |
| `date` | `date` | `date` | days-from-epoch both sides |
| `time` | `time without time zone` | `time` | micros-from-midnight |
| `timestamp` | `timestamp without time zone` | `timestamp` | |
| `timestamptz` | `timestamp with time zone` | `timestamptz` | v3 supports nanos; PG is µs — see §2 |
| `nanotimestamp`/`nanotimestamptz` (v3) | `timestamp(6)` + WARNING on write (truncation) | read: exact ns retained in Parquet stats, returned truncated | documented truncation, `lakehouse.nanosecond_mode = truncate|error` |
| `string` | `text` | `text` | PG `varchar(n)` writes as string; length constraint NOT enforced by Iceberg — enforced by PG-side CHECK that we synthesize (managed tables) or warn (external) |
| `uuid` | `uuid` | `uuid` | A manifest entry whose partition tuple holds a `uuid` value is refused: see the amendment of 2026-12-24 below |
| `fixed[L]` | `bytea` with CHECK (octet_length = L) | `bytea` (CREATE) | no PG-native fixed-length binary; length via synthesized constraint |
| `binary` | `bytea` | `bytea` | |
| `list<T>` | `T[]` | `T[]` | 0-based PG arrays vs 0-based list — compatible for 1-D; nested arrays → `list<list<T>>` |
| `map<K,V>` | `jsonb` (v1) / `lakehouse.map<K,V>` (v2 domain type) | explicit cast required | see §3 |
| `struct<F1 T1,…>` | composite type (managed: auto `CREATE TYPE …_row`; external: `lakehouse.struct` pseudo) | composite type | field names preserved |
| `variant` (v3) | `jsonb` (read) / write via `lakehouse.variant_unshredded` cast (v2) | deferred | fast-follow |
| `geometry`/`geography` (v3) | — | **not parsed** (schema decode errors loudly) | out of scope unless a partner workload demands it — doc 14 §2 #12 |

*(2026-11-20 v3 pass: the conformance tier of every row above, plus the
unknown/geometry entries, is defined in specs/lakehouse/14-v3-conformance.md
— that doc is the authority for v3 feature status and migration.)*

Integer width policy: PG `smallint` has no Iceberg counterpart — maps to `int`
(widening, safe on read; on write, value range checked, overflow → error).
Unsigned types don't exist in PG; Iceberg's are all signed. Good.

*(Amendment, 2026-12-24 — partition values in manifests.)* Wherever a
manifest's entries are read, an entry whose partition tuple holds a `uuid`
value is refused. Iceberg writes such a value as `fixed[16]` with the `uuid`
logical type; the Avro library in use reads a length before it, so the entry
either failed to decode or, for some values, decoded with a wrong record
count. An entry in which the field is null is read. A table whose manifests
hold a UUID partition value, as identity partitioning on a `uuid` column
gives, therefore cannot be read. The same holds for an Avro `duration`
value, which no Iceberg type maps to.

*(Slice 21 amendment, 2026-11-19 — read-half conformance status.)* All
primitive types decode to their PG input-function-compatible TEXT on the
read path, verified live against PyIceberg-written fixtures
(`scripts/gen_conformance_fixtures.py`): decimal → canonical unscaled/scale
text, uuid → canonical lowercase hyphenated text (parquet FLBA(16); for
`fixed[L]` see the amendment of 2027-01-01 in §2), date → ISO `YYYY-MM-DD`, time →
`HH:MM:SS.ffffff`, binary → `\x`-prefixed bytea hex. Interop caveat:
PyIceberg 0.12 writes Iceberg `fixed[L]` values as ASCII hex STRINGS (2L
bytes) rather than spec-compliant FLBA(L); Trino/Spark write FLBA, so
spec-written tables read correctly and the pyiceberg-fixed case is a
known upstream quirk, not a reader bug.

## 2. Precision rules

- For Arrow `Time32`, convert seconds to microseconds by multiplying by
  1,000,000 and milliseconds by 1,000. Widen to 64 bits before multiplying.
  Render six fractional digits even when the input has lower precision.
  For example, 5 ms after midnight reads as `00:00:00.005000`.
- For an Arrow timestamp in seconds or milliseconds, multiply the same way
  and never wrap. A Parquet file can hold milliseconds (`TIMESTAMP_MILLIS`),
  so it can hold a count whose product is outside 64-bit microseconds. Such a
  count has no value. In a row that a scan returns it fails the read as a
  decode error that names the column, the stored count and its unit and ends
  in `timestamp out of range`, by batches and by rows with one message. In a
  scan, a NULL, a row that a delete removed, a row that the row filter
  excluded and a row [beyond the cutoff of a top
  N](modules/06r-scan-predicates.md#rows-beyond-the-cutoff) fail nothing.
  The row filter applies only the conditions the host sends it; a condition
  that the host alone evaluates sees the row after the reader has converted
  it, so that read fails.
  - Who meets such a count. A read that binds a file to the table's schema
    refuses to read a timestamp column that is not in microseconds, when it
    opens the file. It converts no such column: a read that leaves the column
    out may open the file. A read that is bound to no schema converts the
    column. That is a foreign table on a server that names none of the bound
    options (`expected_table_uuid`, `storage_root`, `catalog_prefix` and
    `s3_region`), and a managed table that is not enrolled for capture, with
    or without a server. The managed writer writes microseconds only, so a
    managed table holds such a file only if one was brought in from
    elsewhere.
  - The two rewrites differ. The rewrite of data files binds: it refuses
    such a file when it opens it and writes nothing. The copy-on-write
    rewrite of an `UPDATE` or `DELETE` on a managed table reads each file it
    replaces by its path, bound to no schema and with no delete set, every
    column of every row. Such a count in any row of the file fails the
    rewrite, also when its row is the one being deleted. The rewrite runs at
    pre-commit: an autocommit `UPDATE` or `DELETE` fails; inside a
    transaction block the error surfaces at `COMMIT`. Before this rule a
    release build could stage the wrapped product into the replacement file.
  - The row filter keeps such a row for a comparison with the column itself,
    as it keeps a NULL; `IS NULL` drops it, because it is not NULL. Row-group
    and page statistics are compared exactly and may skip the group first, so
    the same query fails or succeeds by the layout of the file. No row that
    the condition holds for is lost either way.
  - An equality delete matches such a count with no key, and a delete file
    whose own key is such a count fails the load. That delete leaves the row
    live: a read that projects the column fails, and one that does not
    returns the row. A delete that a writer keyed by the wrapped product
    therefore no longer removes it.

- **2027-01-01.** A string that a file stores as plain bytes is text. The
  Iceberg schema decides what a column is. Some writers store a string as a
  `BYTE_ARRAY` without the annotation (`STRING` or `UTF8`) that says so in
  Parquet, or with `ENUM` or `BSON`. Every read takes such a column for what
  the schema says: foreign and managed tables, bound or not, the embedded
  reader, and both rewrites. A column marked `JSON` is text for every read, as
  the file itself says so, also where no schema does.
  - One place converts. The reader gives the column the type of text when it
    opens the file, and turns each decoded batch into text before a filter or
    the host sees a value. Everything after that is the path of an annotated
    column. Filter columns that are decoded first are converted first.
  - The bytes must be valid UTF-8, in every value that is decoded. Otherwise
    the read fails with an error that names the field. An annotated column
    fails in the same reads. A value that the row groups, the pages or the
    filter columns left out is not decoded and fails nothing. An annotated
    column differs there in one case: it checks a whole dictionary, also the
    entries that no row of the read needs. A zero byte is valid UTF-8 and no
    PostgreSQL text: it fails in PostgreSQL, as in an annotated column.
  - Two kinds of annotated column are checked here as well, since the Parquet
    library does not do it in full. It does not check `JSON`. And it checks the
    values of a `DELTA_LENGTH_BYTE_ARRAY` page joined together, so that two
    neighbours could share a character. When the footer is parsed, such a
    column becomes plain bytes that are marked as text. The chunks keep their
    annotation, so the bounds of row groups are used as before. Other files
    pay one look at each text chunk of the footer.
  - What leaves rows out. The bounds of the manifest and the Bloom filters hold
    the bytes of the text and are used. The bounds of row groups are not: old
    writers ordered plain bytes with a sign. Page bounds cover no text at all.
  - An equality delete compares text with bytes by the bytes, whichever of the
    two files has the annotation.
  - A PostgreSQL column of type `bytea` over an Iceberg string gets the stored
    bytes, unchecked. The host says so for each column that it reads. Over an
    annotated string it gets what the input function of `bytea` makes of the
    text, as before, which differs for text with a backslash. A bound read
    still refuses `bytea` over a string without the annotation.
  - A string stored as another type, a number or bytes of a fixed length for
    example, is outside the format. A read bound to no schema still shows such
    a value as text. Bound reads and both rewrites refuse it.

- **2027-01-01.** A `bytea` column gets the bytes of a value of fixed length
  as the file stores them, whatever the length. The type of the PostgreSQL
  column decides, and not the file: a `FIXED_LEN_BYTE_ARRAY` of 16 bytes is an
  Iceberg `uuid` or a `fixed[16]`, and writers leave out the annotation that
  tells them apart. Before this rule 16 bytes became the text of a uuid for
  every column. A `bytea` column held the 36 characters of that text, without
  an error, and any other length stopped the query, also in a NULL.
  - It covers `fixed[L]`, and a `uuid` or `binary` field that the table declares
    as `bytea`. The host names the columns it has bytes for, as it does for a
    string. Once the deletes and the row filter have decided the rows of a
    batch, the reader hands such a column over as plain binary, which shares
    the decoded values.
  - A `uuid` column, and a text column over 16 bytes, get the text of a uuid as
    before. Any other column over another length is an error that names the
    column and the type of the file.
  - Of the conditions on such a column the reader uses `IS NULL` and
    `IS NOT NULL` alone to leave rows out. PostgreSQL decides every other
    condition, join and order, and compares the bytes without a sign.
  - An equality delete compares the bytes of a `binary`, `fixed[L]` or `uuid`
    key. The type of the field decides, and not how the two files store it,
    which may differ. Before this rule the values were compared as rendered, so
    that 16 bytes of a fixed length equalled no byte array, and deleted rows
    stayed. A uuid that a file stores as text, marked so or not, is compared by
    its value too, in every spelling that PostgreSQL reads. Text that is no uuid
    equals the same text only, and not the uuid that has the same 16 bytes.
    Bound reads and tables enrolled for capture refuse a file that stores such
    a field in another way than the format says.
  - Bound reads take `fixed[L]` too. A file from before the field was added
    gives NULL, as for other types, and bound reads refuse it. With an initial
    default the read fails.
  - Managed tables refuse every write on `fixed[L]`.
  - The copy-on-write rewrite copies a `binary` field that a file stores at a
    fixed length, since it gets the bytes now, and stores them as plain binary.
    The rewrite of data files still refuses such a file.

- No negative decimal scale reaches the reader. Parquet requires a scale of zero
  or more ([logical types](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#decimal)),
  the Parquet library refuses a footer with another one, and the type
  strings of Iceberg metadata are parsed as digits only.

- The copy-on-write rewrite takes the rows it keeps as text, so it copies a
  column only from a stored type whose values the table's type holds. This is
  the whole list. `check_copied_type` in `parquet.rs` has it in the code.

  | Type of the table | Stored types that are copied |
  |---|---|
  | `boolean` | boolean |
  | `int`, `long` | 32-bit or 64-bit integer |
  | `float` | float |
  | `double` | float, double, 32-bit integer |
  | `decimal(p, s)` | decimal with at most `s` digits after the point, 32-bit or 64-bit integer |
  | `date` | date |
  | `time` | time in any unit |
  | `timestamp` | timestamp in any unit, date |
  | `timestamptz` | timestamp in any unit |
  | `string` | text (`STRING`, `UTF8` or `JSON` in the Parquet schema), or a byte array read as text, as above |
  | `uuid` | 16 bytes of a fixed length, text |
  | `binary` | byte array without one of those three marks, bytes of a fixed length |

  The rewrite refuses any other pair with SQLSTATE `0A000` when it opens the
  file, before it reads a row of it. The type decides, not the values: a column
  of NULLs alone is refused too. An integer or decimal of the list can still be
  too large for its column, and a text can be no UUID. Such a value fails the
  statement, and no other value is stored for it. So do the bytes of a string
  that are not valid UTF-8. The `UPDATE`, `DELETE` or `MERGE` fails, at `COMMIT`
  inside a transaction block, and no snapshot is committed. Rows kept from
  another file of the same transaction may have been uploaded by then; they stay
  behind as orphans, as after any failed commit. The rewrite of data files binds
  to the schema and takes fewer stored types.
  Nanoseconds are the exception: the rewrite stores times and timestamps in
  microseconds, whatever the unit of the file, and says nothing.
- A copied row is no assignment, so the rewrite does not apply the type modifier
  of a column to it. The new file holds the stored value: the microseconds under
  a `timestamp(0)`, `timestamptz(3)` or `time(0)`, and a shorter string under
  `char(n)` without blanks. Reads still show such a value rounded or padded, and
  so do `CHECK` constraints, policies and `RETURNING`. A stored generated column
  is copied like any other. A row that an `UPDATE` or `MERGE` changes is written
  as it was read, also in the columns that the statement does not set.
  Only `name` has its limit in the type. A string of more than 63 bytes fails
  the statement: in its scan in a UTF8 database, else in the copy (`0A000`).

- `timestamptz`: PG stores µs since epoch UTC. Iceberg `timestamptz` (v2) is µs;
  v3 adds `nanotimestamptz`. Read: if ns field ≠ 0 and `lakehouse.nanosecond_mode =
  truncate` (default), truncate with a DEBUG log; `= error` raises
  `iceberg_precision_loss`. Never round.
- Infinite values (`infinity` / `-infinity` for `date`, `timestamp`,
  `timestamptz`) have no Iceberg representation. PG carries them as integer
  sentinels, and the write path's epoch shift turned those sentinels into a
  wrong FINITE value — a `date` infinity into year −5877611, a timestamp
  infinity into year −290278 — after which every read of the staged rows
  errored out. Managed writes therefore reject them at the row emitter with
  `22008` (datetime value out of range), naming the column, before anything is
  staged (#154). The emitter runs in the pre-commit capture: an autocommit
  `INSERT` fails; inside a transaction block the error surfaces at `COMMIT`.
- The epoch shift is bounded as well: int64 unix micros end at
  294247-01-10 04:00:54.775807 UTC, so a FINITE PG timestamp past that instant
  would overflow into the same unreadable rows and is refused with `22008`
  too. Finite dates cannot overflow. Pinned by `regress/lakehouse/staged_insert`.
- Years before 1 CE are stored as the correct day/microsecond counts, and
  every text path that hands them to PostgreSQL's input functions spells
  them PostgreSQL's way: `1 − astronomical_year` with a ` BC` suffix and no
  year 0. Those paths are the staged delta rows, the per-row parquet
  renderer (`cell_from_arrow` — the UPDATE row-version fetch and the COW
  rewrite read through it), the parquet batch fallback, and the write-side
  `{"d": days}` cell that the batch writer parses back at publish. The
  renderers used to print astronomical years (`-0099`, `0000`), which
  PostgreSQL rejects, so a BC row made the table unreadable — and, on the
  per-row path, un-UPDATE-able (#183). One function
  (`pg_year_month_day`) decides the spelling for all of them; dates go
  through `format_pg_date_days`, timestamps through
  `format_timestamp_micros` (` BC` kept last). Pinned by the
  `bc_year_tests` unit tests, `format_date_roundtrips_bc`, the BC row in
  `write_read_type_matrix_roundtrip` (per-row renderer), and
  `regress/lakehouse/staged_insert`.
- `numeric`: PG numeric has no fixed precision internally; Iceberg requires
  `(P,S)`. Unconstrained `numeric` columns are rejected on CREATE with hint
  `numeric(38,S)`; a computed scale from existing data is suggested by
  `lakehouse.suggest_type()` helper.
- PG `money`, `interval`, `inet`, `cidr`, `macaddr`, `xml`, `json` (see below),
  `bit`, `varbit`, `tsvector`, `geometric`, `circle` etc.: **no mapping, rejected
  at CREATE** with suggestion (`jsonb` for json, `text` for xml/inet when the user
  accepts string round-trip).

## 3. Maps and structs: the two-phase plan

v1: `map<K,V>` ↔ `jsonb`. Object keys become JSON string keys (K must be string-ish
on read; non-string-keyed maps are read as JSON arrays of `{"key":…, "value":…}`
pairs — lossy, documented). This unblocks adoption without inventing syntax.

v2: introduce **domain types** `lakehouse.map(keytype anyelement, valtype anyelement)`
and `lakehouse.struct(...)` stored as `jsonb` underneath but carrying type identity,
so casts and operator classes behave. This is additive Postgres-level machinery
(no core changes).

## 4. Schema evolution (Iceberg rules adopted verbatim)

Allowed and transparent (both table kinds):
- Add optional column (any position — Iceberg field-IDs make positions moot).
- Add column with initial default — the Iceberg format defines column
  defaults for format version 3 (the REST catalog this reader is qualified
  against refuses a non-null default on a version-2 table; this reader
  itself does not check the format version) — read as the default from the
  files written before the column (2026-12-11, see below), on the unscoped
  path.
- Widen int→long, float→double, decimal P widening.
- Reorder columns.
- Drop column (becomes hidden; data retained in old files).

Rejected (error, not degrade): narrowing, type change not in Iceberg's allowed
set, dropping a required column, renaming (Iceberg rename = new field-id mapping —
we support rename since v2 field-IDs decouple name from data).

**Field-ID discipline:** managed-table writer stores Iceberg field-IDs as the
sole schema truth; PG attnums are a view. Renaming a column in PG renames in
Iceberg (field-ID preserved) — data files untouched.

**Reads of files that predate a column (2026-12-09, #224).** Probing a grown
remote schema (spec 22 §2.2) found the unscoped reader refusing the whole
scan — `column "extra" not in parquet schema for projection …` — as soon as
one live file predated a projected column. The unscoped read path (a
`PreparedReadPlan` without a scope: every attached and staged table, and an
unbound foreign table) now reads a column a file provably lacks as NULL,
of the column's own type, when (1) the table's current schema lists the
column as optional, without an initial default (a defaulted one reads that
default since 2026-12-11 — the next paragraph), and of a type the reader
carries, and (2) the file's root fields all carry Iceberg field IDs and
none carries the column's. On such a file a column IS its field ID, as
the format says ("columns in Iceberg data files are selected by field
id"): among the fields spelled like a column, the one carrying the
column's ID is it, so a dropped column's name reused by a
later column never serves the dropped values as the new column — the new
column is absent there (NULL — or, since 2026-12-11, its initial default —
or the schema-drift error naming both IDs when the schema does not let a
file lack it). Absence of a name proves
nothing on its own: a file without field IDs cannot distinguish a column
added later from one renamed and is read by name as before, a file that
carries the column's ID under another spelling is a rename this path does
not resolve (reported with the spelling it found), and a required column a
file lacks stays the schema-drift error — as a defaulted one did until
2026-12-11 (the next paragraph). A name the
table's current schema does not carry at all — one the remote table
dropped without relisting — has no entry to hold an ID-bearing file to,
and the file's field of that name is served as it always was. An equality
delete keyed on a column a file provably lacks meets NULL in every row of
the file — or the column's initial default, when it has one (the next
paragraph) — as the format's projection rule says
("the column value is read for older data files using normal projection
rules (defaults to `null`)"): a `NULL` key — `col IS NULL` — matches every
row, any other value none. **The bound path followed (2026-12-11).** Its
admission refused a table whose retained schemas differed in any field, so
one added optional column made every pinned read of the table fail. Now a
field an EARLIER schema lacks — one the snapshot's schema added — is
admitted when it is optional and without an initial default in every
retained schema, and a file written before it reads NULL for it there as
well. A later addition does not affect an earlier snapshot.

**Copies of rows (2027-01-01).** An `UPDATE`, `DELETE` or `MERGE` on a managed
table copies the rows it keeps of a file. The copy finds the columns as the
unscoped read does, with the same rules for field IDs, absence and initial
defaults, from the schema that the write session has pinned. It stores what
the read gives: `NULL` in a column whose name a dropped one had before. What
the read refuses, the copy refuses. The check of the stored type (§2) looks at
the field that was found, and not at one that only has its name.

**Columns that the definition lacks (2027-01-01).** A new file has the declared
columns only. So a copy is refused (`0A000`) while the lake table's current
schema has a column that is not declared; before, the values of such a column
were lost in every row of the file. A column that only the file still has is left
out, as the current schema says. Types are no way around: a struct, list or map
cannot be read by a managed table, and a `fixed[L]` cannot be written by one, so a
table that has such a column takes no copy.

**Dropped and restored columns (2026-12-12).** A catalog can reuse an older
schema ID after a drop. Bound reads consider both lower-ID schemas and
schemas recorded by the pin’s retained ancestors. An optional column
restored after a gap follows the same missing-value rule as an addition.

The pinned schema alone determines which columns a reader may project.
The plan retains a dropped field only for an equality delete keyed on its
ID, including when the dropped field was required. Where the field is
absent its value is NULL. A NULL equality key matches that component and
a non-NULL key does not. Sequence and partition rules still apply.
[Module 06b](modules/06b-scoped-read-handoff.md) specifies the type,
default and name checks for these internal keys.

**Materializing initial defaults (2026-12-11).** The unscoped path reads a
column the table's schema added with an `initial-default` as that default,
never NULL, from a file written before the column — for boolean, int,
long, float, double and string defaults, spelled as the writers do — a
JSON number or a numeric string for the numeric types (an integer spelled
as a float is not carried). An equality delete
keyed on the column meets the default in every row of such a file, as it
meets a stored value; a stored NULL in a file that carries the column reads
NULL. In a file that carries field IDs, row-group pruning resolves a
column only through the field that carries the column's field ID, as the
read does: a file that spells a DROPPED column under the column's name (a
column dropped and added again under a new ID) lends no statistics to a
predicate on the column, which prunes by no values the rows do not read,
while a field under the column's own ID still prunes for it, projected or
not. A file without field IDs is pruned by name, as before. A required
column stays the schema-drift error even with a default. A default of any
other type — the date and time types (date, time, timestamp, timestamptz
and the nanosecond timestamps), decimal, fixed, binary, uuid, and the
nested, variant and unknown types — is no default, and so is a value not
of the field's type: one the column cannot hold, as an int default beyond
32 bits or a float default beyond single precision, or an integer spelled
as a float. Such a column a file lacks stays the schema-drift error.
The bound path still refuses a defaulted addition at admission (spec 14,
row 8). Pins:
`cargo test --lib` (`optional_column_added_after_a_file_reads_null`,
`absent_column_without_proof_stays_an_error`,
`a_dropped_columns_name_does_not_stand_for_the_new_column`,
`equality_delete_on_an_absent_optional_column_reads_null`,
`predicate_on_an_absent_optional_column_keeps_rows`,
`owned_reader_refuses_an_absent_column_it_cannot_own`,
`a_name_the_schema_does_not_carry_is_served_by_name`,
`a_defaulted_column_added_after_a_file_reads_the_default`,
`an_int_and_a_float_default_read_as_their_own_column_types`,
`a_constant_column_carries_a_carried_default_and_refuses_any_other`,
`the_column_map_names_what_a_file_lacking_a_column_reads`,
`an_initial_default_becomes_the_value_of_the_rows_that_predate_it`), the CI
fixtures
[`schema-evolution-read-check.py`](../../src/test/lakehouse/fixtures/schema-evolution-read-check.py),
whose step 10 drops the column and re-adds it under a new ID, and
[`initial-default-read-check.py`](../../src/test/lakehouse/fixtures/initial-default-read-check.py)
(Trino writes a version-3 table, the REST API adds the defaulted column, the
unscoped foreign table reads Trino's rows and counts; the column is then
dropped and added again under a new ID, over a file that spells the dropped
column, and predicates on it return Trino's rows); on the bound path
`bound_reads_admit_a_table_that_added_optional_fields`,
`the_schemas_in_play_are_the_ones_the_lineage_records`,
`bound_reads_admit_a_table_that_dropped_a_field`,
`a_scoped_read_resolves_a_delete_key_on_a_dropped_field`,
`a_dropped_field_is_a_column_a_file_may_lack`,
`a_scope_carries_the_dropped_fields_through_an_export`,
`a_bound_read_deletes_by_a_column_the_pinned_schema_dropped`,
`a_scoped_read_reads_null_only_for_the_fields_the_admission_named`, and
the scoped-read fixture's `dropped-key-schema`,
`dropped-name-reused-schema`, `historical-schema-drop-column`,
`historical-schema-drop-name-reused` and `dropped-delete-key` cases and its
`historical-schema-add-column` case in
[`scoped-read-check.py`](../../src/test/lakehouse/fixtures/scoped-read-check.py).

## 5. Defaults, nullability, constraints

- Iceberg `required` ↔ PG `NOT NULL` — enforced.
- PG `DEFAULT` clauses: evaluated by Postgres at insert time (write-out), *not*
  stored as Iceberg schema defaults (except initial-default which Iceberg reads —
  we set both so other engines see the same values).
- CHECK constraints: enforced by Postgres at insert (managed tables) — they are a
  Postgres layer on top, invisible to other engines. Same for PK/UNIQUE **unless**
  PK maps to a table property we set (`write.metadata.metrics.default` unaffected);
  PK/UNIQUE are enforced by PG (no index; a uniqueness violation is detected at
  commit by merge-on-read... v1: PK/UNIQUE on managed Iceberg tables → ERROR
  "not supported"; use equality-delete-based MERGE patterns instead).
- Collations: PG collation columns on Iceberg `string` are rejected (sort order is
  defined by Iceberg SortOrder, ICU-independent byte/UTF-8 order).

## 6. Migration helper

```sql
SELECT * FROM lakehouse.suggest_type('local_tbl');          -- report + DDL suggestion
SELECT lakehouse.migrate_table('local_tbl', dest => 's3://wh/tbl',
                             catalog => 'prod', batch => '100000');
-- copies a heap table into a new managed Iceberg table in batches,
-- resumable via pg_lakehouse.maintenance_log
```

## Type-boundary hardening (2026-11-20, 13-review blocker #8a — read path)

The C/Rust row boundary has an explicit ROW/EOF/ERROR status
(`pg_datalake_rows_next`): a caught Rust panic used to return `false` —
indistinguishable from EOF, silently truncating result sets. Errors
abort the statement with ERRCODE_DATA_EXCEPTION and a bounded diagnostic
naming the column and the problem. Cell-level rules:

- Unsupported Arrow types **fail at open** (`is_supported_arrow_type`
  validation over the full read set, equality-delete columns included) —
  unknown types used to surface as SQL NULL per cell, fabricating empty
  data. Nested types remain unsupported (loud) until the type-matrix
  slice.
- `LargeUtf8`/`LargeBinary` have their OWN arrow array types — the
  shared small-offset downcast silently NULLed them; both decode now.
- An interior NUL byte in a text value is an ERROR in every row the scan
  converts (it used to become an EMPTY string), and so is any value the
  declared type cannot take: a string too long for its `varchar(n)`, a number
  out of range. The reader spares a row it reads its conversion only when a delete
  covers it or when its own row filter evaluates a pushed condition (a
  comparison, a list, a NULL test, or an `OR` or `AND` of them) on the row and
  finds it false. It converts every other row it keeps, and such a
  row can raise even if PostgreSQL's own conditions then reject it.
  *(2027-01-01: two filters keep fewer rows, and a row they leave out raises
  nothing: [rows a distinct-value test does not
  need](modules/06r-scan-predicates.md#rows-a-distinct-value-test-needs), on by
  default, and [rows beyond a top N
  cutoff](modules/06r-scan-predicates.md#files-beyond-a-top-n-cutoff), off by
  default.)*
  *(Superseded 2026-12-23: the scan converted whole batches and applied its
  row filter to the converted rows.)*
- Write-side exported functions (`write_push`, `write_commit`) carry the same catch_unwind boundary as scan-open.
  *(2026-12-22: so do opening a write session, creating the remote table,
  discarding staged rows, and the four publication checks that load the
  table from the catalog. A panic below them is reported as the export's
  ordinary failure instead of aborting the backend.)*
  *(2026-12-22: so do the exports that do real work without an error
  buffer: ending a scan, a write session or a statement scope, pruning,
  row identity, file lookahead, cache settings and the cache owner's upkeep. Each returns
  the value its caller already treats as safe: a pruning check keeps the
  file, an identity check refuses the row. Exports that only read a field
  or store a setting have no boundary. Neither has one whose silent
  failure would be worse: attaching a catalog identity and the foreign
  segments of a publication. Those run only code that cannot panic. The
  exports `write_flush` and the join build keys, once named here, are
  deleted.)*
- A panic also poisons every lock its holder had. A lock that outlives the
  statement is taken anyway: no panic is known that leaves its value half
  changed. The block cache does not rely on that. Its next user forgets the
  entries and returns their memory credit. Per-query locks end with their
  query.
- State that owns storage handles is emptied before the handles end, since
  their end does real work. Credit is returned behind a boundary of its own,
  after the export's work, so a panic there cannot replace the outcome.
- Once a commit may have been sent, a lost result is an unknown outcome,
  never a refusal. That covers a panic in a rewrite commit and a receipt
  too long for the caller's buffer.

Remaining #8 write-path items (typmod, name-Datum, dropped-attribute
row/schema mismatch, decimal scale reconciliation, whole-row validation
before builder mutation, counted projection fields, bytea_output
independence) are the 8b slice.

## Write-path type fixes (2026-11-20, 13-review blocker #8b)

- **`name` columns routed through `textout`** — name Datums are
  `NameData*`, not varlena text; they now go through `nameout` (and
  bpchar through `bpcharout`, keeping its padded-blank semantics).
- **bytea independent of `bytea_output`** — the write path hex-encodes
  directly; `bytea_output=escape` used to silently change the stored
  bytes.
- **Decimal scale reconciliation** — the textual fractional digits
  became the unscaled value verbatim, silently rescaling numbers
  (123.45 into a scale-3 column read back as 12.345). Text now
  reconciles to the column's declared scale; more fractional digits
  than the scale is a loud error (digits are never dropped), with
  precision overflow checked.
- **Whole-row validation before builder mutation** — a bad cell
  mid-row used to leave earlier arrow builders advanced, misaligning
  every subsequent row in the batch. `push` now validates the entire
  row (type pairing, text parses, scale/precision, int32 range)
  before appending; a rejected row contributes nothing.
- **Dropped attributes** — the schema omits them but the row carried
  them (cell/column count mismatch); the row loop skips them too.
- **Counted projection fields** — the reader projection is a JSON
  array instead of comma-separated names, which broke on column names
  containing commas.
- **typmod pass-through** — input conversions receive the attribute's
  real `atttypmod` instead of -1, except for the rows that a
  copy-on-write rewrite keeps ([§2](#2-precision-rules)).

Live acceptance (fixture stack): `name`/`varchar`/`bytea`/`numeric(10,3)`
managed table written under `bytea_output=escape`, read back through
PostgreSQL AND an independent pyiceberg reader — bytes exact
(`b'\xde\x00\xad'`), decimals at scale 3, comma-containing names intact.
