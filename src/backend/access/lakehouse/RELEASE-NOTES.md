# Notes for operators

Changes that someone who runs the extension has to know about, newest first.
These are not the release notes of a tagged release, which
[RULES §9](../../../../specs/lakehouse/RULES.md) asks for at a tag; they are
what such notes will draw on. The extension's version is the
`default_version` of `lakehouse.control`; a change without a version step is
named by its pull request. The specifications under `specs/lakehouse/`
describe each behaviour in full.

**Supported targets.** PostgreSQL 19 is the supported target. PostgreSQL 17
(17.6 or later) and 18 (18.4 or later) are secondary: their packages are the
reader alone, and they get fixes but no new features. "Reader" names the foreign
data wrapper; on all three majors a foreign table that opts in with `writable
'true'` also takes `INSERT` and `COPY FROM`. Managed tables need PostgreSQL 19.
The [stock README](stock/README.md) describes the packages.

## After 0.16, without a version step (December 2026)

- **Fixed: an `UPDATE`, `DELETE` or `MERGE` on a managed table could bring back
  the values of a dropped column, for good.** This takes a table in which
  another engine has dropped a column and later added one of the same name.
  Files from before that hold the old column. Reads give `NULL` for the new
  one there, which is right. A change of any row of such a file writes a new
  file for the rows that stay, and stored the old values in the new column. It
  now stores what a read gives: `NULL`, or the initial default of the column.
  Files without Iceberg field IDs are read and copied by name, as before.
  - Were you hit? All release candidates up to `v0.1.0-rc.5` lack this fix. It
    takes an `UPDATE`, `DELETE` or `MERGE` by this extension after the schema
    change. Look for a name with two field IDs in the current metadata file of
    the table. This prints them, as long as the file still lists the old
    schemas:
    `jq -c '[.schemas[].fields[] | {name, id}] | unique | group_by(.name)[] | select(length > 1)' metadata.json`.
    Some catalogs compress the file (`.gz.metadata.json`); unpack it first with
    `gzip -dc`. Columns that swapped their names also show up. They were not
    damaged, as the statement fails on them.
  - Then read the snapshot from before the first such change, until it is
    expired, through a foreign table with the option `snapshot_id` on the
    server that the managed table is attached to. This takes `USAGE` on that
    server and a user mapping for it. A row that is `NULL` there and has a
    value now was damaged, unless a later statement set the value.
    Do not compare with another engine, or through a server that sets
    `expected_table_uuid`: for an old snapshot they can use the schema of that
    time and show the values of the dropped column. Equal values there do not
    mean that the table is undamaged.
  - A file with two columns of one spelling was copied wrongly too: the first of
    them was taken. The search does not find this. No writer is known that
    makes such files.
  - Such a statement also works now on a file from before a column was added.
    It failed before, with an error that the column is not in the file.
  [Rules](../../../../specs/lakehouse/05-types.md#4-schema-evolution-iceberg-rules-adopted-verbatim).
- **Fixed: an equality delete of another engine could remove the wrong rows.**
  This takes a table whose columns were renamed, and a delete file that still
  has the old names, but is newer than data files with the new ones. If two
  columns had swapped their names, or a column had taken the name of a dropped
  one, the key could be read from the wrong column of the delete file: rows that
  were not deleted went missing, and deleted rows came back. After a plain
  rename the query failed, with `projected column` and `missing`. The key is now
  found by the field IDs in the delete file, as the format asks. A data file
  from before the rename still fails there, with or without deletes. This
  concerns foreign tables on a server that names none of the bound options
  (`storage_root` and the three beside it), and managed tables that are not
  enrolled for capture. The others did this before.
  - Were you hit? It takes a table with equality deletes, such as Flink
    writes, and a name that two field IDs have had. The `jq` line in the entry
    about `UPDATE` and dropped columns finds such names. The files of the table
    are right, so the same query now gives the right rows. Values that an
    `INSERT ... SELECT` or a materialized view took from such a table are as
    wrong as the query was. All release candidates up to `v0.1.0-rc.5` lack
    this fix.
  - Delete files without field IDs are still read by name. A file with field IDs
    on only some columns now needs one on each key column, or the query fails.
    Such a file was read by name on these tables.
  - An equality delete file whose entry in the table's metadata does not say
    which columns are its key (`equality_ids`) is now an error for every table.
    The format requires the entry, and the writers of Flink, Iceberg Java and
    Iceberg Rust always set it. Foreign tables without the bound options, and
    managed tables not enrolled for capture, used all columns of the delete file
    as the key.
  [Rules](../../../../specs/lakehouse/06-execution.md).
- **Fixed: an `UPDATE`, `DELETE` or `MERGE` on a managed table could change
  text in rows it did not touch, for good.** This takes a data file from
  another engine that stores a string column without marking it as text. Older
  versions of some engines write such files. Files written by this extension
  are marked. Reads show such a value as `\x` and hexadecimal digits: `b`
  reads as `\x62`. A change of any row of such a file writes a new file for
  the rows that stay, and stored that text there as the value. It now fails
  with an error that names the column and the file, and the table stays as it
  was. This also holds if the statement deletes every row of the file, and
  inside a transaction block the error comes at `COMMIT`.
  - What to do: rewrite the table's files with an engine that reads these
    bytes as text and writes the string annotation, or wait for the release
    that reads such a column as text. Tables enrolled for capture and
    `lakehouse.rewrite_data_files` refused such files before.
  - Were you hit? All release candidates up to `v0.1.0-rc.5` lack this fix.
    Look for the changed values in each column `c` of type `text`, `varchar`
    or `char`, with
    `SELECT count(*) FROM t WHERE c::text ~ '^\\x([0-9a-f]{2})*$'`.
    A hit can also be an unchanged file that still only reads that way, or a
    text that really looks like this. The snapshot from before the change
    still holds the right bytes, until it is expired.
  - Not fixed yet: reads still return the hexadecimal text, so `INSERT ...
    SELECT` from such a table copies it into the other table.
  - The check goes by the stored type, so it also refuses a column that holds
    NULLs alone, a string stored as a number, a date or a fixed-length type,
    and a `bytea` column stored as text or as another type. Some of those were
    copied right before. Values of a fixed length of 16 bytes were stored as
    the text of a UUID, which the search above does not find.
  [Rules](../../../../specs/lakehouse/05-types.md#2-precision-rules).
- **Fixed, and it concerns the default settings: a command that a function or
  a trigger runs on a managed table could read an old snapshot.** It concerns
  functions called in a statement, such as `SELECT f()`. If one ran `COPY table
  TO` twice, it wrote the same rows both times, though another session had
  committed in between. `ALTER TABLE` with `ADD CHECK`, `VALIDATE CONSTRAINT` or
  `SET NOT NULL` could accept what a newly committed row violated. `ANALYZE` could
  count old rows, also of a foreign table, until the next one. Each command now
  reads the table as it is then.
  - What was accepted wrongly stays so after the upgrade. Check it again if a
    function or trigger may have added or validated a constraint. PostgreSQL does
    not record that. Work outside a function, in this order:
    1. For a NOT NULL column, run `ALTER COLUMN c DROP NOT NULL`. While it is set,
       no query finds a NULL, because the planner relies on it.
    2. Run this in `psql`. It counts the rows that violate each checked constraint
       of every managed table in the database, and reads a table once for each:

       ```sql
       SET constraint_exclusion = off;
       SELECT format('SELECT %L AS table_name, %L AS constraint_name, count(*) AS violations FROM ONLY %s WHERE (%s) IS FALSE',
                     c.conrelid::regclass, c.conname, c.conrelid::regclass,
                     pg_get_expr(c.conbin, c.conrelid))
         FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid
              JOIN pg_am a ON a.oid = t.relam
        WHERE a.amname = 'lakehouse' AND c.contype = 'c' AND c.convalidated
       \gexec
       ```

    3. If it finds rows, correct them, then drop the constraint and add it again.
    4. Run `ALTER COLUMN c SET NOT NULL`. It fails if it finds a NULL.
    5. Domains and partitions had the same fault, and the statement above covers
       neither. For a domain that a managed table uses, drop each check and add
       it again, and run `ALTER DOMAIN d DROP NOT NULL` and then `SET NOT NULL`.
       For a managed table attached as a partition, detach it and attach it
       again. These commands fail if a row does not fit.
  [Rules](../../../../specs/lakehouse/23-reader-reuse.md#4-slice-1--statement-scope-implemented).
- **Fixed, and it concerns the default settings: a statement that reads more
  than 256 tables could see two snapshots of one.** It kept what it learned of
  the first 256 tables only. Two scans of any further table each asked the
  catalog, and a commit between them showed. Now they read one snapshot.
- **Fixed: with `lakehouse.reuse_scope = off`, a statement that reads a table
  twice could see two snapshots of it.** It happened when another session or
  engine committed between the two scans, so a self-join or two counts could
  disagree. It concerned foreign tables without a pinned snapshot and
  copy-on-write managed tables. Now the statement asks the catalog once for each
  table and each user mapping it reads it with, and those scans read one
  snapshot. If that snapshot's metadata is removed meanwhile, the statement
  fails. `off` still makes every scan read the metadata itself.
  [Rules](../../../../specs/lakehouse/23-reader-reuse.md#4-slice-1--statement-scope-implemented).
- **Managed tables now take the grouped membership rewrite, by default.**
  `lakehouse.grouped_membership` is `auto`, and it covered foreign tables
  alone. It concerns a `WITH` query that joins a table to itself on one integer
  key, to find keys with two different values, and is used only in `IN` tests.
  Such a query now groups the table once if that is estimated to be cheaper.
  Answers do not change. Tables with row security keep the old plan, and so do
  tables under managed capture, which take no `ANALYZE`. Any other table
  generally needs an `ANALYZE` first. To keep the old plan everywhere, set
  `lakehouse.grouped_membership = off`.
  [Rules](../../../../specs/lakehouse/19-query-shape-taxonomy-and-cost-model.md#managed-membership).
- **A query that the grouped membership rewrite leaves alone because of its cost
  keeps its join key pruning.** Before, it was silently off for such a query on
  foreign tables.
- **Rows that `GROUP BY k HAVING count(DISTINCT v) > 1` does not need are now
  left out, by default.** Both columns are `integer` or `bigint`, and the query
  needs `k IS NOT NULL` or a NOT NULL column. It works on foreign and managed
  tables, in serial scans and with parallel workers. Scan helpers read every row.
  Answers do not change.
  - It helps where equal keys stand together in the files, or are few. Three such
    test queries took 67 to 93 percent less time in a serial scan. With 2 and 4
    workers, another took 64 to 68 percent less processor time and wrote less to
    disk or nothing. Where nothing can be saved, it cost up to about 2 percent
    in a serial scan. With workers, such queries measured from 3.5 percent less
    to 4.8 percent more, no more than equal runs differ.
  - **A damaged value can now go unnoticed.** A stored value that its column
    cannot take, such as a number too large for `integer`, raises an error when
    its row is read. If the row is left out, this query raises no error any more.
  - To read every row again, set `lakehouse.membership_reduction = off`.
  [Rules](../../../../specs/lakehouse/modules/06r-scan-predicates.md#rows-a-distinct-value-test-needs).
- **Loading position deletes takes less memory and processor time.** They are
  read from Parquet delete files in batches. Before, a whole delete file was
  decoded first. In one test, a file that names one row 20 million times
  raised a server process by 20 MB at its peak, where it took 1,262 MB before.
  With 20 million different rows it took 900 MB instead of 1,418 MB: the
  positions themselves stay in memory, as they have to. A file with 1,000,000
  sorted deletes took about a fifth of the processor time. Rust and Python
  hosts have this too. Results and error codes are the same. Of several faults
  in one delete file, the message can now name another one. A cancel of a scan
  takes effect during the load if the foreign table is bound to a storage
  root, otherwise after it, as before.
  [Loading position deletes](../../../../specs/lakehouse/06-execution.md#loading-position-deletes).
- **Rust and Python hosts get fewer rows.** A scan with integer conditions
  (`integer_pruning`, `prepare_pruned`) or join keys (`prepare_integer_join`,
  `prepare_partitioned_integer_join`) no longer hands over the rows that fail
  them, if all of them fit the table and the fields read. Keep your own filter,
  since rows with NULL can still come. A count of the rows received gets smaller,
  and an invalid value in a row that is left out raises no error. The rows your
  filter keeps are the same, but the number of storage requests and of grant
  callbacks changes. One call for the next batch can now read many files without
  a match. A recorded run asks for its grant in between, up to once for each batch
  or opened file without a matching row, so keep that callback cheap. To stop any
  other scan during a call, use its cancellation token.
  [Rules](../../../../specs/lakehouse/modules/02d-embedded-published-reader.md#python-recorded-coverage--2026-12-14).
- **Join key pruning works beside an `IN` list.** A condition such as
  `store IN (3, 5)` on the large table no longer turns it off. Nor does it turn
  off `lakehouse.top_n_pruning`, if you use that.
  [Which lists](../../../../specs/lakehouse/modules/02d-embedded-published-reader.md#a-list-in-a-condition-of-the-scan).
- **Fixed: some queries read more files than needed.** A query that
  `lakehouse.grouped_membership` rewrote, or could not rewrite because a
  function grant was missing, lost join key pruning,
  `lakehouse.membership_reduction`, and `lakehouse.top_n_pruning` if you turned
  it on. So did one whose `UNION ALL` branches
  `lakehouse.cte_pivot` merged.
  Results were right. Such a plan still goes without if it reads a table under
  row security.
  [Rules](../../../../specs/lakehouse/modules/02d-embedded-published-reader.md#plans-that-depend-on-the-role).
- **Fixed: on an unmodified PostgreSQL, `lakehouse.top_n_pruning = on` could
  lose rows when a parallel subquery ran again with a larger `LIMIT` or
  `OFFSET`, or without a `LIMIT`.** The subquery has to hold `ORDER BY key LIMIT
  n`, use parallel workers and run more than once with different limits or
  offsets, as in a `LATERAL` join. The setting now has no effect on such a
  scan. It is off by default. The fork's own server is not affected.
  The release candidates `v0.1.0-rc.2`, `v0.1.0-rc.3` and `v0.1.0-rc.4` lack
  this fix, so keep the setting off there for such queries.
  PostgreSQL itself can lose rows in such a query, over any table and with the
  setting off, because its workers keep the first `LIMIT` and `OFFSET`. No
  PostgreSQL release had a fix for that when this was written. To be safe, set
  `max_parallel_workers_per_gather = 0` for such a query.
  [Rules](../../../../specs/lakehouse/modules/06r-scan-predicates.md#a-new-limit-on-an-unmodified-postgresql).
- **Fixed: a timestamp in milliseconds beyond the range of microseconds read
  as a wrong timestamp.** Iceberg stores microseconds, so this takes a data
  file from elsewhere, such as an imported file with `TIMESTAMP_MILLIS`. Two
  kinds of table convert such a column: a foreign table on a server that
  names none of the bound options (`storage_root` and the three beside it),
  and a managed table that is not enrolled for capture. Any other read
  refuses to read the column when it opens the file, as before. The product
  wrapped around, and a condition on the column compared the wrapped value.
  A query that reads such a row now fails with `timestamp out of range` and
  names the column and the stored value, also when a condition that
  PostgreSQL alone evaluates would have excluded the row. A NULL and a
  deleted row do not fail a query. An `UPDATE` or `DELETE` on a managed
  table that rewrites such a file now fails with the same message, whichever
  row it changes; inside a transaction block the error comes at `COMMIT`.
  Before, it could write the wrapped timestamp into the new file.
  [Rules](../../../../specs/lakehouse/05-types.md#2-precision-rules).
  The release candidates up to `v0.1.0-rc.3` lack this fix
  ([#915](https://github.com/anvai-labs/pgdatalake/pull/915)).
- **The release candidates `v0.1.0-rc.1` and `v0.1.0-rc.2` lack the fix of
  the next entry** ([#884](https://github.com/anvai-labs/pgdatalake/pull/884)).
  So does every build of a commit that does not hold #884. On either
  candidate, with a table that the next entry describes, set
  `lakehouse.rowgroup_pruning = off` and `lakehouse.join_key_pruning = off`,
  and keep `lakehouse.metadata_aggregates` off. On `v0.1.0-rc.2` also keep
  `lakehouse.top_n_pruning` off; `v0.1.0-rc.1` has no such setting
  ([#871](https://github.com/anvai-labs/pgdatalake/pull/871)). No release
  was published from `v0.1.0-rc.1` or `v0.1.0-rc.2`. A candidate has the fix
  if its tag names a commit that holds #884.
- **Fixed: a filter or join could miss rows after a column name was reused.**
  This needs data files without Iceberg field IDs, such as imported files, and
  a table where a column was dropped and another was renamed to its name. File
  statistics and partition values then described the other column, and files
  with matching rows were left out. A removed schema after the last retained
  one leaves no visible gap. If it hides the reuse, matching rows can still
  be missed. In that case, or on earlier builds with affected tables, set
  `lakehouse.rowgroup_pruning = off` and `lakehouse.join_key_pruning = off`.
  Keep `lakehouse.top_n_pruning` and `lakehouse.metadata_aggregates` off.
- **Bound reads reject conflicting IDs.** A bound read returns `08000`
  before opening the manifest list if a selected top-level ID belongs to
  a nested field in any retained schema. A read of a table enrolled for
  managed capture returns `55000`.
- **Some tables read more as a result, and some queries now fail.** This
  applies to a column whose name another column had, or whose field ID a
  nested field had. It applies to every column where old schemas were removed
  from the table's metadata, or where their numbers never started at 0. A
  server that names a `storage_root` is affected only while the metadata of a
  version 2 table holds a single schema.
  - A filter, join or top N on it opens each file and reads its footer first.
    A file in which every field, nested ones included, has its own ID can
    then still be skipped. For a version 3 table, planning also loads the
    deletion vectors of these files.
  - Anything that stops the reader from reading a file now fails the query.
    Skipping the file used to hide it. The cause can be the file: it is ORC or
    Avro, or it or its deletion vector is missing or denied. An equality delete
    may not apply to it because it is partitioned.
  - The cause can also be a column that the query needs, if it has no field ID
    in the file and is missing there, has an older name or stores another type.
    Without a `storage_root`, an older name also fails if any other field of
    the file has no ID. The key columns of equality deletes count as needed. A
    table enrolled for managed capture needs every column. With a
    `storage_root`, it is enough that other columns have IDs, or that the table
    sets `schema.name-mapping.default`.
  - A top N can open a file before it has a cutoff. It can then fail on a
    renamed column, in a parallel plan depending on timing.
  - Rewrite such files as Parquet with field IDs to read them.
    The spec lists what happens in each state of a column and for each read.
  - With `lakehouse.metadata_aggregates = on`, `min`, `max` and `count(column)`
    read the data files there. They fail if a file has the column under an older
    name. Only foreign tables without a `storage_root` use this setting.

  [The rule](../../../../specs/lakehouse/modules/06r-scan-predicates.md#column-identity-in-manifests).

- **With `lakehouse.top_n_pruning`, the files with the best keys are read
  first.** The setting is off by default. `ORDER BY key LIMIT n` then skips
  files also where the table lists its worst keys first. The result has the
  same keys. Rows that tie on every sort column can be others than before, as
  SQL allows: add a unique column to the sort where that matters. With
  `NULLS LAST`, files without statistics for the key are read after those
  with them. With `NULLS FIRST`, the default of `DESC`, they are read before
  files that are known to hold no NULL. If a file that is read later holds
  the best keys, the query can read more files than before. A file that
  cannot be read can therefore fail a query that had succeeded, as well as
  the reverse.
- **With `lakehouse.top_n_pruning = on`, the workers of a parallel scan share
  what they know.** Until now each of them skipped files and rows only by the
  rows it had read itself. Now all use the tightest cutoff that any of them has
  found. Results stay correct. Which files and rows a parallel scan skips can
  differ from run to run. The setting is still off by default.
  [Rules](../../../../specs/lakehouse/modules/06r-scan-predicates.md#one-cutoff-for-all-workers).
- **With `lakehouse.top_n_pruning = on`, rows that cannot reach the result are
  dropped before PostgreSQL converts them.** Until now the setting only
  skipped whole files and row groups. It now also drops rows of the files it
  reads, mostly from the second batch of a scan on. Results stay correct. A value
  that raises an error when it is converted or filtered no longer does so in
  such a row. `EXPLAIN ANALYZE` counts them as `Iceberg rows skipped by top
  N`. The setting is still off by default.
  [Rules](../../../../specs/lakehouse/modules/06r-scan-predicates.md#rows-beyond-the-cutoff).

- **`ORDER BY key LIMIT n` can skip files that cannot reach the result, if
  you ask.** Set `lakehouse.top_n_pruning = on`. It works for a first sort
  column of an integer or date type, up or down. With `NULLS FIRST`, the
  default of `DESC`, a file is skipped only if its metadata says that it holds
  no NULL in that column. It helps where files hold separate ranges of the key.
  It is off by default.
  [Rules](../../../../specs/lakehouse/modules/06r-scan-predicates.md#files-beyond-a-top-n-cutoff).

- **A commit merges the manifests it wrote again.** When an `UPDATE` or a
  `DELETE` touches files of many manifests, the commit writes each of them
  again. It now merges those with the others in the same commit, as Iceberg's
  writer does, and the merged manifest keeps what the commit deleted. Before,
  a run of such commits put one more manifest on the table's list each time:
  in a test 99 became 104 after five. On a table of 99 commits of four files,
  the second and third `UPDATE` of a row of every commit took 1.7 and 1.5 s
  instead of 12.5 and 10.3 s (medians of three tables, with the object store
  on the same host;
  [figures](../../../../specs/lakehouse/modules/05d-parquet-emission.md)). A
  manifest that the commit writes again and merges is not stored, so such a
  commit sends fewer objects than before; past 256 manifests written again in
  one commit, or 8 MiB of memory for them (their buffers count, so somewhat
  less data), the rest are stored first and can stay in the store unlisted. A
  manifest that the commit leaves without a live file is not merged: it goes
  with the next commit, as before. A deletion in a manifest that keeps a live
  file can stay listed for longer than before, because the merged manifest is
  not merged again soon; that matters only for a file without a file sequence
  number, which a writer older than Iceberg 1.1.0 leaves.

- **`min`, `max` and `count(column)` of a whole foreign table can skip the
  data files, if you ask.** Set `lakehouse.metadata_aggregates = on`. For
  integer columns, and for `count` of the other types that always convert,
  the file statistics then answer when every file proves them and the
  snapshot has no deletes. Any other table is scanned as before, with its
  workers. `EXPLAIN ANALYZE` says which under `Lakehouse aggregate from`.
  It is off by default: the Iceberg specification lets a writer record
  bounds wider than the values, and such a table would give wrong answers.
  [What is proved](../../../../specs/lakehouse/modules/06r-scan-predicates.md#aggregates-from-file-statistics).

- **Parquet dates use days in every scan.** A file can declare a Parquet
  `DATE` and also carry an Arrow `date64` hint. Ordinary scans previously
  compared milliseconds with statistics in days. This could drop rows
  under integer filters or raise date range errors. Data and delete
  readers now derive types from the Parquet schema. Declaring an integer
  column over a date can still fail when PostgreSQL converts a value.
  Use a matching date type.

- **Legacy INT96 timestamps decode at microsecond precision.** This
  prevents wide dates such as year 2500 from wrapping during nanosecond
  conversion. Direct Arrow readers now see microseconds for INT96.
  Sub-microsecond fractions truncate toward zero on both sides of 1970.
  Annotated INT64 timestamps keep their Parquet units. Selecting legacy
  INT96 can cost more on selective reads because the reader skips some
  page and range optimizations to preserve timestamp comparisons.

- **Migrate four memory and disk limits.** Use
  `lakehouse.range_cache_memory_kb`, `lakehouse.range_cache_disk_kb`,
  `lakehouse.instance_cache_memory_kb` and `lakehouse.memory_total_kb`.
  [Replace the old names](../../../../specs/lakehouse/modules/02j-settings-guide.md#range-and-memory-upgrade)
  and keep the same values and units. Defaults and setting contexts
  stay the same. For these four names and the block cache pair below,
  [review parameter grants](../../../../specs/lakehouse/modules/02j-settings-guide.md#parameter-grants-on-upgrade).
  Explicit `SET` and `ALTER SYSTEM` grants stay on the old names.
  With memory admission enabled, a zero total can stop reads.

- **Set one block cache limit.** Replace `lakehouse.cache_enabled`
  and `lakehouse.cache_max_bytes` with `lakehouse.cache_max_bytes_kb`
  before upgrading. Use zero for bypass or copy the positive size.
  Bare integers still count kB. The default stays 256 MiB. Zero
  evicts backend blocks, so restoring the limit can leave a cold cache.
  [Migrate server and session settings](../../../../specs/lakehouse/modules/02j-settings-guide.md#block-cache-upgrade).

- **Use four reader TTLs in seconds** ([migration table](READER-AGES.md#upgrade-existing-server-defaults)).
  Replace the four age settings with `catalog_config_ttl_sec`,
  `catalog_table_ttl_sec`, `metadata_validation_ttl_sec` and
  `parquet_validation_ttl_sec`. The last remains privileged and defaults
  to zero. Replace `cache_catalog_config = off` with
  `catalog_config_ttl_sec = 0`. All four accept 0 through 600.
- **Choose one join count mode** ([#807](https://github.com/anvai-labs/pgdatalake/pull/807)).
  On PostgreSQL 19 and the fork, `lakehouse.join_count_mode` replaces
  `join_count_estimates` and `join_count_shadow`. Choose `off` (default),
  `shadow` (explicit session only) or `estimate`. Retired switches no
  longer select a mode. An old sizing opt-in must be set again.
  [Update configuration, scripts and grants](../../../../specs/lakehouse/08-maintenance.md#43-join-counts).
  Shadow can now collect scalar counts without enabling live estimates.

- **Observe reader candidates on PostgreSQL 19 and the fork**
  ([#803](https://github.com/anvai-labs/pgdatalake/pull/803)).
  The session setting `lakehouse.reader_shadow` reports eligible scan
  work and grouped membership cost sensitivity at DEBUG1. The existing
  join observer covers filtered semi and anti joins. Both default off.
  [Examples and limitations](README.md#observe-reader-candidates).

- **Upgrade the REST configuration age** ([#802](https://github.com/anvai-labs/pgdatalake/pull/802)).
  Replace `lakehouse.catalog_config_ttl` in milliseconds with
  `lakehouse.catalog_config_ttl_sec` in seconds. Shared preload imports a
  legacy startup value once as a fallback, rounded to the nearest second
  with ties up. Replace database, role and session settings separately.
  See [upgrade instructions and the optional analytics profile](READER-AGES.md).
  The latter permits up to ten minutes of delayed detection of revoked
  data access. Fresh data checks remain the default.
- **Tracked staged reads grow in Arrow batches** ([#800](https://github.com/anvai-labs/pgdatalake/pull/800)). See the
  [memory guide and reproducible spill check](STAGED-READS.md).
  With tracked admission enabled, `work_mem` is a per-scan ceiling.
  A scan can retain a smaller prefix when the full ceiling is unavailable.
  The owner can receive multiple requests as that prefix grows. A refusal
  counter alone does not establish how much spilled. Recheck disk usage
  and concurrency under the intended load. No new setting or default
  change is required. The conventional untracked path is unchanged.
- **Catalog configuration reuse** ([#799](https://github.com/anvai-labs/pgdatalake/pull/799)).
  This change originally used milliseconds. See the upgrade above.
  Zero disables retention across statements. This does not control data-file access checks.
- **Validation records at capacity** ([#797](https://github.com/anvai-labs/pgdatalake/pull/797)).
  New records displace the oldest recorded check when the index fills.
  The default data validation age remains zero. Invalidation on doubt
  still clears checks.
- **Staged reads use a bounded Arrow prefix** ([#786](https://github.com/anvai-labs/pgdatalake/pull/786)
  and [#787](https://github.com/anvai-labs/pgdatalake/pull/787)).
  Scans of unpublished segments check every stored value even for a narrow
  projection or LIMIT. The reader retains projected batches up to its grant
  and uses PostgreSQL temporary storage for overflow. Budget refusal can
  force the entire scan to spill. Check temp_file_limit and available space
  when moving from an earlier build. The grant excludes input, decoding and
  conversion scratch. It does not cap backend RSS. Serial rescans reuse
  the prefix and spill within the scan. This adds no authorization cache
  and requires no extension SQL upgrade from 0.16.

- **Commits merge a table's small manifests.** Every commit used to add one
  and none ever went away. A commit now leaves out those whose files are all
  deleted, and merges small ones once there are 100. To choose other values,
  set Iceberg's own properties on the lake table
  (`commit.manifest.min-count-to-merge`, `commit.manifest.target-size-bytes`,
  `commit.manifest-merge.enabled`).
  - *A table with many manifests* is caught up by its next commits, up to 256
    manifests each, and such a commit takes longer: 117 ms instead of 57 for
    300 manifests in one measurement. The replaced manifests stay in the
    store, as other replaced files do.
  - *On a slow store* a commit reads manifests for at most two seconds, merges
    what it has by then and leaves the rest to the next. It cannot be
    cancelled in that time.
  - *A table written by a development build of 19 or 20 November 2026* may
    record deletions in separate manifests. Those are kept as they are, so
    its deleted rows stay deleted.
- **Filter columns are read first.** In a large row group
  the reader decodes the columns of a query's conditions first, and the others
  only for the rows that are left, where those rows come in few runs. Results do
  not change. `EXPLAIN (ANALYZE)` has a new line, `Iceberg rows skipped by
  filter columns`, when there are any.
  - Each open data file may hold up to 16 MiB more of decoded columns, and those
    of one batch beyond it. Scan helpers read several files at once. Those with
    a memory budget read as before.
  - A `LIMIT` that its first batch of rows satisfies reads about what it read
    before. One that needs more rows may read the filter columns of a row group
    to its end, and in a later file up to one row group.
- **New: `rewrite_data_files` takes `strategy => 'sort'`.** It rewrites the
  selected files in the table's default Iceberg sort order, so that filters on
  the first key can skip files and row groups. The order must consist of plain
  `int` or `long` columns. The sort uses `maintenance_work_mem` and spills up to
  `temp_file_limit`; if that is not enough it stops with `53400` and changes
  nothing. It takes files of all sizes by default, so a run after a small
  append can rewrite the whole table. Tables with row security, partitions or
  deletes are refused as before.
- **New: `strategy => 'sort_tiered'` for a sort after each small append.** It
  takes the unsorted files, and a larger sorted group only once the new data
  weighs a quarter of what would be rewritten there. A small append then no
  longer rewrites the whole table. Until groups are merged, one key can be in a
  few files. Limits and refusals are those of `sort`. Pass `min_input_files => 1`
  to sort a single new file.
  [How it chooses](../../../../specs/lakehouse/modules/08-tiered-sort.md).
- **A binpack now also fails with `40001`** if the table's sort orders or its
  default order change while the call runs, up to its last look at the catalog. A change
  between a dry run and the later call does not matter.

## Extension 0.16 (December 2026)

- **A warning where nothing will publish.** The publisher serves one database,
  the one `lakehouse.publish_database` names, and runs where the library is
  preloaded. `lakehouse.set_table_option(t, 'auto_publish', 'on')` in another
  database was accepted without a word, and the table's rows stayed in
  PostgreSQL. It is still accepted, with a warning that says why and what to
  set. **A server has one publisher**: where it is for another database, naming
  this one instead ends publication there, and the warning says so. A
  restore that sets the option again (`lakehouse.reattach_dumped_tables()`)
  warns too, once for each table. The table option
  (`WITH (auto_publish = on)`, `ALTER TABLE ... SET`) does not warn.

## Extension 0.15 (December 2026)

- **A restored database had lost the settings in its tables' rows.** What
  `lakehouse.set_table_option` sets was not in a dump until 0.15, and nothing
  said so after the restore. A table that was staged by its row follows the
  session's `lakehouse.write_mode` again, by default `cow`: an `INSERT` goes
  straight to the lake. A table with `auto_publish` in its row is not
  published by the worker. Table options (`WITH`, `ALTER TABLE ... SET`) were
  always in the dump.
  - *If you have restored a dump from 0.11 to 0.14*, the settings are not in
    it. Read them in the database it was taken from (`SELECT relid::regclass,
    * FROM lakehouse.managed_tables`) or in the scripts that set them, and set
    them again with `lakehouse.set_table_option`, `write_mode` first and
    before the next write. A table made staged that has rows in the lake
    needs `lakehouse.adopt_base` as well (0.13 below). Rows that were written
    in the meantime are in the lake and need nothing. Rows that wait in a
    staged table are published by `lakehouse.publish_table('t')`, or by the
    worker once `auto_publish` is set.
  - *From 0.15* a dump with data carries them, and
    `lakehouse.reattach_dumped_tables()` sets them again, as does
    `lakehouse.attach_table` by hand with the same remote table name. Update
    the extension before you take the dump: the update takes over what the
    rows hold.
  - *`pg_dump --schema-only` carries none of this*, neither the settings nor
    the tables' identities: both are rows of the extension's tables. Nor does a
    dump of chosen schemas or tables (`-n`, `-t`), unless it names the
    extension too (`-n public -e lakehouse`). Such a dump has no servers
    either: create them, with their user mappings, before the re-attachment.
    To leave out only the rows of managed tables, name those tables with
    `--exclude-table-data`.
- **After the restore, adopt the base of each staged table.** A table that its
  row makes staged comes back staged, and it reads none of the lake's rows
  until `SELECT lakehouse.adopt_base('t')`. The call warns for each such
  table. Before 0.15 such a table came back in the `cow` mode and read them.
- **A setting that cannot be restored stops the call (0.15).** Where the
  restoring version refuses a value or does not know the setting,
  `reattach_dumped_tables()` fails and attaches no table. The error names the
  table and the setting, and its hint has the statement that takes it out.
  This happens to a `parquet_bloom_columns` that names a column
  dropped since, or given a type that the filter does not take.
- **Restore into 0.15 or later.** In a database whose extension is older the
  records of the tables' identities are refused with an error (`column
  "settings" ... does not exist`): run `ALTER EXTENSION lakehouse UPDATE`
  before you restore.
- **Privileges (0.15).** A role that calls `lakehouse.attach_table` without
  owning the extension needs `SELECT` on the whole of
  `lakehouse.managed_tables` and `lakehouse.managed_table_attachments`,
  beside `INSERT` and `UPDATE`; grants on single columns no longer do. Where
  the table's record has settings to restore, the role must own the table.
- **The scoped publication send follows the writer options (library only).**
  Files that `lakehouse.dispatch_managed_publication_send` stores now follow
  the table's writer options, its row's settings and the Iceberg table's
  properties, as every other write does. Before, they were uncompressed and
  without Bloom filters whatever the table asked for. Without any of these they
  are now compressed with zstd. The two Bloom filter options are part of this.
  - **This can stop a send that worked before.** An option or property value
    that this writer does not support now stops the send before it stores a
    file, except in the properties for Bloom filters. Iceberg allows more than
    this writer does: for example the codec `gzip`, a
    `write.target-file-size-bytes` below 32 MiB, or a
    `write.parquet.row-group-size-bytes` above 128 MiB. The error names the
    property. Correct it, or set the table option, which wins.
  - The send still has 20 seconds. A very small `parquet_row_group_rows` can
    exceed them on a wide table: with one row in each group, 30,000 rows of 100
    columns did. Its rows stay unpublished; raise the option.
- **An older library beside the 0.15 SQL** re-attaches tables without their
  settings and says nothing. `lakehouse.attach_table` by hand then sets them.
  Do that before any `lakehouse.set_table_option` on the table, which would
  write the record anew from the row and lose the others.

## Extension 0.14 (December 2026)

- **Bloom filters by table option (0.14).** `parquet_bloom_columns` names the
  columns whose new data files get Bloom filters, and `parquet_bloom_fpp`
  their false-positive rate, 0.0001 through 0.1. Both are options of a
  managed or a foreign table (`ALTER TABLE ... SET (parquet_bloom_columns =
  'id, payload')`, `ALTER FOREIGN TABLE ... OPTIONS (ADD ...)`), and settings
  of a managed table's row (`lakehouse.set_table_option`). The stock package
  (`0.1-fdw`) has the foreign table options without a version step. A table
  without them gets the files it got before.
  - The list takes `integer`, `bigint`, `text` and `varchar` columns. Our
    reads do not ask the filter of a `varchar` declared with a length.
  - The list goes before the columns that the Iceberg table's properties
    name, and the rate before their rates.
  - A list or rate that is wrong is an error, unlike a property. A filter that
    is too large for its column is left out, as with a property. A notice says
    so only where the column holds at least 1 MiB in a file and none of its
    groups has a filter.
    The list's columns are checked when it is set through
    `lakehouse.set_table_option`. An option set by `ALTER` with a wrong column
    fails the next write. On a staged table the `INSERT` still commits, and its
    rows wait unpublished until the option is corrected. Dropping or renaming a
    listed column has the same effect.
  - The scoped publication send follows them, and the other writer options,
    only from the library of 0.15 on (above).
- **Updating.** Install the new library on every server and standby, restart
  them, then run `ALTER EXTENSION lakehouse UPDATE` in every database that
  has the extension. Until then `lakehouse.set_table_option` does not know the
  two names, and the table options work.
- **Going back.** An older library does not read the two values of a row, and
  says nothing. It refuses a table that has one of the two table options, for
  reads too, so reset or drop them first.

## Extension 0.13 (December 2026)

- **A table's write mode without a table option (0.13).**
  `lakehouse.set_table_option(table, 'write_mode', 'staged')` keeps the mode
  in the table's row. The table's option of the same name wins over it, and
  it wins over the session's `lakehouse.write_mode`. The call locks the table
  against readers and writers until its transaction ends, and is refused
  while the session itself has a cursor open on the table (`55006`). While
  the table has rows that are not published yet it takes `staged` only,
  also where the table has the option. While the table's option says
  `staged`, a `staged` in the row cannot be changed or removed at all: run
  `ALTER TABLE ... RESET (write_mode)` first, which leaves the table staged
  by its row, and then set the row. `ALTER TABLE ... SET` or `RESET
  (write_mode)` now takes the same lock for its check, where it used to let
  readers and writers go on; so does a change of the options `table`,
  `endpoint`, `warehouse` and `s3_endpoint` of a managed table. Such a
  statement waits for every open transaction that has read or written the
  table, and new readers and writers queue behind it: set `lock_timeout`
  on a busy table. Run it first in its transaction: after a read or a write of
  the table there, it can deadlock (`40P01`) with another transaction that
  has used the table and then runs a `TRUNCATE`, such a change or another
  strong command on it, as any `ALTER TABLE` that takes this lock can. In a
  session that has not loaded the library the statement gets the lock late,
  and any `GRANT` or DDL on the table by a transaction it waits for can
  deadlock with it.
  A transaction that has already changed the table cannot give it another
  mode in either way (`0A000`, "this transaction has changed"): commit or
  roll back, then change the mode. An `ALTER TABLE` with several `SET` lists
  is checked list by list: give a new table its `table`, `endpoint` and
  `warehouse` in one list. A dump carries the value since 0.15.
- **Put `lakehouse` in `shared_preload_libraries`.** The checks of the options
  above hold in every session. Those of the other `ALTER TABLE` commands do
  not hold until a session has loaded the library, which it does when it
  first opens a lakehouse table. A `DROP COLUMN` there passes while committed
  rows wait to be published, and every scan of the table then fails.
- **A reader with an older snapshot (0.13).** A statement whose snapshot is
  older than the change reads the table in the new mode with that snapshot:
  a `REPEATABLE READ` or `SERIALIZABLE` transaction that began before the
  change, and a statement that was already running in `READ COMMITTED` and
  first reads the table afterwards (a query in a function it calls, also
  from a cursor declared before). After a table is made staged and its base
  is recorded, such a statement sees none of the lake's rows; the
  transaction sees none until it ends. Change the mode while no such
  transaction or long statement is open, or let them end before relying on
  their answers. `ALTER TABLE ... SET (write_mode)` has always behaved so.
- **Making a table staged that already has rows in the lake (0.13).** A
  staged table reads the lake through a recorded base, and a table written
  in `cow` mode has none. After the change its scans return none of the
  lake's rows until `SELECT lakehouse.adopt_base('t')` or the next publish
  records the base. Run both in one transaction, so that no other session
  reads the table in between: `BEGIN; SELECT
  lakehouse.set_table_option('t', 'write_mode', 'staged'); SELECT
  lakehouse.adopt_base('t'); COMMIT;`. The call gives no notice. The table
  option `write_mode = 'staged'` has always behaved so, and so does
  `ALTER TABLE ... RESET (write_mode)` on a table whose option says `cow`
  and whose row says `staged`: the reset makes it staged.
- **The other settings of `lakehouse.set_table_option` (0.13)** now lock the
  table (`ACCESS SHARE`) before its row. They took the same lock before,
  after the row and as the extension's owner; they take it now as the
  caller. An owner who has revoked every privilege on its table from itself
  is therefore refused for these settings (`permission denied for table`),
  and not for `write_mode`: grant the owner `SELECT` again.
- **Updating.** Install the new library on every server and standby, restart
  them, then run `ALTER EXTENSION lakehouse UPDATE` in every database that
  has the extension.
- **Going back.** A library older than 0.13 does not read the row's
  `write_mode`, and says nothing. This is worse than for the row's other
  settings: a table that is staged by its row alone is then read and written
  in each session's mode, `cow` by default, and a session in `cow` mode does
  not read its rows that are not published yet. Before going
  back, publish each such table with `lakehouse.publish_staged`, or give it
  the option: `ALTER TABLE ... SET (write_mode = 'staged')`.

## After #679, without a version step (December 2026)

Nothing to do on an update beyond the new library. The two Bloom filter
entries apply to the stock package (`0.1-fdw`) too, the second one for its
direct writes through foreign tables and its `lakehouse.rewrite_data_files`;
the other two concern managed tables.

- **A server stop in builds with assertions is fixed (#684).** In such a
  build these stopped the server when they reached a managed row that is not
  published yet: `DELETE` or `UPDATE ... WHERE CURRENT OF` a cursor on it,
  and a `DELETE` of it on a table with a `BEFORE DELETE ... FOR EACH ROW`
  trigger. Each is now refused with `0A000`, as on a published row. A build
  without assertions refused them already, with the same errors; that is by
  reading, and no such build was run.
- **The `ctid` that a scan shows for a row that is not published yet
  (#684)** is `(4294967295,2)`; it was `(4294967295,0)`. All such rows share
  it in a scan. `RETURNING ctid` still shows `(4294967295,0)` for a new row,
  except where an `INSERT ... SELECT` shows the `ctid` of a row it read.
- **Bloom filters are read in several requests where one would be too large
  (#680).** Filters whose bytes lie apart in a file are fetched in several
  reads, up to 8 MiB of filters for a file, so more files can skip row
  groups. A row group whose filter is in none of the reads is read as
  before, and one without a filter no longer leaves the file's other groups
  undecided. Where groups are left after the first condition, the filters
  of a second condition on another column are asked too. The cost: a scan
  that stops early has read the filters before it knows that it will, now
  in one request for each run of neighbouring groups and for up to two
  conditions, within the same 8 MiB for a file.
- **The writer adds Bloom filters where a table's properties ask for them
  (#685).** The properties are Iceberg's:
  `write.parquet.bloom-filter-enabled.column.<name>`, with
  `write.parquet.bloom-filter-fpp.column.<name>`,
  `write.parquet.bloom-filter-ndv.column.<name>` and, for the whole table,
  `write.parquet.bloom-filter-max-bytes`. The extension has no statement
  that sets them and creates tables without them, so they come from
  another engine or the catalog. A table without them gets the files it
  got before. A table that has them already gets filters from the first
  write after the update; files that exist stay as they are until
  `lakehouse.rewrite_data_files` rewrites them, and by default it takes
  only files up to a quarter of the target size (`max_input_file_bytes`).
  Writes to foreign tables, to managed tables in both write modes and by
  the rewrite follow these properties; the scoped publication send does
  since the library of 0.15.
  - Filters are written for columns of type `smallint`, `integer`,
    `bigint`, `text`, `varchar`, `char(n)` and `name`. Our reads ask a
    filter for an equality or `IN` condition on the column (for a
    `smallint` column for an equality only), and never for a `char(n)`
    column or a `varchar` column declared with a length, so do not ask
    for one there. They also leave a
    text row group undecided when its smallest or largest value is longer
    than 64 bytes. And they do not read the filters of a file's only row
    group, or filters that need a request of their own, where the column
    holds less than 1 MiB there; small files therefore carry filters that
    are not read.
  - Filters make files larger. A filter above a quarter of its column's
    compressed data in a row group is left out.
  - Nothing in these properties is an error. A notice comes once for a
    transaction's writes to a table (direct writes through a foreign
    table, writes to a managed table in `cow` mode), for a publication
    and for a rewrite, when: the column is not declared in the PostgreSQL table or
    has another type than those above, or the `enabled` value is neither
    `true` nor `false` (no filter is written); a number is not a number
    or is outside its range (the default or the nearest value in range is
    used); `write.parquet.bloom-filter-adaptive-enabled` is `true` (it has
    no effect); or a column that holds at least 1 MiB kept no filter in a
    whole file. The background publisher has no client, so its notices
    reach only the server log, and only with `log_min_messages` at
    `notice` or lower, which is not the default.
  - Every file written for a table that asks for a filter on a column of
    these types names `anvai-io-writer` as its writer in the Parquet
    footer, also when no filter was kept in it; files of other tables
    name the library as before.

## Extension 0.9 to 0.12 (December 2026)

From the change that made the version 0.9 (#648) to #679. The 0.9 step itself
gives five SQL functions a fixed `search_path` and changes no behaviour.

The stock package (`0.1-fdw`) has foreign tables only and has no version
step here. Of the entries below, the Bloom filter fix, the token refusal and
signed catalog requests apply to it; the rest concern managed tables.

### Wrong results that are fixed

Check your data if you used the feature named.

- **`UPDATE`, `DELETE` and `MERGE` on a staged table (#679).** A table is
  staged by its option `write_mode = 'staged'` or, without that option, in a
  session with `lakehouse.write_mode = 'staged'`. On such a table with
  published rows:
  - an `UPDATE` kept the old row beside the new one, and the next publish put
    both in the lake;
  - a `DELETE` in a transaction that also inserted was reported and lost;
  - a `DELETE` alone removed the row in the lake, and the table kept
    returning it until a later publish that had rows pending; until then a
    further change could fail with `40001`;
  - an `INSERT` from a session in `cow` mode into a table without the option
    was not shown to sessions that read it staged until such a publish.

  Affected: every version that has staged tables. A table that is only ever
  written and read in the default `cow` mode is not affected. Look for rows
  that an `UPDATE` should have replaced and for rows that a `DELETE` should
  have removed. A committed row that is not published yet is still refused
  for `UPDATE`, `DELETE` and `MERGE` (`55000`), now with the hint to commit,
  run `lakehouse.publish_staged` on the table and retry. A row that the same
  transaction inserted is still refused too.
- **A transaction that reads a managed table it has written (#641).** A
  statement read the rows it was adding, so `INSERT INTO t SELECT ... FROM t`
  after an insert of the same transaction did not end; an open cursor changed
  with later writes of its transaction; and an `UPDATE ... FROM` or `MERGE`
  that met a row twice added two new rows. Each now behaves as on a heap
  table: `UPDATE` changes the row once, and `MERGE` raises `21000`. Affected:
  builds without #641. Look for doubled rows after such an `UPDATE` or
  `MERGE`.
- **A write by `ctid` in the statement that loads the library (#677).** On a
  server that does not preload the library, an `UPDATE`, `DELETE` or `MERGE`
  that uses the `ctid` of its target, through a partitioned or inheritance
  parent of a managed table, changed whichever row had that `ctid` by then
  when it was the statement that loaded the library, usually a session's
  first. Affected: builds that have #625 (2026-12-25) and not #677. #625
  refuses every other such statement with `0A000`; this one is now refused as
  well. A build older than #625 refuses none that way: there the statement changed
  nothing when the planner chose a TID scan, and the row that had the `ctid`
  by then under any other plan, in any statement. No record shows which row
  was changed. Still let through: a `ctid` cast to text
  (`ctid::text = '(0,1)'`), where nothing checks that the table has not
  changed since the read.
- **A cursor moved backwards over a managed table (#671).** `FETCH BACKWARD`,
  `FETCH PRIOR` and the like over a plain scan of a managed table returned
  the following rows in place of the previous ones, without an error.
  Affected: every version. With `SCROLL` it now works. Without `SCROLL` it is
  refused (`55000`) when the scan of the managed table itself would have to
  go back; a plan that keeps its rows, such as one with a sort, moves
  backwards as over a heap table. The wrong rows went to the client; nothing
  is stored that could be checked, unless the client wrote them somewhere.
- **Bloom filters of some writers lost rows (#660).** A filter written by
  Arrow for Go 18.3 to 18.7 or parquet-go 0.31.0 to 0.32.1 could exclude a row
  group that held a matching row, in a query that compares a column of whole
  numbers with `=` or `IN`. Only filters of writers that were checked decide
  now. On an installation without the fix,
  `SET lakehouse.rowgroup_pruning = off` avoids it for a foreign table. It
  does not for a managed table, which needs the fix. The rows were missing
  from the answer only; check what was derived from such a query, as by
  `INSERT ... SELECT` or an export.

### Changes that can refuse what worked before

- **A catalog token with a control character is refused (#659).** A stored
  token that contains a tab worked before. Store it again without the
  character.
- **An `INSERT` in `cow` mode into a managed table with a published base
  (#679)** does not try again when another writer commits to the lake in
  between. It fails with `40001`, and `lakehouse.commit_retries` does not
  apply to it. Run the transaction again.
- **A change of published rows when the lake moves ahead before the commit
  (#679).** A transaction on a staged table that changed rows read from the
  published base is refused at its commit with `55000` if another writer
  committed to the lake since the statement and the table's base did not
  move. The hint names `lakehouse.publish_staged` or `lakehouse.adopt_base`.
- **`lakehouse.publish_staged` and `lakehouse.adopt_base` (#679)** refuse a
  table whose published rows the same transaction has changed (`55000`).
  Commit first.
- **`FETCH FIRST` on a cursor without `SCROLL` over a staged table (#639)**
  is refused (`55000`) when the plan reads only some of the table's columns
  or sends a condition to the files. Before, every scan of a staged table
  read all columns of all files and could start again.
- **Two parts of one statement that change the same managed table (#641)**,
  as in `WITH d AS (DELETE ...) DELETE ...`, are refused with `55000` also
  when the first part had deleted every row that the second meets. Before,
  that case ended as on a heap table.
- **`WHERE CURRENT OF` a `SCROLL` cursor (#671)** gets `24000` when the
  statement's target is the managed table or a parent of it, also while the
  cursor is on a row of a heap partition. Name that partition as the target,
  or leave out `SCROLL`.
- **A `SCROLL` cursor in the statement that loads the library (#671).**
  Without preloading, a cursor over the parent of a managed table that is
  declared in that statement is refused when it moves backwards, as without
  `SCROLL`. The next one works, but a PL/pgSQL function keeps the plan of its
  first call. Preload the library.
- **An enrollment with an anchor (0.10)** refuses a table that has a
  published base, also one whose published rows were removed with
  `lakehouse.ledger_drop_legacy_segments`, which was accepted before. Enroll
  it with `enroll_managed_capture` and then `reenrol_managed_capture` at the
  lake's head.

### Errors that changed

- **`55000` in place of `40001` (#679).** A change of rows that a staged read
  took from the published base while the lake is ahead of that base, and a
  change of a table pinned to a snapshot that is not the newest, failed with
  `40001` on every try. They now fail with `55000`; the hint names
  `lakehouse.publish_staged` or `lakehouse.adopt_base`, or says how to clear
  the pin. A client that tries again on `40001` no longer does so for these.

### Changes in when rows reach the lake

- **A transaction that changes published rows of a staged table (#679)**
  commits to the lake itself, in one snapshot with the rows it inserts into
  that table. Those rows do not wait for `publish_max_delay`. A staged
  transaction that only inserts is published later, as before.

### Updating

Install the new library on every server and standby, restart them, then run
`ALTER EXTENSION lakehouse UPDATE` in every database that has the extension.

- **0.10.** A publish deletes the ledger rows it published. Update every
  database before its first publish with the new library. Before going back
  to an older library, publish every staged table and then call
  `lakehouse.adopt_base` on it; for a table that is staged only by the
  setting `lakehouse.write_mode`, make the call with that setting on, and for
  a table with a time-travel pin, clear the pin first and set it again
  afterwards. Without this the older library answers `count(*)` on such a
  table with the unpublished rows alone, without an error.
- **0.11 and 0.12.** A library older than the step does not read the settings
  a table keeps in its row of `lakehouse.managed_tables` (below), and says
  nothing. Before going back to an older library, give such a table its values
  as table options.

### New

- **Signed catalog requests, for foreign tables (#659).** A server can name
  `catalog_signing_region`, and `catalog_signing_service` (default `glue`),
  with `catalog_access_key`, `catalog_secret_key` and, for a temporary
  credential, `catalog_session_token` on the user mapping, for a catalog that
  takes an AWS Signature Version 4 signature in place of a bearer token.
  This has been run against a local origin that verifies each signature, not
  against AWS. Managed tables refuse a server that signs (`0A000`). Nothing
  refreshes a temporary credential: when it expires, alter the mapping.
- **Table settings without table options (0.11, 0.12).**
  `lakehouse.set_table_option(table, name, value)` keeps `auto_publish`,
  `publish_max_delay`, `publish_target_bytes`, `target_file_size`,
  `parquet_compression`, `parquet_row_group_size` and
  `parquet_row_group_rows` in the table's row. A table option of the same name
  wins. A dump carries these values since 0.15.
