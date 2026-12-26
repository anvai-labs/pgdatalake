# Release notes

Changes an operator has to know about, newest first. The extension's version
is the `default_version` of `lakehouse.control`; a change without a version
step is named by its pull request. The specifications under
`specs/lakehouse/` describe each behaviour in full.

## Extension 0.9 to 0.12 (December 2026)

### Wrong results that are fixed

Check your data if you used the feature named.

- **`UPDATE` and `DELETE` on a table with `write_mode = 'staged'` (#679).**
  An `UPDATE` kept the old row beside the new one, a `DELETE` in a
  transaction that also inserted was lost, and a `DELETE` alone was not shown
  by the table until a later publish. Affected: staged tables with published
  rows, since staged tables exist. Tables in the default `cow` mode are not
  affected. Look for duplicates of the table's key. A row that is committed
  but not yet published is still refused for `UPDATE` and `DELETE`, now with
  the hint to commit, run `lakehouse.publish_staged` on the table and retry.
- **A write by `ctid` as a session's first statement (#677).** On a server
  that does not preload the library, an `UPDATE`, `DELETE` or `MERGE` by
  `ctid` on a partitioned table with a managed partition could change the
  wrong row if it was the first statement of a session. Affected: extension
  0.8 or later. The statement is now refused there as everywhere else.
- **A cursor moved backwards over a managed table (#671).** `FETCH BACKWARD`,
  `FETCH PRIOR` and the like could return the following rows in place of the
  previous ones. It now works for a `SCROLL` cursor and is refused for a
  cursor without `SCROLL`.
- **Bloom filters of some writers lost rows (#660).** A filter written by
  Arrow for Go 18.3 to 18.7 or parquet-go 0.31.0 to 0.32.1 could exclude a row
  group that held a matching row. Only filters of writers that were checked
  decide now. On an installation without the fix,
  `SET lakehouse.rowgroup_pruning = off` avoids it.

### Changes that can refuse what worked before

- **A catalog token with a control character is refused (#659).** A stored
  token that contains a tab worked before. Store it again without the
  character.

### Updating

Install the new library on every server and standby, then run
`ALTER EXTENSION lakehouse UPDATE` in every database that has the extension.

- **0.10.** A publish deletes the ledger rows it published. Update every
  database before its first publish with the new library.
- **0.11 and 0.12.** A library older than the step does not read the settings
  a table keeps in its row of `lakehouse.managed_tables` (below), and says
  nothing. Before going back to an older library, give such a table its values
  as table options.

### New

- **Signed catalog requests (#659).** A server can name
  `catalog_signing_region`, with `catalog_access_key` and `catalog_secret_key`
  on the user mapping, for a catalog that takes an AWS Signature Version 4
  signature in place of a bearer token.
- **Table settings without table options (0.11, 0.12).**
  `lakehouse.set_table_option(table, name, value)` keeps `auto_publish`,
  `publish_max_delay`, `publish_target_bytes`, `target_file_size`,
  `parquet_compression`, `parquet_row_group_size` and
  `parquet_row_group_rows` in the table's row. A table option of the same name
  wins. A schema dump does not carry these values.
