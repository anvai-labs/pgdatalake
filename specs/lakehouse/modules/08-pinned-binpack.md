# 08 · Explicit pinned binpack · 2026-12-13

Delivery contract for [08 §2](../08-maintenance.md#2-explicit-actions--2026-12-13).
Use [05d](05d-parquet-emission.md) unchanged and the authority checks in
[08 inventory](08-file-inventory.md) plus explicit write authority.

```
standalone SQL -> owner + private mapping + write check -> relation fence
                                                             |
  replay <--- same operation on direct child <--- resolve main + source
                                                             |
                metadata plan <---- eligible files in manifest order
                                                             |
       exact count, drop spools <---- shared reader -> shared encoder
                                                             |
      advance staged base <--- verify child <--- replace CAS + new objects
```

Require a positive explicit source snapshot. Select Parquet data files at
or below max_input_file_bytes (default one quarter of target). Both
min_input_files (default three) and aggregate min_input_bytes (default
zero) are inclusive. Refuse unsupported layouts, including partitioned
or delete-bearing snapshots, certified transport ancestry and incomplete
field identity. Require the complete writer schema. A metadata plan uses
input bytes as a proxy and ceiling division for file count. Only an exact
dry run decodes the selected files and counts closed private spools.
Neither planning mode issues remote writes. A below-threshold set is a
no-op. A rewrite that would not reduce file count must never move main.

Serialize local writers with a nonwaiting relation lock, plus the publisher
lock on staged tables. Recheck the local cut, pending writes and base under
the fence. Remote readers keep their existing snapshot. Require main,
UUID, schema and default spec in one replace commit. Never rebase an old
selection. A concurrent change raises 40001. A failed commit can leave
unreferenced provisional objects. Keep cleanup disabled until the reader
holds and retention requirements of 08 §3 are implemented.

Bind the operation to table UUID, source snapshot and manifest list,
resolved geometry and all selection thresholds. Exclude dry-run flags.
Use a distinct summary key so repair can never impersonate a publication.
After an ambiguous result, retry with the identical inputs. Recognize only
the exact operation on the direct child at main. Verify it before updating
the local staged base. A newer descendant requires operator reconciliation.
A remote commit and local pointer update do not share a transaction.

## SQL and packaging

Fork 1.45 and stock 1.3-fdw add a security-invoker function with PUBLIC
execution revoked. Grant execution to the operator who owns the attachment.
Require a dedicated mapping, server usage, SELECT, INSERT, UPDATE and DELETE
on the relation. Refuse row-level security, unsupported generated or dropped
columns and read-only foreign tables. Require a standalone SELECT with
simple arguments. VACUUM continues to leave managed data unchanged and now
points to inventory and the dry run.

```sql
SELECT * FROM lakehouse.data_files('sales.orders');
SELECT * FROM lakehouse.rewrite_data_files(
  'sales.orders', snapshot_id => 123456789, exact => true);
SELECT * FROM lakehouse.rewrite_data_files(
  'sales.orders', snapshot_id => 123456789, dry_run => false);
```

Use the snapshot ID returned by inventory in both calls. A plan returns
operation_id, source_snapshot, nullable new_snapshot, files_in, bytes_in,
files_out, bytes_out, output_is_estimate and status. An exact dry run
counts local spool lengths. Only execution can create provisional objects.
A busy local writer or publisher yields 55P03. A pending staged segment
yields 55000. A changed main yields 40001. A commit whose outcome cannot
be verified yields 40003. Keep the old pin, settings and operation ID for
reconciliation. Permissions and owner mappings are checked again on replay.

## Repeated replacement · 2026-12-13

Follow the [Iceberg manifest rules](https://iceberg.apache.org/spec/#manifest-schema).
When rewriting a touched data manifest, discard historical DELETED entries.
Preserve the original data and file sequences of live inputs, resolving
inheritance before changing their status. Record the replacement snapshot
as the deleting snapshot of each newly removed file. Its new manifest has
the replacement sequence, the minimum surviving sequence (or the new
sequence if empty), and only its own row and file totals. Leave untouched
manifests and all prior snapshots in place. These rules also govern managed
copy-on-write through the shared snapshot writer.

### Repair admission and native binary values · 2026-12-13

Refuse the whole operation, including both planning modes, when the
source depends on a [legacy cross-manifest mask](08-file-inventory.md#historical-file-ordinals--2026-12-13).
Losing that entry would change visible rows. Supported replacement
uses the [shared manifest writer](05d-parquet-emission.md#manifest-replacement-and-repeated-cow--2026-12-13).
Read binary fields directly as bytes. The SQL reader's bytea text
representation is inappropriate for the typed writer. Preserve empty
values, embedded zeroes and NULL as distinct inputs.

### Resolution order and replay · 2026-12-13

Validate snapshot identity at open, on the refreshed planning view,
on the commit base and on the view used to verify a receipt. Follow
[05d](05d-parquet-emission.md#snapshot-and-capture-identity--2026-12-13)
before selecting any snapshot by ID. If the refreshed view contains
duplicate IDs, refuse planning or replay with 40001. After a possible
commit, inability to verify the resulting snapshot is 40003.

Resolve target_size before validating the fallback target or clamping
the row group. The explicit target overrides the relation setting,
then the Iceberg target and finally the writer default. Preserve all
other policy fields. Derive operation identity from the effective
policy. Across calls, a change only to an overridden target leaves
replay valid. Within an execution keep the full metadata change check
at commit.

### Proving the replacement before advancing the cut · 2026-12-13

A direct child and matching operation ID identify a candidate. Verify
the actual live file set from its manifests before accepting it. Repeat
source selection on replay. Require every unselected path to survive
with its byte and record counts unchanged, every selected path to be
absent and at least one but fewer new files than selected inputs.
Reject duplicate paths, delete work and legacy masks as on the source.

The committing writer records the SHA-256 of the new file descriptors
as `pgdatalake.rewrite-outputs-sha256`. Hash compact UTF-8 JSON mapping
each output path to its record count and byte count in a two-element
array, with keys sorted by path. Verify that digest against the new
live paths and against the original uploads when the session still has
them. Reconcile all six input and output totals with the snapshot
summary and require equal row totals. A changed child or digest during
a replay invalidates that replay. Do not move the managed base until
every check passes.

This costs a manifest walk of the child and memory proportional to
the file descriptors. It assumes immutable Iceberg objects. It checks
file identity and counts without rereading every output row. The SQL
and PyArrow fixtures verify content separately. The descriptor digest
does not authenticate the catalog.

### Physical input fields · 2026-12-13

Use the existing evolved-schema Parquet reader for every selected file
in exact planning and execution. Bind the complete current Iceberg
schema by root field ID at footer open, even for a zero-row input.
Apply the reader's physical type checks. Ignore embedded Arrow schema
hints. A present physical ID is authoritative even when a hint omits
it. A missing or duplicate required identity blocks replacement before
commit. Treat every output column as required for identity matching,
even if its values may be NULL. Do not synthesize absent columns in
this version of repair. A metadata-only plan does not prove that the
selected files can be encoded.

### Main retention and invalid IDs · 2026-12-13

Every update that moves main uses the shared ref constructor. Forward
the fresh branch's minimum retained snapshot count and maximum snapshot
age, including policy-only changes seen at commit preparation. An
assertion on the main snapshot cannot exclude a later policy-only edit
that races the POST. Coordinate independent policy administration with
writers if the catalog does not serialize these edits.

Require unique positive signed 32-bit current column IDs during repair
planning. Exact plans and execution require a positive ID on every
physical root, including unprojected columns. A zero ID can force the
ordinary reader into name resolution and change which historical value
the same SQL column returns. Refuse the ambiguous input.

### Reader view and branch completion · 2026-12-13

For replacement compare the catalog's inline metadata, if present,
with the metadata object used by regular scans. Compare typed snapshot
records by ID, independent of history enumeration order. Reject duplicate
IDs. On a disagreement after POST, report 40003 before advancing the
managed pointer. Reconcile only against the original source and options.
A query cancel pending at the end of the verified replacement also
raises 40003 with the same advice. A later local transaction failure,
including a subsequent interrupt, can still require reconciliation.
There is no atomic transaction across PostgreSQL and the catalog.

Carry the current Iceberg required flags into the shared Parquet
encoder on each group and rollover. Preserve optional fields as nullable.
For a retained manifest in a replacement, derive v2 counts from original
entry statuses before rewriting any tombstones. Unknown v1 counts
cannot be represented as zero in a v2 list. Reject overflow.

### Sequence and decode checks · 2026-12-13 UTC

At preparation and the final metadata refresh, reject a missing sequence
ceiling, sequences outside it and duplicate positive snapshot sequences.
Upgraded v1 snapshots may share zero. A replacement child must advance
its parent and match the current schema. Every newly added file must
belong to the child and have its file and data sequence. A concurrent
branch can consume other sequences, so adjacent numbers are unnecessary.

Before decoding a selected input, compare the normal Arrow interpretation
with the physical Parquet field types from the same footer. Reject
conflicting type hints in exact planning and execution. This prevents a
rewrite from silently changing values seen by the ordinary scan.

### Final catalog view and manifest order · 2026-12-13 UTC

Use the same catalog load for the final assertion and its immutable
metadata object check. If the inline and stored views disagree, return
40001 before submitting the replacement. Provisional files can already
exist at this point.

During replacement planning and child verification, validate every
manifest against its snapshot, including untouched manifests and
tombstones. Require nonnegative data sequence ≤ file sequence ≤ manifest
sequence ≤ snapshot sequence and a manifest minimum in range. For ADDED,
use the adding manifest's file sequence because legacy files can store
an ordinal there. For v1, omitted sequences inherit zero. Keep ordinary
and bound scan behavior unchanged.

### Immutable definitions · 2026-12-13 UTC

Retain the typed metadata used for preparation until the outcome is
known. Compare the full typed base on the final catalog load before
POST, including the source record, schema and partition definitions.
Refuse even a metadata-only concurrent change and replan explicitly.
Use the same replacement manifest checks for the final live-file check.
Bind the operation ID to the whole source record, current schema and
default spec. A child cannot authorize replay against redefined IDs.

Accept the reader's known Arrow equivalents in the footer comparison.
UTF-8 and binary can use large offsets. Zoned timestamps may use another
display zone at the same time unit. A timezone cannot appear or disappear,
and a timestamp hint cannot reinterpret an integer.

### Replay evidence · 2026-12-13 UTC

A replacement records `pgdatalake.rewrite-manifest-list-sha256` in its
snapshot summary. Reuse the digest computed over the exact Avro list
bytes sent to storage. Check it in the existing replacement manifest
walk before trusting file descriptors. This binds manifest identities
and their sequence, content, counts and partition summaries without
another object request. The contract assumes immutable underlying files
and manifests. A summary digest cannot authenticate a catalog.

Reject duplicate schema and spec IDs. During replay require the full
typed child metadata to remain equal between selection and final lookup.
A rewritten child using the same ID cannot authorize a local pointer
change. An unrelated concurrent metadata change can also abort this
attempt. Reload explicitly before reconciling again.

### Manifest content and Parquet interoperability · 2026-12-13 UTC

Before selecting or verifying replacement files, require data manifests
and data entries throughout. V1 may omit the manifest content. Reject
a delete designation or unknown content even when every entry looks like
data. Preserve UUID typing and emit the table headers required by
[the shared writer](05d-parquet-emission.md#interoperable-v2-files--2026-12-13-utc).

### Replacement input agreement · 2026-12-13 UTC

Check the list, Avro container and each data file independently before
planning, encoding, executing or reconciling. Declared v2 inputs require
integer data content in the list and file schema and a data header in
the manifest. Any stated partition spec must be empty and its ID must
match the list. Retain v1 and headerless legacy inputs where the omitted
fields have data-only defaults. A conflicting declaration always wins
over a default and stops repair. A live sequence cannot precede the
manifest minimum. An added entry belongs to the adding snapshot.
Keep ordinary and bound scan compatibility unchanged.

### Inheritance from retained snapshots · 2026-12-13 UTC

Require both manifest sequence numbers in a declared v2 list. Check
the manifest sequence against the adding snapshot when that snapshot
is retained, before inheriting either sequence into an entry. Expiry
can remove that witness. Continue checking list and entry bounds then,
without requiring historical snapshots to be reloaded. A v1 manifest
in an upgraded table can carry sequence zero.

### Schema identity and v1 upgrades · 2026-12-13 UTC

Preserve identifier field IDs and column write defaults in schema
comparison, operation identity and the headers of added and rewritten
manifests. An identifier or default change after an uncertain commit
requires reconciliation. An explicit v1 manifest carries sequence zero
even when a v2 snapshot references it. Refuse positive list sequences
for that manifest before materializing inherited values.
