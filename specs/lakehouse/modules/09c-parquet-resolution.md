# Resolving a named Parquet dataset

**2026-12-21 · Proposed [Parquet fetch planning](02h-parquet-fetch-planning.md).**
Pass admitted membership into the same physical selector as table-backed data.

**Design and qualification gates · 2026-12-21.** A catalog can name
a plain Parquet dataset. Treat name resolution, permission to read,
membership and decoding as four separate decisions. Reuse
[01a discovery](01a-catalog-contract.md), [06e format boundaries](06e-lake-io-transition.md)
and [02f physical readers](02f-file-reader-dispatch.md). No new provider
support or performance result is claimed here.

```text
host grant + selector                            already pinned input
          |                                               |
  resolve name once per binding                           |
          |                                               |
  declared representation                                 |
   +------+---------------------+                         |
   |                            |                         |
   Iceberg or Delta             plain Parquet             |
   table visibility             verify dataset identity <--+
   snapshot or log              pin complete membership
   deletes and mappings         select eligible partitions
   |                            |
   +----------------------------+
          |
  authorize each object -> physical Parquet reader -> Arrow
```

A file suffix determines neither ownership nor visible rows. Never reach the
plain route by catching an Iceberg or Delta error. A view, foreign object,
unknown representation, ambiguous ownership, unsupported masking or
incomplete policy context requires provider execution or refusal before
data access. A logical export consumes visible batches and publishes a
distinct generation. Do not reuse the table's physical file list as an
export. [Iceberg snapshot and delete semantics](https://iceberg.apache.org/spec/)

## What each call buys

| Entry point | Required evidence | Work to avoid |
|---|---|---|
| Host already holds an authenticated immutable inventory | Live grant, storage authority, generation, schema, ordered unique keys and content pins | No name lookup, table protocol, directory listing or per-file size probe |
| Host holds a trusted generation and manifest pin | Validate one bounded manifest against that pin, derive member keys within the enrolled root | No discovery request, Iceberg metadata, manifest list, delete planning or LIST |
| Named external Parquet | Resolve declared representation, stable identity or enrollment generation, storage scope, schema and authorized membership source | No name lookup per file, worker, alias or batch |
| Partitioned external Parquet | Prove complete partition coverage and bind partition values including nulls and their types. Apply only proven exclusions and retain residual filters | No enumeration of excluded partitions. Never invent a physical column for a partition value |
| Unversioned mutable directory | A listing can change between pages. Require a publisher inventory or a verifiably sealed generation with a complete membership and content proof | Refuse snapshot claims from directory names, modification time, TTL or LIST alone |

A provider location alone cannot supply membership. The first named
profile requires a registered external table over an exact generation.
Its fresh binding supplies the manifest pin directly or authorizes a
trusted mapping from table identity and revision to that pin. Keep control
files out of a generic table's scanned data prefix. A separate listing
profile needs its own consistency proof, page limits and admission tests.
Do not register a prefix containing several generations as a single table.

**Glue.** Resolve the enrolled account, region, database and table with
[GetTable](https://docs.aws.amazon.com/glue/latest/webapi/API_GetTable.html).
Check the [storage descriptor](https://docs.aws.amazon.com/glue/latest/webapi/API_StorageDescriptor.html),
table type, parameters, partition keys and policy obligations together.
An Iceberg marker overrides a physical Parquet encoding. Where partition
metadata is authoritative use safe expressions and consume all
[GetPartitions](https://docs.aws.amazon.com/glue/latest/webapi/API_GetPartitions.html)
pages for the selected partitions. Check each location against the grant.
Partition metadata still needs member pins. Reject unsupported resource
links, governed access and inconsistent definitions. Keep the existing
[Glue Iceberg adapter](../../../src/backend/access/lakehouse/core/pgdatalake-python/python/pgdatalake_embedded/glue.py)
strictly scoped to its enrolled representation.

**Unity Catalog.** Bind the installation, table ID, full name, table type,
explicit data source format, schema and allowed location. Require a
supported whole-table READ grant separately from the table definition.
Refresh credentials under the host's policy. Never turn a visible location
into permission. Qualify [Unity Catalog OSS](https://github.com/unitycatalog/unitycatalog/blob/main/api/all.yaml)
and [managed Tables](https://docs.databricks.com/api/workspace/tables/get)
separately, including [credential vending restrictions](https://docs.databricks.com/aws/en/external-access/credential-vending).
A Delta table with Parquet files still needs its log.

## Shared ownership and cost

* The caller owns the effective principal, grant checks, cancellation,
  schema contract, provider client and statement lifetime. Anvai Lake I/O
  owns representation dispatch, canonical inventory validation, request
  sharing, budgets and physical reads. A wrapper passes an admitted source.
  It must never add a second discovery pass beside the shared reader.
* Share one successful resolution within a statement for an identical
  installation, authority, principal and policy epoch, binding generation,
  table ID, representation, selector and schema contract. Before resolving
  an ID, coalesce only identical enrolled names and request scopes.
  Distinct partition selections must not reuse filtered membership as a
  complete inventory. Distribute immutable work and pins to workers.
  Reauthorize on access, including warm hits. Failure, cancellation and
  revocation cannot publish a cache entry or poison another waiter.
* Across statements re-resolve a mutable name unless the provider proves
  an unchanged authoritative revision and the host renews admission.
  Reuse only immutable proof-bound inventory under the
  [shared owner policy](23a-published-inventory.md). Its retention window
  is no freshness guarantee. Disabling reuse bypasses retained inventory.
  It never creates a catalog requirement for an independently pinned file.
  Do not add another TTL or a global cache of credentials.
* A complete admitted file can be fetched once and checked against its
  digest. For repeated broad scans compare a verified local fill against
  demand reads. For selective access, prefer bounded footer and column
  ranges only with a version binding valid for those ranges. A whole-file
  digest alone cannot verify a partial response. An immutable length
  removes a size HEAD, never a necessary version or permission check.
  Charge each concurrent fill, in-flight buffer, decoder and retained
  batch to its owner. Keep [range caching](../23-reader-reuse.md) distinct
  from membership. Iceberg may win when manifest statistics skip files.

## Tests before enabling a named profile

1. With a counting provider and a real Parquet fixture, prove the first
   two entry points work with catalog access forbidden. Count requests by
   class and bytes. A cold manifest plus N nonempty files needs one
   manifest read and N data reads for complete whole-object consumption
   without retries. Test zero files, projection, cancellation, wrong pin,
   replacement by a longer object with an identical prefix and denial
   after a warm read.
2. For each named profile force concurrent aliases and workers. Expect
   one successful definition lookup per distinct binding without retries.
   Count grant and credential calls separately. Change tenant, policy,
   generation and format. Refuse unknowns and verify a dropped and
   recreated name never inherits old bytes. Force expiry and disabled
   reuse. Preserve every provider-specific permission check.
3. Exercise paginated, overlapping and out-of-root partitions, including
   a change between pages. Refuse missing coverage or conflicting members.
   Force a transactional table through the same physical codec and
   verify delete-aware results against a logical Arrow oracle.
4. Separate conversion, cold fill, warm reuse and selective reads.
   Compare identical file layouts and grants before attributing any
   difference to the catalog. Report actual GET, HEAD, LIST, control
   requests, bytes, complete workload wall time, cost and result digests
   under [the evidence rules](../RULES.md). Preserve failures and
   nonidentical query results. A faster offline run cannot establish a
   remote advantage.
