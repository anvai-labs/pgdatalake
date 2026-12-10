# 03 — Iceberg Catalog Integrations

The tier table below describes protocol design goals. Advertised operations require a [profile receipt](modules/09-cloud-profiles.md). For ambiguous commit outcomes use the [single-send recovery contract](modules/04a-publisher-recovery.md).

For discovered provider-native tables and indexes, use the proposed [source precedence and table-definition contract](modules/01a-catalog-contract.md#portable-table-definition-and-source-of-truth). For a published Iceberg table, its enrolled
catalog is the source of truth for table existence, schema, and current
snapshot. Postgres keeps only a **cache** of it (relcache entry per attached
table), never authoritative metadata, with one exception: managed tables carry a
`pg_lakehouse_table` row so a dropped/renamed Postgres table can be reconciled
against the remote catalog at next refresh.

## 1. Delivery order

| Track | First capability | Release dependency |
|---|---|---|
| Reference Iceberg REST | Read-only FDW on Lakekeeper. Pin the catalog, storage and independent engine used in the fixture. | Complete the self-hosted read pilot and keep the Lakekeeper publication and recovery test separate. |
| Additional REST profiles | Begin with Apache Polaris on the same object-store fixture. Use one profile each for Nessie REST, Unity Catalog OSS and managed provider services. | The same read oracle plus each provider's route, authorization, credential and table-class controls. |
| Hive Metastore and Hadoop | Read-only migration and reconciliation for an already-published Iceberg table. | Use a supported Iceberg REST bridge or explicitly migrate the table using Iceberg tooling. Direct legacy clients require a separate demand and authorization gate. |
| Additional protocols | Demand-driven follow-up, including native Nessie APIs and JDBC. | Identify a concrete operation that the REST or migration path cannot serve. |

The [catalog profile roadmap](modules/09-cloud-profiles.md#catalog-expansion-after-lakekeeper) assigns ownership, distinct profiles and promotion tests. The [Iceberg REST specification](https://iceberg.apache.org/rest-catalog-spec/) is the protocol baseline.

## 2. REST catalog operation contracts

For each supported operation, follow the Iceberg REST OpenAPI wire contract and
qualify the operation against the enrolled provider.

- Where the profile uses `GET /v1/config`, allowlist the returned configuration fields.
  Keep the operator-enrolled authority, expected UUID, permitted ref and storage roots
  authoritative. The bound Lakekeeper pilot uses a preconfigured route and storage
  settings. A profile that vends credentials needs an explicit trust and expiry contract.
  Config discovery can retry once on a refused, reset, aborted or unreachable connection
  during setup. Both attempts use the same 30-second HTTP budget, route and bearer.
  HTTP responses, TLS verification failures, timeouts and body errors follow their
  normal failure path. Table and publication requests have their own retry rules.
- For OAuth2, enroll the provider's token endpoint and audience separately from
  the catalog route. Scope refresh to the original principal and deadline. Treat
  the deprecated catalog `/v1/oauth/tokens` route as provider-specific
  compatibility. Qualify bearer tokens, SigV4 (AWS) and Entra tokens (Azure) in
  their respective profiles.
- Namespace ops: `listNamespaces`, `createNamespace` (map to Postgres schemas on
  managed side: one Iceberg namespace = one schema, enforced 1:1 at attach time).
- Table ops: `loadTable` (returns `metadata_location` + config), `createTable`,
  `renameTable`, `dropTable` (with purge semantics flag), `reportMetrics`.
- **Commit**: bind each enabled `commitTable` operation to the requirements that
  fence its assumptions, such as `assert-table-uuid`, `assert-ref-snapshot-id`
  and `assert-current-schema-id` when an operation requires a schema fence. Wire contract
  (verified against pyiceberg 0.12, the interop oracle): requirements
  discriminate on `"type"` (`assert-table-uuid`, `assert-ref-snapshot-id` with
  `snapshot-id` ALWAYS present — null means "ref must not exist"), updates
  discriminate on `"action"` (`add-snapshot`, `set-snapshot-ref` with
  `ref-name`/`type`/`snapshot-id`). A typed definitive rejection permits a compatible replan under the attempt policy. An HTTP status alone cannot establish absence of an effect.
- **Multi-table atomic commit**: `POST /v1/{prefix}/transactions/commit`
  (`CommitTransactionRequest`) is a future capability requiring a separate
  atomicity gate. Sequential publication can expose intermediate states across
  tables. Each table's receipt covers that table's publication only.
- View endpoints, `registerTable`, plan-table endpoints: v2.

Treat route selection, required headers, credential mode and operation
support as explicit profile capabilities. Keep the same pinned reader and
commit/recovery contracts across compatible profiles. Add provider-specific code
only where its authentication, routing or protocol semantics require it.

## 3. Namespace ↔ Postgres mapping

- Iceberg REST identifiers carry namespace components. Glue places a single namespace below a possibly nested catalog. Unity's three-part name is catalog, schema and table. PostgreSQL exposes schema and table. [Glue namespace routing](https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html)
- Rule: **the last namespace level maps to the Postgres schema**; higher levels are
  folded into the catalog's `namespace_prefix` option
  (`namespace_prefix 'analytics'` → always within that namespace).
- Case policy: Iceberg identifiers are case-sensitive; Postgres folds unquoted to
  lower. CREATE/attach always quotes; `IMPORT FOREIGN SCHEMA` emits quoted
  identifiers, and name collisions resolved with `_N` suffix + NOTICE.

## 4. Caching & invalidation

- Per-table metadata cache keyed by `(catalog_oid, table_identity, branch)`;
  entries hold `TableMetadata` (parsed), manifest-list handle, and a `loaded_at`.
- TTL: `lakehouse.metadata_ttl` (default 10s) **plus** proactive invalidation for
  managed tables (we know when we commit). External tables are eventually-consistent
  by design: an out-of-date snapshot read by Postgres is a documented consequence,
  mitigated by `AssertRefSnapshotId` on write attempts (we never write on a stale
  read snapshot — we re-plan instead).
- Memory: metadata cache is bounded by `lakehouse.metadata_cache_mb` (default 256MB,
  shared via DSA), LRU eviction. Manifests are streamed, not retained, except
  during planning.

## 5. Failure semantics

| Failure | Behavior |
|---|---|
| Catalog unreachable at plan time | ERROR (fail fast); retryable at executor via `lakehouse.commit_retries` only for commits |
| Catalog unreachable at commit time | Ambiguous direct completion returns `40003`. A staged send with unknown disposition stays lookup-only; retain the intent and its objects |
| Remote table deleted under us | `loadTable` 404 → rel marked invalid; SELECT errors `iceberg_table_dropped`, DDL hint to re-attach |
| Schema drift by another engine | On next metadata load: if schema is *compatible* (additive), transparently adapted; if incompatible (type narrowed / column dropped that we use) → ERROR with diff printout |

## Superseded

2026-12-10. Section 3 previously described Glue as supporting multiple Iceberg namespace levels. AWS defines the nesting at the catalog level. Preserve both component sequences when mapping a discovered table into PostgreSQL. [AWS Glue route mapping](https://docs.aws.amazon.com/glue/latest/dg/connect-glu-iceberg-rest.html)
