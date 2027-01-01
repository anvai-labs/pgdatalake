# 09 — Security: Credentials, Cloud Auth, RBAC

[Parquet metadata access](modules/21b-parquet-metadata.md#who-can-use-what)
includes column statistics, indexes and filters. A shared storage identity
cannot grant SQL rights to another role or reveal hidden fields.

## 1. Golden rule: no secrets in SQL text or system catalogs

Credentials enter the server only through:
1. **environment variables** of the postmaster/backend (`AWS_*`, `AZURE_*`,
   `GOOGLE_*` or custom, referenced as `env:NAME`),
2. **credential files** with 0600 perms, referenced as `file:/path#key`,
3. **cloud identity** (IMDS / workload identity / Managed Identity) — nothing
   stored at all,
4. `~/.aws`, ADC, Entra SDK chains (equivalent to 3),
5. psql-session-supplied vault secrets via `lakehouse.set_credential('prod',
   token => …)` (session-local, never persisted, SUPERUSER/role-with-grant only).

Catalog options store **references** (`credential_ref => 'env:ICEBERG_PROD'`).
`pg_lakehouse_catalog` and `\d+` output redact anything matching
`(?i)(secret|token|password|key|credential)` in options JSONB — defense in depth.

## 2. Per-cloud credential chains (resolution order)

**AWS (S3, Glue, REST-with-SigV4, S3 Tables):**
env (AWS_ACCESS_KEY_ID/SECRET/SESSION_TOKEN) → shared config/credentials profile
(`lakehouse.aws_profile`) → container/IRSA web-identity → IMDSv2 (token-based,
hop limit respected). STS AssumeRole per catalog option `aws_role_arn` (and
`aws_role_session_name`). Region resolved: option > profile > env > IMDS.

**Azure (ADLS Gen2, Entra-secured REST catalogs):**
Entra SDK chain — client secret/cert from env (`AZURE_CLIENT_SECRET`+TENANT+CLIENT)
→ Managed Identity (system/user-assigned, `azure_msi_client_id` option) → Azure
CLI cred file (dev) → workload identity federation (AKS). Storage-scoped tokens
are requested per-scope (`https://storage.azure.com/.default`); catalog tokens
per `account_url`.

**GCS (GCS, GCP-secured REST):**
service-account key file (`GOOGLE_APPLICATION_CREDENTIALS` or
`gcs_credential_ref`) → VM metadata server → gcloud ADC → impersonated service
account (`target_service_account` option) for least-privilege delegation.

**MinIO / on-prem:** static access/secret from env/file only. Anonymous access
supported (`lakehouse.s3.anonymous = on`) for open dev buckets.

## 3. Catalog auth

| Catalog | Mechanism |
|---|---|
| REST generic | OAuth2 client-credentials (client_id/client_secret refs), bearer token ref, or none |
| REST + AWS | SigV4 request signing (SigV4a supported for S3 Tables multi-region) |
| REST + Polaris | OAuth2 + principal-credential; principal-tag propagation option |
| REST + Unity | OAuth2 M2M (Entra/Databricks token endpoint) |
| Glue | SigV4, optionally Lake Formation credentials-vending (`getTransientCredentials`) — v2 |

Token refresh: proactive at 80% TTL, single-flight per backend, retry on 401 once
then ERROR. Tokens live only in backend-local memory (never in shared memory).

## 4. Postgres-side RBAC

- `CREATE FOREIGN TABLE ... SERVER prod` requires `USAGE` on the foreign server
  (standard PG); iceberg catalogs are exposed as FDW servers internally, so the
  same grant model applies — `lakehouse.create_catalog` grants `USAGE` to `PUBLIC`
  only if `lakehouse.public_catalog_usage = on` (default off).
- Managed tables: full PG GRANT model (`SELECT/INSERT/UPDATE/DELETE/TRUNCATE`)
  enforced by the AM hooks; `TRUNCATE` = fast append-only overwrite commit
  (`OverwriteFiles` on all files) — not a metadata delete.
  `count(*)` costs a grantee nothing on the extension's schema: the COUNT
  rewrite resolves its function from the catalog, not through the parser's
  schema-`USAGE` check (module 03, 2026-12-07).
- Row/column security on external tables: v1 OFF (`CREATE FOREIGN TABLE … RLS`
  → warning "evaluated in Postgres after fetch — do not rely for data
  exfiltration protection across tenants"). Column grants work (projection
  respects ACLs).
- PostgreSQL evaluates row policies in the executor. For capture-bound
  managed reads with row security, the [03c contract](modules/03c-managed-rls.md)
  requires explicit eligibility and defaults to refusal. No file or ledger count
  may answer a protected query.
- Superuser-only operations: catalog create/drop, credential resolution changes,
  maintenance force flags.

## 5. Threat notes

- Server-side request forgery: catalog endpoints and storage endpoints validated
  against `lakehouse.allowed_hosts` (default: no restriction for superuser-set
  catalogs; restrict for non-superuser catalog creation).
- Redirect handling: HTTP clients pinned to https (except explicit http endpoints
  for MinIO dev); no cross-host redirects.
- Audit: all catalog create/drop/rename and all maintenance actions write to the
  Postgres log with `LOG` + `pg_audit`-compatible structure when the extension is
  present.
- Immutability abuse: impossible to write into a table whose catalog ref moved —
  AssertRefSnapshotId on every commit prevents "lost update by stale plan".

## Managed-table credentials (2026-11-20, GPT-6 review finding)

AM options live in pg_class.reloptions and are exposed by pg_dump,
schema dumps, and plain catalog reads. Therefore:

- WITH-options on managed tables MUST NOT carry credential values
  (token, s3_access_key, s3_secret_key). The parser rejects them with
  a pointing hint (implemented, slice 28-prep).
- Interim state: RESOLVED for the managed side (13-review #6): the
  attach row carries identity + server oid only; credentials resolve
  from USER MAPPINGS on the referenced server (postgres_fdw pattern).
- Effective identity (2026-12-04, spec 22 follow-up Slice 1): managed
  reads resolve that USER MAPPING as the role **core checked** for the
  relation — recorded per RTE by an `ExecutorStart` hook
  (`managed_identity.c`) from `RTEPermissionInfo.checkAsUser`, exactly as
  `ExecCheckPermissions` resolved it. Inside a definer's-rights view that is
  the view owner (postgres_fdw semantics); `security_invoker` views and
  direct scans use the session user. The same role drives the bound-path
  `admit_managed_read(regclass, regrole)` reader argument and the managed
  `COUNT(*)` ACL check. The staged delta ledger is internal table state and
  is read as the LEDGER table's owner (the extension owner, not the user
  table's owner) under a local user switch with restricted operations, so
  a grantee without privileges on the `lakehouse` schema can still select
  through a view. Every query of a scan, a write or the publisher that runs as the
  owner of an internal table goes through one switch
  (`lakehouse_enter_owner`), which also fixes `search_path` to
  `pg_catalog, pg_temp`, as core does for maintenance commands. The scan
  statistics and the telemetry have a switch of their own that does the same.
  The publisher worker and a publish by hand fix the path too, and a query
  in the C code that runs as its caller names `pg_catalog` itself.
  Every function of the extension whose SQL or PL/pgSQL body is read when it
  runs has a fixed `search_path` that starts with `pg_catalog` and ends in
  `pg_temp` (extension 0.9). The procedure `authorize_publication_send` sets it
  in its body. `version.sql` checks them all.
  Both faces now resolve identity identically. In a
  parallel scan (spec 22 follow-up Slice 2) the leader's exported plan
  deliberately carries no object-store credentials — it lives in shared
  memory — so a worker resolves the checked role's `USER MAPPING` itself
  (the managed face re-reads the attach row under a copied snapshot; the FDW
  face runs `ExtractOptions` with `checkAsUser`) and reads only the tasks
  the leader planned.
- Tracked as the doc 09 workstream; blocks M2's production-readiness
  claim, not the M2 gate itself (fixture credentials are fake per
  RULES §6).

## FDW option authority (2026-11-20, 13-review blocker #6)

Each option has exactly one legal home, enforced at DDL by
`lakehouse.lakehouse_fdw_validator` (shipped wired onto the canonical
`lakehouse_fdw` wrapper) and enforced AGAIN on use by `ExtractOptions`,
so legacy pre-validator definitions error instead of silently using
credentials that were never mapped:

| Home | Options | Rationale |
|---|---|---|
| SERVER | `endpoint`, `warehouse`, `s3_endpoint`, `catalog_signing_region`, `catalog_signing_service` | transport identity; dumpable by design, contains no secrets |
| USER MAPPING | `token`, `s3_access_key`, `s3_secret_key`, `catalog_access_key`, `catalog_secret_key`, `catalog_session_token` | per-user, ACL-controlled, one place to rotate |
| FOREIGN TABLE | `table`, `snapshot_id` | relation identity + time-travel pin |

- A table-level `s3_endpoint` is rejected: a storage destination the
  server's credentials were not scoped to (credential/destination
  repurposing).
- Foreign tables resolve credentials from the user mapping of the
  **invoking user** (postgres_fdw precedent). View semantics: a view
  reader scans under their OWN mapping — a view owner who wants
  delegated access maps their readers on the server; a missing mapping
  is a loud `user mapping not found` at plan time, never anonymous
  access.
- `lakehouse.scan_files` (caller-chosen endpoint + credentials =
  arbitrary-egress primitive) and `lakehouse.create_remote` (external
  DDL; ownership checked in C) are `REVOKE`d from PUBLIC; grant
  explicitly to operators only.
- The drop-gc event trigger must not interfere with unrelated DDL —
  the GC only touches rows for relations the drop actually removed;
  ordinary owners drop their own heap tables unaffected (regress:
  fdw_auth).

## Reader statement scope (2026-12-05, spec 23 §4)

With `lakehouse.reuse_scope = statement` the scans of one table inside one
SQL statement share what the first of them observed: the catalog's answer,
the metadata, and one object-store handle the provider already admitted for
that statement's credentials. The sharing is bound by a digest of the catalog
endpoint, warehouse and bearer token, the storage endpoint, region, access
key and secret, and the `namespace.table`. Only the digest is kept. Two scans
share only if they present the same catalog token and the same storage
credentials; to the catalog and the store that is one principal, whichever
PostgreSQL logins present it. A client whose token comes from a token provider
shares nothing. The provider still decides every first read of a key or range
(spec 21 I1, spec 23 R1), except for stored metadata as amended on
2026-12-24 and data files as amended on 2026-12-27 (next section). With the manifest-length open off every file open
sends its length probe; with `lakehouse.skip_file_head = on` (2026-12-05,
spec 23 §5) the probe is gone and the handle's first read is the footer's
tail range, which still reaches the provider under the same credentials and
carries its decision. A scan trusts only a length the catalog's manifest
declares and the store's response confirms; a differing length is an error,
no HEAD follows it, and the mismatched file has cost at most two footer
reads (spec 23 §5).
The reuse setting is on by default since 2026-12-06 (spec 23 §9); with it
off a statement keeps, for each table it has read, the metadata pointer and the
storage options, which include the secret key, to its end or, for a cursor, to
its CLOSE (spec 23 §4). They serve the same catalog token and storage
credentials only. Nothing else is shared.

The scope serves only its statement, and only while that statement runs: it
ends with the statement, including one that failed inside a savepoint, so no
observation reaches a later statement or another transaction, nor anything
that runs between the fetches of a cursor. A scan opened outside the executor
(ANALYZE, a planner estimate, the truncate proof) shares nothing it did not
read. `lakehouse.request_stats()` exposes `read_scopes`, the live scopes whose
statement is not running, so a scope that outlived its statement is visible:
between statements it is the number of cursors the transaction holds open, and
nothing more.

## The metadata store (2026-12-06, spec 23 §6)

With `lakehouse.reuse_metadata = validate` a per-backend store keeps the
bytes of metadata objects (`metadata.json`, manifest lists, manifests) with
the ETag the provider served them with, so that a later statement can ask
the provider, for one byte, whether they are still the object's. An entry
belongs to one principal: the storage authority of the handle that fetched
it, a SHA-256 digest of the endpoint, region, access key and secret, its
bucket and its key, as the statement scope's handle key is. No credential
is kept. Nothing is shared across credentials, endpoints or buckets; a
bound read's handles have no entry in it, and the managed cut's
authorization flow is not changed. Stored bytes are never served without the
provider's 304 on a one-byte conditional GET signed by the same credentials
(amended below):
the provider decides every handle's first read of a stored object as it
decided every read before (spec 21 I1). A 401 or 403 on that probe fails the
statement and drops the entry; a 404 does the same as not-found; an answer
that is not a validator's never serves stored bytes. With the setting off
(default) nothing crosses a statement.

*(Amended 2026-12-24.)* On PostgreSQL 19 and in the fork a recent answer of
the provider for `metadata.json` or a manifest stands for a new one within
`lakehouse.metadata_validation_ttl_sec` (300 seconds by default, ten minutes at most
in effect), for the same credentials and for plain `SELECT`s only
([spec 23 §6](23-reader-reuse.md#checks-that-count-for-a-while--2026-12-24)).
Each handle still asks about the snapshot's manifest list and every data
file, so a revoked grant is refused in the next statement. The exception is
a table without a snapshot, which has no list: it reads as empty until the
age has passed. A policy that
refuses only `metadata.json` or single manifests is seen for those once the
age has passed. Any role may set the age for itself: it is a cost setting,
not an access control.

*(Amended 2026-12-27.)* "Each handle still asks about … every data file" holds
unless a superuser sets `lakehouse.parquet_validation_ttl_sec` (0 by default, 600
seconds at most). Then a check of a data file by any process of the server
stands for a new one, for the same database, role mapping and credentials and
for plain `SELECT`s only. A policy that refuses data files but not the
manifest list is then seen once the age has passed. It is often seen sooner, when
a scan that reads through the instance cache meets the refusal of a data file,
but only the age is a bound to rely on. This one is an access decision, so an
ordinary role cannot make it
([spec 23 §6](23-reader-reuse.md#checks-of-data-files-that-count-for-a-while--2026-12-27)).

## Superseded · 2026-12-29

The original managed-table description said the access method applied
row security before returning slots. That was too broad for capture-bound
scans and placed policy evaluation in the wrong layer. Module 03c limits
the proposed path to core executor enforcement.
