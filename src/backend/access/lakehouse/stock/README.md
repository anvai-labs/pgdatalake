# Stock PostgreSQL FDW

This source-build preview targets Linux and an unmodified PostgreSQL 19, 18 (18.4 or later) or 17 (17.6 or later) installation with PGXS and server headers. PostgreSQL 18 omits the nested-loop guard, the join-count estimates and the table answers kept across statements, and checks stored table metadata in every statement (`lakehouse.metadata_validation_ttl_sec` saves no request there); PostgreSQL 17 also omits the CTE pivot, the CTE predicate pushdown, grouped membership and the distinct refresh; [module 06n](../../../../../specs/lakehouse/modules/06n-pg-compat.md) lists the differences. The package artifacts and the container quickstart below exist for each of the three majors; PostgreSQL 19 is the default. It registers the `lakehouse` extension (version `0.1-fdw`), the `lakehouse_fdw` wrapper and `lakehouse.version()`. It uses the same Iceberg reader as the fork. Use a separate PostgreSQL installation prefix for the managed distribution, which has its own `lakehouse.control` and extension upgrade graph.

**PostgreSQL 19 is the supported target.** PostgreSQL 17 (17.6 or later) and 18 (18.4 or later) are secondary: their packages are the reader alone, and they get fixes but no new features. "Reader" names the foreign data wrapper; on all three majors a foreign table that opts in with `writable 'true'` also takes `INSERT` and `COPY FROM`. Managed tables need PostgreSQL 19.

## Quickstart with containers

With Docker and its compose plugin on an amd64 machine, from the repository root:

```sh
docker compose -f src/backend/access/lakehouse/stock/docker/compose.yml up --build --wait
docker compose -f src/backend/access/lakehouse/stock/docker/compose.yml exec postgres psql -U postgres
```

The first command builds [the image](docker/Dockerfile) (the official `postgres:19` image plus this extension; the Rust build takes several minutes) and starts it beside a Lakekeeper REST catalog and a SeaweedFS S3-compatible store. It leaves one empty Iceberg table, `demo.events`, attached as the foreign table `events`:

```sql
INSERT INTO events SELECT g, now() FROM generate_series(1, 1000) g;
SELECT count(*), min(at) FROM events;
```

For PostgreSQL 18 or 17 in place of 19, export the values that select the major before the first command, and keep them exported for every later command on the stack:

```sh
major_env=$(sh scripts/stock_package.sh compose-env 17) && export $(echo "$major_env")
```

If the script fails, nothing is exported. `PG_IMAGE` is the official image of that major, pinned by digest in [`docker/pg-images`](docker/pg-images); `QUICKSTART_PGDATA_MOUNT` is where that image keeps its data; `STOCK_PG_MAJOR` tells the script's `smoke` and `collect` which major to expect. Each major omits what the first paragraph lists for it. A stack started on one major does not start on another over its kept volumes: remove it with `down --volumes` first.

Each transaction that inserts commits one Iceberg snapshot. PostgreSQL listens on `127.0.0.1:55432`; set `QUICKSTART_PGPORT` to use another port. If the port is taken, `up` fails at the `postgres` service: choose a free port and run `up` again with `--force-recreate`. The stack's network is `10.213.83.0/24`; if that range is in use on your network, export `QUICKSTART_SUBNET` with another one, and keep it exported with the same value for every later command on the stack: a command that sees another value replaces the network under the running containers. Every credential in that stack is a demo value: use it for a trial on one machine, never against a real store or catalog. `docker compose -f … down --volumes` removes it.

## Package artifacts

`scripts/stock_package.sh collect <new directory> <label>` writes what a release would carry for one major (`STOCK_PG_MAJOR`, 19 when unset; `<major>` below), and [the package workflow](../../../../../.github/workflows/stock-package.yml) builds and checks the same for 17, 18 and 19 on pull requests that touch the package or its sources:

| Artifact | Content |
|---|---|
| `anvai-lake-fdw-<label>-pg<major>-debian13-amd64.tar.gz` | The installed files (module, control file, SQL scripts, bitcode, the two notices files), as built against the PostgreSQL packages of the official image of that major on Debian 13; for 19 the name is `anvai-lake-fdw-<label>-pg19-debian13-amd64.tar.gz`, as before. The module needs that release's C library: it does not load on Debian 12. A tarball loads only on the major it names. Unpack with `tar -C / -xzf` on a Debian 13 PostgreSQL of that major from the PostgreSQL apt repository. |
| `anvai-lake-fdw-<label>-source.zip` | The committed sources this package builds from, the same for every major. |
| `SHA256SUMS` | Checksums of both. Each major has its own directory and its own `SHA256SUMS`. |

`scripts/stock_package.sh verify <directory>` unpacks the tarball over a plain `postgres` container of the major the tarball's name carries, that way, and creates the extension.

For a PostgreSQL 19 tarball `verify` then creates `lakehouse_managed` with `CASCADE` in a second database of that container, without preloading the library. It requires the installed version to be the `default_version` of the tarball's `lakehouse_managed.control`, the reader's extension to be there too, and the table access method `lakehouse` and at least one event trigger on `sql_drop` to belong to `lakehouse_managed`; and it requires the first database, which has the reader alone, to have no access method of that name and no event trigger. For 17 and 18 it requires that the tarball has no `lakehouse_managed` file and that the server offers no such extension. `collect` makes the same check of the files on the build stage: the control file and at least one script for 19, neither for 17 and 18. `verify` creates no managed table and publishes nothing; [`stock-managed-check.py`](../../../../../src/test/lakehouse/fixtures/stock-managed-check.py) does that, on a build from source.

The workflow keeps each major's directory and the two notices files with its run for seven days (the run artifact `stock-package-pg<major>`), and a second job downloads them on a clean runner, checks the tarball and the source archive against `SHA256SUMS`, compares the two notices files with the copies in the tarball and runs `verify`. A run artifact is not a release: it is readable only by a signed-in GitHub account, it expires, and on a pull request it carries no signature or build provenance.

### Build provenance

With `attest` set on a manual run, and on the push of a version tag
(see [Releases](#releases)), the workflow signs a provenance
attestation for each major's three files and verifies it. Both sets
of jobs require one of the two. Only the
`attest (pg<major>)` jobs hold signing permissions. The
`verify-attestations (pg<major>)` jobs can read attestations.
This guard prevents accidental signing on pull requests. Someone
with push access could change the workflow, so check the ref and
commit as well as the workflow identity.

On 2026-12-28 UTC the [signed run][run] on `lakehouse-dev` at
`b81ddad925bea7795b64a27240dfc3ff3ac35a82` passed signing and
verification for PostgreSQL 17, 18 and 19. That evidence covers
only the files from that build. The run published no release
or container image.

[run]: https://github.com/anvai-labs/pgdatalake/actions/runs/52191898656

To start one, with the GitHub CLI and the right to run workflows in this repository:

```sh
# builds, runs the quickstart and verifies the packages from a branch; signs nothing
gh workflow run stock-package.yml -R anvai-labs/pgdatalake --ref <branch>
# the same, and then signs and verifies an attestation for each major's files
gh workflow run stock-package.yml -R anvai-labs/pgdatalake --ref <branch> -f attest=true
```

Make the first of the two first: it shows that the workflow runs from that branch before anything is signed. The second writes a public record. Its entry in the transparency log, which names this repository, the workflow file, the ref and the commit, cannot be removed. The copy in the repository's attestation store can be deleted (the repository's Actions page, "Attestations", or the REST API), and a check with `--repo` then no longer finds it. Running all jobs of such a run again builds the files again and signs their new digests under the same names and commit.

What the attestation says: this workflow file, at the named commit and ref of this repository, on a GitHub-hosted runner, produced files with these SHA-256 digests. It is signed with a short-lived certificate issued to that run and kept in the repository's attestation store; because the repository is public the signature is also written to a public transparency log. To check a file, with the GitHub CLI signed in:

```sh
gh attestation verify anvai-lake-fdw-<label>-pg<major>-debian13-amd64.tar.gz \
    --repo anvai-labs/pgdatalake \
    --cert-identity https://github.com/anvai-labs/pgdatalake/.github/workflows/stock-package.yml@refs/heads/<branch> \
    --source-ref refs/heads/<branch> --source-digest <commit> \
    --deny-self-hosted-runners
```

`--repo` alone accepts an attestation signed by any workflow of the repository. `--cert-identity` requires the certificate to name exactly this workflow file at that ref (`--signer-workflow` with its documented value, which carries no ref, leaves the ref open, and before gh 2.102.0 also anything after the file name), and the other flags name the ref, the commit and a GitHub-hosted runner; the `verify-attestations` jobs use all of them, against the repository's store, for each of the three files. They then keep the tarball's attestation as a file (`gh attestation download`), verify the tarball from that file with the same flags (`--bundle`), and change one thing at a time against that call: another workflow file as the signer, another commit, another ref, and a copy of the tarball with one byte added. Each must be refused with the error text gh gives for that kind of refusal. For the signer and for the changed copy that is one text, which gh gives whenever a signed attestation does not meet the signer and the digest it was asked for; the commit and the ref have texts of their own. These four calls read the kept file, so what the store answers for a digest it does not know plays no part in them.

What it does not say:

- Nothing about the container image: no image is attested, including those pushed for `v0.1.0-rc.4`.
- Nothing about what is inside the files beyond their digests. There is no SBOM; the two notices files below are what the build collects.
- Not that the build is reproducible, and not that the sources were reviewed: it names the commit, and the job that signs downloads the files a previous job of the same run built.
- Not that a release exists. The files are still a run artifact that expires after seven days, so an attestation outlives the file it names until a release keeps the files.

No release of this package is published yet, and the images pushed for `v0.1.0-rc.4` are private. The module links its Rust dependencies statically. The build writes two notices files and installs them with the package's documentation (`pg_config --docdir`, under `extension/`), so the tarball and the image carry them; `collect` refuses a tarball without them ([RULES §9](../../../../../specs/lakehouse/RULES.md#9-smoke-test-ceremony-mandatory-at-every-release--milestone-checkpoint)):

- `lakehouse-third-party-notices.txt` lists the third-party crates the locked dependency set names for the module, each with its licence expression and every licence, copying and notice file found in its package. The list is longer than what the module links: it keeps crates used only while building and a few optional ones the build does not compile.
- `lakehouse-rust-library-notices.html` is the Rust toolchain's own notices of the standard library, which the module also links, copied as the toolchain ships it. It is not checked against what the toolchain builds into the library: for toolchain 1.100.0 it does not name the `addr2line` and `object` crates, which are built in and are in neither file.

These files are what the build can collect; they are not a legal review, and no one has yet judged them sufficient for redistribution. They do not cover PostgreSQL or the base image's own packages, whose notices are those the base image carries. Generating them reads the whole locked dependency set, so the build fetches a few crates it does not compile and needs the network for that.

### Releases

No binary package has been released. The workflow has run the steps below for release candidates only: it has made draft releases, and on 2027-01-01 it pushed the three images of `v0.1.0-rc.4`, which stay private until the release. The pre-releases the repository has (`v0.1.0-reader.1`, `v0.1.0-reader.2`) are source checkpoints of the fork with no files of this package, and tags of that series start nothing here.

A release tag is `v<n>.<n>.<n>` (for example `v0.1.0`) or `v<n>.<n>.<n>-rc.<n>` (`v0.1.0-rc.1`, a pre-release), and nothing else. The push of one runs the same jobs at the tag: build, quickstart and `verify` for 17, 18 and 19, then the signatures of [Build provenance](#build-provenance) for the tag's ref, and their check. The job `release-draft` then creates a **draft** release for the tag. A draft is not public until someone with write access publishes it. An `-rc.` tag is marked a pre-release. The draft holds, with `<tag>` as the label:

| File | Content |
|---|---|
| `anvai-lake-fdw-<tag>-pg<major>-debian13-amd64.tar.gz` | The tarball of each major. |
| `anvai-lake-fdw-<tag>-pg<major>.SHA256SUMS` | That major's `SHA256SUMS`, unchanged but for its name, so the signature made for it fits. It names the tarball and the source archive: `sha256sum -c anvai-lake-fdw-<tag>-pg<major>.SHA256SUMS` beside both. |
| `anvai-lake-fdw-<tag>-source.zip` | The source archive, once. The job refuses to go on when the three majors' copies differ. |

The draft's text is a placeholder to replace before publishing. The job refuses a tag that no longer names the commit the files were built from, and a tag that has a release: it goes on only when the answer is that there is none.

The signatures and their public log entries exist as soon as the tag's run signs, whether or not a draft follows and whether or not it is ever published. When `release-draft` fails, look at the repository's releases before anything else: a draft, whole or partial, may exist, and it is deleted by hand. Then run the failed job again, not all jobs: running all of them builds again and signs new digests for the same tag and commit. The run's files expire after seven days; after that only running all jobs again, with new signatures, makes a draft for that tag, so a new tag is the cleaner way. To check a file of a release, use the command above with `--source-ref refs/tags/<tag>` and the tag in `--cert-identity`.

The image is pushed only by a manual run on a release tag with the input `push_image`:

```sh
gh workflow run stock-package.yml -R anvai-labs/pgdatalake --ref <tag> -f push_image=true
```

That run builds, runs the quickstart and verifies the package as every run does, then checks the same commit out again, builds the image of each major and pushes `ghcr.io/anvai-labs/anvai-lake:<version>-pg<major>`, where `<version>` is the tag without its `v`. It is the same recipe as the image the quickstart ran, not the same bytes. No other tag is pushed: there is no `latest` and no tag that moves. The job pushes only when the registry answers that the tag is absent; a tag it already has, a refusal and no answer all stop the job, and two runs for one tag and major wait for each other (of more than two, GitHub cancels all waiting ones but the newest). The first push, of `v0.1.0-rc.4`, showed that the check recognises an absent tag in this registry; with any other answer the job refuses to push. On a branch, and on a tag that does not begin with `v`, the input does nothing; on another tag that begins with `v` the job fails before it builds. The image is not signed. Treat a pushed image as public from the first push: the registry created this package private at that first push, but once its owner makes it public, every image in it is public, and that cannot be undone. A leg that goes red after its push line has pushed its image.

## Managed tables on PostgreSQL 19

The PostgreSQL 19 package installs a second extension, `lakehouse_managed`, beside the reader. It adds tables that PostgreSQL writes itself (`USING lakehouse`): each transaction goes to Iceberg directly (`cow`, the default), or its rows wait in PostgreSQL and a background worker publishes them later (`staged`). The PostgreSQL 17 and 18 packages are the reader alone. A database without the second extension has none of its tables, functions and event triggers, and the reader needs none of them.

Both extensions are in one library. Preload it, name the database that has the managed tables, and restart:

```
shared_preload_libraries = 'anvai_lake_fdw'
lakehouse.publish_database = 'app'      # default: none, and no worker
```

```sql
CREATE EXTENSION lakehouse_managed CASCADE;     -- and the reader
CREATE TABLE events (id bigint, at timestamptz) USING lakehouse;
SELECT lakehouse.attach_table('events'::regclass, 'demo.events', 'analytics');
SELECT lakehouse.set_table_option('events', 'write_mode', 'staged');
SELECT lakehouse.set_table_option('events', 'auto_publish', 'on');
```

**Nothing is published by itself until the server is preloaded, `lakehouse.publish_database` names the database, and the server has restarted.** `auto_publish` on a table is not enough: the setting is accepted with a warning, and the rows of staged tables stay in PostgreSQL. This is unlike the managed distribution, where the default is `postgres`. `SHOW lakehouse.publish_database` shows the name, and `pg_stat_activity` the worker, with `backend_type` `lakehouse publisher`.

What to know before using it:

- **One worker serves one database**, the one `lakehouse.publish_database` names. Without it staged rows stay in PostgreSQL until `lakehouse.publish_table`. A server with the reader alone names none and has none. A worker whose database lacks the extension logs that once and waits. `lakehouse.start_publisher()` starts one until the next restart, for the named database or, with none named, the current one; it returns false when the server has a publisher already, also one for another database. The worker holds a session in its database, which `DROP DATABASE` and `ALTER DATABASE ... RENAME` refuse as they do any other.
- **Settings are set with `lakehouse.set_table_option`**. An unmodified server refuses them in `WITH (...)` and `ALTER TABLE ... SET`. The exception is a table under managed capture: its writes are staged, the function refuses it, and reading it needs `lakehouse.write_mode = 'staged'` for the session, the role or the database (`ALTER DATABASE app SET lakehouse.write_mode = 'staged'`, which every other managed table without a `write_mode` of its own then follows). Its writer options, `parquet_compression` for one, can only be set before the capture starts, on a table that is attached.
- **Updating.** Install the new package, restart, then `ALTER EXTENSION lakehouse UPDATE` and `ALTER EXTENSION lakehouse_managed UPDATE`, in that order. `lakehouse_managed` checks the version of `lakehouse` when it is created or updated.
- **Dump and restore.** Publish the staged rows first: the dump below does not carry them.
  1. `pg_dump` with `--exclude-table-data` for each managed table. The published rows are in the lake, and with them in the dump each table's `COPY` fails until the table is attached.
  2. Restore with `ON_ERROR_STOP=1` (`pg_restore --exit-on-error`). **Without it, and with `lakehouse_managed` not installed on the target, a managed table comes back as an ordinary local table**: `pg_dump` sets the access method in a statement of its own, and `CREATE TABLE` goes on with the default one when that statement fails.
  3. `SELECT lakehouse.reattach_dumped_tables();` and, for each staged table, `SELECT lakehouse.adopt_base('<table>');`.
  4. **For `auto_publish` tables, set `shared_preload_libraries` and `lakehouse.publish_database` on the target and restart it.** A dump carries the tables' settings, not the server's.
- **From the managed distribution.** Its dump names only the extension `lakehouse`: run `CREATE EXTENSION lakehouse_managed CASCADE` in the target first. A table that has options in `WITH (...)` is refused on the target: before the dump, move each to `lakehouse.set_table_option` and `RESET` it.
- **`pg_upgrade` of a database with managed tables is not supported yet.** Each table keeps the OID of its foreign server, which the upgrade changes: reading it fails with `cache lookup failed for foreign server` until `lakehouse.attach_table` is run again with the same arguments. Publish the staged rows before the upgrade.
- `FOR ... AS OF`, indexes, row locks, `ctid` in `UPDATE` and `DELETE`, foreign keys and `AFTER ... FOR EACH ROW` triggers are not available on these tables. The first is syntax of the managed distribution; a foreign table with `snapshot_id` reads an older snapshot here.

[`stock-managed-check.py`](../../../../../src/test/lakehouse/fixtures/stock-managed-check.py) runs this on an unmodified 19.0: both modes, the worker, the refusals and the dump and restore from stock to stock with `psql`. It creates `lakehouse_managed` at its first version and updates it, before there are tables. It does not run an update with tables, a dump of the managed distribution, or `pg_restore`.

## Build from source

From this directory, with GNU Make 4.3+, a C compiler, Python 3, rustup and cbindgen on PATH. A PostgreSQL 17 or 18 that was built with ICU also needs the ICU development headers (`libicu-dev` on Debian), which its server headers include and `postgresql-server-dev-<major>` does not install; the module does not link ICU:

```sh
make -j4 PG_CONFIG=/path/to/postgresql-19/bin/pg_config
make install PG_CONFIG=/path/to/postgresql-19/bin/pg_config
```

Set `CARGO_TARGET_DIR` on the build if reusing a Rust build cache. The build uses the workspace toolchain and Cargo.lock. For the following SQL, replace the endpoints, warehouse, table, role and example snapshot with the values from your catalog. Supply credentials through your normal secret provisioning process.

```sql
CREATE EXTENSION lakehouse;
CREATE SERVER analytics FOREIGN DATA WRAPPER lakehouse_fdw
  OPTIONS (endpoint 'https://catalog.example/catalog', warehouse 'analytics',
           s3_endpoint 'https://storage.example');
CREATE USER MAPPING FOR CURRENT_USER SERVER analytics
  OPTIONS (s3_access_key '<access key>', s3_secret_key '<secret key>');
CREATE FOREIGN TABLE events_at_snapshot (id bigint) SERVER analytics
  OPTIONS (table 'events.daily', snapshot_id '123456789');
SELECT id FROM events_at_snapshot ORDER BY id;
```

If catalog lookup succeeds but a scan cannot open an object, check
`s3_endpoint` from the PostgreSQL server. A name that resolves inside
the catalog container can fail from the database or an embedded job.
Verify the hostname, port and signing settings with a projected read
at the same snapshot. See “Catalog and storage routes” in [06b][routes].

[routes]: ../../../../../specs/lakehouse/modules/06b-scoped-read-handoff.md

A catalog that takes an AWS Signature Version 4 signature in place of a bearer token is named by a signing region on the server, with the keys on the user mapping ([module 09](../../../../../specs/lakehouse/modules/09-cloud-profiles.md)). This has been run against a local origin that verifies each signature, not against AWS:

```sql
CREATE SERVER signed FOREIGN DATA WRAPPER lakehouse_fdw
  OPTIONS (endpoint 'https://catalog.example/iceberg', warehouse 'analytics',
           s3_endpoint 'https://storage.example', catalog_signing_region 'us-east-1');
CREATE USER MAPPING FOR CURRENT_USER SERVER signed
  OPTIONS (catalog_access_key '<access key>', catalog_secret_key '<secret key>',
           s3_access_key '<access key>', s3_secret_key '<secret key>');
```

Direct appends are opt-in per foreign table (`OPTIONS (writable 'true')`) and append-only: `INSERT` and `COPY FROM` stage their rows for the transaction and commit one Iceberg append snapshot per table at PostgreSQL's pre-commit, through the same writer the managed distribution uses. `UPDATE`, `DELETE`, `TRUNCATE` and `MERGE` stay refused, as does every write to a table without the option. The commit unit is the transaction, so `ROLLBACK` and `ROLLBACK TO SAVEPOINT` leave no snapshot; every transaction pays its own object-store round trips and produces its own files ([module 05b](../../../../../specs/lakehouse/modules/05b-fdw-direct-writes.md)). The `fdw-direct-write-check.py --stock` fixture qualifies the band on this package; the [writer options](../../../../../specs/lakehouse/modules/05d-parquet-emission.md) include `lakehouse.target_file_size`; `lakehouse.commit_retries` (default 3) bounds the attempts an append commit makes after a requirement conflict, and `lakehouse.direct_stage_max_size` (default 256 MB) the memory a direct append stages before streaming rows into the writer, as on the managed distribution.

The package also ships [explicit distinct maintenance](../../../../../specs/lakehouse/08-maintenance.md#41-refresh-clustered-integer-keys)
for UUID-bound, snapshot-pinned foreign tables, the privileged, read-only
`lakehouse.cache_delivery_stats(boolean)` counters for backend or server
range delivery, [pinned file repair](../../../../../specs/lakehouse/08-maintenance.md#21-pinned-replacement)
for writable foreign tables (a standalone SELECT with an explicit snapshot;
the default is a dry run) and [owner file inventory and health](../../../../../specs/lakehouse/modules/08-file-inventory.md)
(each call checks ownership and uses the caller's mapping). The
administrator grants EXECUTE on each explicitly; the ordinary ANALYZE path
is unchanged.

Omit `snapshot_id` to resolve the current table state at execution. A stock read uses foreign table options. Native `FOR ... AS OF` grammar belongs to the fork.

PostgreSQL can choose a serial or parallel foreign scan. For a parallel scan, the leader shares its [pinned task list](../../../../../specs/lakehouse/modules/02-iceberg-reader.md#fdw-scan-ownership) with the workers. Workers use that plan even if the catalog ref moves. A plan with no snapshot returns zero rows.

The pre-release versions 1.0-fdw through 1.5-fdw collapsed into 0.1-fdw (2026-12-17): an installation at 1.5-fdw runs `ALTER EXTENSION lakehouse UPDATE` after installing the package; an earlier one updates to 1.5-fdw with its own package first, or drops and re-creates the extension. Cross-flavor in-place upgrades remain unsupported. The first live fixture covers a Lakekeeper REST catalog, S3-compatible storage, v2 position deletes and a schema-only dump/restore. See the [release gates](../../../../../specs/lakehouse/modules/08a-core-release-gates.md) for the remaining qualification work.

For an ordinary serial scan PostgreSQL supplies the role whose privileges apply to the foreign table. An owner-rights view uses the owner mapping, while a security-invoker view uses the caller mapping. The FDW resolves the mapping at execution, including when a generic prepared plan is reused.

With the planner hooks loaded, `lakehouse.stats_source` defaults to `dynamic`. Even plain `EXPLAIN` can fetch catalog and manifest metadata for eligible tables during planning. It skips scan execution. For local estimates, set `lakehouse.stats_source` to `recorded` and keep `lakehouse.plan_rows_mode` at `default`. See [planner statistics sources](../../../../../specs/lakehouse/modules/06d-planner-statistics-sources.md) for fallback behavior.

The additive v1 smoke check `view_mapping_roles` exercises both view modes and dropping the owner mapping between executions at one explicit pin. The positive result covers SQL mapping selection. Storage-root isolation, shared cache authorization, and hosted routing require their own evidence.

## Correlated aggregate rewrite (on by default)

Since 2026-12-17, stock PG19 enables `lakehouse.agg_pullup` by default, as
the fork does. PostgreSQL runs a correlated aggregate subquery once per
outer row, and over a lakehouse foreign table each run re-reads and
re-decodes the inner table's files. The rewrite replaces those runs with one grouped scan
([why](../../../../../specs/lakehouse/19-query-shape-taxonomy-and-cost-model.md#why-object-storage-needs-the-rewrite)).
It applies only to this extension's foreign tables. Another handler's
tables, and parents whose scans may expand to inheritance children, keep
their ordinary plans. A CTE keeps its plan too when it reads either
one, a partitioned table, another CTE or a function in `FROM`, and so
does a CTE that reads no lakehouse table. Local tables may join a
lakehouse table in the CTE. The rewrite changes only the correlated
subquery; other tables in the outer query keep their scans. The same setting also controls the count-existence
rewrite.

The default takes effect only once the module is loaded **before
planning**. The first statement that loads the FDW lazily is planned
without the hook and keeps its per-row subquery. Preload the module with
`session_preload_libraries = 'anvai_lake_fdw'` (or `shared_preload_libraries`)
so every statement gets the rewrite. `SET lakehouse.agg_pullup = off`
restores PostgreSQL's plan.

## Opt-in CTE pivot

Stock PG19 and PG18 leave `lakehouse.cte_pivot` off by default; PG17 does not have it, and a `SET` there is accepted as a placeholder that nothing reads. To try the shared
rewrite on eligible grouped CTE self-joins, load the module in the backend
**before planning**. An administrator can use a session preload or run

```sql
LOAD 'anvai_lake_fdw';
SET lakehouse.cte_pivot = on;
```

When upgrading from `lakehouse.q4_pivot`, update session defaults and
[verify the registered name in pg_settings](../../../../../specs/lakehouse/modules/06-sql-and-packaging.md#renamed-settings).
Stock PostgreSQL can accept and display the old name as an inert placeholder.

The first statement that causes PostgreSQL to load the FDW can already be
in planning. A custom setting alone cannot install the hook. Check
`EXPLAIN (VERBOSE, COSTS OFF)` for filtered aggregates and, when the
branches merge, `any_value`. Local dimensions can join a lakehouse fact
table. Heap-only CTEs and CTEs that name another FDW handler keep their
ordinary plans. Parent scans that may expand to partitions or inheritance
children also keep the ordinary plan, even when every child is local.
An explicit `ONLY` scan avoids that expansion.

The planner checks the switch and handler identity when it builds a plan.
After switching settings, renaming the handler or changing its extension
membership, run `DISCARD PLANS` in each affected session or reconnect.
Otherwise an existing generic plan can retain the old choice.

Review [entry 3](../../../../../specs/lakehouse/19-query-shape-taxonomy-and-cost-model.md#5-remedy-registry-l1)
before enabling the rewrite. Grouping can change floating-point addition
order and a default CTE can skip unrequested years. Use exact decimal
inputs for reproducible totals and `AS MATERIALIZED` to retain an explicit
evaluation fence. The [stock fixture](../../../../test/lakehouse/fixtures/stock-pivot-check.py)
checks the shipped q4, q11 and query78 SQL against DuckDB on a disposable database.

## Choosing the Parquet decode batch size

A server administrator can set `lakehouse.decode_batch_rows` in PostgreSQL
configuration or override it for a session. Load the module first to validate
the value immediately. For a transaction-scoped experiment use

```sql
LOAD 'anvai_lake_fdw';
BEGIN;
SET LOCAL lakehouse.decode_batch_rows = 131072;
SHOW lakehouse.decode_batch_rows;
-- Run the foreign scan here.
ROLLBACK;
SHOW lakehouse.decode_batch_rows;
```

The default and minimum are 1,024 rows. The maximum is 131,072. Use
`RESET lakehouse.decode_batch_rows` after a session override. The setting is
privileged (PGC_SUSET). It applies when a scan opens. Larger batches can
delay first output and cancellation. If a target exceeds the first row
group, range requests and bytes read can increase. A projection containing a
Boolean, variable-width, nested or missing field retains the default.
Measure memory, I/O and latency per worker before raising the server default. See the [shared reader policy](../../../../../specs/lakehouse/23-reader-reuse.md#parquet-decode-batches).
