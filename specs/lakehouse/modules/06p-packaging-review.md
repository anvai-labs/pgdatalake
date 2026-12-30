# Packaging review: one extension or two, and which PostgreSQL majors · 2026-12-28

**2026-12-28 · Review for an owner decision. Nothing in it is built or shipped.**
*(2026-12-28, later the same day: the owner decided both questions. See
[Decision](#decision). A review of this module then found rows that
said more than their sources; they are corrected in place.)*
*(Superseded 2026-12-28: "Nothing in it is built or shipped". The managed
extension for PostgreSQL 19 is built, [module 06n](06n-pg-compat.md#managed-tables-on-postgresql-19);
no release carries it.)*

This module reviews how managed tables are to be packaged for stock
PostgreSQL. It records what was read, what was only reported, and what
is not known. It ends with two questions for the owner. It builds
nothing. Besides this file the change adds one line to the module
index. Related text:
[the stock package on more than one major](06n-pg-compat.md),
[SQL and packaging](06-sql-and-packaging.md),
[the release contract](06a-release-contract.md),
[the roadmap's release trains](../12-roadmap.md#release-trains) and
[the product spec](../17-anvai-lake-product.md).

## Decision

2026-12-28 (UTC), owner, as relayed by the coordinating session, which
put the two [questions](#questions-for-the-owner) of this review to the
owner with its findings. The option texts below are quoted as that
session relayed them.

**(a) Chosen: "Two extensions (Recommended)".** Its text: "`lakehouse`
stays the small reader (12 functions); a second extension adds managed
tables and installs with one CASCADE command. A reader database carries
no event triggers, access method or managed catalogs, and stays that way
through dump and restore. Costs: a second chain of update scripts whose
generation is not designed yet, a version check between the two, and a
fork dump needs the second extension created before restore." Not
chosen: "One extension" and "One extension, fix the triggers first".
The review found the choice a judgement, not a necessity
([PostgreSQL 19 alone](#postgresql-19-alone)).

**(b) Chosen: "Keep, labelled as secondary (Recommended)".** Its text:
"Keep the builds and CI as they are. The release notes and README
present 19 as the supported target and 17/18 as reader-only builds that
get fixes but no new features. No work now; someone can try the reader
without upgrading PostgreSQL. Dropping later stays cheap." Not chosen:
"Keep in CI, do not release them" and "Drop 17 and 18".

Nothing of this is built or shipped. *(Superseded 2026-12-28: the second extension `lakehouse_managed`, its generated scripts and the amendment to module 06 are built, [module 06n](06n-pg-compat.md#managed-tables-on-postgresql-19). No release carries them.)* Owed, and not part of this change:

- The stock README and the release notes do not carry the label yet.
  *(Superseded 2026-12-28 for the README, which carries it now. The release
  notes do not.)* *(Superseded 2026-12-29 for the release notes too:
  "Supported targets" in [the release
  notes](../../../src/backend/access/lakehouse/RELEASE-NOTES.md) carries the
  label.)*
- The label has to be reconciled with two standing texts: the roadmap's
  R1 row, "Install the extension on released PostgreSQL 17, 18 or 19",
  and the goals, "the stock package targets released PostgreSQL 17, 18
  and 19" ([roadmap](../12-roadmap.md#release-trains),
  [goals](../00-goals.md)).
- [Module 06](06-sql-and-packaging.md) says "A stock reader has no
  dependency on a publisher, its ledger or TableAM code." One library
  for both extensions contradicts that sentence for the binary: the
  reader's library would contain the publisher and the table access
  method code (step 6, S7). The amendment to module 06 is owed. *(Superseded 2026-12-28: made, [module 06](06-sql-and-packaging.md).)* This
  change does not edit module 06.

Still open:

- the second extension's final name;
- how the managed half's update scripts are generated (reported as not
  designed, S4);
- whether a fork dump with managed tables restores on a stock server
  (N3);
- the wording of the label in the release notes and the README;
  *(Superseded 2026-12-28 for the README: its wording is written.)*
  *(Superseded 2026-12-29 for the release notes: their label is the
  README's, sentence for sentence.)*
- whether Q1 to Q7 are release requirements for R2. They are not
  decided as requirements.

*(Superseded 2026-12-28: the first three. The name is `lakehouse_managed`,
`managed_sql.py` generates its scripts from the fork's, and a fork dump
restores by the recipe in the
[stock README](../../../src/backend/access/lakehouse/stock/README.md#managed-tables-on-postgresql-19).)*

## Decisions this review starts from

- 2026-12-22, owner: the stock package is the primary product, the
  reader targets released PostgreSQL 17, 18 and 19, and managed tables
  are to install on stock PostgreSQL 19
  ([goals](../00-goals.md), [product spec](../17-anvai-lake-product.md)).
- 2026-12-27, owner, as relayed by the session that builds the stock
  managed package: one download, one shared library, two extensions
  (`lakehouse` for the reader; a second, working name
  `lakehouse_managed`), with managed tables on 19 only.
- 2026-12-28 (UTC), owner, as relayed by the coordinating session: the
  first product is PostgreSQL 19. The reader's 17 and 18 builds stay
  because the work is done. They are not a reason for a design. Whether
  two extensions is right is to be reviewed from first principles, and
  whether to support 19 only is open.

So the order here is: packaging on PostgreSQL 19 alone; then what 17 and
18 cost under each layout; then what supporting 19 only would remove and
lose.

## Method

Each row of the [evidence](#evidence) tables is a factual claim and has
one tag. The argument cites rows.
*(Corrected 2026-12-30, from the minor findings of round 3 of the
review of #739: the rows under [Not known](#not-known) carry no tag
column; their heading is their tag, and each row is a question, with
what was found or not found beside it. A row tagged "Read, reasoned"
may open with a sentence that was read; its source is then given beside
the rows it reasons from, as in P12. Rows T13, U3, X3, X4, S2, S3 and
S5 are kept as a record of what was read or reported, and the argument
does not cite them. The same change, later than the decision of
2026-12-28, reworded the last clause of U2, added the last two
sentences of step 4's third point, and added P7 and P11 to step 4's
second point and to question (a).)*

| Tag | Meaning |
|---|---|
| **Read** | Read by the author of this review in a named file of this tree, or in PostgreSQL's source or documentation at a named version, or in another project's own documentation or source. The source is given. |
| **Read, reasoned** | A consequence drawn from Read rows. It was not run. |
| **Measured** | A receipt in this tree. |
| **Reported** | Stated by a session and not reproduced here. The row names what would verify it. |
| **Not known** | No source was found. |

PostgreSQL source is cited at the release tags `REL_17_12`
(`702b3dc86d35`), `REL_18_7` (`f5c41f6681c9`) and `REL_19_0`
(`5c839a2a08b9`) of <https://github.com/postgres/postgres>, and its
documentation at <https://www.postgresql.org/docs/19/>. This tree is
cited at commit `7ac90c7f700`. No build, server or container was run for
this review. A compile is the only complete test of what a major lacks;
the rows on 17 and 18 list what was read and do not claim to be complete.

## The layouts

All layouts ship one download with one shared library. They differ in
what `CREATE EXTENSION` puts in a database.

| | Layout | What it makes true | What it makes false |
|---|---|---|---|
| **One** | One extension, `lakehouse`. Its script creates the reader and the managed objects. | One name, one chain of update scripts, one command. | No database on 19 can hold the reader without the managed objects (P4, T3, T4). |
| **One, two lines** | One extension with two version lines, a reader line and a full line, and an update script from the first to the second. | A reader-only database can exist. | Only one of the two states survives a plain dump and restore without a manual step. The dump names no version, so the restore installs the target's default (P5). If the default is the full line, a reader database comes back full. If it is the reader line, a database with managed tables fails to restore them. An operator who creates the extension at the wanted version before the restore avoids both (P5). |
| **One, loose objects** | One extension for the reader. A function creates the managed objects after `CREATE EXTENSION`, outside its script. | Reasoned from P1 and P5, not run: the objects are then not recorded as members, and a dump treats them as ordinary objects, so both states survive. | Not reviewed further. |
| **Two** | `lakehouse` holds the reader. `lakehouse_managed` holds the managed objects and requires `lakehouse`. | A reader-only database holds the reader's objects and no managed object. A dump records which extensions a database has (P5). | One name and one script chain. Two SQL sets can be at different versions (P3). |
| **Two downloads** | Two libraries, two packages. | Each package is independent. | The owner's decision of 2026-12-27 for one download. Not reviewed further. |

A setting cannot stand in for the second extension. A setting can stop
code from running. It cannot remove tables, an access method or event
triggers that a script created (P1, P2, T4).

## Evidence

### PostgreSQL

| Id | Claim | Tag | Source |
|---|---|---|---|
| P1 | `CREATE EXTENSION` loads an extension into the current database, by running its script, and "records the identities of all the created objects". An extension is known within one database only. | Read | [CREATE EXTENSION](https://www.postgresql.org/docs/19/sql-createextension.html), [Packaging related objects into an extension](https://www.postgresql.org/docs/19/extend-extensions.html) |
| P2 | An access method is an SQL object created with `CREATE ACCESS METHOD … HANDLER`; its name is unique within the database. An event trigger fires "in the database in which it is defined". `sql_drop` occurs "for any operation that drops database objects". | Read | [CREATE ACCESS METHOD](https://www.postgresql.org/docs/19/sql-create-access-method.html), [event trigger behaviour](https://www.postgresql.org/docs/19/event-trigger-definition.html) |
| P3 | A control file's `requires` is a list of extension names. It carries no version. `CREATE EXTENSION … CASCADE` installs the required extensions at their default versions. | Read | [extend-extensions](https://www.postgresql.org/docs/19/extend-extensions.html), [CREATE EXTENSION](https://www.postgresql.org/docs/19/sql-createextension.html) |
| P4 | Creating a C-language function checks that the library loads and contains the named symbol. The check also runs when `check_function_bodies` is off. | Read | [`fmgr_c_validator`, `pg_proc.c` lines 826 to 866](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/catalog/pg_proc.c#L826-L866) |
| P5 | A plain `pg_dump` writes `CREATE EXTENSION IF NOT EXISTS <name> WITH SCHEMA <schema>` for each extension, without a version, "so that the destination installation's default version is used". It does not dump the member objects. The `IF NOT EXISTS` is there because "it's convenient to manually create the desired extension before restoring". | Read | [`pg_dump.c` lines 12166 to 12180](https://github.com/postgres/postgres/blob/REL_19_0/src/bin/pg_dump/pg_dump.c#L12166-L12180), [extend-extensions](https://www.postgresql.org/docs/19/extend-extensions.html) |
| P6 | `pg_upgrade` does not run extension scripts. It recreates each extension empty at the old cluster's version and restores the old member objects one by one. The operator installs the libraries first and is told not to run `CREATE EXTENSION`. If the new cluster has update scripts, `pg_upgrade` reports that and writes a script to run later. | Read | [`pg_dump.c` lines 12181 to 12210](https://github.com/postgres/postgres/blob/REL_19_0/src/bin/pg_dump/pg_dump.c#L12181-L12210), [pg_upgrade](https://www.postgresql.org/docs/19/pgupgrade.html) |
| P7 | Version names are strings without order. An update needs a script named `<name>--<old>--<target>.sql`. | Read | [extend-extensions, "Extension Updates"](https://www.postgresql.org/docs/19/extend-extensions.html) |
| P8 | A worker registered with `RegisterBackgroundWorker` must be registered from `_PG_init` of a library in `shared_preload_libraries`. A worker can also be started later from a backend with `RegisterDynamicBackgroundWorker`. | Read | [Background worker processes](https://www.postgresql.org/docs/19/bgworker.html) |
| P9 | In support on 2026-12-28: 19 (first release 2026-11-19, final release 2031-11-19), 18 (2025-09-25 to 2030-11-14), 17 (2024-09-26 to 2029-11-08), 16 and 15. 14 is out of support. | Read | [Versioning policy](https://www.postgresql.org/support/versioning/), fetched 2026-12-28 |
| P10 | From P5 and P7: if one extension name has two object sets under one version name, a plain restore cannot tell them apart, and no update script can lead from a version to itself. From P6: after `pg_upgrade` the new cluster holds the old object set under the old version name. | Read, reasoned | P5, P6, P7 |
| P11 | From P1, P6 and P7: installing a new package replaces the library and the script files. The SQL objects in each database stay as they were until `ALTER EXTENSION … UPDATE` runs there. Between the two, the SQL is older than the library. | Read, reasoned | P1, P6, P7 |
| P12 | `pg_upgrade` collects the library names stored for the old cluster's C functions and runs `LOAD` on each in the new one; if one does not load it ends with a fatal error. With T1: a reader database names `anvai_lake_fdw`, so the library has to keep that name. With P4 and P6: a symbol that a restored function names and the library lacks fails at the restore. This holds for a reader database under either layout. | Read, reasoned | [`function.c` at 19.0](https://github.com/postgres/postgres/blob/REL_19_0/src/bin/pg_upgrade/function.c), `get_loadable_libraries` and `check_loadable_libraries`; P4, P6, T1 |

### This tree

| Id | Claim | Tag | Source |
|---|---|---|---|
| T1 | The stock package's extension is named `lakehouse`, at version `0.1-fdw`, with library `anvai_lake_fdw`. The fork's extension is also named `lakehouse`, at version `0.15`, with library `lakehouse`. The stock README says to use a separate installation prefix for the fork and that in-place upgrades between the two are unsupported. | Read | [stock control file](../../../src/backend/access/lakehouse/stock/lakehouse.control), [fork control file](../../../src/backend/access/lakehouse/lakehouse.control), [stock README](../../../src/backend/access/lakehouse/stock/README.md) |
| T2 | A source prerelease exists: the tag `v0.1.0-reader.1`, a GitHub pre-release of 2026-12-02. The stock control file at that tag has `default_version = '1.0-fdw'` and the comment "Read-only Anvai Lake Iceberg foreign-data wrapper". The stock README says "Nothing is published yet: no release, no image in a registry"; with the prerelease, that sentence holds for a binary package and an image only. The README gives the update path for the pre-release versions: an installation at `1.5-fdw` runs `ALTER EXTENSION lakehouse UPDATE`; an earlier one first updates to `1.5-fdw` with its own package, or drops and re-creates the extension. | Read | [product spec](../17-anvai-lake-product.md), [prerelease record](../retro/v0.1.0-reader.1.md), [the release](https://github.com/anvai-labs/pgdatalake/releases/tag/v0.1.0-reader.1), [the control file at the tag](https://github.com/anvai-labs/pgdatalake/blob/v0.1.0-reader.1/src/backend/access/lakehouse/stock/lakehouse.control), [stock README](../../../src/backend/access/lakehouse/stock/README.md) |
| T3 | The stock script creates 12 functions and one foreign data wrapper. It creates no table, access method, trigger or event trigger. Ten of its functions are in C. The stock Makefile installs two scripts: this one and the update from `1.5-fdw` to it. | Read | [`lakehouse--0.1-fdw.sql`](../../../src/backend/access/lakehouse/stock/lakehouse--0.1-fdw.sql), [stock Makefile](../../../src/backend/access/lakehouse/stock/Makefile) line 5 |
| T4 | The fork's scripts (`0.1` and its fourteen updates) hold these statements: 1 `CREATE ACCESS METHOD`, 20 `CREATE TABLE`, 2 `CREATE EVENT TRIGGER`, 18 `CREATE TRIGGER`, 2 `CREATE FOREIGN DATA WRAPPER`, 3 `CREATE VIEW`, 135 top-level `CREATE FUNCTION` or `CREATE OR REPLACE FUNCTION` (47 lines name a C language function). These are statement counts, not the net object count, and the scripts hold other kinds of statement as well. | Read | [`lakehouse--0.1.sql`](../../../src/backend/access/lakehouse/lakehouse--0.1.sql) and the update scripts beside it |
| T5 | Both event triggers are `ON sql_drop` with no tag filter. Each runs a `SECURITY DEFINER` PL/pgSQL function. The first, in its last definition, deletes rows for dropped tables from several managed catalogs and acts on a dropped schema; the second deletes from one. With P2, they run for any operation that drops database objects in a database that has them, whether or not a lakehouse table is involved. | Read | [`lakehouse--0.1.sql`](../../../src/backend/access/lakehouse/lakehouse--0.1.sql) lines 127 to 128 (trigger) and 3138 to 3164 (last definition of its function), [`lakehouse--0.5--0.6.sql`](../../../src/backend/access/lakehouse/lakehouse--0.5--0.6.sql) lines 58 to 70 |
| T6 | The stock reader does not need preloading to work: its `_PG_init` defines settings and installs planner hooks at first load. The README asks for `session_preload_libraries` or `shared_preload_libraries` so that the first statement is planned with the hooks, and at least three settings can be set only under preload and at a restart (`lakehouse.file_open_server_limit`, `lakehouse.instance_cache_memory_kb`, `lakehouse.memory_budget`). | Read | [`fdw.c`](../../../src/backend/access/lakehouse/fdw.c) lines 723 to 743, [stock README](../../../src/backend/access/lakehouse/stock/README.md), [`reader_admission.c`](../../../src/backend/access/lakehouse/reader_admission.c) lines 63 to 69, [`lakehouse_instance_cache_guc_init`](../../../src/backend/access/lakehouse/instance_cache.c) |
| T7 | In the fork, the publisher worker registers at startup only under preload. `lakehouse.publisher_enabled` and `lakehouse.publish_database` exist only under preload and change only at a restart. Without preload, `lakehouse.start_publisher()` starts the worker from a backend, and the worker then connects to the database `postgres`. | Read | [`tableam.c`](../../../src/backend/access/lakehouse/tableam.c) lines 8181 to 8240, [`publisher.c`](../../../src/backend/access/lakehouse/publisher.c) lines 210 to 290 and 388 to 392 |
| T8 | The stock reader also appends: `INSERT` and `COPY FROM` on a foreign table that opts in with `writable 'true'`. "Reader" in this module means the foreign data wrapper package, not a read-only package. | Read | [stock README](../../../src/backend/access/lakehouse/stock/README.md), [module 05b](05b-fdw-direct-writes.md) |
| T9 | The SF10 result receipt is on the stock PostgreSQL 19 foreign reader. It says R1 stays open and that it gives no result for managed tables. | Measured | [stock results at SF10](fixtures/stock-results-sf10.md) |
| T10 | R1 (the reader) is ordered before R2 (managed append tables on stock 19). The R2 text says the stock managed package does not exist. *(Superseded 2026-12-28: the roadmap now says that the stock build has managed tables and that no release holds them.)* | Read | [roadmap](../12-roadmap.md#release-trains) |
| T11 | The reason given for stock managed tables: a hosted PostgreSQL service will not run the fork and installs only the extensions it allows. | Read | [product spec](../17-anvai-lake-product.md), note of 2026-12-22 |
| T12 | The proposed release contract names capabilities and says absence means disabled. Its red test installs the stock package "with only read capabilities" and expects a request for `managed_append` to fail. | Read | [release contract](06a-release-contract.md) |
| T13 | The fork builds on PostgreSQL `20devel`. Its table access method fills five callbacks whose names do not occur in the 19.0 header: `index_scan_begin`, `index_scan_reset`, `index_scan_end`, `fetch_tid` and `amoptions`. So `tableam.c` at this commit does not fit stock 19.0 as written. | Read | [`tableam.c`](../../../src/backend/access/lakehouse/tableam.c) lines 7941 to 7945 and 7984, [`tableam.h` at 19.0](https://github.com/postgres/postgres/blob/REL_19_0/src/include/access/tableam.h) |
| T14 | The stock Makefile refuses a `pg_config` below 17.6 on 17 and below 18.4 on 18. What 17 and 18 cost in the tree today: two CI jobs of 96 lines each (`stock-pg18-tests`, `stock-pg17-tests`); one leg for each of the two majors in every matrix job of the package workflow, which reads its majors from a three-line list; a 186-line compatibility header; three feature macros used on 37 lines in 14 files of the source directory, the header included; and the omitted features that [module 06n](06n-pg-compat.md) lists. No effort figure exists. | Read | [stock Makefile](../../../src/backend/access/lakehouse/stock/Makefile) lines 42 to 47, [CI workflow](../../../.github/workflows/datalake-ci.yml), [package workflow](../../../.github/workflows/stock-package.yml), [`pg-images`](../../../src/backend/access/lakehouse/stock/docker/pg-images), [`pg_compat.h`](../../../src/backend/access/lakehouse/pg_compat.h) |

### PostgreSQL 17 and 18

| Id | Claim | Tag | Source |
|---|---|---|---|
| U1 | The managed sources install `planner_setup_hook` (`managed_ctid.c`, `managed_cursor.c`) and `build_simple_rel_hook` (`managed_ctid.c`). Both are declared in the 19.0 headers. Neither name occurs in the headers of 17.12 or 18.7. | Read | [`managed_ctid.c`](../../../src/backend/access/lakehouse/managed_ctid.c) lines 272 to 275, [`managed_cursor.c`](../../../src/backend/access/lakehouse/managed_cursor.c) lines 87 to 88; [`planner.h` line 41](https://github.com/postgres/postgres/blob/REL_19_0/src/include/optimizer/planner.h#L41) and [`pathnode.h` line 24](https://github.com/postgres/postgres/blob/REL_19_0/src/include/optimizer/pathnode.h#L24) at 19.0; a search of `src/include` at `REL_17_12` and `REL_18_7` |
| U2 | So the managed code as written does not compile on 17 or 18. Those two files carry `ctid` and cursor behaviour on managed tables. Whether that behaviour can be had on 17 or 18 by other means is part of N5. | Read, reasoned | U1 |
| U3 | A survey found 1 of 20 managed files refused on 19.0, 7 on 18.7 and 10 on 17.12. | Reported | The session that builds the stock managed package. A compile of the managed sources against each major's headers would verify it. |

### Other projects, from their own documentation or source

No row says anything about how well a project works.

| Id | Claim | Tag | Source |
|---|---|---|---|
| X1 | PostGIS ships several extensions: `postgis`, and raster and topology "packaged as a separate extension". It documents one function, `postgis_extensions_upgrade()`, described as "short-hand for doing multiple CREATE EXTENSION .. FROM unpackaged and ALTER EXTENSION .. UPDATE for each PostGIS extension". | Read | [PostGIS administration](https://postgis.net/docs/postgis_administration.html), [PostGIS_Extensions_Upgrade](https://postgis.net/docs/PostGIS_Extensions_Upgrade.html) |
| X2 | pg_lake ships several extensions and documents one command, `CREATE EXTENSION pg_lake CASCADE`, that installs them. | Read | [pg_lake README](https://github.com/Snowflake-Labs/pg_lake/blob/main/README.md) |
| X3 | pg_mooncake is created with `CREATE EXTENSION pg_mooncake CASCADE` and "works only when preloaded: otherwise `CREATE EXTENSION` and `LOAD` fail". | Read | [pg_mooncake README](https://github.com/Mooncake-Labs/pg_mooncake/blob/main/README.md) |
| X4 | TimescaleDB's repository has an extension control file, `timescaledb.control.in`, and its source defines a setting `timescaledb.license`, described as "Determines which features are enabled". | Read | [`timescaledb.control.in`](https://github.com/timescale/timescaledb/blob/main/timescaledb.control.in), [its settings source](https://github.com/timescale/timescaledb/blob/main/src/guc.c) |

### Reported by the session that builds the stock managed package

The work is on a local branch at commit `e6384174d85`. It is not pushed.
A pull request with its fixtures would verify every row.
*(Superseded 2026-12-28: merged as #745 with the fixture
[`stock-managed-check.py`](../../../src/test/lakehouse/fixtures/stock-managed-check.py),
which CI runs on PostgreSQL 19. The rows below keep the tag they had; not
every one has been compared with the fixture.)*
*(2026-12-28: with the Python of PyIceberg that its CI step already
has, the fixture also has
[`stock-managed-lake.py`](../../../src/test/lakehouse/fixtures/stock-managed-lake.py)
read both tables through the catalog, every snapshot of each. The rows and
the live files and the current snapshot PyIceberg sees are what the
extension reads, and each snapshot holds the rows its summary names. No
check in CI had another engine read a table the stock managed package wrote
before.)*

| Id | Claim | Tag |
|---|---|---|
| S1 | On unmodified PostgreSQL 19.0, one library builds and links, and both layouts were created: everything in `lakehouse`, and `lakehouse` plus `lakehouse_managed`. The catalogs hold the same objects; only extension membership differs. | Reported |
| S2 | A reader-only database holds 12 functions, the wrapper and the schema. The managed half adds 20 tables, 2 sequences, 2 views, 99 functions, the access method, a second wrapper for credentials and 2 `sql_drop` event triggers. | Reported |
| S3 | The managed half was added to a running reader database and its table read at once. | Reported |
| S4 | Layout Two needs: a version check between the two extensions (generated, not run), a macro for which extension owns the managed objects (6 C sites), a second control file, and update scripts for the managed half whose generation is not designed. | Reported |
| S5 | Layout One needs an update script from `0.1-fdw` to the managed contents for existing reader installs. It is not written. | Reported |
| S6 | Without preload the extension creates and tables attach. What is missing is the publisher, without a message. No managed object has to be absent without preload. | Reported |
| S7 | A reader-only server that preloaded the combined library started the publisher, which logged a discovery failure every 30 s. A local fix exists and is untested. | Reported |
| S8 | Undoing the split would remove a 106-line generator, one control file, some Makefile lines and the macro. | Reported |

### Not known

| Id | Question |
|---|---|
| N1 | How many servers run each PostgreSQL major. No citable figure was fetched. |
| N2 | Whether any hosted service would allow this extension, and whether a second extension name changes that. |
| N3 | Whether a fork dump that contains managed tables restores on a stock server under either layout. T1 says the two are separate installations, and the product spec says stock holds per-table options by attachment where the fork uses table options. |
| N4 | How often operators of a two-extension package end up with the two halves at different versions. No rate was found. |
| N5 | Whether the managed half can be built for 17 or 18 at all (U2). |
| N6 | How many installations of the source prerelease exist (T2). |

## PostgreSQL 19 alone

This section assumes 17 and 18 do not exist.

1. **Forced.** A table access method is an object in one database
   (P1, P2). As the code stands, the scripts also create catalogs and
   two event triggers (T4); that part is not forced.
2. **Forced under three premises.** (i) Both states, reader only and
   reader with managed tables, are to survive a plain dump and restore.
   (ii) The restore needs no manual step. (iii) The managed objects are
   members of an extension. Then the two sets need two extension names:
   under one name a plain dump records no version and a restore installs
   the default (P5, P10). Without a premise, one name can do: with (i)
   dropped, "One, two lines" keeps the state its default names; with
   (ii) dropped, the operator creates the extension at the wanted
   version first; with (iii) dropped, "One, loose objects". Each premise
   is a judgement.
3. So on 19 the main choice is between **One** (no reader-only
   database) and **Two**. Nothing in PostgreSQL forces either. It is a
   judgement on one question: *should a database that only reads Iceberg
   tables hold the managed objects?*
4. What speaks for "no" (layout Two):
   - Every database with the managed set runs two `SECURITY DEFINER`
     functions for any operation that drops database objects, lakehouse
     or not (T5, P2).
   - The reader ships first, as R1; managed tables are R2 (T10). Under
     One, the R2 update adds the managed set to every R1 database that
     runs `ALTER EXTENSION UPDATE` (P7, P11). The stock package installs
     no such
     update script today (T3). Under Two, an R1 database gains them
     only if someone creates the second extension there (P1).
   - The proposed release contract already treats "read only" as a
     capability set whose absence means disabled (T12). The contract
     speaks of a package's manifest; this review's own reading is that
     under Two a database with `lakehouse` alone is the form that set
     takes in a database. Under One no database on 19 has that form
     (the [layouts](#the-layouts) table).
   - The receipt behind R1 is on the reader's object set (T9, T3).
5. What speaks for "yes" (layout One):
   - One name, one command, one script chain (S4 reports what Two
     adds).
   - The fork has one extension named `lakehouse` that holds everything
     (T1), so the same name means two things on fork and stock under
     Two. It already does: the stock `lakehouse` is the reader today
     (T1, T3).
   - A fork dump names the extension `lakehouse` (P5, T1). On a stock
     server with Two, `lakehouse_managed` must exist before managed
     tables restore. Whether such a restore works at all is N3.
   - Two SQL sets can sit at different versions, and `requires` cannot
     pin one (P3). PostGIS documents a function that updates each of its
     extensions (X1).
   - No binary package and no image is published (T2). What exists is
     the source prerelease `v0.1.0-reader.1`, with the reader at
     `1.0-fdw`. An installation of it already has to follow the README's
     path to `0.1-fdw` under either layout. Under One it would then also
     need an update to the managed contents, which the stock package
     does not install today (T3); under Two it needs nothing more. So
     the prerelease adds a little to step 4's second point and takes
     away the argument that there is no installed reader at all. How
     many such installations exist is N6.
6. What does **not** separate the layouts:
   - The library. There is one in both. The reader's C code would be
     built with the managed code in one library under either layout.
     Neither layout keeps managed code out of the process.
   - Preload. The reader works without it (T6). Managed tables are
     reported to attach without it (S6). In the fork the publisher
     starts at startup only under preload and can be started later from
     a backend (T7, P8).
   - Writing. The reader package appends when a table opts in (T8).
     "Reader only" does not mean "cannot write".

**Finding for 19 alone.** The evidence favours Two, and the reason is
step 4's first two points: the event triggers in every database that
has the managed set, and the fact that the reader ships before managed
tables and its databases would otherwise gain the managed set by a
routine update.
This is a judgement, not a necessity. If the owner does not want a
reader-only database on 19, One is the simpler layout and S8 says the
way back is short.

## What 17 and 18 cost under each layout

7. Managed tables are not available on 17 or 18 as the code stands (U1,
   U2). Whether they could be is N5. So on 17 and 18 only the reader's
   object set can be created: a script that names a C function the
   library lacks fails (P4).
8. **Under Two**, 17 and 18 add nothing to the packaging. `lakehouse` is
   the same script on all three majors. After `pg_upgrade` from 18 to 19
   the database holds `lakehouse` as before (P6), and the managed half
   is one `CREATE EXTENSION` away.
9. **Under One**, `lakehouse` on 17 and 18 has to be smaller than on 19.
   - Same version name on all majors: after `pg_upgrade` from 18 to 19
     the database holds the reader set under the version name that
     means the full set on 19, and no update script can lead from a
     version to itself (P6, P7, P10). The database stays in that state
     until a later version's update script adds what is missing, and
     that script must then also run unharmed on a database that has the
     full set. Without such a script this does not work.
   - A separate version line on 17 and 18 (as `0.1-fdw` is today, T1):
     works. `pg_upgrade` keeps the line and reports an available update
     (P6). A plain restore into 19 installs the full set (P5). The cost
     is one update script on 19 from each released reader version to the
     full set.
   - A separately named reader on 17 and 18: after `pg_upgrade` that
     name must exist on 19 as well (P6). That is layout Two under
     another name.
10. So 17 and 18 do not force two extensions. Under One they cost a
    version line and its update scripts. Under Two they cost the
    packaging nothing. The costs in T14 are the same under both.

## PostgreSQL 19 only

11. Dropping 17 and 18 would remove the costs T14 lists.
12. It would lose the servers on 17 and 18. Both are in support, 17
    until 2029-11-08 and 18 until 2030-11-14, and 19 was first released
    on 2026-11-19 (P9). How many servers that is, is N1.
13. It does not change the finding for 19 alone. That finding rests on
    steps 1 to 6, which do not mention 17 or 18.

## Costs of two extensions

Stated without mitigation.

- Two `CREATE EXTENSION` commands, or one with `CASCADE` (P3).
- Two SQL sets and one library. They can be at different versions, and
  PostgreSQL offers no way to pin them (P3). PostGIS documents a
  function that updates each of its extensions (X1).
- Two update scripts per release. The generation of the managed half's
  update scripts is reported as not designed (S4).
- A user can install half. A fork dump restores on stock only if the
  managed half is created first, if it restores at all (P5, N3).
- A second extension name for any allow-list to carry (T11, N2).
- `lakehouse` means the reader on stock and everything on the fork (T1).
- Not special to two extensions: the library has to keep the name
  `anvai_lake_fdw` and the symbols the reader's functions name (P12).
- The reader's library would contain the publisher and the table access
  method code, against the sentence of module 06 quoted under
  [Decision](#decision).

## Requirements if the owner keeps two

*(2026-12-28: the owner chose two. Whether Q1 to Q7 are release
requirements for R2 is not decided.)*

Each is testable. No test below exists yet. *(Superseded 2026-12-28: the
fixture of #745 and the package check of #749 have parts of several. No
requirement has all of its test.)*

| | Requirement | Owed test |
|---|---|---|
| Q1 | `lakehouse_managed` requires `lakehouse`. `CREATE EXTENSION lakehouse_managed CASCADE` in an empty database creates both. | On stock 19: run it, then list `pg_extension`. Without `CASCADE` and without `lakehouse`, expect PostgreSQL's own error. |
| Q2 | Both extensions carry one version name per package. Creating or updating `lakehouse_managed` is refused when the installed `lakehouse` has another version name. There is **no** check at run time: between a package upgrade and `ALTER EXTENSION UPDATE` the SQL is older than the library (P11), and tables must keep working then. | Create `lakehouse` at the previous version, then `lakehouse_managed` at the current one: expect the refusal. Upgrade the package without updating either extension: expect managed tables to read and write. |
| Q3 | A database with only `lakehouse` on 19 has no access method named `lakehouse`, no event trigger, and no table in the schema; its object list equals the one on 17 and 18. | A CI assertion over `pg_am`, `pg_event_trigger`, `pg_class` and `pg_depend` on each major. |
| Q4 | On a server that preloads the library and has no database with `lakehouse_managed`, no publisher stays running and none writes a repeated message to the log (S7). The worker is registered before any catalog can be read (P8, T7), so it may start; it must then end quietly. | Preload, start, wait two worker sleeps, check `pg_stat_activity` and the log. |
| Q5 | Without preload, turning on automatic publication for a table gives a message that says the publisher is not running and what to set (S6). A refusal is not required. | Without preload: set the option, expect the message. |
| Q6 | A database with both extensions survives `pg_dump` and restore into an empty database on the same package with no manual step, and `pg_upgrade` from 18 to 19 of a reader database followed by `CREATE EXTENSION lakehouse_managed`. | The two runs, each ending in a read of a managed table. |
| Q7 | One documented way updates both extensions, and a release tests it from the previous version. | Install N, update to N+1 by that way, compare the object list with a fresh install of N+1. |

## What would change this

- The owner decides that a reader-only database on 19 has no value.
  Then One.
- The managed set stops needing event triggers, or R2 ships before any
  reader release. Step 4 loses its two main points.
- Q2 or Q7 cannot be made to pass, or the managed half's update scripts
  cannot be generated (S4).
- A hosted service the product needs refuses a second extension name
  (N2).
- PostgreSQL gains a version constraint in `requires`. That removes a
  cost of Two.
- Managed tables become possible on 17 or 18 (N5). That changes step 7
  and nothing in the finding for 19.
- The reader is dropped on 17 and 18. That removes T14's costs and
  changes nothing in the finding for 19 (step 13).
- Measured operator errors with two extensions (N4).

## What may be said in public, and what may not

*(2026-12-28: after decision (b), any sentence that names 17 and 18
also says that 19 is the supported target, in the wording the release
notes settle.)*

May be said, once the thing named exists:

- "The reader builds on PostgreSQL 19, on 18 from 18.4 and on 17 from
  17.6. PostgreSQL 19 is the supported target. Each major's omitted
  features are listed." (T14, module 06n)
- "Managed tables need PostgreSQL 19, the supported target. They use
  planner hooks that 17 and 18 do not have." (U1)
- "A database with only the reader extension holds no managed catalog,
  access method or event trigger." Only after Q3 runs in CI.
- "The managed objects include two event triggers that run for any
  operation that drops database objects in that database." (T5, P2)
- "PostGIS and pg_lake also ship more than one extension." (X1, X2)
  With the links, and nothing about their quality.
- "The reader's SF10 results are on PostgreSQL 19 and say nothing about
  managed tables." (T9)

May not be said:

- Anything about managed tables on stock PostgreSQL as shipped or
  tested. The proof is local and Reported (S1). *(Superseded 2026-12-28 for
  "tested": CI tests them on PostgreSQL 19, #745. No release holds them, so
  "shipped" may still not be said.)*
- "Seamless", "zero risk", "safe upgrade", or any claim that the two
  extensions cannot get out of step (P3, N4).
- "The reader cannot write." It appends when a table opts in (T8).
- "The reader is unchanged by managed tables" or "the reader has no
  managed code." The library is shared (step 6).
- "Nothing has been released." A source prerelease exists (T2).
- "Supports all PostgreSQL versions." It is three majors for the reader
  and one for managed tables.
- Any share of servers per major (N1), any statement about a hosted
  service (N2), any performance figure, and any comparison with another
  project beyond what its own documentation states.
- "Managed tables are impossible on 17 and 18." What is read is that the
  present code does not compile there (U2, N5).

## Questions for the owner

*(2026-12-28: both questions are decided, (a) two extensions and (b)
keep 17 and 18, labelled as secondary. See [Decision](#decision). The
text below is the question as the review put it. The texts of the two
chosen options are quoted there; the other four are named by title. Of
the last paragraph, the final name and the status of Q1 to Q7 stay
open.)*

**(a) On PostgreSQL 19: one extension or two?**
Recommendation: two. It rests on T5 with P2 (event triggers in every
database), on T10 with T3, P1, P7 and P11 (the reader ships first and its
databases would gain the managed set by update), and on P5 under the
three premises of step 2. It is a judgement (step 3). It does not
rest on 17 or 18. The costs are the section above and the requirements
Q1 to Q7 are owed. If a reader-only database on 19 is not wanted, the
answer is one.

**(b) PostgreSQL 17 and 18: keep as is, keep as a separately named
reader, or drop?**
Recommendation: keep as is, if the answer to (a) is two. They then cost
the packaging nothing (step 8), their running cost is T14, and both
majors are in support until 2029 and 2030, and 19 was first released
on 2026-11-19 (P9). A separately named reader has no use: it becomes
layout Two after an upgrade (step 9). If the answer to (a) is one, 17
and 18 need a
version line and its update scripts (step 9), and that is the point at
which dropping them saves design work. No adoption figure supports
either choice (N1).

Also open: the second extension's final name, and whether Q1 to Q7 are
release requirements for R2.
