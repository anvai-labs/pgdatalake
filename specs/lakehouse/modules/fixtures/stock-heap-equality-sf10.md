# Stock reader against native copies · TPC-DS at SF10 · 2026-12-25

The R1 gate in [the release trains](../../12-roadmap.md#release-trains) asks
that each TPC-DS query on stock PostgreSQL 19 return the row count and typed
digest that native PostgreSQL tables return for the same pinned SF10 data.
This receipt records one comparison of that kind. It does not close the gate.

Statement names here are file ordinals in
[`queries99`](../../../../scripts/perf/tpcds/queries99), which holds 103
files, not TPC-DS query numbers.

Of the 103 statements, 95 return the same row count and digest on the Iceberg
foreign tables and on the native copies at SF10. The other 8 have no complete
result on the native copy at SF10 and were compared at SF1 only, where they
are equal too. No pair of complete results differs at either scale. The
figures are in [the data file](stock-heap-equality-sf10.json).

Five of the 95 (`query18`, `query25`, `query26`, `query58`, `query70`) return
no row on either side, and 20 of the 103 results hold one row.

## What was compared

- **Build.** PostgreSQL 19.0 from the commit CI pins for its stock job, with
  the stock package (`0.1-fdw`) built from `lakehouse-dev` at `345f0db7b942`.
  Later commits were not run.
- **Iceberg side.** 24 foreign tables over the SF10 TPC-DS tables of a
  Lakekeeper catalog on S3-compatible storage. This is a workstation rig, not
  the repository's CI fixture; the catalog and store versions were not
  recorded.
- **Native side.** One unlogged table per foreign table, filled with
  `CREATE TABLE ... AS SELECT * FROM` the foreign table, analyzed, with no
  index: 191,496,668 rows at SF10 and 19,501,555 at SF1.
- **SF1.** The same server, build, runner and settings, over the SF1 tables
  of the same catalog. Their snapshot IDs were read once, after the SF1 passes,
  and are in the data file; nothing was read before, so the SF1 pin is not shown.
- **Statements.** Both sides ran the same SQL text; only `search_path`
  differed. Two workers per gather, 256 MB of `work_mem`, JIT off. No time was
  recorded, and the result files hold neither a cap nor an elapsed time: the
  caps below are the ones the runner was given.
- **Digest.** `result_digest` of [`pinned_receipt.py`](../../../../scripts/perf/pinned_receipt.py):
  SHA-256 over the sorted rows with their multiplicities and decoded scalar
  types. It strips trailing zeros of a numeric, so `1.50` and `1.5` hash
  alike. The lists of column type OIDs were compared too; they carry no type
  modifiers, and the native columns take their types from the foreign tables,
  so equal lists follow almost by construction.

## Passes

A statement did not run once per side. The passes were:

| Pass | Scale | Side | Cap | Statements | Complete |
|---|---|---|---|---|---|
| First | SF10 | both | 300 s | 103 each | 101 foreign, 89 native |
| Second native | SF10 | native | 7200 s | `query1`, `query4`, `query6`, `query11`, `query14`, then `query15` | `query6`, `query14` |
| Third native | SF10 | native | 3600 s | `query17`, `query33`, `query35`, `query38`, `query68`, `query85`, `query98`, `query99` | `query33`, `query35`, `query68`, `query85` |
| Later foreign attempts, two passes | SF10 | foreign | between 3000 and 4000 s; which cap each attempt had was not kept | `query4`, `query11` | none |
| SF1 | SF1 | both | 1800 s | the 14 without a native result in the first pass | 14 foreign, 12 native |
| Second native at SF1 | SF1 | native | 7000 s | `query14`, `query15` | both |

So six of the 95 (`query6`, `query14`, `query33`, `query35`, `query68`,
`query85`) have their native result from a later pass than their foreign one.
The second native pass was stopped by hand while `query15` ran, which left no
record. One of the three foreign attempts at `query11` ended with a catalog
connection error (`08000`), not at its cap. The later foreign attempts ran
beside the second native pass and the SF1 load and run on the same server.

## The 8 statements compared at SF1 only

| Statement | Native copy at SF10 | Foreign tables at SF10 |
|---|---|---|
| `query1`, `query15`, `query17`, `query38`, `query98`, `query99` | no complete result | complete |
| `query4`, `query11` | no complete result | no complete result |

The native copy has no index, so a statement that does not finish there says
nothing about the extension.

`query4` and `query11` not finishing on the foreign tables is unexplained.
[An earlier SF10 record](sf10-gap/cohorts.csv) has ordinals 4 and 11
completing in 24.4 s and 8.8 s on a fork build, with other settings and on
another day. This run did not look for the cause; nothing here says whether
it is the stock package, the two-worker setting or the load on the machine.

## What this does not show

- **The native copy is not an independent reference.** It was filled through
  the extension's own full scans. The comparison therefore checks filters,
  pruning, pushdown, joins and aggregation over the foreign tables against
  the same rows read once in full; it would not see an error that a full scan
  itself makes. No second reader checked the rows or the counts. As far as
  that goes, the foreign side's SF10 row counts and digests equal the
  PostgreSQL columns of [the earlier record](sf10-gap/cohorts.csv) for the
  100 statements both hold.
- **Row order is not checked.** The digest sorts the rows. Ties at a `LIMIT`
  were not judged by the [result reference](../08c-tpcds-hotspots.md#returned-values-and-performance-qualification);
  every pair of complete results has an equal digest.
- **The pin rests on 22 of 24 snapshot IDs.** The IDs were read with
  `lakehouse.table_health` before the first pass (by the author's account
  before the native copies were filled; no result file shows that order), and again
  after the last foreign SF10 statement; 22 are unchanged. For `inventory` and
  `ship_mode` the second call was refused ("could not resolve the file
  inventory"; SQLSTATE `0A000` was seen for `inventory`, and not looked at
  for `ship_mode`), though the first had answered. The cause was not sought.
  A count of both tables on each side, made by hand after the run and not in
  the result files, was equal: 133,110,000 and 30. The foreign tables name no
  snapshot, so nothing but the unchanged IDs holds the pin.
- **Eight statements have no SF10 comparison.**
- **One build and PostgreSQL 19 only**, on a shared workstation beside other
  work.
