# SF10 q82 on the shared snapshots · 2026-12-21

The [staged sample](q82-statistics.md) missed most store ticket
values on regenerated data. On the existing Garage tables a new
ANALYZE sample estimated 138,781 distinct sales tickets. Refreshing
that column estimated 2,428,490 against an exact count of 2,400,000.
Refreshing all four store join keys left the dynamic estimate at
39,064 groups. The store branch actually produced 4,830,296 groups.

[Ten estimated plans and controls](q82-distinct.zip) ·
[Maintenance contract][maintenance]

[maintenance]: ../../../08-maintenance.md#41-refresh-clustered-integer-keys

## Changes in order

Each step after ANALYZE refreshed one more column. The recorded and
dynamic plans used the same stored statistics at each step. The anti
join removes returned items. Its Plan Rows values are parallel estimates.
The group columns give Plan Rows for the final or simple store aggregate,
excluding any partial aggregate.

| Added statistic | Dynamic anti | Groups | Recorded anti | Groups |
| --- | ---: | ---: | ---: | ---: |
| ANALYZE only | 1,257 | 3,017 | 1,258 | 3,019 |
| Sales ticket | 43,335 | 104,003 | 43,527 | 104,465 |
| Returns ticket | 17,172 | 41,213 | 17,650 | 42,360 |
| Sales item | 24,300 | 58,319 | 24,721 | 59,330 |
| Returns item | 16,277 | 39,064 | 16,765 | 40,235 |

The refreshed returns ticket estimate was 1,710,252 against 1,696,264
distinct values. Both item estimates were 102,068 against 102,000.
All four refreshes reported approximate counts. Better estimates for
individual keys need not move the group estimate closer at every step.

The upstream parallel sales and date join stayed at 56,636 estimated
rows under dynamic and 56,683 under recorded. Independent counts on
the same pins gave 5,443,210 store sales matching the 1998 dates and
4,900,844 after excluding returns. These are whole-branch counts.
Do not compare them directly with per-participant estimates. Check
how the planner estimates overlap between filtered date keys and
the sales dates before tuning the returns join further.

## Scope and repeat procedure

Use the existing SF10 census and [query file 82][sql]. The two
receipt files identify the installed Linux PostgreSQL 20devel
server and mapped module by SHA-256. No source revision is inferred
from those hashes. These are local planning diagnostics. The complete
query was explained without execution. The counts are separate queries.

[sql]: ../../../../../scripts/perf/tpcds/queries99/query82.sql

1. Take the benchmark lock. Make a disposable database copy of the
   fresh foreign tables with the authorized owner mapping. Check
   the seven catalog UUIDs and current snapshots against the
   [census][pins] and add explicit snapshot selectors to the copies.
   Use the existing catalog FDW route for ANALYZE and planning.
2. Run ANALYZE once per table in alphabetical order with the 64 MiB
   budget and statistics target 100. Check the two store tables'
   ticket and item counts in pg_stats, plus the sales date count.
   Negative n_distinct denotes a fraction of the row estimate.
3. Run EXPLAIN with JSON and SETTINGS for the original SQL, first
   dynamic then recorded, in separate sessions. Repeat after each
   refresh. Use the settings in receipt.json. Each saved plan keeps
   selected fields including the join conditions and group keys.
4. For each refresh, in one transaction on the copy, bind the server
   to the table UUID, storage root, catalog prefix and region. Use
   the existing [loopback fixture route][route] for the bound call.
   Invoke lakehouse.refresh_distinct on that one pinned table with
   one column, paired estimates off and a 5,120 MiB inventory limit.
   Restore the original routes and remove the binding before commit.
   Each sales call read 73 files and each returns call read six.
5. After the last plan, count rows, distinct tickets and distinct
   items on each store table. Count groups from the store subquery
   with a HAVING restriction on year 1998. For the separate date
   and anti join counts use the SQL in controls.json on another
   fresh copy with the same pins. Recheck identities and current
   snapshots at the end of each successful pass. Drop the copies
   and release the lock.

[pins]: ../tpcds-hotspots/managed-projection-screen-sf10.json
[route]: ../../../../../scripts/perf/README.md

One setup attempt stopped on an empty statistics result. A later
attempt reached the sample plans but failed at the first refresh
because the bound profile refused direct HTTP on the network.
The completed sequence used the fixture forwarders for maintenance.
The two incomplete attempts have no saved timing or traffic ledger.

The successful sequence spent 25.98 seconds across the seven ANALYZE
calls. Refresh transactions took 1.78, 0.41, 2.67 and 0.42 seconds
in order. The receipts give individual elapsed seconds for each
planning and counting call as well. Each interval includes launching
a client, connecting and applying settings. These single observations
support no speedup or deployment cost claim. Complete request counts,
cloud launch intervals, CPU and memory shape, regional rates, storage
and network billing inputs are missing.

Verify the receipts offline from the repository root with

```sh
python3 -B -m unittest discover -s scripts/perf \
  -p test_native_result_audit.py -k test_q82_distinct_refresh
```
