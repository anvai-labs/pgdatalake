# Where exact join estimates spend CPU · 2026-12-22

The [capture study](join-capture.md) included collection in elapsed
time. Here we measured the initial reads separately and used the same
retained counts for the five annual Groups queries. The CPU gap
persisted after collection. Changing the aggregation strategy while
keeping exact join estimates removed most of that gap at the median.
It did not improve elapsed time: the sorted plans took longer in
every round. Keep the default off.

[Local Linux SF10 plans, common settings and samples](join-profile.zip)

## The work before LIMIT 100

All twenty analyzed plans completed the hash join once. Native
estimated 13,773 or 15,709 rows against 314,996 to 557,993 actual.
The three other modes matched the actual join rows for every year.

- Counts used one batch of hash aggregation. The top-N sort needed
  every group, 50,888 to 67,807 per year, to choose the first 100.
  The five root nodes reported zero temporary blocks written.
- Native and Sorted used an external merge sort on the full join
  output. Each sorted aggregate took only 636 to 1,105 rows from
  that sort before LIMIT stopped it at 100 groups. The five roots
  reported 3,744 temporary blocks written per mode.
- With the join bound enabled all five fact scans per mode completed
  the bound. Disabling it for a separate Counts diagnostic removed
  that marker. Either way, every fact scan examined six row groups,
  pruned zero and returned all 2,875,432 rows. This rules out a
  difference in rows scanned here. It does not measure bound overhead.

For example, the 1999 join estimate rose from 13,773 to 555,503.
The estimated total cost of the LIMIT path was 384,386.74 in Counts
and 438,265.63 in Sorted. PostgreSQL charges for sorting the larger
input even if the aggregate stops early. In the hash plan it sorts
an estimated 81,896 groups with a bound of 100. These are planner
cost units. See the sort and aggregate models in
[costsize.c](../../../../../src/backend/optimizer/path/costsize.c).

As a diagnostic, sum the inclusive time of the LIMIT node less that
of its hash join across the five instrumented plans. This leaves
about 603 ms in Counts, 169 ms in Sorted and 158 ms in Native above
the join. Reported planning time summed to under 4 ms per mode.
Node timing adds instrumentation overhead. These differences include
executor overhead and waits and do not isolate CPU.

## Matched trials

Median and range in milliseconds across three rounds. Plain and
Capture each cover one transaction with two initial reads. The
other rows each cover five transactions without collection.

| Mode | Elapsed | Backend CPU |
| --- | ---: | ---: |
| Plain | 546 (524–590) | 140 (130–150) |
| Capture | 616 (600–622) | 200 (190–200) |
| Native | 3562 (3480–4759) | 1330 (1310–1560) |
| Counts | 4326 (3873–4443) | 1940 (1840–1960) |
| Sorted | 4613 (4326–4812) | 1410 (1310–1440) |

Capture used more backend CPU than Plain in each round. Counts used
more than both Native and Sorted in each round. Sorted took longer
than Counts in all three rounds, and longer than Native in all three.
Per round Sorted took 53, 1,133 and 765 ms longer than Native while
its backend CPU differed by -150, +110 and 0 ms. Nothing recorded
here explains the rest. All 45 grouped results matched the
date-range controls by digest. All six sets of sums agreed with the
previous capture study. The workload is exploratory. Test other
limits and group cardinalities before considering a costing change.

## Reproduction

Use PostgreSQL 20devel at
`746e5b5e1b166bb18ae62854f9118998bdf2b76c` with the
[capture setup](join-capture.md#reproduction), one fresh cluster,
the recorded pins and bigint projections, ANALYZE once per table and
the recorded common settings. Check pins and input summaries before and after.
The receipt identifies the server and loaded module by SHA-256.

1. Use a fresh connection with session retention enabled. Run the
   two recorded reads together with sizing and capture on and commit.
   Then run each recorded query in its own transaction, 1998 through
   2002. Collect EXPLAIN ANALYZE with buffers, timing and summary in
   JSON format. Use Native, Counts, Sorted and Unpruned in that order.
   Native disables sizing. Counts enables it. Sorted changes only
   `enable_hashagg` to off from Counts. Unpruned changes only
   `lakehouse.join_key_pruning` to off from Counts. The archive holds
   one settings map for all modes. It does not record these switches
   per case or per trial; the analyzed plans show their effect, the
   timed series do not.
2. For each timed round start a fresh connection with retention on.
   Run the two reads in one transaction with sizing on and capture
   off (Plain), then again with capture on (Capture). Reverse that
   order in round two. Use local settings. Keep the committed pair
   on the same connection through all three query series.
3. Run Native, Counts and Sorted as above without EXPLAIN. Rotate
   the order left by one each round. Disable automatic preparation.
   Time each workload from before BEGIN through final COMMIT,
   including settings and fetching results. Use a monotonic clock
   and backend user plus system ticks at 10 ms resolution. Compute
   digests afterwards. Caches can carry over. One client and three
   rounds cannot establish a general elapsed advantage.

No request accounting, provider comparison or cost receipt was taken.

Replay from the repository root with
`python3 -B scripts/perf/test_join_reuse.py`.
