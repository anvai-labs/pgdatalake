# Protected PostgreSQL reads on a mixed cut

[Raw receipt](protected-reads-20261230.json) · [Canary contract](../../03c-managed-rls.md#paired-postgresql-canary)

On the tested fork, managed reads took about 104–117 ms at the median.
Heap medians were 3–17 ms. Keep the heap as the reference path.
This comparison exercises a small single-file layout and a new backend
for each statement. It does not predict reuse on pooled connections
or throughput on large archives.

## Results

Each cell is the median (minimum–maximum) in milliseconds across
three timed samples. Client time covers local psql submission through
full response collection. CPU covers the entire PostgreSQL cgroup
during the query window.

| Visible | Query | Storage | Client ms | Server CPU ms |
| --- | --- | --- | ---: | ---: |
| 1% | Payload | Heap | 3.184 (3.144–3.254) | 2.751 (2.742–2.779) |
| 1% | Payload | Managed | 104.313 (102.308–107.972) | 95.814 (92.723–97.941) |
| 1% | Count | Heap | 3.174 (3.051–3.418) | 2.896 (2.886–3.176) |
| 1% | Count | Managed | 103.620 (103.619–104.275) | 94.526 (93.988–94.630) |
| 90% | Payload | Heap | 16.899 (16.730–17.072) | 7.054 (6.935–7.129) |
| 90% | Payload | Managed | 116.544 (111.975–129.203) | 96.619 (94.044–102.840) |
| 90% | Count | Heap | 3.697 (3.636–4.012) | 3.506 (3.474–3.775) |
| 90% | Count | Managed | 104.710 (103.720–104.904) | 95.379 (94.247–96.113) |

All 24 measured statements passed. The 1% policy exposed 101 rows
and the 90% policy exposed 9,090. The managed projection and count
each made 12 requests per execution at either selectivity. Each
received 62,963 response body bytes, including 59,348 Parquet bytes.
The heap made no origin requests. The combined cluster peak through
the last measured read was 61.73 MiB, including setup. This peak
cannot be attributed to either arm.

## Scope and reproduction

Use the exact [source revision](https://github.com/anvai-labs/pgdatalake/commit/33abef39c97e255b1d42a2b439d11884ab7d96cb)
with the release and assertion settings recorded in the receipt.
On a reserved Linux host run the linked canary once without arguments
to verify the workload, then once with `--measure`. The measurement
uses an isolated socket-only cluster, one loopback origin, a four-CPU
quota, 2 GiB memory limit and no swap. It excludes connection setup,
validation, and the origin's CPU from per-query metrics. One untimed
warm-up per arm precedes three matched pairs in alternating order.
The raw arrays are ordered minimum, median, maximum. No tail percentile
is inferred.

The measured invocation including setup and teardown spanned about
eight seconds by whole-second timestamps. The host had concurrent
background activity as recorded in the receipt. Execution cost is
withheld because no priced machine launch, request-class accounting
or storage and network charges were captured. Before considering
pruning, separate first-use reader initialization from repeat scans
and test file layout independently. No deployment gate passes here.
