# Execution cost in performance comparisons

## Billing boundary

A pass models one Linux EC2 start on a dedicated reader that is released
after the pass. Measure monotonic elapsed time from setup after acquiring
the rig through connection cleanup and snapshot checks. Include pauses,
all arms, failed attempts, retry, warm-up, diagnostic and proxy runs.
Add known running seconds outside that interval once. If a host spans
several passes, use the outer running interval once for that comparison.
For a fleet or restarts, sum separately billed launches. Never multiply
a launch by worker count or sum overlapping wall times.

Use the larger of 60 seconds and elapsed seconds rounded up to the next
whole second. This conservative subsecond convention adds less than one
second above the minimum. Divide by 3600 and multiply by hourly USD.
A 12-second pass and a 59-second pass cost one minute each if launched
separately. A continuous 71-second run costs 71 seconds. Compare an
uninterrupted Spot scenario and an On-Demand scenario, each with the
same elapsed time. Price changes, capacity and provider interruption
credits need live evidence. [EC2 billing](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/how-ec2-instance-stop-start-works.html)
and [Spot interruptions](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/billing-for-interrupted-spot-instances.html).

Allocate the launch charge to nonoverlapping query and arm intervals by
elapsed share. Leave remaining setup and idle time visible as unallocated.
A query's share covers its full harness block and can contain several
executions. Keep hot execution medians and request means separate.
Report each covered S3 request at its published rate. Unknown counts
stay null. A partial subtotal cannot establish a total-cost win.

## Reading a receipt

Both `tpcds_sweep.py` and `duckdb_tpcds.py` print `AWS_MODEL` and add
`receipt.aws_cost` to the sweep JSON automatically. They do not call AWS.
Use `--rig-shape 16:128` only when that many vCPUs and GiB are allocated
to the reader. This declaration must match the reference prices. Without
it the output is labeled `reference_only`. A client machine, a worker
count or a DuckDB thread cap cannot establish the server's allocation.
Matching capacity alone does not predict EC2 performance.

| Receipt field | Meaning |
|---|---|
| `measured_ns`, `extra_seconds`, `billed_seconds` | One monotonic pass and any additional running time supplied by the launcher, then the billed interval |
| `spot`, `on_demand` | Alternative USD compute charges, unallocated share and modeled subtotal including storage and observed requests |
| `observed_attempts`, `missing_request_counts` | HTTP observations and classes lacking full coverage. See `logical_operations` for separately priced PostgreSQL reads. A missing observation makes the corresponding sum partial |
| `blocks` | Query, arm, phase, status, elapsed time, observed GET/HEAD/LIST counts and charges, and each market's allocated subtotal in USD |
| `unallocated_ns` | Pass setup, additional running time and any gaps outside blocks. The minimum charge is distributed over actual running time |
| `profile` | Frozen regional prices, instance shape, source identifiers and Spot observation time |

The PostgreSQL plan and execution passes use the isolated **server**
counters covering leader and workers. In the pair and diagnostic passes,
the cumulative snapshot after analysis includes timed samples, failed
attempts since reset, warm-ups and diagnostic reads. Add the separate
plan and pre-retry snapshots exactly once. These counters measure **logical** completed storage operations.
Stream opens, hidden retries and failed transports can differ from wire
requests. Use one estimated GET per completed read or stream open and
one HEAD per completed HEAD. Keep GET and HEAD wire attempts unknown.
When an optional counter read fails, retain the original query result
and available costs. Check `missing_logical_phases` on the block for
unpriced phases.
The subtotal includes `s3_requests_usd` once. It is the sum of
`observed_attempts_usd` and `logical_operations_usd` for disjoint blocks.
Keep the old CSV
`request_usd` and `server_request_usd` for their original per-execution
comparison and fixed tariff. Never add them to the pass estimate.
The LIST pass prices its scoped leader GET, HEAD and LIST observations
separately. Retain interval completeness and worker coverage. Even a
complete leader event misses planner calls, unscoped paths and worker
requests. Keep all three wire totals partial. Never substitute a REST
catalog listing.

DuckDB uses separate direct and counted proxy blocks. The direct run's
requests are unknown. Only the proxy setup, extra counted executions and teardown in the first
thread configuration contribute classified API charges. Count arrivals
when the proxy accepts a request, even for a late response. A block can
have incomplete response bytes at the reporting cutoff. Do not add one arm's
requests to another, assume an unobserved class was free, or compare
full-pass subtotals as if the engines did equal work. Verify the same
pins, digests, cache conditions, concurrency, timed sample count and
instrumentation before any efficiency claim. Keep timeouts and invalid
answers in spending, exclude them from useful completions and disclose
them. Runs that abort before writing a receipt require external lifetime
and usage records.

## Match the deployment

Declare the actual allocated capacity with `--rig-shape`. The built-in
profiles use the same regional price snapshots below. A custom
`--aws-cost-profile` overrides selection and must match the declaration.

| vCPU:GiB | Instance | Bundled NVMe GB | Spot USD/h | On-Demand USD/h | EC2 SKU |
|---|---|---:|---:|---:|---|
| 4:16 | m8id.xlarge | 237 | 0.0976 | 0.26104 | 7NA9S73E2QXWYYQ9 |
| 4:32 | r8id.xlarge | 237 | 0.1153 | 0.33264 | W6CEPUV66HEVUDH6 |
| 8:32 | m8id.2xlarge | 474 | 0.1997 | 0.52208 | XATJC7PYQZKUHTJX |
| 8:64 | r8id.2xlarge | 474 | 0.2913 | 0.66528 | 2YCMW4JWP5HN2ZQE |
| 16:128 | r8id.4xlarge | 950 | 0.4640 | 1.33056 | BM6WMPQUMCZNAYWT |

[Scan parallelism](../../src/backend/access/lakehouse/fdw_plan.c) defaults
to four participants per eligible scan including its leader. With four
available CPUs it reserves one for the OS and allows at most two workers
plus the leader. More Gather nodes, sessions and per-operation memory
can raise demand. Test 8:32 for four participants and compare with
4:16 under real resource limits before moving a workload.

The [instance cache](../../specs/lakehouse/modules/21a-instance-ranges.md)
defaults to 512 MiB of retained RAM per instance with a configurable
ceiling of 1 TiB. This excludes worker overhead, shared buffers and
executor memory. With an empty directory setting,
`$TMPDIR/lakehouse-cache/<system-id>` (usually under `/tmp`) uses 10% of
the mount, with a 4 GiB floor on mounts of at least 4 GiB and a 32 GiB
ceiling. A 32 GiB root therefore gets 4 GiB. Always leave room for the
1 GiB free-space reserve. For all sizes, explicitly configure a dedicated
disk-backed directory such as `lakehouse.instance_cache_dirs =
'/mnt/nvme/lakehouse:32GiB'` on the preloaded server and check the
worker log and disk delivery counters. The disk tier rejects tmpfs.
Budget for the actual working set. Measure peak memory and file cache
under the same concurrency. Linux can reclaim cached file pages, and
pages on disk may duplicate promoted ranges in RAM. Do not count an
entire disk allocation as resident memory or sum shared RSS over workers.
If the full 32 GiB of disk files stay resident alongside a full 512 MiB
resident cache, these two components alone use about 32.5 GiB. Test 8:64
when that residency is a goal and verify peak memory under load.

## Price snapshot and assumptions

US East (N. Virginia), USD, shared Linux, no reservations, Savings Plans,
free tier or negotiated credits. The default models an x86
[R8id](https://aws.amazon.com/ec2/instance-types/r8i/) memory-optimized
reader with **32 GiB of local NVMe for disposable cache and 32 GiB of
gp3 for the OS and other files**. [AWS bundles a 950 GB SSD](https://docs.aws.amazon.com/ec2/latest/instancetypes/mo.html)
with this shape. [Instance store is included](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/InstanceStorage.html). Limit the cache to 32 GiB, charge the whole instance and do not
add an EBS cache fee. Never depend on cache contents surviving stop or
replacement. This scenario does not change a running server's cache
settings. Record actual cache limits and media when comparing runs.
The PostgreSQL receipt distinguishes `instance_cache_dirs` (automatic,
disabled, or configured per-mount limits without paths) from
`disk_cache_max_bytes` (private per-backend spill). Check the effective
mount capacity and medium independently. In plan mode each observation
records its connection. The receipt summarizes the last cold and warm
connections. The reference host is a capacity scenario for local timings.

| Component | Rate | AWS source |
|---|---:|---|
| r8id.4xlarge, 16 vCPU, 128 GiB | $1.33056/hour On-Demand | [EC2 offer 20261214215958](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/20261214215958/us-east-1/index.csv), BM6WMPQUMCZNAYWT |
| Same shape, Linux Spot | $0.4640/hour | [Regional Spot feed](https://website.spot.ec2.aws.a2z.com/spot.json) observed 2026-12-16 05:38:27 UTC, [pricing scope](https://aws.amazon.com/ec2/spot/pricing/) |
| gp3 baseline, one 32 GiB volume by default | $0.08/GiB-month | [EBS](https://aws.amazon.com/ebs/pricing/), EC2 offer JG3KUJMBRGHV3N8G |
| S3 Standard whole, range or streaming GET and HEAD | $0.0004/1,000 attempts | [S3 offer 20261214230727](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/20261214230727/us-east-1/index.csv), ZWQ6Q48CRJXX4FXE |
| S3 LIST | $0.005/1,000 attempts | Same S3 offer, E9YHNFENF4XQBZR6 |
| S3 Standard storage in the first 50 TiB | $0.023/GiB-month | Same S3 offer, WP9ANXZGBYYSGJEA |

The reader has only private IPs. Use the regional S3 route through a
[VPC gateway endpoint](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html).
The standard S3 DNS name can resolve to public service addresses. The
route uses the gateway, without NAT, an internet gateway, a public IPv4
address on EC2 or a paid interface endpoint. Same-region EC2 to
[S3 Standard](https://aws.amazon.com/s3/pricing/) transfer, gateway
processing and retrieval cost zero in this scenario. Cache hits add no
origin request. Treat recorded attempts as billable for comparison.
AWS can exempt some errors. This is a model, not an invoice.

For the EBS-only alternative, export the `EBS_ONLY` profile with
`PYTHONPATH=scripts/perf python3 -c 'import aws_cost,json; print(json.dumps(aws_cost.EBS_ONLY))' > /tmp/ebs.json`.
It uses the same 16 vCPUs and 128 GiB on AMD r8a.4xlarge at $1.27808/hour
On-Demand (BSJ44ZX2RMU298B6) or $0.4278/hour Spot, plus two 32 GiB gp3
volumes. The two instance types have different processors and storage
performance. Repricing a run cannot measure those differences.

Assume each volume lasts for the launch with baseline IOPS and throughput,
and prorate using a 30-day month. `--stored-gib` optionally allocates
the retained S3 footprint for actual running time. Omission means
unknown. Include all retained objects when claiming total storage,
including metadata and older versions. Shared data storage must be
allocated once. Record separately any extra volume lifetime or performance,
control plane, KMS, catalog, logging, cross-AZ traffic, client egress,
other operations and taxes. Spot is a fixed regional scenario. Archive
[AZ prices](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/using-spot-instances-history.html)
and lifecycle records for a live run.

## Repricing and other harnesses

Pass `--extra-running-seconds N` for additional running time and
`--aws-cost-profile FILE` for a complete replacement price snapshot.
Export `jq '.receipt.aws_cost.profile' sweep-receipt-*.json` from a single
receipt. Refresh prices from the linked offers and feed before a public
comparison. Verify the latest available same-architecture instance,
allocated vCPU and memory, tenancy, operating system, price provenance
and region together. The harness checks declared shape agreement and
supports us-east-1. The operator verifies external prices and any
replacement SKU. Preserve the original receipt when repricing.

For another harness, pass one launch's elapsed nanoseconds and disjoint
query blocks to `aws_cost.estimate`. Use one block per concurrent batch
when per-query allocation would overlap. Use null counters where
unobserved. The [offline tests](test_aws_cost.py) check the billing
minimum, elapsed shares, failures and partial request coverage.
