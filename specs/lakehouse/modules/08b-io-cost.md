# Object request and publication cost gates

Module 02 owns projected scan I/O. Module 04 owns publication scheduling and
maintenance cadence. Module 08 measures consumed operations and bytes at the
transport boundary. Module 01 maps each call to the enrolled storage profile's
billing class. The hosted operator supplies deployment-specific prices and plan
budgets. These budgets are proposed until backed by a release-build receipt.

## Published scans

Keep PostgreSQL's exact projected attributes and local quals with the scan.
Within one authorized object version and open scan, coalesce adjacent decoder
reads into bounded windows. Clip prefetch to known projected chunk bounds and
the object end. Reuse bytes already fetched for the adjacent body. Keep the
window behind the existing scope check. A revoked grant or a reopened security
scope cannot read bytes from an earlier scope. Qualify seeks, short reads,
interrupted requests, cancellation and early LIMIT. [S3 range reads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/download-objects.html)

The release-build `date_dim` canary returned `(2450992,1998)` at Iceberg
snapshot `4331476042592330844` over a 1,352,305-byte Parquet file. Each
variant gave the same counts in three runs. The cost column extrapolates
100,000 repetitions at the published AWS S3 Standard example rate of
$0.0004 per 1,000 GETs. It covers data range GETs alone. [AWS S3 pricing](https://aws.amazon.com/s3/pricing/)

| Variant | Data range GETs | Data bytes transferred | Estimated range GET charges |
|---|---:|---:|---:|
| Original wide attachment | 4,719 | 1,352,301 | $188.76 |
| Planner projection | 369 | 223,408 | $14.76 |
| Projection and bounded coalescing | 16 | 224,515 | $0.64 |

The final projected read also issued one catalog call, three metadata GETs
and one data HEAD, for 21 total calls. It transferred 1,107 overlapping data
bytes. Whole-row and system-column fallback retain all columns and have
a separate 156-range observation. Use the
[same-pin fixture](../../../src/test/lakehouse/fixtures/pinned-reader-io-check.py)
with `--require-projection` and `--projection-baseline` to enforce the
projected request and byte budget on this workload. The repetitions qualify
the observed I/O counts and leave latency percentiles unmeasured.

Use the same artifact settings, exact Iceberg pin and independently verified
result for baseline, projection alone, coalescing alone, and both. Begin with
a proposed gate of at most 64 data range requests for this projected canary
and at most 1.25 times the projected baseline's transferred data bytes. Keep
the existing zero-forbidden-request gate. Report outcomes separately when a
change meets the call budget and increases the byte budget. Add sparse lookup,
wide scan, early LIMIT, multi-row-group and remote retry controls before
choosing a default for all workloads. Bound per-file retained bytes and total
session memory. A released default requires profile-specific evidence.

For each attempted query, record full, ranged and metadata GETs, HEAD and LIST,
catalog calls, fetched/requested/useful bytes, retry calls, repeated or
overlapping intervals, peak buffer memory and final outcome. Group by security
scope and cache state without storing credentials. Count unsuccessful requests
and bytes for the cost estimate as well. Preserve the raw trace and samples.
Tail statistics require a comparable release-run distribution, including
timeouts. Cost improvement requires equivalent rows, fewer billable operations
and an acceptable byte and memory trade-off. [Qualification](08-qualification.md)

The blocking published-reader API accepts an optional `S3RequestMeter`.
Create one per independent read and attach it with
`PublishedTable::with_request_meter`. Retain the handle to snapshot it even
after an error or early close. Metadata object reads, delete loads and data
tiles share it. Independent readers retain separate meters even if their
connections are reused. The meter records whole GET, range GET, HEAD, ListObjectsV2
and other operations by HTTP outcome. It counts object-store retries that
reach the HTTP service again and records a cancelled response as unknown.
It measures response headers, including error status, at the signed service
boundary. Low-level HTTP-client retries, wire bytes and catalog REST calls
require their own observations. Keep these attempt counts separate from
completed logical origin operations and provider-classified billable usage.
When PostgreSQL resumes an existing scoped handle, its requests go to the
executor interval that is active at dispatch. An embedded reader's explicit
meter belongs to that reader across host intervals.
[Published-reader API](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/published_reader.rs) ·
[S3 request meter](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/storage/request_meter.rs)

## Publication by size or age

Wake workers from durable local pending state. A table with no committed
pending work makes zero catalog or object calls. Rank due bindings locally and
batch eligible segments within one authorized binding and claim budget. Trigger
at the size or active age threshold and keep an explicit budget on catalog
commits, object writes, retry lookups and bytes. Leave unsettled sends lookup
only and use bounded retry/backoff during provider outages. Full queues retain
acknowledged input and expose backlog age and `deadline_elapsed` through the
receipt contract. The freshness deadline remains visible when admission is
delayed. [Publication contract](04-staged-publisher.md)

In a 30-day model with enough continuous activity for one nonempty age-driven
publish per interval, a minute means 43,200 publishes per binding and 20 seconds
means 129,600. With one data file and two writer metadata PUTs per append, that
is 129,600 or 388,800 PUTs per binding before catalog-generated metadata,
retries, compaction and housekeeping. Validate those counts independently for
each profile. Keep the proposed one-minute age as the initial experiment and
qualify 20 seconds only for a measured freshness/usage requirement. Measure
application COMMIT to first successful external pinned read separately from
eligibility and compute wake. A quiet table that receives no new writes costs
zero publication requests after its backlog clears.

Use the same validated published data for sparse/active/burst/outage and
recovery runs. Record number of publishes, files and file-size histogram,
object counts per commit, metadata growth, retained bytes, and compaction
GETs/PUTs/rewritten bytes. Verify exact retained-snapshot rows before and after
compaction. Renegotiate the freshness budget if small files and catalog work
dominate. Base file sizing on observed encoded output.

## Billing profile

Estimate costs by multiplying the measured count in each billed operation
class by its region/class rate. Add byte retrieval, network, storage,
maintenance and compute as separate terms. Billable operations can differ
from HTTP requests. For example, Google Cloud Storage separates Class A/B and
flat/hierarchical namespaces. Azure publishes transaction units for operations
that move data, so measure the actual Azure endpoint and operation mapping.
Keep calculator inputs, currency and price date in each qualification receipt.
Promote rate assumptions only after checking provider invoices or equivalent
SKU counters on the advertised deployment profile. A local S3-compatible
fixture qualifies request behavior and supplies model inputs. [Google Cloud storage pricing](https://cloud.google.com/storage/pricing) · [Azure Data Lake pricing](https://azure.microsoft.com/en-in/pricing/details/storage/data-lake/)

For a proposed larger read window, compare saved request charges against added
retrieval and transfer charges at the same pin. The request savings are
`avoided_billed_requests × rate_per_request`. The added byte charges are
`extra_billed_bytes × (retrieval_rate_per_byte + transfer_rate_per_byte)`.
Keep the conservative window if a larger one misses the byte, memory or
first-row latency gate, even when request charges would fall.

## Provider pricing catalog and lifecycle

The kernel infers the storage API from the Iceberg table location returned in
Lakekeeper's metadata. An adapter can check this classification against the
actual data and delete file locations in the admitted scan. Mixed families or
an empty file set yield no uniform scan classification. This check makes no
network calls and can be cached for the plan. The metadata JSON location can
use a different storage API, so it remains a separate locator.

| Location | Storage API family |
|---|---|
| `s3://`, `s3a://`, `s3n://` | S3-compatible, including AWS S3 and local services such as Garage. |
| `abfs://`, `abfss://` | Azure Data Lake Storage. Fabric authorities select the separate OneLake family. |
| `wasb://`, `wasbs://` | Azure Blob Storage, with the same Fabric authority check. |
| `gs://` | Google Cloud Storage. |
| `file://` with a local authority, or an absolute filesystem path | Local disk. |

`adls` is a Lakekeeper profile type. Its table URIs use the appropriate Azure
scheme above. An unrecognized scheme such as `alds://` leaves the family
unknown. [Lakekeeper storage schemes](https://docs.lakekeeper.io/docs/latest/storage/) ·
[Azure ABFS URI](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction-abfs-uri) ·
[Fabric OneLake endpoints](https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api)

Point the authorized S3 endpoint binding at Garage during a local test
while keeping the table and file locators on `s3://`. The existing signed
reader follows the admitted endpoint binding.

For cloud pricing, the host supplies the provider, region, tier, network route
and relevant account variant from its verified deployment binding. The URI
family must agree with this scope. Azure scopes also require `storage_family`
set to `azure_blob` or `azure_data_lake`, because the Blob and DFS APIs can
bill different units on the same account. A scheme identifies the API and leaves
billing undetermined. A local proxy can still forward to a paid service.
Unknown scopes or unmatched profiles keep the incumbent cloud policy with
an unpriced result. For local disk or a verified no-charge emulator, use
latency under the I/O and retained-memory limits. Emulators preserve their
object operations and body bytes for measurement and hypothetical replay.

| Backend | Request meters in the catalog |
|---|---|
| AWS S3 | Read for GET and HEAD, LIST, write, and other priced operations. |
| Azure Blob | Read, list/create container, write and other. For example, Get Blob Properties is Other on standard general-purpose v2. |
| Azure Data Lake Storage Gen2 | Read, write, other, iterative read and iterative write. Azure bills DFS reads in applicable size units, so the adapter classifies usage before pricing. |
| GCS | Class A and Class B for ordinary object access, with C or D for profiles that use those operation classes. For example, listing objects is Class A and reading an object is Class B. |
| Local disk or verified emulator | Latency and resource consumption. |

[Azure transaction categories](https://learn.microsoft.com/en-us/azure/storage/blobs/map-rest-apis-transaction-categories) ·
[Azure endpoint pricing](https://learn.microsoft.com/en-us/azure/storage/common/storage-plan-manage-costs#find-the-unit-price-for-each-meter) ·
[Azure billing examples](https://learn.microsoft.com/en-us/azure/storage/blobs/blob-storage-estimate-costs) ·
[Google Cloud operations and pricing](https://cloud.google.com/storage/pricing)

The version 1 JSON catalog contains a revision and a list of profiles.
Each profile binds a scope to a currency, effective date, source and rates
indexed by meter. A rate specifies the USD charge and the number of units
it covers. Operation and byte meters use explicit denominators so provider
units and tiers can be normalized without depending on a hard-coded regional
price. Transfer and retrieval are independent lanes. A zero rate is explicit.
Missing billable rates or unknown usage produce an unpriced forecast.
Preserve raw telemetry when repricing under a new catalog revision. A priced
quote carries the exact profile scope, revision, source and date, including when
an embedded profile supplies the rates for an external catalog's unmatched
scope. Keep profile revisions distinct when prices change.
[Shared pricing module](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_pricing.rs)

```json
{
  "version": 1,
  "revision": "example-us-east-1-2026-12-04",
  "profiles": [{
    "scope": {
      "provider": "aws_s3",
      "region": "us-east-1",
      "storage_class": "standard",
      "route": "same-region-gateway",
      "variant": "general-purpose"
    },
    "currency": "USD",
    "source": "https://aws.amazon.com/s3/pricing/",
    "effective_date": "2026-12-04",
    "rates": {
      "read": {"units": 1000, "usd": 0.0004},
      "list": {"units": 1000, "usd": 0.005},
      "transfer_bytes": {"units": 1, "usd": 0}
    }
  }]
}
```

Hosts call `PricingHandle::load` with an optional local config path during
initialization. The embedded public USD catalog covers only exact verified
matches for S3 Standard general-purpose in `us-east-1` over a same-region
gateway endpoint, Azure Data Lake Storage Gen2 DFS Hot HNS LRS in `eastus`
over a same-region direct route, and GCS Standard in `us-central1` with
same-location access for flat and hierarchical namespaces. The snapshot
records its observed prices as of 2026-12-04. An external profile replaces
the entire exact scope, with the built-in profiles still available for other
scopes. A missing rate for nonzero usage leaves the quote unpriced.
[Embedded rate snapshot](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/read_pricing_defaults.json) ·
[AWS S3 prices](https://aws.amazon.com/s3/pricing/) ·
[AWS S3 gateway endpoints](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html)

A host-controlled file refresh validates a replacement before swapping the
in-memory snapshot. Active decisions keep their original revision. An invalid
refresh preserves the last valid snapshot. Backend or library restart loads
from the configured file again. The deployment can refresh public or contract
prices into the file on its own schedule. The selector only consults in-memory
state during reads and planning.
[AWS price catalog](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/price-changes.html) ·
[Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices) ·
[Google Cloud Billing Catalog](https://docs.cloud.google.com/billing/v1/how-tos/catalog-api)

Use `python3 scripts/perf/storage_cost_replay.py RECEIPT.json` to rank matched
observations. The optional `--pricing-catalog CATALOG.json` overrides the
embedded rates by scope. Each receipt carries a baseline and observations
with elapsed time, body bytes, retained bytes and classified billable usage.
Use `null` or omit `billable_usage` when classification is incomplete. An empty
object records known zero billable units. Raw PostgreSQL attempt counts
require provider billing classification before pricing.
For a local emulator, include its `location` and `"emulator": true`.
Replay the same observations in a separate receipt with a hypothetical
cloud `scope` to estimate what that workload would cost on the target.
Price separate operation, retrieval and transfer charges under the service
limits. A hypothetical quote can reuse measured operation counts and body
bytes, provided the target's meter rules have classified that usage.
Compare classified costs with the inclusive USD cap before rounding the
reported amounts.
The current reader qualifies S3-compatible and local file transports.
Azure and GCS URI recognition and prices are available to adapters that
supply their own qualified transport and metering.

## Scoped S3 attempt events (2026-12-21)

Use `S3RequestMeter::forwarding` with a fresh bounded Rust channel per
host trace, through the existing explicit meter on recorded and published
S3 reads. The producer never waits for queue space. Keep the default
snapshot-only path for callers that do not need individual attempts.
[06h](06h-lake-io-frame.md#group-4-scoped-s3-request-accounting-2026-12-21)
owns the ledger boundary.

* Count each started HTTP service attempt once. A retry or new list page
  is another attempt. Record no event for an unpolled future, a cache
  delivery or a pre-dispatch refusal. Count validation traffic that
  actually reaches the service. Cancellation before headers and transport
  errors yield unknown status and no response. Do not forward URLs, keys,
  headers, bodies, credentials or provider error strings.
* Report the operation and final response status. HEAD, 204 and 304 have
  zero response body bytes regardless of the declared object size. With
  one usable Content-Length, record declared bytes at headers, even on a
  later body error. Otherwise count data frames delivered to the SDK and
  emit one event at end or drop, including zero or partial consumption.
  Keep the status seen at headers. Reconciliation is by totals, independent
  of completion order. Neither measure represents wire bytes or useful rows.
* Retain the meter. After all reads, futures and bodies finish or drop,
  drain the channel and check `attempts_lost()` and the per-operation
  status counts against the final snapshot. A full or disconnected queue
  sets a sticky loss flag. Reject incomplete evidence, including missing
  or duplicate events. An in-flight count of zero alone cannot certify
  completion of an unknown-length body. Neither the event stream nor
  the snapshot covers REST, credentials outside this service, retries
  internal to the HTTP client or provider billing rules.

For a small synchronous fixture, size the channel for the whole pass.
In a service drain continuously on the host side and fold into a private
summary for the originating trace. Check each event once. Compare
per-operation totals with the snapshot after joining all producers.

```rust
let (tx, rx) = std::sync::mpsc::sync_channel(256);
let meter = S3RequestMeter::forwarding(tx);
let table = table.with_request_meter(meter.clone());
// Drive this table and finish or drop every stream and response body.
let mut observed = S3RequestMetrics::default();
for event in rx.try_iter() {
    observed.record_attempt(event);
}
assert!(!meter.attempts_lost());
assert_eq!(observed, meter.snapshot());
```

The queue size in this example is local to the fixture. A production host
must flag incomplete evidence separately from the query result.
