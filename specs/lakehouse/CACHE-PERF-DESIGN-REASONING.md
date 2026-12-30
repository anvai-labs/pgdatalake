# Cache performance design reasoning

For the proposed split between physical descriptors and payload ranges,
see the [Parquet cache decision](ADR-parquet-metadata.md) and its
[contract](modules/21b-parquet-metadata.md). The historical measurements
below predate this proposal.

Reviewed `feat/origin-stats` at `487e4638f79` for [the implementation
handoff](HANDOFF-CACHE-PERF.md) and [spec 21 v2](21-cache-performance-plan.md).
The q9 numbers below are the accepted paired receipt. Slice C and D
traffic is a model pending a trace and qualification.

## 1. Follow q9 through the reader

The execution checks SQL membership and mapping, resolves the Iceberg
pin, reads manifests and applicable delete inputs, then opens tasks.
Parquet opens use HEAD for length and ranged reads for footer, metadata,
and projected data. Storage operations and catalog REST calls have
different counters. A Parquet read window can already satisfy a subrange
locally. The block cache's storage-handle scope remains the boundary.

| Stage | HEAD | Whole-object GET | Ordinary range GET | Conditional range GET |
| --- | --- | --- | --- | --- |
| Today, measured | 81, no body | 63, about 289 KB | 59,043, about 1.18 GB | 0 |
| C1 only, expected | Same | Same | Same | 0 |
| C1 + C2, model | 81, subject to verification | 63, about 289 KB | One per demanded merged span plus untouched requests | 0 |
| D, qualified warm path, model | Keep the C HEAD behavior initially | Keep the C metadata path | C ranges still needed for ineligible objects or missing spans | One per demanded eligible candidate object in the current execution. Matching 304 has no body. |

The current subtotal is 59,187 reported operations of the three counted
types. HEAD headers, REST catalog calls, unsuccessful and retried HTTP
attempts, and any bounded-stream traffic are outside this subtotal. The
receipt records aggregate range bytes, rounded to 1.18 GB. It carries
neither exact per-object intervals nor exact counts of distinct reusable
objects. In particular, 81 opens do not establish 81 distinct objects.
Remote byte destinations and C/D savings cannot be reconstructed from
these aggregates. Record object IDs, exact requested and returned spans,
operation type, status, response payload bytes, and attempt ordinal in an
independent recorder, with opaque IDs and no credential headers.

For C2, split the baseline range bytes into unchanged spans, useful bytes
inside eligible groups, and duplicate bytes inside those groups. A
zero-gap merge over already-needed spans transfers the first two parts
once and removes the duplicates. Abutting disjoint spans save a request
while preserving bytes. Demand changes, including any speculative bytes
left unread by LIMIT, get a separate line item. For example, `[0,4096)`
and `[2048,8192)` cost 10,240 bytes in two independent transfers and
8,192 bytes in one merged transfer. Neither interval distribution nor
the total number of such groups follows from q9's 1.18 GB receipt.

For D, partition C's demanded intervals into bytes served from an
eligible validated entry and bytes still fetched from the provider.
Fully retained eligible objects contribute zero range payload after a
matching conditional GET. Missing spans use an ordinary range GET
constrained to the pinned version. Ineligible objects use the C path.
Probe payload is accounted separately, including the one byte of a
qualifying 206 mismatch. Cold executions with no candidate use ordinary
reads. A near-zero warm range total requires coverage and residency data
under the actual cache cap. It is a hypothesis.

## 2. Revoke access with the same credential

A completes authorized GETs and saves candidate bytes for O. B admits
the requested table and pin, finds the candidate as metadata, then signs
`GET O` with `Range: bytes=0-0` and `If-None-Match: E1` using B's current
credential. The request reaches the enrolled origin. After the provider
enforces the revocation, that request must be denied and B has no reuse
permit. Reject O before handing any cached span to the decoder. The
single-object fixture expects a statement error, zero rows, and zero
subsequent GETs for O. An earlier HEAD can be counted and can itself
deny. The test must include a profile where HEAD succeeds and data GET
denies, so only the latter can open the reuse gate. Use an ordinary
GET denial control under the same credential after policy propagation.

A pooled connection can carry B's request. The guard is per-request
signing plus the provider's decision for that request. Qualify a direct,
approved origin for the exact provider build, encryption and credential
path. A matching 304 qualifies only where it is equivalent to a successful
data read for that authority. Keep conditional reuse off for profiles
with intermediaries or credential paths that cannot prove equivalence.
[HTTP conditional and range processing](https://www.rfc-editor.org/rfc/rfc9110.html#section-14.2) ·
[S3 GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

## 3. Replace O after a 304

The 304 authorizes only O at E1 in this execution. Cached E1 offsets can
produce rows. If O is then replaced by E2 and the decoder needs an
uncached span, sign its GET with `If-Match: E1`. A 412 raises a pinned
object consistency error, retires that reuse permit, and stops the scan.
Discard any in-flight span that fails version, length or Content-Range
validation before inserting bytes into the cache or passing them to
Parquet. Never retry by adopting E2 for the pinned object. A first-probe
206 with a changed validator is also a pinned object error for the v1
profile. Unexpected 200 on the ranged validator fails qualification.
Rows already emitted from E1 can remain visible to a streaming client.
No E2 rows are emitted, and the statement ends with an error. A scan that
never misses again may finish entirely on E1 under the once-per-object
execution contract. [S3 `If-Match` contract](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

## 4. LIMIT, cancellation and ownership

Keep one demand-driven owner in the synchronous reader. A demand can
trigger one bounded fetch for known ranges in the current row group.
There is no background prefetch queue. Once LIMIT sees 100 rows, the
executor makes no further demand and teardown drops the remaining
buffer. The executor cannot reach its 100th row while it is waiting
synchronously on that same fetch. An operator cancel during the wait
is a different case. Use the task-side interrupt probe from #105. Rust
drops the read future and partial scratch on the backend thread, then
PostgreSQL handles the interrupt outside Rust. The native scan and its
cursor must own completed range buffers through context cleanup.

If cancellation arrives after receipt but before slicing, release the
scratch and reservations, publish no partial or cancelled cache fill,
and leave the output cursor unadvanced. Buffers retained by slices count
against the same cap for their full lifetimes. The object store may finish
a request it already accepted, and transferred or transmitted bytes may
still incur cost. Test a held 206, same-backend exact-pin retry, and a
LIMIT path with zero subsequent row-group requests.
[FDW cancellation prerequisite](https://github.com/anvai-labs/pgdatalake/pull/105)

## 5. Rotate credentials on a shared transport

Each handle owns its credential provider and creates its own signed
request, including its current session token if used. The pool takes an
already-built request and supplies a connection. It owns no S3 auth
headers, cookies, signing state, or response cache. Pool by endpoint and
connection policy. Isolate any connection-bound identity, including
client TLS or proxy authentication. Use two signed handles on the same
verified connection. The origin sees A allowed, rotated B refused,
then an authorized request allowed. Confirm socket reuse from the server
side and observe actual request identity and reply status with synthetic
fixture credentials. Keep only safe IDs in the receipt.

## 6. Deny the next object in a streaming scan

If objects 1 through k were allowed and object k+1 is denied on first
admission, emit zero rows from k+1 and fail the statement. DataRows from
earlier objects and previously completed cursor fetches can already be
visible. They cannot be recalled and are not a successful complete query
result. If an object was admitted and later returns an error on a miss,
stop at that failure and emit no subsequent rows. Preserve the already
emitted authorized prefix as an observation in the test, then require
ErrorResponse for the failing execution. Verify the order with a cursor
or single-row driver. A buffered client may surface only the error.
[PostgreSQL wire message flow](https://www.postgresql.org/docs/current/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY)

## Decisions before implementation

1. Land the task-I/O cancellation prerequisite from #105 before C2.
   The reviewed #106 head has checks around task open and batch calls
   while its storage wait remains blocking. C1 has no dependency on that
   cancellation API. Use the merged behavior as the C2 qualification base.
2. Treat a changed validator on a candidate for a pinned immutable object
   as an error and a full 200 on a ranged validation as unsupported.
   The handoff diagram currently describes 200 as refresh. Adopt the
   bounded behavior above with D disabled until D0 qualifies the exact
   provider and the streaming/revocation ladder passes.
3. Extend the verified q9 receipt with a trace before estimating C/D
   savings. Future paired receipts should enforce equal digests across
   arms and include the actual pins and all storage counter categories.
   The current runner enforces stability within each arm and the
   reported receipt separately confirms matching digests across arms.
