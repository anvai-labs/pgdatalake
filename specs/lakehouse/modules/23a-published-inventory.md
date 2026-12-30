# Validated inventory for published S3 reads

**Opt-in reader implementation, 2026-12-14.** Follow [the reader reuse invariants](../23-reader-reuse.md)
and [the published reader contract](02d-embedded-published-reader.md).
This experiment changes neither SQL semantics nor the default cache policy.

## Work backwards from the read

A client opens an exact published snapshot in successive statements. It may
change its projection, filter, principal or budget each time. Re-reading a
tree of small Avro files can dominate the cost of a query that selects one
Parquet row group. Three quantities have different causes.

| Quantity | Mechanism to measure | Invariant |
| --- | --- | --- |
| Signed origin requests | Pack more live file entries per standard Iceberg manifest at publication. Compare equivalent, separately pinned layouts. | Keep data files, metrics, file identities and visibility fixed. |
| Metadata transfer | Fetch a small conditional range for each previously observed manifest under the new handle. | Preserve one provider decision per object and opening principal. |
| CPU in metadata decoding | Reuse the inventory of physical tasks before any projection, pruning or delete application. | Validate every contributing object before using the candidate. |

An [Iceberg manifest list](https://iceberg.apache.org/spec/#manifest-lists)
describes manifests. Its digest alone cannot witness the current bytes or
permission for a child object. Rewriting a layout requires a new metadata
publication. Never edit an enrolled snapshot in place. Larger manifests can
hurt selective planning when partition summaries stop excluding files.
Choose the packing policy with measurements at equal selectivity. This
experiment is separate from automatic maintenance and file rewriting.

## Decision boundary

```text
host checks run, binding, subject, policy and generation
  -> observe current catalog pointer and bounded metadata
  -> verify root, UUID, main ancestry, schema and exact snapshot
  -> read and hash the assigned list under this statement's meter
  -> look up unpruned candidate under the complete observation
       miss   -> walk children, remember eligible validators, build tasks
       hit    -> check each child through this statement's storage handle
       denial, changed version or cancellation -> fail without publishing rows
  -> validate scoped content and historical fields
  -> check grant, prepare fresh deletes, predicates, projection and limits
  -> open data ranges under a fresh lease and recheck before delivery
```

* The host chooses a bounded owner explicitly. Zero capacity, missing
  catalog identity, an ineligible route or a disabled policy keeps ordinary
  reads. A local directory has no S3 witness. Unbound PostgreSQL metadata
  settings and data block admission retain their own semantics.
* Bind lookup to installation, authority, profile, binding, generation,
  catalog route, storage namespace, reference, table UUID, selected
  snapshot, schema, current metadata and the manifest list witness. Use
  length-delimited components. Do not retain a bearer, credentials, a grant,
  a storage client, caller callbacks, a meter or tenant result rows.
* Keep only an unfiltered inventory and its proof. A candidate is private to
  its owner. Each statement reconstructs its own mutable plan. The input
  projection and hints never participate in cached pruning. A change of
  projection can reuse the same inventory. A changed metadata publication
  must miss even if its current list is unchanged.
* A fill requires complete observations for all children. Never publish a
  partial, interrupted or failed walk. Allow only a known strong validator
  and the observed object length. Before reuse, issue an authenticated
  [conditional range GET](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
  and compare response identity, length and the exact requested payload
  span. A weak or absent validator at fill leaves the object ineligible.
  For a recorded manifest fill and every conditional prefix probe, reject
  repeated singleton identity or length headers before the SDK can select
  one value. A probe requires one `ETag` and one `Content-Range`. A whole
  manifest read requires HTTP 200 without a `Content-Range`. Ambiguous
  responses cannot populate the inventory or validate a hit.
  For every single-range S3 HTTP 206 response, check the byte span before
  passing headers to the object-store SDK. Each position and the size must
  consist of ASCII digits and fit in an unsigned 64-bit integer. Require
  `first <= last < size`. Require the declared content length of a probe
  to match that inclusive span. On ordinary reads continue to distinguish
  short and long bodies at the stream boundary. The bound check protects
  cold data ranges and uncached reads too.
  Denial, disappearance, a failed precondition or a malformed validation
  response cannot be converted to a hit. Drop an invalid candidate without
  removing a newer fill by a racing reader.
* Charge resident payloads against a separate metadata byte ceiling. Evict
  the least recently used candidate under pressure. Oversize input bypasses
  retention. No shared lock spans I/O, decoding, cancellation or grant
  callbacks. A fresh owner starts cold. Disk persistence, sharing a provider
  response between different handles and skipping child validation are
  outside this experiment.

## API and implementation

The host creates an `InventoryCache` for one authorization domain. It
attaches the owner to `RunReadOptions::with_inventory_cache` on every new
recorded open. The REST binding and the native S3 route share the same
code. The native route also needs `with_catalog_identity`. An owner of
capacity zero or an unqualified route leaves the usual open in place,
including skipping the extra metadata hash. The local directory, C and
PostgreSQL entry points have no new switch. No change to `ReaderCache`,
the Parquet range policy or previously registered tables is required.

```rust
use pgdatalake_core::{InventoryCache, ValidationProbe};
use std::num::NonZeroUsize;

let owner = InventoryCache::new_with_probe(32 << 20, ValidationProbe::Prefix2KiB)
    .with_validation_concurrency(NonZeroUsize::new(4).unwrap());
// Retain owner in the host. Each new RunReadOptions gets a clone via
// options.with_inventory_cache(&owner). Supply fresh grants and meters.
```

The example settings are experimental. A plain `InventoryCache::new(bytes)`
uses one conditional byte and one request at a time. The wider option takes
2,048 bytes only for a larger object. The same bounded probe policy is
available for data and metadata with independent owners. The manifest
reader hashes the prefix at fill and checks the whole requested prefix
against that digest at every reuse, in addition to the length and strong
provider tag. A successful conditional request must carry the expected
range. A 304 is insufficient. A conditional range, including a one-byte
probe, must come from one 206 response. A 503 before response data
arrives may be retried. An interruption after successful headers may
never splice a retry's bytes onto the original response metadata.

On a recorded open with a verified list, each complete manifest GET must
be a single 200 response without Content-Range. Its reported size, range
and collected byte count must match the positive `manifest_length`
from the witnessed list, even with retention disabled. A truncated Avro
header can decode as a valid empty file. Reject it before decoding.
One denied, interrupted or inconsistent child fails the attempt.

The validation width is per open and capped at eight. Independent tasks
can multiply that concurrency. The cold window below has a separate
budget. Use one `S3RequestMeter` per open on `S3PublishedTable` or
`PublishedTable`. Owner stats cover fills, validated hits, invalidations
and pressure evictions. They do not measure provider requests.

### Bounded cold manifest reads

Keep serial demand reads by default. A host with many small manifests
can explicitly trade speculative GETs for overlapping provider waits.
Configure the owner once and clone it into each qualified open.

```rust
let owner = InventoryCache::new(32 << 20)
    .with_cold_manifest_window(NonZeroUsize::new(4).unwrap(), 1 << 20);
```

* Only a miss after verifying the exact recorded list can use this
  window. Zero retention, a missing identity, zero window bytes or
  width one leaves demand reads serial. Warm prefix validation, Parquet
  ranges and ordinary PostgreSQL scans keep their existing policies.
* The configured owner and its clones share up to four slots and a
  ceiling on the sum of declared child lengths in overlapping batches.
  Calling the builder again creates a separate window budget. The
  example permits at most 1 MiB across those batches. The cap covers
  manifest payloads, excluding HTTP buffers, transient copies, decoded
  tasks, retained inventory and independent serial demand reads. Use
  host stream admission to bound the total number of simultaneous opens.
* Starting at the next required child, admit the longest contiguous prefix
  that fits the available slots and bytes. Stop before an unknown spec,
  failed path check, different handle, nonpositive length or repeated key
  within the batch. If fewer than two fit, issue only the current demand
  read. Never skip a child or wait for another scan's window. Capacity
  becomes reusable when the batch drains or the walk exits. A later
  batch cannot start until the preceding batch has been decoded.
* Resolve paths under the opening authority. Recheck the expected key
  and length on consumption. Drive the same authenticated whole-object
  reader under the caller's interrupt. Decode and process results in
  list order, including deletes and errors. Drop buffered responses
  and unfinished local futures on a failed read, decode or cancellation.
  Never publish an incomplete walk. A fresh attempt repeats admission.
* A later GET can already be signed when an earlier child fails. Include
  it in the attempt's meter even if no response status was observed.
  The four-slot limit bounds lookahead to three other children per batch.
  Retries remain separate attempts. This policy cannot reduce successful
  GET counts. Compare time to open, total wall time, failed-attempt
  requests and bytes separately before enabling it on a host.

### Identity, admission and retention

1. A domain digest includes the assigned list witness. The existing
   bound-handle key binds the complete storage route and credential
   fingerprint to the table UUID, root and snapshot. Bind both to the
   selected schema and a digest of the pointer and complete expanded
   metadata document. This preserves unknown metadata properties.
2. After checking lineage, read the assigned list and verify its exact
   digest on every open, before consulting the inventory. Decode Avro on
   a miss or bypass. On fill, pair each ordered child path with the proof
   from the complete manifest read. A hit can reuse that order because
   the domain binds the list digest and the publication binds the metadata
   that selected the decoding profile. Recheck every path against the
   current root and open it through the current handle. Never reuse a
   prior access decision. A failed list read or digest mismatch stops
   before lookup. A different accepted witness starts a separate entry.
3. Keep an unfiltered `ScanPlan` as a bounded in-memory JSON payload.
   This uses the existing task representation, with no new disk format.
   A capped writer stops encoding on overflow. Require a lossless
   round-trip on fill. Each hit decodes a private copy after validation.
   This trades some CPU for a measurable occupancy limit. The charge
   includes payload, the entry struct, validator records, their tags and
   each owned path's UTF-8 bytes. A longer path can turn a near-capacity
   fill into a bypass. Never retain an incomplete path or proof set.
   Map nodes, allocator overhead, active readers' references, temporary
   copies and query memory are outside this payload limit.
4. Recheck scoped content, dropped fields, deletes, hints, required
   projection, memory budget, cancellation and grants. Commit a pending
   entry or a hit only at successful stream admission. A later delivery
   error cannot certify any rows and grants remain live on each pull.
   Stale invalidations use entry identity. An old completion cannot evict
   a newer verified fill. LRU removes resident charges on eviction. A
   reference held by a validating reader expires with that attempt.
5. A miss or bypass is an ordinary scan. An invalid validation response
   returns an error and invalidates that candidate. A subsequent open
   starts again at authorization. A denial before lookup does not erase
   another authorized reader's entry.

## Test and experiment contract

1. Compare baseline, cold admission and validated reuse at the same pin.
   Verify complete rows and multiplicities. Change projection, residual
   and deletion inputs on fresh opens. Include empty and multi-manifest
   tables, a self-join and an independent task meter per arm.
2. Revoke before open and during delivery. Change generation, credentials,
   authority, catalog identity, metadata, schema, list and one child at the
   same path and length. Simulate missing tags, weak tags, absence and
   cancellation. Assert no cached answer hides the provider decision.
3. Exercise capacity zero, oversize, replacement, eviction, restart and a
   concurrent reader. Demonstrate that a stale invalidation cannot evict a
   later entry or deadlock a grant callback.
4. Use the same eligible S3 endpoint and physical files for a packing
   matrix. Record layout, build and reader pin, object counts and sizes,
   checks, payload bytes, signed requests and elapsed time for each open.
   Compare the same repeat count and include the first fill. Keep setup,
   publisher requests, REST calls and Parquet reads separate from manifest
   requests. Show the controls beside any reported improvement.
5. Retain the ordinary read when caching does not win. A conditional GET
   remains a request. The effect of packing must be reported separately
   from the effect of reuse. Emulated results support local engineering
   decisions only. A cloud pricing or latency claim needs a live provider
   run on the advertised topology.

The [Garage experiment](../../../scripts/perf/published_inventory/README.md)
implements the packing comparison on one projected column. Compare equal
pins and data-cache settings, distinguish the first attempt and alternate
arm order. Every accepted observation must have a complete set of successful
GET responses and match the independent count and projected digest. The
experiment uses separate synthetic snapshots for the publication choices.
It cannot establish a target width for partitioned or delete-heavy tables.
See the [490-open results](fixtures/published-inventory-20261214/README.md)
for the observed cold cost, repeated medians and negative controls.

## Superseded

On 2026-12-16 the warm path stopped decoding an identical manifest list
on every verified inventory hit. The previous implementation joined
freshly decoded entries to stored proofs by position. Keeping each path
with its proof avoids that repeated decode at a bounded memory cost.
The provider still serves the full list and validates every child.
This change saves no GETs and does not skip any grant checks.

On 2026-12-16 the serial-only cold walk gained an opt-in window for
recorded inventory misses. A four-way loopback experiment showed that
small, separate objects could overlap, but a malformed first child
could incur three additional GETs. Retain serial defaults and meter
all speculative attempts. Publication layout remains the lever for
reducing the number of objects opened.

## Shared controls and ownership (2026-12-20)

Anvai Lake I/O owns the policy for newly enrolled inventory owners. Hosts
choose whether to supply one and keep the owner within a single authorization
domain. Create one per policy and budget, clone for concurrent scans and
replace it on reconfiguration. A caller may bypass an owner on a scan.
The owner never reads command lines, process variables or PostgreSQL GUCs.

| Layer | Existing control | Effective scope |
|---|---|---|
| PostgreSQL REST routing | lakehouse.cache_catalog_config, lakehouse.catalog_config_max_age | Backend configuration response only, on and at most 600 seconds |
| PostgreSQL statement and planning | lakehouse.reuse_scope | off or statement, default statement |
| PostgreSQL metadata objects | lakehouse.reuse_metadata, lakehouse.reuse_max_bytes | auto by default, 64 MiB per backend. Revalidate retained objects, except as lakehouse.validation_max_age allows |
| Validated inventory | InventoryCache, with_inventory_cache | One host owner for pre-pruning tasks. Explicit opt-in |
| Published ranges | ReaderCache, with_reader_cache | Data ranges only, independent memory, disk and probe policy |
| Qualification descriptor | PinnedCatalog, --catalog-cache, --ttl-ms | A private digest-pinned descriptor. Current grant on every lookup |

No extra environment variable or umbrella SQL switch. In particular, the
adapter's with_catalog_cache refers to data ranges. The REST config response
may change independently of an Iceberg snapshot. Changing the ten-minute
route ceiling to ten seconds would repeatedly fetch an unrelated object.

**Policy.** The [defaults](../../../src/backend/access/lakehouse/core/pgdatalake-core/src/reuse/inventory_defaults.json)
apply to the new Rust policy, the embedded Python inventory owner and the
qualification controls. For an enrolled owner use 10 seconds, 32 MiB of
retained task and proof payload. Disabled, zero bytes or zero TTL bypasses
the owner. Shorten the lifetime or reduce capacity at owner construction.
Never change another scan's policy through a shared mutable switch.
The qualification descriptor retains its tighter 16 by 64 KiB cap.
Existing explicit capacity constructors keep their validated LRU semantics
without an additional time limit.

Use monotonic time from inventory attempt creation. Reject expired candidates
at lookup, discard late fills and never renew birth time on a hit. Expiration
is lazy. The byte bound holds even if no request revisits an expired entry.
A lookup admitted before expiry still has to validate every manifest.
Expiry controls eligibility for the next lookup. It grants no permission
and suppresses no provider check on the validated Iceberg path. Unknown
or mutable pointers, grants, credentials, projections and delete state
cannot be served by a timer.

Embedded Python supplies an optional InventoryCache to scan_glue. Glue
GetTable still runs for each opening under the current grant. A local
directory has no verified catalog identity and cannot opt in. Keep legacy
range validation and statement controls independent. No new capability
is implied for live catalog heads or unbound tables.

Start with `InventoryPolicy::default()`. Apply `with_overrides` once per
preference layer, from the caller profile through the per-call settings.
Use `constrained_by` last for mandatory ceilings. For example a caller may
prefer 30 seconds and a session may request 60 seconds. With an explicit
15-second ceiling the owner receives 15 seconds. With no ceiling it
receives 60 seconds. A disabled ceiling always wins. The 10-second
default is a preference. Replace a changed owner instead of mutating it.
