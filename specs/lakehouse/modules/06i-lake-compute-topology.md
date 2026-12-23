# Lake compute topology: one fenced writer, published-pin readers and fan-out executors

**2026-12-17 · Proposed decision.** PostgreSQL hosts with pgdatalake,
including the anvailake service, scale on object storage through one
owner of unpublished state per placement unit, any number of stateless
readers that resolve published pins, physical standbys, and per-query
fan-out executors, beside the catalog service and other catalog
committers. Suspend, resume, failover and promotion keep one invariant:
nothing writes unpublished state or publishes before the new owner has
won the epoch and the old owner is proven unable to write. The order of
steps differs by host; the Writer sequence names each host's order and
the gaps it still has.

This module is normative for PostgreSQL hosts. For ProximaDB it maps the
same roles onto ProximaDB's own decisions. 06h places multi-node
coordination for ProximaDB under ProximaDB ADR-084 D2, so ProximaDB and
anvaiops adopt any part of this only through their own ADRs.

This module refines [07 §5](../07-transactions.md#5-wal-replication-recovery),
[21a](21a-instance-ranges.md), [01b](01b-serverless-catalog-attach.md)
and [03a](03a-client-receipts.md). It amends no contract; in [15 §3.2](../15-staged-writes-and-caching.md#32-durability-a-custom-wal-resource-manager-the-load-bearing-decision) it records one superseded statement.

## Why one topology fits both hosts

Durable table data lives in object storage behind a catalog pointer, so a
read at a published pin needs no data replication: any node that
resolves the pin reads the same bytes. State that is not yet published
must be retained, and it must have exactly one owner at a time. Scaling
therefore reduces to two questions: where that state lives, and how
fresh a reader must be. ProximaDB reached the same shape on its own:

| Concern | PostgreSQL with pgdatalake | ProximaDB (its own decisions) |
| --- | --- | --- |
| Durable truth | Iceberg snapshots and the catalog ([07 §5](../07-transactions.md#5-wal-replication-recovery)) | The object store; a node is a cache ([ADR-063](https://github.com/anvai-labs/proximaDB/blob/9e187f1694709fb44b0b87eaa1fd9d2f396c2d47/docs/12-design/adr/ADR-063-objstore-native-catalog-driven-restartability.adoc)) |
| State not yet in object storage | PGDATA: WAL-logged delta segments of committed staged rows, the local ledger, publication claims and send intents, binding and grant rows, local tables | The durable volume root: record WAL, system-catalog WAL, key-constraint log, checkpoint LSN and epoch fence ([ADR-095](https://github.com/anvai-labs/proximaDB/blob/9e187f1694709fb44b0b87eaa1fd9d2f396c2d47/docs/12-design/adr/ADR-095-postgres-compatible-oltp-on-object-storage.adoc) D1, opt-in). Without it, the canonical WAL stays under `data_dir` ([TD-RELWAL-1](https://github.com/anvai-labs/proximaDB/blob/9e187f1694709fb44b0b87eaa1fd9d2f396c2d47/docs/10-quality/td/TD-RELWAL-1-relational-wal-stays-local-under-serverless-mode.adoc)) |
| Single-writer fence | Exclusive attachment plus proof that the old compute is terminated. PostgreSQL reads no epoch; the placement epoch orders the orchestrator's decisions. Per-incarnation catalog and storage credentials are proposed ([04b](04b-scoped-send-admission.md) resolver) | A create-only epoch slot, volume fence, ownership lease and takeover grace (ADR-095 D2, [TD-PGOLTP-2](https://github.com/anvai-labs/proximaDB/blob/9e187f1694709fb44b0b87eaa1fd9d2f396c2d47/docs/10-quality/td/TD-PGOLTP-2-durable-volume-epoch-fencing-reattach.adoc)); S1 is not fenced: epoch stamping into manifest commits is open (TD-PGOLTP-2 S3) |
| Reader without a WAL stream | Published reader over exact pins ([01b](01b-serverless-catalog-attach.md), [06c](06c-governed-published-read.md)) | Read-only follower (ADR-063: a building block, not yet proof that every constructor is read-only) |
| Replica that follows the writer | Physical standby | Archive-tailing replicas, later and commercial (ADR-095 D6) |
| Per-query fan-out | Parallel workers that share one exported scan plan ([22](../22-managed-vs-fdw-shapes.md)) | Proposed in [ADR-103](https://github.com/anvai-labs/proximaDB/blob/ccad493583b4ee79ad4541bf917e503adbd7f2cc/docs/12-design/adr/ADR-103-distribution-substrate-worker-pools-and-object-store-exchange.adoc), which would resolve the ADR-102 D5 deferral on acceptance |

A **placement unit** is the thing one writer owns:
- **PostgreSQL:** one cluster, meaning its PGDATA and system identifier.
- **ProximaDB:** with the opt-in durable volume, one deployment: the volume and epoch keyed by `deployment_id` (ADR-095 D2). Without it, the per-collection writer incarnations of ADR-063 D7.

## State classes

| Class | Examples | Rule |
| --- | --- | --- |
| **S1 Published** | Data, delete and manifest files, table metadata, catalog pointers | Durable once the catalog commit succeeds. Several committers can write it (see Roles); the catalog's compare-and-set orders them. |
| **S2 Durable, not yet published** | The PGDATA and volume-root contents above | For PostgreSQL, only on a volume the writer attaches exclusively, or published before the write is acknowledged. ProximaDB also admits shared volumes where its object-store epoch is the only fence (ADR-095 D1). A node that holds S2 is a writer or a standby, never a disposable replica. |
| **S3 Reconstructible** | 21a instance cache and disk tier, published-reader PGDATA, follower working state, range caches | May be lost at any time. Cache directories sit outside the data directory and are keyed by system identifier (21a), so another cluster never reads them; a replacement within one cluster may reuse them, as 21a intends. |
| **S4 Ephemeral** | Spill, writer and reuse spools, stage exchange | Bounded by a statement or query, with a deletion backstop for a lost owner. |

Staged capture before commit is backend-local and belongs to no class.
Committed staged rows are S2 until published.

## Roles

| Role | Holds | Sees | Scales | Fenced by |
| --- | --- | --- | --- | --- |
| **Writer** | S2, S3, S4 | Everything, including its own unpublished work | Up, not out | Exclusive attachment and proof the predecessor is terminated (Writer sequence) |
| **Published reader** | S3, S4 | Published pins only | Out, and to zero | Read-only catalog and storage authority (below) |
| **Physical standby** | A replica of S2, plus S3 and S4 | Committed local tables at its replay position; lake tables at published remote snapshots | One or more per writer, cascading allowed | Recovery mode; promotion follows the writer sequence |
| **Fan-out executor** | S3, S4 | The ScanUnits it is given, after the live-grant recheck | Per query | ScanUnit epoch; the host certifies coverage ([01k](01k-execution-decision.md)) |
| **Catalog service** | The S1 pointers, plus its own database, configuration and authorization state | Every commit and head resolution | Per its operator | Its durability bounds S1; on-demand catalogs wake single-flight ([01b](01b-serverless-catalog-attach.md)) |
| **S1 committer without S2** | S4 | The pins it commits against | Per job | Catalog compare-and-set (Iceberg commit requirements); the publisher's [04a](04a-publisher-recovery.md) lookup tolerates their interleaving |

S1 committers without S2 include maintenance jobs such as `rewrite_data_files` on FDW tables, other engines writing the same tables ([07 §5](../07-transactions.md#5-wal-replication-recovery)), FDW direct writes from other clusters ([05b](05b-fdw-direct-writes.md)), and another ledger's publisher on a shared remote table ([15 §4.3.1](../15-staged-writes-and-caching.md#431-legacy-publish-protocol-content-derived-operation-marker)). "One writer" therefore means one owner of S2, not one committer of S1. `rewrite_data_files` on a managed table moves its staged read pointer, so it writes S2 and runs on the writer ([08 §2.1](../08-maintenance.md#21-pinned-replacement)). On a managed staged table, other committers' snapshots stay invisible to staged reads until the table's next publish moves its base past them (15 §4.3.1), and direct copy-on-write beside staged writes on the same relation is unsupported.

**Standby reads.** A physical standby is what an RDS-style read replica is: it follows the writer's WAL and shares its system identifier, so a standby on the same host needs its own cache directory (21a). It serves local tables and lake tables at published snapshots. It replays delta records, but reads of unpublished managed rows on a standby stay gated until the standby-routing feature of [03a](03a-client-receipts.md) proves commit replay and compatible Iceberg membership ([15 §8 Q1](../15-staged-writes-and-caching.md#8-open-questions-decisions-owed-before-implementation) recommends published-only reads first). The gate is enforced by routing, not code, and routing is a requirement on the service: it sends managed reads to the writer only, because a session connected directly to a standby overlays replayed delta segments. Its read-only guarantee is core PostgreSQL's: a transaction during recovery is read-only, which also refuses FDW writes, and the workers that write S1 start only after recovery finishes. `lakehouse.start_publisher()` is an operator action, not granted to PUBLIC, and returns false in recovery, so a standby session cannot pre-register a publisher that would start at promotion. `lakehouse.create_remote`, which creates a catalog table, refuses in a read-only transaction before any other check, so it is refused on a standby too, although a standby replicates the user mapping it takes credentials from (its own lake reads need that mapping).

**Published readers.** Use them for lake reads: any number of readers, no WAL stream, and freshness set by the latest published pin or an explicit pin.
- **Build from a definition.** Every incarnation is built from one versioned reader definition, which has an owner and a generation. The definition lists servers, foreign tables, user mappings, roles, grants, row-level security, views and enrollments. It never comes from the writer's catalog.
- **Unique identity.** Every incarnation runs `initdb` for its own system identifier, or else uses a private cache directory. Readers cloned from one PGDATA would share identifiers and caches (21a).
- **Writes are refused by the authority, not by the reader.** The reader holds read-only catalog and storage credentials, defines no `writable` foreign tables and sets `default_transaction_read_only`. Calls that write the catalog then fail for lack of authority; `lakehouse.create_remote` already refuses under `default_transaction_read_only`.

**Reading your own write.** For staged writes, [03a](03a-client-receipts.md) proposes `wait_publication` on the writer and then `verify_inclusion` against the reader's selected pin. Both are proposed and not implemented. FDW direct writes and copy-on-write commits have no receipt handle, which is a gap. Inclusion is proven, never inferred from time; head resolution still caches under `metadata_ttl` ([07 §5](../07-transactions.md#5-wal-replication-recovery)).

**Fan-out.** Executors run fragments over host-minted ScanUnits ([06h F2](06h-lake-io-frame.md#foundational-items)). The host accepts each expected unit once and refuses missing, foreign or overlapping units before exposure (01k). Both the ScanUnit epoch and that certification are proposed. Today, parallel workers claim tasks from a shared counter within one instance. Fan-out across nodes needs the host's own decision.

## Writer sequence

The invariant is the same for both hosts: no recovery or replay into S2 and no S1 write until the new owner has won the epoch and the old owner is proven unable to write. A host's own fence records (ProximaDB's `epoch.fence`) are part of winning the epoch. Every step records the epoch and an operation ID, and every provider call is idempotent.

**Suspend.** Stop admission and drain sessions. Publish pending work first if the tenant's policy requires it. Then shut the server down, which stops the workers that write S1 (a publisher terminated on its own restarts after 30 seconds) and checkpoints (PostgreSQL), or flush (ProximaDB). Record the epoch and detach the volume while retaining it.

**PostgreSQL resume, failover and promotion.** PostgreSQL reads no epoch, so the orchestrator enforces the order:

1. Compare-and-set the placement epoch over an explicit predecessor tombstone, before attaching or mounting.
2. Obtain `fence_old` proof that the predecessor cannot write. Today the only proof is that its compute is terminated: cloud instance state or node fencing. A terminated predecessor sends nothing new, but a request it already sent can still land (04a step 4); the catalog's compare-and-set on the exact expected parent, legacy rules 1 and 3 (15 §4.3.1) and 04a's lookup-only recovery absorb such requests, which is why termination suffices. This module proposes per-incarnation catalog and storage credentials, vended outside PGDATA and revoked at the authority, on top of the 04b resolver's binding-scoped credentials. The 04b send grant is a row in the cluster's own ledger: it is local admission, not a fence. Without the proof, taking over from a possibly live predecessor is unsupported.
3. Attach exclusively and verify the filesystem UUID, system identifier and timeline before starting PostgreSQL.
4. Start with `lakehouse.publisher_enabled = off` and admission closed, so neither the publisher nor a session path (`publish_table`, direct writes, `create_remote`) writes S1. Recover. The setting is a postmaster setting that exists only when `lakehouse` is in `shared_preload_libraries`; without preload, `lakehouse.start_publisher()` starts the worker regardless, so hosts preload. Admission is closed in PostgreSQL itself (`pg_hba.conf` or `listen_addresses`), letting only the canary role in, and covers in-cluster schedulers.
5. Run the canary, then restart with the publisher enabled and open admission.

A promoted standby follows steps 1, 2, 4 and 5: it wins the epoch first, because two standbys, or a retried decision, can both pass step 2, and both would publish under one ledger identity. Standbys run with the publisher off. Before promoting, close admission and terminate the standby's sessions, which become read-write at promotion; promote with the publisher off, then run the canary.

**ProximaDB resume and failover** follow its own order (ADR-095 §5.1, TD-PGOLTP-2): the orchestrator detaches or preempts the old volume, attaches it to the new compute, and the engine claims the create-only epoch slot, checking `_control/volume.id` against the claim. It then writes `epoch.fence`, waits out the takeover grace, replays and serves. The commercial registry is bound to that slot and never acts as a second authority. This order fences the canonical WAL (lease and grace) and, on single-attach volumes, volume I/O. Until TD-PGOLTP-2 S3 stamps the epoch into manifest commits, the old owner's flush, compaction, spill, collection WAL and catalog writes, and manifest publication stay unfenced (ADR-095 D2), so for S1, and for those S2 writes on shared volumes, ProximaDB, like PostgreSQL, needs proof that the old compute is terminated.

**Recovery that can lose an S2 tail.** An archive restore, asynchronous promotion or zonal volume loss can drop the end of the local WAL while S1 keeps commits sent from it. The published state then holds rows the recovered ledger does not know, and the segment identity sequence resumes from the recovered WAL, so it can reissue segment IDs that a lost-tail commit lists. This is the known instance of a ledger rewound under its identity ([03](03-managed-visibility.md#a-ledger-rewound-under-its-identity-2026-12-17), [15 §4.3.1](../15-staged-writes-and-caching.md)): the legacy publisher reconciles a segment only to a carrier whose digest of that segment the ledger's row reproduces. A reissued ID publishes as new rows, a segment recovery kept is not sent twice (03 states the two bounds: a carrier stamped before per-segment digests is judged by its whole list, and in one of more than 256 segments each group of 16 is judged whole, so up to 15 kept segments of a group that lost one are sent again), and a WARNING names each carrier the publish meets with a non-matching segment. A crash restart under `synchronous_commit = off` no longer loses a staging commit the legacy publisher has sent: it flushes the WAL locally before it sends, as the bound path does, assuming `fsync = on` (a lost flip of its own commit is reconciled by the carrier rule). The flush is local, so promoting a synchronous standby can still lose such a commit. The bound transport ([04b](04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table)) judges `main` before an operation's first attempt: a carrier that already holds exactly its members is recorded and confirmed by lookup with no send, and its pin certified, and a carrier the ledger cannot attribute refuses the send, so an attempt or claim lost with the tail no longer sends the same members twice. A stamped carrier of this ledger that holds other members is judged member by member from extension `0.4`: the members it holds are adopted there and the claim's remainder is sent beside it, with no attempt for that carrier, so it needs no decision. Reads stay below such a carrier and serve everything since from the local overlay until the operator re-enrols the table at the lake's head.


Until 04a's prerequisite holds ("a ledger with all send intents and single-writer fencing"), such recovery keeps sends held as 03a requires, and restore or asynchronous promotion of managed staged tables is unsupported. 04a's cutover rule governs the first publish after such a recovery; [15 §3.2](../15-staged-writes-and-caching.md#32-durability-a-custom-wal-resource-manager-the-load-bearing-decision) says the unpublished rows come back with the WAL and defers the first publish to this hold. For this recovery, step 5 restarts with the publisher still off and admits only the canary and the operator's role. The operator publishes each managed staged table under the carried identity; that publish reconciles what recovery kept, so a kept segment whose carrier was published is not sent again, within the two bounds above. On a table with no staged rows, `lakehouse.adopt_base` detects a rewound ledger: it refuses when the table's history carries a segment of this ledger ahead of its highest segment ID. The database keeps its identity unless it will publish beside its source; then rotate after the reconcile, with open publishes drained (`lakehouse.ledger_identity_rotate()`). Rotating first would turn the lost stretch's carriers foreign and send kept segments again. On a table under the bound transport the dispatcher judges `main` itself ([04b](04b-scoped-send-admission.md#a-lost-tail-on-a-bound-table)): its sends resume without an operator's decision unless it meets a carrier this ledger cannot attribute. Its reads stay below a carrier with no local attempt until the operator drains the table and enrols it again at the lake head read after the drain (`lakehouse.reenrol_managed_capture`), which lets reads resume from the lake; the procedure refuses a head this ledger published above, by its record only where both proposals name a sequence number, as the transport's own always do. Only then is the publisher enabled and admission opened. The segment identity then issues the lost stretch's IDs again: the publisher's later publishes send each reissued ID once as new rows, and a WARNING names each carrier a publish meets with a non-matching segment (03). The 03a source-and-intent durability barrier is proposed.

**RPO** depends on the volume and the path:
- A zonal volume reattached in its zone loses nothing acknowledged under `synchronous_commit = on`; under `off`, it loses the commits not yet flushed, as a crash restart does.
- A regional or zone-redundant volume, force-attached across zones, loses nothing (ADR-095 D1, D6).
- An archive restore loses the archive lag.
- Promoting an asynchronous standby loses its replication lag.
- A synchronous standby protects source commits under `synchronous_commit = on` or `remote_apply`, and send intents only once the 03a barrier exists, because the live send path commits with `synchronous_commit=local`.
- For ProximaDB, the ADR-095 D6 archive is open (TD-PGOLTP-8).

A reader incarnation (pod, task or VM) is enrolled from the current reader definition, admitted, drained and stopped. Each incarnation has a final observation at its termination, and a replacement is a new incarnation with its own enrollment and canary.

## Ports a commercial service implements

These ports carry the same meaning for anvailake and anvaiops. Each service's implementation stays private. For anvailake, membership and liveness come from Kubernetes or the cloud API; for anvaiops that is ProximaDB ADR-103's proposal.

| Port | Operations | Guarantees |
| --- | --- | --- |
| Placement registry | Read, compare-and-set of epoch and owner, predecessor tombstone | Strongly consistent. A lost registry blocks reassignment and never permits it. For ProximaDB it is bound to the engine's epoch log. |
| Stateful compute | `observe`, `ensure_compute`, `fence_old`, `attach_exclusive`, `stop_retaining_data` | Rediscovers resources by idempotency token before a second create. Returns proof or `pending`/`unsupported`. `fence_old` returns proof that the predecessor cannot write S1 or S2, or `unsupported`. Never publishes a route. |
| Stateless pool | `launch`, `observe`, `drain`, `stop`, warm floor | Liveness only. Admission and authorization stay with the host. |
| Wake and admission | Authenticate, reserve, wake the writer, readers or catalog, route | Deduplicates wake by placement and generation. Never routes before the canary. |

## Decision register

| Decision | Owner | pgdatalake | ProximaDB (mapping) | anvailake | anvaiops (candidate) | Status |
| --- | --- | --- | --- | --- | --- | --- |
| State classes S1–S4 | 06i | 07, 21a | ADR-095 D1 | places S2 on retained volumes | would follow ADR-095 D1 | Proposed |
| One S2 owner per placement unit; no write before the epoch and the fence proof | 06i | 07 §5 | ADR-095 D2 and §5.1 (attach, then claim); S1 fencing open (TD-PGOLTP-2 S3) | writer placement | would bind its registry to the engine epoch | Proposed |
| Published readers for lake reads | 06i | 01b, 06c | ADR-063 follower | reader pool built from a reader definition | would need a ProximaDB ADR | Proposed |
| Standby reads gated to local and published state, by routing until 03a | 03a, 15 | 07 §5 | ADR-095 D6 replicas (later) | standbys serve local and published reads; the service routes managed reads to the writer | none | Proposed |
| Read-your-write by receipt | 03a | proposed, staged writes only | gap | routes receipts once implemented | gap | Proposed |
| Fan-out on ScanUnits | 06h, 01k | parallel workers in one instance | ADR-103 (proposed) | reader pool consumes host-issued split tickets, never mints | coordinator consumes, never mints | Proposed |
| Shared commercial ports | 06i | none | none | implements | would implement | Proposed |
| Bound recovery after a lost tail | 04b | confirm, refuse, stamps, per-member adoption and re-enrolment landed | not applicable | the operator drains each affected table and enrols it again at the lake head read after the drain before its reads resume | none | Proposed |
