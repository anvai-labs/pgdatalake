# ADR · Share physical read decisions across planners

Accepted 2026-12-27 for implementation in stages.
[Contract and delivery record](modules/06o-portable-advice.md)

## Context

A PostgreSQL foreign scan, a managed read and an embedded reader can
consume the same published files. Their permissions, visible overlays,
join choices and scheduling differ. An engine can spend most of a join
reading a local intermediate even when the reader opened each file once.
Pricing every loop as another object fetch misidentifies that work.
Disabling all nested loops also loses cheap local index lookups.

## Decision

Share storage evidence, physical work estimates, read preferences and
bounded strategy advice in Anvai Lake I/O. Use typed Rust values inside
the library. Translate at the host boundary. Allow a versioned JSON
representation for diagnostics and replay. Keep Arrow for batch exchange.

PostgreSQL retains its planner. ProximaDB can consume the same advice
through DataFusion. Python can use a custom planner or drain a prepared
read directly. No caller must install another engine. One adapter can
serve several SQL surfaces by describing their capabilities and evidence.

Separate three decisions by lifetime.

1. At planning, compare legal candidates without opening a reader.
2. At execution, bind an authorized view. Within the grant the Reader
   chooses physical work for each tile. The host schedules the tiles.
3. At completion, compare observations to predictions for that scope.
   Changing future defaults needs a separate qualification decision.

Keep global joins, aggregation, ordering, locks, visibility, retries
and scheduling with the host. A read tile describes disjoint input
coverage. Join partners and duplicate keys can cross tile boundaries.

## Alternatives and consequences

- Per-engine estimators can use native types directly. They would also
  duplicate cache, range and rescan rules and require parallel fixes.
- A shared SQL planner could see the whole plan. It would need every
  engine's semantics and could exclude applications that only read Arrow.
- A mandatory JSON call on every batch helps inspection but adds parsing
  and allocation to the read path. Convert once outside the hot loop.
- Shared advice requires compatible units and explicit unknowns. Engines
  may still choose differently given identical physical evidence. Record
  the host decision separately so this is observable.

## Revisit

Revisit the boundary if a host cannot express a legal candidate or a
safe fallback. Require a new decision before an adapter changes a serving
plan, enables telemetry or makes a new engine dependency mandatory.
