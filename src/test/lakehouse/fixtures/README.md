# Fixtures — end-to-end behavior drills

Each `*-check.py` proves one behavior through **ordinary SQL** against a
fixture stack: a Lakekeeper-compatible REST catalog gateway, MinIO
(S3), Trino (independent writer/reader), and a PostgreSQL server built
from `build3/tmp_install`. Design rules live in
[specs/lakehouse/10-testing.md](../../../specs/lakehouse/10-testing.md);
generated data fixtures come from `scripts/gen_fixtures.py` (RULES §6 —
never commit data files or metadata.json copied from real lakes).

Per-script internals (what each drill proves, its environment, and its
gotchas) are in the
[internals guide](../../../src/backend/access/lakehouse/README.md#testing).

## Common environment

The fork fixture server listens on a unix socket dir + port 5599 with
its data at `/tmp/anvai-managed-cut/data` (adjust paths to your build
tree):

```
export PGHOST=/tmp/anvai-managed-cut-host PGPORT=5599
export PATH=$REPO/build3/tmp_install/usr/local/pgsql/bin:$PATH
export LD_LIBRARY_PATH=$REPO/build3/src/interfaces/libpq   # psql needs built libpq (PQsendPipelineSync)
# start if down:
pg_ctl -D /tmp/anvai-managed-cut/data -l /tmp/anvai-managed-cut/data/server.log \
    start -o "-p 5599 -k /tmp/anvai-managed-cut-host" -w
```

**The server loads `lakehouse.so` from `build3/tmp_install`** — after any
C edit: `ninja -C build3 src/backend/access/lakehouse/lakehouse.so`,
then `meson test -C build3 --suite postgresql:setup` (installs), then
restart the fixture server. Prove what a backend actually loaded via
`/proc/<backend_pid>/maps` when in doubt.

The publisher/recovery worker binary must be built first:
`cargo build --release -p pgdatalake-core --example bound_publication_fixture`
(pass it to drills as `--worker <path>`).

## Say what a run covers

Give the PostgreSQL server **four available CPUs and two free parallel worker
slots** for the full predicate suite. The participant limit reserves a CPU.
Planning a parallel scan also allows for the leader, even when it will leave
the work to the workers. With two CPUs the scan gets neither a worker nor
a helper. Three CPUs allow one worker, but the shared top-N cutoff needs two.
Check the server's CPU affinity and quota. Changing the client's affinity or
raising a SQL setting cannot raise the server's CPU limit.

Equal answers prove nothing of a part that did not run. Use
`scan_helper_checks.py` for both questions:

- **Does this build have it?** `has_helpers`, `managed_tables`, `is_fork`. A
  setting exists only once the library is loaded, and an unmodified server has
  managed tables only after `CREATE EXTENSION lakehouse_managed`, so a look at
  `pg_settings` or `pg_am` in a fresh session finds neither and leaves the part
  out without a word. The first two check what the server version supports.
  The third checks which extension owns the access method.
- **Did the mode happen?** `happened`, or `answer` for a query and its proof.
  Settings that ask for scan helpers or parallel workers claim that they take
  part. The plan must show it, or the caller names why it cannot. A worker
  that was launched has not necessarily read a row: the leader may be first.
  So `answer` and `answers_at_once` also run the query with
  `parallel_leader_participation = off`, and both answers must agree.
  `max_parallel_workers_per_gather = 0` allows no helpers either: for a serial
  plan with helpers, raise `parallel_setup_cost`.

## Drill index

| Script | Proves |
|---|---|
| `managed-cut-sql-check.py` | The managed-cut executor drill: 0A000 baseline with zero GETs, held-snapshot trio with exact pin/overlay evidence (`managed_read_cut_evidence()`), rescan-retained-cut with zero resolutions, mid-window revocation (revoke between DECLARE and FETCH → 55000, zero rows), nested SPI identity, rotated-scope 55000 before first row |
| `managed-cut-check.py` | Module underneath the SQL drill: gateway purposes (`fixture-send`/`fixture-lookup`/`fixture-read`), reply-loss barrier, ledger snapshot helpers |
| `managed-capture-binding-check.py` | Enrollment/rotation lineage, WAL recovery of ledger + binding state (`--provider --restart-fixture "$PGHOST/data"`) |
| `bound-publication-restart.py` | Worker restart recovery + the Trino helper used by sibling drills |
| `publication-admission-check.py` / `publication-claim-check.py` / `publication-discovery-check.py` / `publication-intent-check.py` / `publication-ledger-load-check.py` | Send-side admission: claims, intents, discovery, bounded ledger loads |
| `native-managed-send-hold-check.py` / `native-managed-dispatch-check.py` / `native-managed-lookup-check.py` / `native-managed-prepare-check.py` | One-shot native dispatch: authorization hold, reply-loss barriers, lookup-only recovery, preparation ABI |
| `catalog-reply-loss-check.py` | The lost-reply barrier around catalog acceptance |
| `fdw-direct-write-check.py` | FDW direct append (module 05b F1–F11): commit, rollback and savepoint, COPY across the batch and file-size boundaries, a moved `main`, a cancel, permissions and the definer view, every refusal, a lost reply, `pg_dump`, two tables with a failing second commit, the fragmentation canary — against a commit-capturing fake origin (`--stock` for the stock package) |
| `scoped-read-check.py` | Login runner semantics (`login()` returns lists of lines; `sqlstate=` kwarg) — imported by the SQL drills |
| `fdw-count-check.py` | Stock read-only package: COUNT elision + pinned reads (needs a **separate stock PG19 or PG18 cluster**, `COUNT_FORK_SMOKE=1` for the fork variant) |
| `pinned-reader-io-check.py` | Pinned reader request counts and bounded reads |
| `stock-fdw-check.py` | Stock FDW package read path |
| `publication_fixture.py` | Shared helpers: `sql()`, gateway/`HDR`/`SEG` constants |
| `extension-script-hygiene-check.sh` | Every table the extension's scripts create is heap whatever the session's default access method: installs at the base version 0.1, runs every later upgrade script under `default_table_access_method = lakehouse`, and reads every script statically. The scripts are ASCII, and install and update in EUC_JP and LATIN1 databases |
| `extension_script_tables.py` | The hygiene check's statement reader (each `CREATE TABLE` names `USING heap`); `--self-test` pins its handling of comments, literals, quoted names and dollar bodies |

## Gotchas (each cost real debugging time)

- Held REPEATABLE READ sessions must run an immediate `SELECT 1` to pin
  their snapshot.
- Held sessions' AccessShare locks block rotation's ACCESS EXCLUSIVE —
  COMMIT them before rotating.
- Login runners return **lists of lines**; assert against lists, not
  strings. Expected errors use `sqlstate="55P01"`-style codes, and the
  first output line must be the `ERROR:` line (bump `client_min_messages`
  only in sessions you do not assert on).
- Segments are **sealed**: payload bytes never change; scope rotation,
  not reclamation, produces the 55000 consistency shape.
- Savepoint anomalies (`3B001 savepoint does not exist`) mid-drill are
  downstream symptoms of an earlier unexpected error in the same
  session — fix the first error.
