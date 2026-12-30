# Offline Parquet payload model

[21c design](../../21c-range-payloads.md) · [21d cases](../../21d-payload-tests.md)
· [C1 ledger](../../06o-portable-advice.md#shared-range-payloads)

Run in this directory with the repository's Rust 1.100.0 toolchain.
There are no external dependencies. The fixture is test-only, outside
the Reader workspace and excluded from serving builds.

```sh
cargo fmt --check
cargo test --offline --locked
cargo clippy --offline --locked --all-targets -- -D warnings -W clippy::pedantic
```

## What the trace means

The test supplies authority, a manual clock, authenticated generation and
scripted provider results. Synthetic IDs stand for a complete approved
domain, the current scope including mapping, and exact object coordinates.
Changing any bound input requires a new ID. These are trusted test inputs.
The fixture cannot derive or authenticate them for a real deployment.

```text
 grant incarnation + request --> provider outcome --> complete interval
                |                      |                    |
                |                    error                fetch
                |                      |                    |
                |                    stop           commit or cancel
                |                                           |
                +--> pin under this scope ---------> retained body
                         |                                  |
                    deliver or deny                 last edge and pin
                         |                                  |
                    release pin                         release body
```

- One file with one exact interval per scope. Each fetch represents a
  cold demand. A copy pin stays within the admitted open. No subsequent
  open can use it as proof. A disabled arm counts the same direct reads
  and never installs a record.
- Supply complete success, error or short body. Stage a fill only after
  independent acquisition. Interleave eviction, revocation, restart,
  time advance or a competing commit before finishing. A conservative
  global revision discards stale plans, even on unrelated changes.
  Quota refusal leaves the valid direct read intact. A confirmed byte
  conflict fails the exact read, invalidates staged work and fences
  further linking for this domain and interval across RAM restart.
  The model keeps this fence in host state for the rest of the trace.
  Future production work needs bounded durable fencing or a fail-closed
  domain shutdown if it cannot retain the fence. Settle
  every staged fill with commit or cancel and each copy with delivery.
- Compare all modeled fields and the whole body before linking. An
  unknown domain keeps its own backing. Check the current sharing mode and fanout again at publication.
  If either rules out a link, create a separate
  allocation within the same independent quota. The oracle in
  `reference_trace_recomputes_outstanding_charges` derives expected counts
  from the number of surviving scopes and the scripted pin, independent
  of the model's directory. It checks every removal order for three grants.
- Track one 1,024-byte charge each for file and extent, plus actual
  retained body lengths. Logical admission reserves three slots per live
  scope at full price. Physical receipt counts include each backing once.
  A retired scope holds a logical body debit through its final copy pin.
  Each commit budgets every other pending plan as stale before advancing
  the revision. Hold one worst-case body debit per stale plan in both
  arms until settlement. Count pending incoming bytes separately. These arithmetic
  units exclude allocator capacity, index growth, execution windows,
  wire copies, reserve enforcement and actual ledger settlement.

## Sizing examples

Five independent [arithmetic tests](sizing.rs) check the [21e examples](../../21e-cache-sizing.md).
They calculate byte and record headroom, shrink debt, a fixed instance
ceiling, aggregate demand targets and integer rounding. They use the
1,024-slot layout and a supplied reserve in bytes. They do not run
the host ledger, predict demand or change the retention trace.

## Evidence boundary

This exercises parts of A2–A6 and R1–R4 with synthetic inputs. It
does not qualify concurrent code, SQL privileges, provider evidence,
actual memory, fairness, timing, persistence or recovery. A simulated
owner loss discards RAM and pending work. The host's grant registry
survives and the next demand must fetch again. Restrictions on positive
validation age, owner epochs and live grant replay still require their
own tests. C2 and all serving gates remain open.
