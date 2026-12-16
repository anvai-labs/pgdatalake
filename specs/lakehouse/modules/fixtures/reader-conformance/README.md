# Anvai Lake I/O packaging checks · 2026-12-13

Local Linux x86-64, PostgreSQL 19.0, Rust 1.100.0, Python 3.12 and
PyArrow 20. Rehearsal from 8986bce8cc9 plus the packaging change, using a
temporary Git repository containing the candidate inputs. The generated
archives were unpacked separately. These receipts cover source portability.
They do not attest a deployment or qualify Writer.

## Failure first

Copying only the original core directory and running
`cargo test --locked --test local_run --test run_input --no-run` failed
to compile both tests. Five includes reached outside the crate for
run-request-v1.json, run-input-v1.json and run-wire-cases-v1.json.
An extracted PGXS directory also lost scripts/check_shared_sources.py.
The producer test first failed with `ModuleNotFoundError: No module named
'reader_conformance'`. The workspace-only extraction test then failed
with `KeyError: 'workspace'`.

## Replay

**2026-12-16 · Historical receipt.** Replay the single-crate Cargo step
only against the original sources. For current builds use the
[complete workspace](../../reader-conformance.md#verify-and-run).

Follow the [kit instructions](../../reader-conformance.md). Run
`python3 scripts/test_reader_conformance.py -v` from a commit containing
the packaging change. Seven tests cover repeatability across time zones and line-ending settings,
missing source inputs, missing and changed
payloads, manifest pin and version, independent archives, stock checker
inclusion and crate vector drift. A one-byte change to a ZIP must fail
before creating the destination. Comparing a changed request against
the kit must name the drifting file.

* The [input digests](inputs.sha256) identify the lock, example inputs and
  physical generator. Run `sha256sum -c` from the repository root.
* Detached `cargo package --locked --no-verify -p pgdatalake-core` packaged
  131 files. Extracting the crate and running the original two test targets
  passed four tests. The four previously yanked lock entries were replaced.
* [Wire and physical results](reader.txt) include the count and residual
  cases, a rejected sibling target, and the local native Arrow example.
  The generator and the physical checker run independently.
* PGXS compiled all 21 shared sources with the stock preprocessor. A fresh
  cluster loaded the resulting FDW. The [identity probe](stock.jsonl) ran
  `scripts/perf/instance_cache_probe.py --identity` against synthetic
  loopback storage. A stale object yielded 412 and no payload.
* ProximaDB c83be860e7be83508ff9bd2ac8f45f90c7710602 used its isolated
  integrations/anvai-reader adapter with the Git dependency redirected
  to the unpacked workspace in a disposable copy. Nine unit/control tests,
  eight directory tests and five loopback tests passed with an explicit
  kit root. This did not run a deployed xCatalog or modify its repository.

The full PG/Trino physical matrix stays in the host pipeline. Record a
separate signed manifest and qualified host receipts before distribution.
