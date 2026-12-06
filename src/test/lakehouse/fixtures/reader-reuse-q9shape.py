"""The SF10 guarded q9's request shape on the reader-reuse smoke's origin.

Spec 23 §9 decided the defaults without a paired run on the SF10 data. This
drill is the stand-in it names: the request shape spec 21 §3 gives the SF10
guarded q9, 56 data files opened twice in one statement (112 footer reads),
on files small enough for an in-process origin to hold. It shows what the
two settings take away on that shape. It cannot show what they save on a
table whose data ranges dominate: there the saving is bounded by the
metadata share of the requests.

    python3 reader-reuse-q9shape.py                      # CI: exact assertions
    python3 reader-reuse-q9shape.py --receipt out.json --pairs 7 --latency-ms 10

The table is read on both faces, a foreign table and an attached managed
table, in one backend. The `off` arm sets both reuse settings off; the
`default` arm sets neither, returns to the defaults first, and checks, as
the smoke does, that both come from the default source. Without `--pairs`
each arm runs once on each face; with it the two alternate, `pairs` times,
and the receipt records every sample.
"""

import argparse
import importlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
smoke = importlib.import_module("reader-reuse-smoke")

# The shape: spec 21 §3's SF10 guarded q9 has 56 fact files and 112 footer
# reads. Each file here holds one small group of rows; a manifest names up to
# 24 of them, so three manifests list the table.
FILES, ROWS_PER_FILE, FILES_PER_MANIFEST, SCANS = 56, 10, 24, 2
MANIFESTS = -(-FILES // FILES_PER_MANIFEST)
ROWS = FILES * ROWS_PER_FILE
STATEMENT = "SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id"
ARMS = ("off", "default")
RESET = "RESET lakehouse.reuse_scope; RESET lakehouse.skip_file_head;"


def build_world(tag, scratch, latency):
    """The smoke's world (its servers, role and objects), and in its alpha
    warehouse the q9-shaped table."""
    objects, origin = smoke.build_world(tag, scratch, latency)
    groups = [smoke.ids(step * ROWS_PER_FILE + 1, (step + 1) * ROWS_PER_FILE)
              for step in range(FILES)]
    table, pointers = smoke.iceberg_table(
        scratch / "q9", f"s3://warehouse/{tag}/q9", uuid4(), groups, FILES_PER_MANIFEST)
    objects.update(table)
    origin.versions[f"/v1/namespaces/{tag}/tables/q9"] = pointers
    origin.point("q9", 0)
    return objects, origin


def create_q9(backend, tag):
    backend.must(f"""
        CREATE FOREIGN TABLE {tag}_fdw_q9 (id bigint, v bigint) SERVER {tag}_alpha_server
            OPTIONS (table '{tag}.q9');
        CREATE TABLE {tag}_managed_q9 (id bigint, v bigint) USING lakehouse WITH (write_mode='cow');
        SELECT lakehouse.attach_table('{tag}_managed_q9', '{tag}.q9', '{tag}_alpha_server');
    """)


def drop_q9(backend, tag):
    backend.run(f"DROP FOREIGN TABLE IF EXISTS {tag}_fdw_q9 CASCADE; "
                f"DROP TABLE IF EXISTS {tag}_managed_q9 CASCADE;")


def sample(backend, origin, objects, relation, arm):
    """One statement on `relation` under `arm`, checked against the shape the
    arm is specified to produce: two scans and two walks with a HEAD per file
    and scan when both settings are off; one walk and no HEAD under the
    defaults."""
    if arm == "default":
        backend.must(RESET)
        rows = smoke.check_defaults(backend)
    else:
        smoke.set_arm(backend, arm)
        rows = backend.must(smoke.SETTINGS_ROWS).splitlines()
    taken = smoke.measure(backend, origin, objects, STATEMENT.format(t=relation))
    assert taken["output"] == str(ROWS), (arm, relation, taken["output"], ROWS)
    shared = smoke.reuses(arm)
    smoke.check(taken, scans=SCANS, walks=1 if shared else SCANS,
                manifests=MANIFESTS, files=FILES, skip_head=shared)
    taken["settings"] = rows
    return taken


def main():
    if not __debug__:
        raise RuntimeError("the q9 shape drill requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--receipt", help="write every sample to this JSON file")
    parser.add_argument("--pairs", type=int, default=0,
                        help="alternate the off and default arms this many times, in one backend")
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()
    paired = args.pairs > 0

    tag = "q9_" + uuid4().hex[:8]
    scratch = Path(tempfile.mkdtemp(prefix="reader-reuse-q9-"))
    try:
        objects, origin = build_world(tag, scratch, args.latency_ms / 1000)
        with origin.serve() as endpoint:
            backend = smoke.Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                smoke.create_objects(backend, endpoint, tag, smoke.SETTINGS)
                create_q9(backend, tag)
                smoke.check_defaults(backend)
                receipt = {
                    "environment": smoke.environment(backend),
                    "arm": "paired" if paired else "exact",
                    "shape": {"files": FILES, "rows_per_file": ROWS_PER_FILE,
                              "files_per_manifest": FILES_PER_MANIFEST,
                              "manifests": MANIFESTS, "scans": SCANS},
                    "latency_ms": args.latency_ms,
                    "pairs": args.pairs,
                    "workloads": {},
                }
                workloads = receipt["workloads"]
                for face in ("fdw", "managed"):
                    relation = f"{tag}_{face}_q9"
                    name = f"q9_shape/{face}"
                    if paired:
                        runs = {arm: [] for arm in ARMS}
                        for pair in range(args.pairs):
                            # which arm goes first alternates too
                            order = ARMS if pair % 2 == 0 else ARMS[::-1]
                            for arm in order:
                                runs[arm].append(sample(backend, origin, objects, relation, arm))
                        workloads[name] = {
                            arm: dict(smoke.report(f"{name}/{arm}", relation, samples),
                                      settings=samples[0]["settings"])
                            for arm, samples in runs.items()}
                    else:
                        workloads[name] = {}
                        for arm in ARMS:
                            taken = sample(backend, origin, objects, relation, arm)
                            workloads[name][arm] = dict(
                                smoke.report(f"{name}/{arm}", relation, [taken]),
                                settings=taken["settings"])
            finally:
                # A failed run must not hide behind its own cleanup, and a
                # failed cleanup must not pass for a clean one.
                try:
                    drop_q9(backend, tag)
                    smoke.drop_objects(backend, tag)
                except (OSError, ValueError, RuntimeError) as cleanup:
                    print(f"reader-reuse-q9shape: cleanup failed, objects named {tag}_* may "
                          f"remain: {cleanup}", file=sys.stderr, flush=True)
                try:
                    backend.close()
                except (OSError, ValueError, RuntimeError) as close:
                    print(f"reader-reuse-q9shape: could not close the backend: {close}",
                          file=sys.stderr, flush=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if args.receipt:
        Path(args.receipt).write_text(json.dumps(receipt, indent=1) + "\n")
        print(json.dumps({"case": "reader-reuse-q9shape", "receipt": args.receipt}), flush=True)


if __name__ == "__main__":
    main()
