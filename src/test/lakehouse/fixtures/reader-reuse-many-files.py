"""A table of 56 small files, scanned once and twice, on the reader-reuse smoke's origin.

Spec 23 §9 decided the defaults without a paired run on the SF10 data. This
drill shows, on one table of 56 small files, what each of the two settings
takes away.

- A statement that scans the table once opens every file once, as the guarded
  q9 of spec 21 §3 does: 56 HEADs and two footer ranges per open. Nothing
  repeats, so the scope has nothing to remove. Only the HEAD of each open
  goes.
- A statement that scans the table twice repeats a walk, a HEAD, two footer
  ranges and a data range per file. The scope removes the second scan's
  walk, footer ranges and data ranges; the manifest-length open removes the
  HEADs of both scans.

Each file holds one group of ten rows. Both statements are therefore fixture
class: on a table whose data ranges dominate, metadata is a much smaller
share of the requests, and so is the saving.

    python3 reader-reuse-many-files.py                      # CI: exact assertions
    python3 reader-reuse-many-files.py --receipt out.json --pairs 3 --latency-ms 10

The table is read on both faces, a foreign table and an attached managed
table, in one backend. The `off` arm sets all three reuse settings off;
the `default` arm sets none. Before anything runs, and again before each
of its own samples, the drill checks, as the smoke does, that all three are
at their default from the default source; neither arm sends a probe.
Without `--pairs` each arm runs once for each statement on each face; with
it the two alternate, `pairs` times, and the receipt records every sample.
"""

import argparse
import importlib
import json
import os
import shutil
import sys
import tempfile
from collections import namedtuple
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
smoke = importlib.import_module("reader-reuse-smoke")

# The table: 56 data files of one small group of rows each; a manifest names
# up to 24 of them, so three manifests list the table.
FILES, ROWS_PER_FILE, FILES_PER_MANIFEST = 56, 10, 24
MANIFESTS = -(-FILES // FILES_PER_MANIFEST)
ROWS = FILES * ROWS_PER_FILE
# name: (statement, its value, scans, walks under the defaults). A bare
# count(*) on a foreign table is answered from the manifests, so the single
# scan reads a column.
Statement = namedtuple("Statement", "text value scans walks")
STATEMENTS = {
    "one_scan": Statement("SELECT sum(id) FROM {t}", ROWS * (ROWS + 1) // 2, 1, 1),
    "two_scans": Statement("SELECT count(*) FROM {t} a JOIN {t} b ON a.id = b.id", ROWS, 2, 1),
}
ARMS = ("off", "default")
RESET = ("RESET lakehouse.reuse_scope; RESET lakehouse.skip_file_head; "
         "RESET lakehouse.reuse_metadata;")


def build_world(tag, scratch, latency):
    """The smoke's world (its servers, role and objects), and in its alpha
    warehouse the table of 56 files."""
    objects, origin = smoke.build_world(tag, scratch, latency)
    groups = [smoke.ids(step * ROWS_PER_FILE + 1, (step + 1) * ROWS_PER_FILE)
              for step in range(FILES)]
    table, pointers = smoke.iceberg_table(
        scratch / "many", f"s3://warehouse/{tag}/many", uuid4(), groups, FILES_PER_MANIFEST)
    objects.update(table)
    origin.versions[f"/v1/namespaces/{tag}/tables/many"] = pointers
    origin.point("many", 0)
    return objects, origin


def create_table(backend, tag):
    backend.must(f"""
        CREATE FOREIGN TABLE {tag}_fdw_many (id bigint, v bigint) SERVER {tag}_alpha_server
            OPTIONS (table '{tag}.many');
        CREATE TABLE {tag}_managed_many (id bigint, v bigint) USING lakehouse WITH (write_mode='cow');
        SELECT lakehouse.attach_table('{tag}_managed_many', '{tag}.many', '{tag}_alpha_server');
    """)


def drop_table(backend, tag):
    backend.run(f"DROP FOREIGN TABLE IF EXISTS {tag}_fdw_many CASCADE; "
                f"DROP TABLE IF EXISTS {tag}_managed_many CASCADE;")


def sample(backend, origin, objects, relation, arm, statement):
    """One statement on `relation` under `arm`, checked against the shape the
    arm is specified to produce: with all three settings off every scan walks
    from the statement's one catalog answer and sends a HEAD per file; under
    the defaults the scans share one walk and no open sends a HEAD. Neither
    arm sends a probe."""
    if arm == "default":
        backend.must(RESET)
        rows = smoke.check_arm_premise(backend)
    else:
        smoke.set_arm(backend, arm)
        rows = backend.must(smoke.ARM_SETTINGS_ROWS).splitlines()
    taken = smoke.measure(backend, origin, objects, statement.text.format(t=relation))
    assert taken["output"] == str(statement.value), (arm, relation, taken["output"])
    assert sum(taken["requests"][kind] for kind in smoke.VALIDATE.values()) == 0, (
        arm, taken["requests"])
    shared = smoke.reuses(arm)
    smoke.check(taken, scans=statement.scans,
                walks=statement.walks if shared else statement.scans,
                manifests=MANIFESTS, files=FILES, skip_head=shared, answers=statement.walks)
    taken["settings"] = rows
    return taken


def main():
    if not __debug__:
        raise RuntimeError("the many-files drill requires Python assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument("--receipt", help="write every sample to this JSON file")
    parser.add_argument("--pairs", type=int, default=0, choices=range(0, 4),
                        help="alternate the off and default arms this many times (0-3, RULES §10), in one backend")
    parser.add_argument("--latency-ms", type=float, default=0.0,
                        help="emulated origin latency per request")
    args = parser.parse_args()
    paired = args.pairs > 0

    tag = "mf_" + uuid4().hex[:8]
    scratch = Path(tempfile.mkdtemp(prefix="reader-reuse-many-"))
    try:
        objects, origin = build_world(tag, scratch, args.latency_ms / 1000)
        with origin.serve() as endpoint:
            backend = smoke.Backend(os.environ.get("PGDATABASE", "postgres"))
            try:
                smoke.create_objects(backend, endpoint, tag, smoke.SETTINGS)
                create_table(backend, tag)
                # Before any arm sets anything: all three reuse settings at
                # their default, from the default source.
                premise = smoke.check_arm_premise(backend)
                receipt = {
                    "environment": smoke.environment(backend),
                    "arm": "paired" if paired else "exact",
                    "shape": {"files": FILES, "rows_per_file": ROWS_PER_FILE,
                              "files_per_manifest": FILES_PER_MANIFEST,
                              "manifests": MANIFESTS},
                    "latency_ms": args.latency_ms,
                    "pairs": args.pairs,
                    "default_arm_premise": premise,
                    "workloads": {},
                }
                workloads = receipt["workloads"]
                for name, statement in STATEMENTS.items():
                    for face in ("fdw", "managed"):
                        relation = f"{tag}_{face}_many"
                        case = f"{name}/{face}"

                        def take(arm):
                            return sample(backend, origin, objects, relation, arm, statement)

                        if paired:
                            runs = {arm: [] for arm in ARMS}
                            for pair in range(args.pairs):
                                # which arm goes first alternates too
                                order = ARMS if pair % 2 == 0 else ARMS[::-1]
                                for arm in order:
                                    runs[arm].append(take(arm))
                            workloads[case] = {
                                arm: dict(smoke.report(f"{case}/{arm}", relation, samples),
                                          settings=samples[0]["settings"])
                                for arm, samples in runs.items()}
                        else:
                            workloads[case] = {
                                arm: dict(smoke.report(f"{case}/{arm}", relation, [taken]),
                                          settings=taken["settings"])
                                for arm in ARMS for taken in [take(arm)]}
            finally:
                # A failed run must not hide behind its own cleanup, and a
                # failed cleanup must not pass for a clean one.
                try:
                    drop_table(backend, tag)
                    smoke.drop_objects(backend, tag)
                except (OSError, ValueError, RuntimeError) as cleanup:
                    print(f"reader-reuse-many-files: cleanup failed, objects named {tag}_* may "
                          f"remain: {cleanup}", file=sys.stderr, flush=True)
                try:
                    backend.close()
                except (OSError, ValueError, RuntimeError) as close:
                    print(f"reader-reuse-many-files: could not close the backend: {close}",
                          file=sys.stderr, flush=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    if args.receipt:
        Path(args.receipt).write_text(json.dumps(receipt, indent=1) + "\n")
        print(json.dumps({"case": "reader-reuse-many-files", "receipt": args.receipt}), flush=True)


if __name__ == "__main__":
    main()
