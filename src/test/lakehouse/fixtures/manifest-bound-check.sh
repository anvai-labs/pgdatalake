#!/bin/sh
# manifest-bound-check.sh: a table's manifest count stays bounded, and other
# engines read what the merges leave (spec 05d, "A bounded number of
# manifests"). PyIceberg is the judge: it creates the table with a low
# commit.manifest.min-count-to-merge, and reads the count, the rows and every
# earlier snapshot after appends, a rewrite, a publication of staged rows and
# an append of its own. At the end it reads a manifest that a commit merged
# from the ones it wrote again, with that commit's own deletions in it.
#
# Requires what staged-publish-check.sh requires, and explains there:
# the fixture stack, PGHOST/PGPORT/PGUSER/PGDATABASE, PSQL, PDI_VENV,
# PDI_IMAGE, PDI_NET. Each run uses a namespace of its own and drops it.
# PyIceberg reads one file at a time: when it has the catalog sign several
# reads at once, some come back as 403, on a table without merges as well.
set -eu

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-52018}
PGUSER=${PGUSER:-postgres}
PGDATABASE=${PGDATABASE:-postgres}
PSQL=${PSQL:-psql}
PDI_VENV=${PDI_VENV:-/tmp/pdi-venv}
# By digest, not by tag: the tag moves, and a required CI job runs this.
# Docker ignores the tag once a digest is given; it is kept for the reader.
# This is the multi-platform index of Python 3.12.16 on Debian trixie, as
# the tag pointed on 2026-12-23. For the next one, take the "Digest:" line
# that `docker pull python:3.12-slim` prints.
PDI_IMAGE=${PDI_IMAGE:-python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14}
# Makefile pins the compose project (-p pgdatalake), so the network name is
# deterministic; the label query handles custom COMPOSE_PROJECT_NAME setups.
PDI_NET=${PDI_NET:-$(docker network ls --filter label=com.docker.compose.project=pgdatalake --format '{{.Name}}' 2>/dev/null | head -1)}
PDI_NET=${PDI_NET:-pgdatalake_default}

# pyiceberg runner: image python + the host venv's site-packages via
# PYTHONPATH (version-matched wheels ride along; /venv/bin/python is a
# host symlink the image cannot exec)
[ -d "$PDI_VENV" ] || { echo "FAIL: PDI_VENV=$PDI_VENV does not exist (create the pyiceberg venv or point PDI_VENV at it)"; exit 1; }
PDI_SITE=$(ls -d "$PDI_VENV"/lib/python3.*/site-packages 2>/dev/null | head -1)
[ -n "$PDI_SITE" ] || { echo "FAIL: no lib/python3.*/site-packages under PDI_VENV=$PDI_VENV"; exit 1; }
# PYTHONPATH must be the CONTAINER path — the venv mounts at /venv, so the
# container sees /venv/lib/<py-minor>/site-packages, NOT the host path
# (a host PDI_SITE silently imports nothing: ModuleNotFoundError pyarrow)
PDI_PY_MINOR=$(basename "$(dirname "$PDI_SITE")")
PDI() {
    docker run --rm -i --network "$PDI_NET" \
        -v "$PDI_VENV":/venv:ro \
        -e PYTHONPATH="/venv/lib/$PDI_PY_MINOR/site-packages" \
        -e PYICEBERG_MAX_WORKERS=1 \
        "$PDI_IMAGE" python3 -
}

# one catalog-setup snippet, interpolated into every PDI block below
CAT_PY='from pyiceberg.catalog import load_catalog

cat = load_catalog("smoke", type="rest",
                   uri="http://lakekeeper:8181/catalog", warehouse="smoke",
                   **{"s3.endpoint": "http://s3:9000",
                      "s3.addressing-style": "path",
                      "s3.access-key-id": "lakehouse-test",
                      "s3.secret-access-key": "lakehouse-test-password"})
'
NS=manifestbound_$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
REMTBL="$NS.events"
COUNT=4

run() {
    "$PSQL" -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" \
        -v ON_ERROR_STOP=1 -tAq "$@"
}
cleanup() {
    run -c "DROP TABLE IF EXISTS manifest_bound CASCADE" \
        -c "DROP FOREIGN DATA WRAPPER IF EXISTS manifest_bound_wrapper CASCADE" || true
    PDI <<PYEOF || true
$CAT_PY
if cat.table_exists("$REMTBL"):
    cat.drop_table("$REMTBL")
if ("$NS",) in cat.list_namespaces():
    cat.drop_namespace("$NS")
PYEOF
}
trap cleanup EXIT

PDI <<PYEOF
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType
$CAT_PY
cat.create_namespace("$NS")
cat.create_table("$REMTBL", schema=Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "val", StringType(), required=False)),
    properties={"format-version": "2",
                "commit.manifest.min-count-to-merge": "$COUNT"})
PYEOF

run <<EOF
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE FOREIGN DATA WRAPPER manifest_bound_wrapper
    HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER manifest_bound_srv FOREIGN DATA WRAPPER manifest_bound_wrapper
    OPTIONS (endpoint 'http://localhost:8181/catalog', warehouse 'smoke',
             s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER manifest_bound_srv
    OPTIONS (s3_access_key 'lakehouse-test',
             s3_secret_key 'lakehouse-test-password');
CREATE TABLE manifest_bound (id bigint, val text) USING lakehouse;
SELECT lakehouse.attach_table('manifest_bound', '$REMTBL', 'manifest_bound_srv');
EOF

# 20 appends, a rewrite of five files, a deletion of one, an append; then
# two staged commits in one publication
for n in $(seq 20); do
    echo "INSERT INTO manifest_bound VALUES ($n, 'v$n');"
done | run
run <<EOF
UPDATE manifest_bound SET val = 'new' WHERE id <= 5;
DELETE FROM manifest_bound WHERE id = 20;
INSERT INTO manifest_bound VALUES (21, 'v21');
SET lakehouse.write_mode = 'staged';
INSERT INTO manifest_bound VALUES (22, 'v22');
INSERT INTO manifest_bound VALUES (23, 'v23');
SELECT lakehouse.publish_staged('manifest_bound');
EOF

PDI <<PYEOF
import pyarrow as pa
$CAT_PY
t = cat.load_table("$REMTBL")
merges = 0
for s in t.metadata.snapshots:
    count = len(s.manifests(t.io))
    if s.summary.operation.value == "append":
        assert count < $COUNT, f"{count} manifests in append {s.snapshot_id}"
    merges += "manifests-replaced" in s.summary.additional_properties
    rows = t.scan(snapshot_id=s.snapshot_id).to_arrow().num_rows
    total = int(s.summary.additional_properties["total-records"])
    assert rows == total, (s.snapshot_id, rows, total)
assert len(t.metadata.snapshots) == 24, len(t.metadata.snapshots)
assert merges > 5, merges
got = t.scan().to_arrow().to_pydict()
got = sorted(zip(got["id"], got["val"]))
want = [(n, "new" if n <= 5 else f"v{n}") for n in range(1, 24) if n != 20]
assert got == want, got
print(f"{merges} merges in 24 snapshots, each read by PyIceberg OK")
t.append(pa.table({"id": pa.array([24], pa.int64()), "val": ["pyiceberg"]}))
PYEOF

# after another writer's append: ours goes on, and both read every row
run -c "INSERT INTO manifest_bound VALUES (25, 'v25')"
ROWS=$(run -c "SELECT count(*), sum(id), count(*) FILTER (WHERE val = 'new') FROM manifest_bound")
[ "$ROWS" = "24|305|5" ] || { echo "FAIL: rows after PyIceberg's append: $ROWS"; exit 1; }
PDI <<PYEOF
$CAT_PY
t = cat.load_table("$REMTBL")
ids = t.scan().to_arrow().to_pydict()["id"]
assert sorted(ids) == [n for n in range(1, 26) if n != 20], ids
assert len(t.current_snapshot().manifests(t.io)) < $COUNT
PYEOF

# A commit merges the manifests it wrote again. Each of three updates of one
# row writes one manifest again and adds one; the count goes 2, 3, 2, 3, so
# at least one of them finds three manifests and merges them, its own among
# them. PyIceberg reads that merged manifest: the commit's deletions are in
# it, and its entries are what the list says.
run <<EOF
UPDATE manifest_bound SET val = 'again' WHERE id = 6;
UPDATE manifest_bound SET val = 'again' WHERE id = 7;
UPDATE manifest_bound SET val = 'again' WHERE id = 8;
EOF
ROWS=$(run -c "SELECT count(*), sum(id), count(*) FILTER (WHERE val = 'again') FROM manifest_bound")
[ "$ROWS" = "24|305|3" ] || { echo "FAIL: rows after the three updates: $ROWS"; exit 1; }
PDI <<PYEOF
from pyiceberg.manifest import ManifestEntryStatus as Status
$CAT_PY
t = cat.load_table("$REMTBL")
seen = 0
for s in t.metadata.snapshots:
    rows = t.scan(snapshot_id=s.snapshot_id).to_arrow().num_rows
    total = int(s.summary.additional_properties["total-records"])
    assert rows == total, (s.snapshot_id, rows, total)
    if "manifests-replaced" not in s.summary.additional_properties:
        continue
    for m in s.manifests(t.io):
        if not (m.manifest_path.endswith("-mm0.avro") and m.added_snapshot_id == s.snapshot_id
                and m.deleted_files_count):
            continue
        entries = m.fetch_manifest_entry(t.io, discard_deleted=False)
        by = lambda status: [e for e in entries if e.status == status]
        counts = (len(by(Status.ADDED)), len(by(Status.EXISTING)), len(by(Status.DELETED)))
        listed = (m.added_files_count, m.existing_files_count, m.deleted_files_count)
        assert counts == listed, (m.manifest_path, counts, listed)
        assert all(e.snapshot_id == s.snapshot_id for e in by(Status.DELETED)), m.manifest_path
        gone = int(s.summary.additional_properties["deleted-data-files"])
        assert len(by(Status.DELETED)) == gone, (m.manifest_path, gone)
        seen += 1
assert seen >= 1, "no commit merged a manifest it wrote again"
got = t.scan().to_arrow().to_pydict()
assert sorted(got["id"]) == [n for n in range(1, 26) if n != 20], got["id"]
assert sorted(n for n, v in zip(got["id"], got["val"]) if v == "again") == [6, 7, 8]
print(f"{seen} merged manifests with their commit's own deletions, read by PyIceberg OK")
PYEOF
echo "manifest bound: ALL CHECKS PASSED"
