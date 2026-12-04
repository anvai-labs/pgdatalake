#!/bin/sh
# Staged-read acceptance (spec 15 §3.4, #149): a managed table in staged write
# mode reads as PUBLISHED BASE + UNPUBLISHED DELTA. Before the fix a staged
# scan was delta-only, so the moment publish_staged flipped the segments the
# table read as EMPTY forever with its rows sitting in the catalog (ds3 pilot,
# usage_events_mirror). Pinned end-to-end against the LIVE fixture stack
# (Lakekeeper + SeaweedFS):
#
#   1. two remote tables via the REST catalog; two attached managed tables —
#      sr_tbl with the pilot's shape (WITH (write_mode='staged')), sr_guc with
#      the GUC flavor (no reloption); both carry a timestamptz column (#155:
#      no publish fixture covered one before)
#   2. stage rows -> unpublished segments; pre-publish reads see them
#      (delta-only, zero catalog contact)
#   3. publish_staged both -> fresh sessions read the rows back from the
#      published base (was 0), exact ids and exact timestamptz instants
#   4. append + publish again -> the base follows the ledger's newest snapshot
#   5. an explicit snapshot pin (managed_tables.snapshot_id) is honored and the
#      delta is skipped for that scan
#
# Dependency-free on purpose (CI installs no pyiceberg): the remote verdict is
# the Iceberg REST catalog (stdlib urllib). Requires: docker fixtures up; a
# postgres with the lakehouse extension (created here); the publisher worker
# OFF or absent — this fixture drives publish_staged by hand, and a worker
# cycle would race the pre-publish reads (none of these tables opt in with
# auto_publish, so a scoped worker leaves them alone).
# Re-runnable: cleans up first.
set -eu

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-52018}
PGUSER=${PGUSER:-postgres}
PGDATABASE=${PGDATABASE:-postgres}
PSQL=${PSQL:-psql}
CAT_URI=${CAT_URI:-http://localhost:8181/catalog}
S3_URI=${S3_URI:-http://localhost:9000}

NS=stagedread
REMTBL="$NS.sr_tbl"
REMGUC="$NS.sr_guc"

rest() {
    python3 - "$CAT_URI" "$@" <<'PY'
import json, sys, urllib.error, urllib.request

uri, verb, name = sys.argv[1], sys.argv[2], sys.argv[3]
ns, _, tbl = name.partition(".")


def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"{uri}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:
        return e.code, None


cfg = call("GET", "/v1/config?warehouse=smoke")[1]
prefix = cfg.get("defaults", {}).get("prefix") or cfg.get("overrides", {}).get("prefix")
assert prefix, f"catalog config carries no warehouse prefix: {cfg}"
base = f"/v1/{prefix}/namespaces/{ns}"
SCHEMA = {"type": "struct", "fields": [
    {"id": 1, "name": "id", "type": "long", "required": False},
    {"id": 2, "name": "val", "type": "string", "required": False},
    {"id": 3, "name": "occurred_at", "type": "timestamptz", "required": False}]}

if verb == "create":
    status, _ = call("POST", f"/v1/{prefix}/namespaces", {"namespace": [ns], "properties": {}})
    assert status in (200, 201, 409), f"namespace create: HTTP {status}"
    status, _ = call("POST", f"{base}/tables", {
        "name": tbl, "schema": SCHEMA, "properties": {"format-version": "2"},
        "write": {"order": {"order-id": 0, "fields": []}}})
    assert status == 200, f"table create {name}: HTTP {status}"
    print(f"created {name}")
elif verb == "dropns":
    status, _ = call("DELETE", f"/v1/{prefix}/namespaces/{ns}")
    assert status in (204, 404, 409), f"namespace drop {ns}: HTTP {status}"
elif verb == "drop":
    status, _ = call("DELETE", f"{base}/tables/{tbl}?purge=true")
    assert status in (204, 404), f"table drop {name}: HTTP {status}"
elif verb == "snapshots":
    status, body = call("GET", f"{base}/tables/{tbl}")
    if status == 404:
        print(-1)
    else:
        assert status == 200, f"load {name}: HTTP {status}"
        snaps = (body.get("metadata") or {}).get("snapshots", [])
        snaps = sorted(snaps, key=lambda s: (s.get("sequence-number") if s.get("sequence-number") is not None else float("inf"),
                                             s.get("timestamp-ms") or 0, s.get("snapshot-id") or 0))
        print(len(snaps))
        for s in snaps:
            summary = s.get("summary") or {}
            print(f"{s.get('snapshot-id')} {summary.get('operation', '?')} {summary.get('added-records', '?')}")
else:
    raise SystemExit(f"unknown rest verb {verb}")
PY
}

psql_run() {
    "$PSQL" -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" \
        -v ON_ERROR_STOP=1 "$@"
}
psql_val() {
    psql_run -tAq -c "$1"
}
# every read below is a FRESH backend (one psql per call), like a new session;
# timestamptz values are rendered in UTC so the check does not depend on the
# server TimeZone
expect() {  # expect <label> <expected> <sql>
    got=$(psql_val "$3")
    [ "$got" = "$2" ] || { echo "FAIL: $1: expected [$2], got [$got]"; exit 1; }
    echo "$1: OK"
}

echo "== staged-read acceptance: $REMTBL (table-level staged) + $REMGUC (GUC staged) =="
psql_run -q -c "CREATE EXTENSION IF NOT EXISTS lakehouse"
rest drop "$REMTBL" || true
rest drop "$REMGUC" || true
rest create "$REMTBL"
rest create "$REMGUC"
echo "remote tables created (0 snapshots each)"

psql_run -q <<EOF
DROP TABLE IF EXISTS sr_tbl CASCADE;
DROP TABLE IF EXISTS sr_guc CASCADE;
DROP FOREIGN DATA WRAPPER IF EXISTS sr_wrapper CASCADE;
CREATE FOREIGN DATA WRAPPER sr_wrapper HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER sr_srv FOREIGN DATA WRAPPER sr_wrapper
    OPTIONS (endpoint '$CAT_URI', warehouse 'smoke', s3_endpoint '$S3_URI');
CREATE USER MAPPING FOR CURRENT_USER SERVER sr_srv
    OPTIONS (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
-- the pilot's shape: table-level staged option + explicit attach
CREATE TABLE sr_tbl (id bigint, val text, occurred_at timestamptz) USING lakehouse
    WITH (write_mode = 'staged');
-- the fixture-only flavor: staged via the session GUC, no reloption
CREATE TABLE sr_guc (id bigint, val text, occurred_at timestamptz) USING lakehouse;
SELECT lakehouse.attach_table('sr_tbl'::regclass, '$REMTBL', 'sr_srv');
SELECT lakehouse.attach_table('sr_guc'::regclass, '$REMGUC', 'sr_srv');
EOF

# --- stage: two transactions each -> two unpublished segments each ----------
psql_run -q <<EOF
SET lakehouse.write_mode = 'staged';
INSERT INTO sr_tbl VALUES (1, 'one', '2026-12-04 01:02:03+00'), (2, 'two', '2026-12-04 01:02:04+00');
INSERT INTO sr_tbl VALUES (3, 'three', '2026-12-04 01:02:05+00');
INSERT INTO sr_guc VALUES (1, 'one', '2026-12-04 01:02:03+00'), (2, 'two', '2026-12-04 01:02:04+00');
INSERT INTO sr_guc VALUES (3, 'three', '2026-12-04 01:02:05+00');
EOF
UNPUB=$(psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments
    WHERE relid IN ('sr_tbl'::regclass, 'sr_guc'::regclass) AND NOT published")
[ "$UNPUB" = "4" ] || { echo "FAIL: expected 4 unpublished segments, got $UNPUB"; exit 1; }
echo "staged: 2 + 2 unpublished segments OK"

# --- pre-publish: delta-only reads, zero catalog contact ---------------------
expect "pre-publish, table-level staged, fresh session count" "3" "SELECT count(*) FROM sr_tbl"
expect "pre-publish, GUC-staged reader count" "3" "SET lakehouse.write_mode='staged'; SELECT count(*) FROM sr_guc"
expect "pre-publish ids (delta-only)" "1|2|3" "SELECT string_agg(id::text, '|' ORDER BY id) FROM sr_tbl"
[ "$(rest snapshots "$REMTBL" | head -1)" = "0" ] || { echo "FAIL: pre-publish read must not commit anything"; exit 1; }
echo "pre-publish reads: served from the delta, nothing committed (remote still at 0 snapshots) OK"

# --- publish both: the ledger flips, the catalog advances -------------------
PUB=$(psql_val "SELECT lakehouse.publish_staged('sr_tbl'::regclass)")
[ "$PUB" = "2" ] || { echo "FAIL: publish_staged(sr_tbl) reported $PUB, expected 2"; exit 1; }
PUB=$(psql_val "SELECT lakehouse.publish_staged('sr_guc'::regclass)")
[ "$PUB" = "2" ] || { echo "FAIL: publish_staged(sr_guc) reported $PUB, expected 2"; exit 1; }
FIRST_SNAP=$(psql_val "SELECT published_snapshot_id FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'sr_tbl'::regclass ORDER BY seg_id LIMIT 1")

# --- post-publish: the published base is served (was 0 before #149) ---------
expect "post-publish, table-level staged, fresh session count (was 0)" "3" "SELECT count(*) FROM sr_tbl"
expect "post-publish ids" "1|2|3" "SELECT string_agg(id::text, '|' ORDER BY id) FROM sr_tbl"
expect "post-publish timestamptz round-trips exactly (#155)" \
    "2026-12-04 01:02:03+00|2026-12-04 01:02:04+00|2026-12-04 01:02:05+00" \
    "SET TimeZone='UTC'; SELECT string_agg(occurred_at::text, '|' ORDER BY id) FROM sr_tbl"
expect "post-publish, GUC-staged reader count (was 0)" "3" "SET lakehouse.write_mode='staged'; SELECT count(*) FROM sr_guc"
expect "post-publish, GUC table read in direct mode (unchanged path)" "3" "SELECT count(*) FROM sr_guc"
REMOTE=$(rest snapshots "$REMTBL")
[ "$(echo "$REMOTE" | sed -n 1p)" = "1" ] || { echo "FAIL: expected 1 remote snapshot, got: $(echo "$REMOTE" | head -1)"; exit 1; }
[ "$(echo "$REMOTE" | sed -n 2p)" = "$FIRST_SNAP append 3" ] || { echo "FAIL: remote snapshot summary wrong: $(echo "$REMOTE" | sed -n 2p)"; exit 1; }
echo "remote: 1 append of 3 records, id matches the ledger's published_snapshot_id OK"

# --- append + publish again: the base follows the ledger's newest snapshot ---
psql_run -q -c "SET lakehouse.write_mode='staged'; INSERT INTO sr_tbl VALUES (4, 'four', '2026-12-04 01:02:06+00')"
expect "after a new unpublished segment: base + delta" "4" "SELECT count(*) FROM sr_tbl"
expect "and the delta row is visible with its instant" "2026-12-04 01:02:06+00" "SET TimeZone='UTC'; SELECT occurred_at::text FROM sr_tbl WHERE id = 4"
PUB=$(psql_val "SELECT lakehouse.publish_staged('sr_tbl'::regclass)")
[ "$PUB" = "1" ] || { echo "FAIL: second publish reported $PUB, expected 1"; exit 1; }
expect "after the second publish: newer base, delta drained" "4" "SELECT count(*) FROM sr_tbl"
REMOTE=$(rest snapshots "$REMTBL")
[ "$(echo "$REMOTE" | sed -n 1p)" = "2" ] && [ "$(echo "$REMOTE" | sed -n 3p | cut -d' ' -f2-)" = "append 1" ] \
    || { echo "FAIL: expected 2 remote snapshots ending in a 1-record append, got: $(echo "$REMOTE" | tr '\n' ' ')"; exit 1; }
echo "second publish: base followed the ledger's newest snapshot OK"

# --- explicit pin: honored as-is, delta skipped for that scan ---------------
# ANALYZE's row counter must come from the SAME source as the scan (base +
# delta). On a fresh single-block table the window uses the whole stream and
# reltuples is exact either way, so the collapse needs a MULTI-block table:
# stage 250 rows, publish, ANALYZE, stage one more row, ANALYZE again — the
# row counter used to assume delta-only and store just the remainder (~2)
psql_run -q -c "SET lakehouse.write_mode='staged'; INSERT INTO sr_tbl SELECT 1000 + g, 'bulk-' || g, '2026-12-04 01:02:08+00' FROM generate_series(1, 250) g"
PUB=$(psql_val "SELECT lakehouse.publish_staged('sr_tbl'::regclass)")
[ "$PUB" = "1" ] || { echo "FAIL: bulk publish reported $PUB segments, expected 1"; exit 1; }
psql_run -q -c "ANALYZE sr_tbl"
BULK_TUP=$(psql_val "SELECT reltuples::bigint FROM pg_class WHERE relname = 'sr_tbl'")
[ "$BULK_TUP" -ge 250 ] || { echo "FAIL: reltuples after ANALYZE of a 254-row base is $BULK_TUP"; exit 1; }
psql_run -q -c "SET lakehouse.write_mode='staged'; INSERT INTO sr_tbl VALUES (5, 'five', '2026-12-04 01:02:07+00')"
psql_run -q -c "ANALYZE sr_tbl"
RT=$(psql_val "SELECT reltuples::bigint FROM pg_class WHERE relname = 'sr_tbl'")
[ "$RT" -ge 250 ] || { echo "FAIL: ANALYZE reltuples = $RT with a 254-row base + 1 staged row: the row counter still assumes delta-only (collapse to the remainder)"; exit 1; }
echo "ANALYZE reltuples counts base + delta on a multi-block table ($RT; was the remainder only) OK"
# an UNPUBLISHED row exists at this point, so "exactly the pinned rows" can
# only hold if the delta is really skipped for the pinned scan
expect "unpinned read: newest base + the unpublished delta" "255" "SELECT count(*) FROM sr_tbl"
psql_run -q -c "UPDATE lakehouse.managed_tables SET snapshot_id = '$FIRST_SNAP' WHERE relid = 'sr_tbl'::regclass"
expect "pinned to the first snapshot: exactly its 3 rows, no delta" "3" "SELECT count(*) FROM sr_tbl"
expect "pinned read sees the pinned base's rows only" "1|2|3" "SELECT string_agg(id::text, '|' ORDER BY id) FROM sr_tbl"
psql_run -q -c "UPDATE lakehouse.managed_tables SET snapshot_id = NULL WHERE relid = 'sr_tbl'::regclass"
expect "unpinned again: back to base + delta" "255" "SELECT count(*) FROM sr_tbl"
echo "explicit snapshot pin honored, delta skipped OK"

psql_run -q <<EOF
-- managed_tables_drop_gc removes only the attach row; the ledger rows
-- would outlive the relations as orphans
DELETE FROM lakehouse.lakehouse_delta_segments
    WHERE relid IN ('sr_tbl'::regclass, 'sr_guc'::regclass);
DROP TABLE sr_tbl, sr_guc CASCADE;
DROP FOREIGN DATA WRAPPER IF EXISTS sr_wrapper CASCADE;
EOF
rest drop "$REMTBL"
rest drop "$REMGUC"
rest dropns "$NS"

echo "staged-read acceptance: ALL CHECKS PASSED"
