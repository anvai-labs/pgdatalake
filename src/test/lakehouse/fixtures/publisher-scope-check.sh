#!/bin/sh
# Publisher-scope acceptance (spec 15 §4.1, extension 1.30): the publisher
# background worker drains ONLY the tables that opted in with
# WITH (auto_publish = on). Pinned end-to-end against the LIVE fixture stack
# (Lakekeeper + SeaweedFS), because the point is what the worker actually
# commits:
#
#   1. create two remote Iceberg tables (empty) through the REST catalog
#   2. two staged tables: scope_in (auto_publish = on) and scope_out (unset)
#   3. stage a segment in scope_out (+ a dump-restored orphan ledger row),
#      then in scope_in
#   4. wait for the worker: scope_in's segment flips with a catalog-accepted
#      snapshot id; its remote table carries ONE append snapshot of 2 records
#   5. positive second-cycle control: stage a second segment in scope_in and
#      wait for it too — this PROVES the worker ran another full
#      discovery+publish cycle after the first flip, so the negative checks
#      that follow cannot pass vacuously (a worker that died after the first
#      commit would fail here)
#   6. only then assert the negatives: scope_out's segment is still
#      unpublished with no snapshot id, its remote table has ZERO snapshots,
#      the orphan relid row is untouched, and the worker never even logged a
#      failed publish for it
#   7. manual publish_staged(scope_out) still drains it: the opt-in gates the
#      WORKER only, never an explicit call
#
# Dependency-free on purpose (CI installs no pyiceberg): the remote verdict is
# the Iceberg REST catalog itself — LoadTableResult carries the full
# TableMetadata inline, so snapshot counts and per-snapshot summaries
# (added-records) are one GET. Python 3 stdlib only.
#
# Requires: docker fixtures up (make lakehouse-up); a postgres with the
# lakehouse extension PRELOADED, the publisher ENABLED and a SHORT lag so a
# cycle lands inside the test window, e.g.
#   pg_ctl ... -o "-c shared_preload_libraries=lakehouse \
#                    -c lakehouse.publisher_enabled=on \
#                    -c lakehouse.publish_max_lag=2 \
#                    -c lakehouse.publish_max_delay=5 \
#                    -c lakehouse.publish_database=$PGDATABASE"
# The extension is created here (the server may be a fresh cluster).
# Optional: SERVER_LOG=<postmaster log> also asserts the orphan never produced
# a per-cycle "publish of ... failed" line. Only the lines written DURING this
# run are examined (the file's line count is captured at start), so a reused
# local log carrying such a line from an older binary cannot false-FAIL.
# Re-runnable: cleans up first.
set -eu

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-52018}
PGUSER=${PGUSER:-postgres}
PGDATABASE=${PGDATABASE:-postgres}
PSQL=${PSQL:-psql}
# host-side endpoints of the fixture stack (the docker-compose ports)
CAT_URI=${CAT_URI:-http://localhost:8181/catalog}
S3_URI=${S3_URI:-http://localhost:9000}
# how long to wait for a worker cycle (seconds); the server must be started
# with lakehouse.publish_max_lag and lakehouse.publish_max_delay comfortably
# below this
SCOPE_WAIT=${SCOPE_WAIT:-40}
# a relid that has no relation in this database: the shape of a delta ledger
# restored from a dump of another database (ds3 pilot)
ORPHAN_RELID=${ORPHAN_RELID:-2147483000}
SERVER_LOG=${SERVER_LOG:-}
# the log assertion below only looks at lines appended after this point
SERVER_LOG_MARK=0
[ -n "$SERVER_LOG" ] && [ -f "$SERVER_LOG" ] && SERVER_LOG_MARK=$(wc -l < "$SERVER_LOG")

NS=pubscope
REMTBL_IN="$NS.scope_in"
REMTBL_OUT="$NS.scope_out"
# opted in later, through its row (lakehouse.set_table_option, extension 0.11)
REMTBL_ROW="$NS.scope_row"

# --- REST catalog helpers (stdlib only) --------------------------------------
# usage: rest create <ns.table> | drop <ns.table> | snapshots <ns.table>
# snapshots prints "<count>" then one line per snapshot in order:
#   <operation> <added-records>; -1 when the table does not exist (HTTP 404)
rest() {
    python3 - "$CAT_URI" "$@" <<'PY'
import json, sys, urllib.error, urllib.request

uri, verb, name = sys.argv[1], sys.argv[2], sys.argv[3]
ns, tbl = name.split(".", 1)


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

if verb == "create":
    status, _ = call("POST", f"/v1/{prefix}/namespaces",
                     {"namespace": [ns], "properties": {}})
    assert status in (200, 201, 409), f"namespace create: HTTP {status}"
    status, _ = call("POST", f"{base}/tables", {
        "name": tbl,
        "schema": {"type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": False},
            {"id": 2, "name": "val", "type": "string", "required": False}]},
        "properties": {"format-version": "2"},
        # Lakekeeper requires an explicit write order on create
        "write": {"order": {"order-id": 0, "fields": []}}})
    assert status == 200, f"table create {name}: HTTP {status}"
    print(f"created {name}")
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
        # the catalog returns the array in NO defined order (seven distinct
        # orders of four snapshots across eight GETs on identical metadata):
        # oldest-first by the catalog-assigned sequence number, which is
        # strictly monotonic, with the commit timestamp as the fallback
        # unsequenced snapshots (a pre-sequence-number history) are the OLDEST:
        # sort them first, not last
        snaps = sorted(snaps, key=lambda s: (s.get("sequence-number") if s.get("sequence-number") is not None else -1,
                                             s.get("timestamp-ms") or 0, s.get("snapshot-id") or 0))
        print(len(snaps))
        for s in snaps:
            summary = s.get("summary") or {}
            print(f"{summary.get('operation', '?')} {summary.get('added-records', '?')}")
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
# wait_until <seconds> <sql returning t/f> <label>
wait_until() {
    deadline=$(( $(date +%s) + $1 ))
    while [ "$(psql_val "$2")" != "t" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: $3 within ${1}s"; exit 1; }
        sleep 1
    done
}

echo "== publisher-scope acceptance: $REMTBL_IN (opted in) vs $REMTBL_OUT (unset) =="
# the server may be a fresh cluster (CI's scope-smoke is): the extension and
# its ledger must exist before anything touches them
psql_run -q -c "CREATE EXTENSION IF NOT EXISTS lakehouse"
psql_run -q -f "$(dirname "$0")/published-segments.sql"   # lh_test.segments: the ledger with what a publish deleted
rest drop "$REMTBL_IN" || true
rest drop "$REMTBL_OUT" || true
rest drop "$REMTBL_ROW" || true
rest create "$REMTBL_IN"
rest create "$REMTBL_OUT"
rest create "$REMTBL_ROW"
[ "$(rest snapshots "$REMTBL_IN" | head -1)" = "0" ] && [ "$(rest snapshots "$REMTBL_OUT" | head -1)" = "0" ] \
    || { echo "FAIL: fresh remote tables must have 0 snapshots"; exit 1; }
echo "remote tables created: $REMTBL_IN, $REMTBL_OUT (0 snapshots each) OK"

# clean recreate (CASCADE drops stale server/user-mapping OPTIONS too)
psql_run -q <<EOF
DROP TABLE IF EXISTS pub_scope_in CASCADE;
DROP TABLE IF EXISTS pub_scope_out CASCADE;
DROP TABLE IF EXISTS pub_scope_row CASCADE;
DROP OPERATOR IF EXISTS public.= (oid, integer);
DROP AGGREGATE IF EXISTS public.count(*);
DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = $ORPHAN_RELID::oid;
DROP FOREIGN DATA WRAPPER IF EXISTS pubscope_wrapper CASCADE;
CREATE FOREIGN DATA WRAPPER pubscope_wrapper
    HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER pubscope_srv FOREIGN DATA WRAPPER pubscope_wrapper
    OPTIONS (endpoint '$CAT_URI',
             warehouse 'smoke',
             s3_endpoint '$S3_URI');
CREATE USER MAPPING FOR CURRENT_USER SERVER pubscope_srv
    OPTIONS (s3_access_key 'lakehouse-test',
             s3_secret_key 'lakehouse-test-password');
-- the worker's queries use a fixed search_path and never meet this operator
CREATE OR REPLACE FUNCTION public.pub_scope_trap(oid, integer) RETURNS boolean LANGUAGE plpgsql AS
    'BEGIN RAISE EXCEPTION ''an internal query used the session''''s search_path''; END';
CREATE OPERATOR public.= (FUNCTION = public.pub_scope_trap, LEFTARG = oid, RIGHTARG = integer);
-- the ONLY difference between the two tables is the opt-in
CREATE TABLE pub_scope_in (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_scope_out (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('pub_scope_in'::regclass, '$REMTBL_IN', 'pubscope_srv');
SELECT lakehouse.attach_table('pub_scope_out'::regclass, '$REMTBL_OUT', 'pubscope_srv');
-- no option at all: this one opts in later, through its row
CREATE TABLE pub_scope_row (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('pub_scope_row'::regclass, '$REMTBL_ROW', 'pubscope_srv');
EOF
SCOPE=$(psql_val "SELECT lakehouse.table_auto_publish('pub_scope_in'::regclass)::text || '/' ||
    lakehouse.table_auto_publish('pub_scope_out'::regclass)::text")
[ "$SCOPE" = "true/false" ] || { echo "FAIL: scope predicate read $SCOPE, expected true/false"; exit 1; }
echo "scope predicate: in=true out=false OK"

# --- stage: the never-published table FIRST, so the precondition is race-free
psql_run -q <<EOF
INSERT INTO pub_scope_out VALUES (3, 'out-one');
INSERT INTO pub_scope_row VALUES (5, 'row-one');
-- dump-restored orphan: a delta row for a relid with no relation here
INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count)
SELECT $ORPHAN_RELID::oid, payload, row_count
  FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_scope_out'::regclass LIMIT 1;
-- (the worker may publish scope_in the moment its INSERT commits, so its
-- "unpublished" state is never a precondition — only scope_out's is)
INSERT INTO pub_scope_in VALUES (1, 'in-one'), (2, 'in-two');
EOF
psql_run -q -c "SELECT lakehouse.start_publisher()" >/dev/null
UNPUB=$(psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'pub_scope_out'::regclass AND NOT published")
[ "$UNPUB" = "1" ] || { echo "FAIL: expected scope_out to hold 1 unpublished segment, got $UNPUB"; exit 1; }
SEGS=$(psql_val "SELECT count(*) FROM lh_test.segments WHERE relid = 'pub_scope_in'::regclass")
[ "$SEGS" = "1" ] || { echo "FAIL: expected 1 segment in scope_in, got $SEGS"; exit 1; }
echo "staged: scope_out 1 unpublished segment, scope_in 1 segment, + 1 orphan row OK"

# --- first cycle: scope_in flips WITH a catalog-accepted snapshot id ----------
wait_until "$SCOPE_WAIT" "SELECT count(*) = 1 AND bool_and(published AND published_snapshot_id IS NOT NULL)
    FROM lh_test.segments WHERE relid = 'pub_scope_in'::regclass" \
    "worker did not publish the opted-in table"
echo "worker published the opted-in table OK (ledger flipped with snapshot id)"

# --- positive second-cycle control: another segment must flip too ------------
psql_run -q -c "INSERT INTO pub_scope_in VALUES (4, 'in-three')"
wait_until "$SCOPE_WAIT" "SELECT count(*) = 2 AND bool_and(published AND published_snapshot_id IS NOT NULL)
    FROM lh_test.segments WHERE relid = 'pub_scope_in'::regclass" \
    "worker did not run a second discovery+publish cycle"
echo "second cycle proven: a later segment in scope_in was published too OK"
# the worker is alive and registered, not merely "was alive once"
[ "$(psql_val "SELECT count(*) >= 1 FROM pg_stat_activity WHERE backend_type = 'lakehouse publisher'")" = "t" ] \
    || { echo "FAIL: no lakehouse publisher backend after two cycles"; exit 1; }

# --- negatives, now non-vacuous: >= 2 full cycles passed since scope_out staged
OUT_STATE=$(psql_val "SELECT published::text || '/' || (published_snapshot_id IS NOT NULL)::text
    FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_scope_out'::regclass")
[ "$OUT_STATE" = "false/false" ] || { echo "FAIL: the unset table was touched by the worker (state $OUT_STATE)"; exit 1; }
ORPHAN_STATE=$(psql_val "SELECT published::text FROM lakehouse.lakehouse_delta_segments WHERE relid = $ORPHAN_RELID::oid")
[ "$ORPHAN_STATE" = "false" ] || { echo "FAIL: orphan relid row was touched (state $ORPHAN_STATE)"; exit 1; }
if [ -n "$SERVER_LOG" ] && tail -n +$((SERVER_LOG_MARK + 1)) "$SERVER_LOG" | grep -qE "publish of $ORPHAN_RELID failed"; then
    echo "FAIL: the worker attempted the orphan relid (see $SERVER_LOG after line $SERVER_LOG_MARK)"; exit 1
fi
echo "worker left the unset table and the orphan row alone OK"

# --- a table that opts in through its row (extension 0.11) --------------------
ROW_STATE=$(psql_val "SELECT published::text FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_scope_row'::regclass")
[ "$ROW_STATE" = "false" ] || { echo "FAIL: the table without a setting was published (state $ROW_STATE)"; exit 1; }
psql_run -q -c "SELECT lakehouse.set_table_option('pub_scope_row', 'auto_publish', 'on')" >/dev/null
[ "$(psql_val "SELECT lakehouse.table_auto_publish('pub_scope_row'::regclass)")" = "t" ] \
    || { echo "FAIL: the row did not opt the table in"; exit 1; }
wait_until "$SCOPE_WAIT" "SELECT count(*) = 1 AND bool_and(published AND published_snapshot_id IS NOT NULL)
    FROM lh_test.segments WHERE relid = 'pub_scope_row'::regclass" \
    "worker did not publish the table that opted in through its row"
ROW_REMOTE=$(rest snapshots "$REMTBL_ROW")
[ "$(echo "$ROW_REMOTE" | head -1)" = "1" ] && [ "$(echo "$ROW_REMOTE" | sed -n 2p)" = "append 1" ] \
    || { echo "FAIL: the table opted in through its row shows: $(echo "$ROW_REMOTE" | tr '\n' ' ')"; exit 1; }
# and out again: a later segment stays
psql_run -q -c "SELECT lakehouse.set_table_option('pub_scope_row', 'auto_publish', 'off')" >/dev/null
psql_run -q -c "INSERT INTO pub_scope_row VALUES (6, 'row-two')"
psql_run -q -c "INSERT INTO pub_scope_in VALUES (7, 'in-four')"
wait_until "$SCOPE_WAIT" "SELECT count(*) = 3 AND bool_and(published)
    FROM lh_test.segments WHERE relid = 'pub_scope_in'::regclass" \
    "worker did not run a cycle after the table opted out"
[ "$(psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_scope_row'::regclass AND NOT published")" = "1" ] \
    || { echo "FAIL: the worker published a table that had opted out through its row"; exit 1; }
echo "a table opts in and out through its row: published once, then left alone OK"

# --- remote verdict via the REST catalog ------------------------------------
IN_REMOTE=$(rest snapshots "$REMTBL_IN")
[ "$(echo "$IN_REMOTE" | head -1)" = "3" ] || { echo "FAIL: opted-in remote table has $(echo "$IN_REMOTE" | head -1) snapshots, expected 3"; exit 1; }
[ "$(echo "$IN_REMOTE" | sed -n 2p)" = "append 2" ] || { echo "FAIL: first remote snapshot is not a 2-record append: $(echo "$IN_REMOTE" | sed -n 2p)"; exit 1; }
[ "$(echo "$IN_REMOTE" | sed -n 3p)" = "append 1" ] || { echo "FAIL: second remote snapshot is not a 1-record append: $(echo "$IN_REMOTE" | sed -n 3p)"; exit 1; }
[ "$(rest snapshots "$REMTBL_OUT" | head -1)" = "0" ] || { echo "FAIL: unset remote table has snapshots, expected 0"; exit 1; }
echo "remote: opted-in 3 appends (2 + 1 + 1 records), unset 0 snapshots OK"

# --- manual publish_staged still drains the unset table -------------------
PUB=$(psql_val "SELECT lakehouse.publish_staged('pub_scope_out'::regclass)")
[ "$PUB" = "1" ] || { echo "FAIL: manual publish_staged reported $PUB segments, expected 1"; exit 1; }
OUT_REMOTE=$(rest snapshots "$REMTBL_OUT")
[ "$(echo "$OUT_REMOTE" | head -1)" = "1" ] && [ "$(echo "$OUT_REMOTE" | sed -n 2p)" = "append 1" ] \
    || { echo "FAIL: after manual publish the unset table shows: $(echo "$OUT_REMOTE" | tr '\n' ' ')"; exit 1; }
echo "manual publish_staged drains the unset table: 1 append of 1 record OK"

psql_run -q <<EOF
DROP TABLE pub_scope_in, pub_scope_out, pub_scope_row CASCADE;
DROP FUNCTION public.pub_scope_trap CASCADE;
-- nor does the question whether a worker runs use the session's search_path
CREATE OR REPLACE FUNCTION public.pub_scope_count(bigint) RETURNS bigint LANGUAGE plpgsql AS
    'BEGIN RAISE EXCEPTION ''an internal query used the session''''s search_path''; END';
CREATE AGGREGATE public.count(*) (SFUNC = public.pub_scope_count, STYPE = bigint, INITCOND = '0');
SET search_path = public, pg_catalog;
SELECT lakehouse.start_publisher();
RESET search_path;
DROP FUNCTION public.pub_scope_count CASCADE;
DROP SCHEMA lh_test CASCADE;
DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = $ORPHAN_RELID::oid;
EOF
rest drop "$REMTBL_IN"
rest drop "$REMTBL_OUT"
rest drop "$REMTBL_ROW"

echo "publisher-scope acceptance: ALL CHECKS PASSED"
