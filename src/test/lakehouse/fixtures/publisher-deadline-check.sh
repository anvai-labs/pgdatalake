#!/bin/sh
# Publication scheduler acceptance (module 04c): the worker takes a table
# only when it is DUE, and sleeps until the earliest deadline.
#
#   A. age rule and computed sleep: with publish_max_delay = 5 s and a fallback
#      scan of 30 s, a table that gets one row a second is published about
#      once per delay window, and its oldest unpublished segment never gets
#      much older than the delay (before the rule, the worker slept the whole
#      30 s and the age reached the length of the insert run);
#   A2. the sleep ends at the deadline, not one whole delay later: with the
#      delay at 10 s, a row staged just after a scan is published about 10 s
#      later (a worker that only slept the delay again would take about 20);
#      Between the insert and the publish the worker runs a few cycles, not
#      one a second: a table whose publish fails logs one line per cycle and
#      is the counter. A table that did not opt in holds an old segment all
#      along and must not make the worker poll;
#   A3. a row the worker has seen young is slept on to its deadline: the
#      worker does not scan again every second meanwhile;
#   D. a slow cycle: while the worker waits for a table whose publish lock
#      another session holds, a row is committed to a second table and passes
#      its deadline. When the lock is released the worker takes the second
#      table at its next cycle, one sleep floor later, not one whole delay
#      later;
#   B. size rule, and leaving the others to coalesce: with the delay at 60 s
#      and the scan at 2 s, a table whose unpublished payload passes
#      publish_target_bytes only as the sum of two segments is published
#      within a few scans, while a table of about a tenth of the target,
#      staged just before it, stays unpublished across those same scans
#      (before the rule, every scan drained both);
#   C. a manual lakehouse.publish_staged ignores the scheduler.
#
# Runs against the LIVE fixture stack (Lakekeeper + SeaweedFS). Python 3
# stdlib only. Requires a postgres with the lakehouse extension PRELOADED and
# the publisher ENABLED, on its own cluster. The settings go in
# postgresql.conf, NOT on the command line (a -c value outranks a reload):
#   printf '%s\n' "lakehouse.publish_max_lag = 30" \
#       "lakehouse.publish_max_delay = 5" >> "$PGDATA/postgresql.conf"
#   pg_ctl ... -l "$SERVER_LOG" -o "-c shared_preload_libraries=lakehouse \
#                    -c lakehouse.publisher_enabled=on \
#                    -c lakehouse.publish_database=$PGDATABASE"
# The fixture changes the settings with ALTER SYSTEM and resets them before it
# exits, pass or fail. Re-runnable: cleans up first.
set -eu

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-52018}
PGUSER=${PGUSER:-postgres}
PGDATABASE=${PGDATABASE:-postgres}
PSQL=${PSQL:-psql}
CAT_URI=${CAT_URI:-http://localhost:8181/catalog}
S3_URI=${S3_URI:-http://localhost:9000}
SERVER_LOG=${SERVER_LOG:?SERVER_LOG must name the postmaster log of this server}
# inserts of case A, one a second
RUN_SECONDS=${RUN_SECONDS:-14}
# slack over the delay for one publish (upload + catalog commit) and the
# one-second sleep floor
AGE_SLACK=${AGE_SLACK:-4}

NS=pubdeadline
REM_TRICKLE="$NS.trickle"
REM_BIG="$NS.big"
REM_SMALL="$NS.small"
REM_LATE="$NS.late"
# never created in the catalog: every publish of its table fails
REM_BROKEN="$NS.never_created"

# usage: rest create <ns.table> | drop <ns.table> | count <ns.table>
# count prints the number of snapshots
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
        "write": {"order": {"order-id": 0, "fields": []}}})
    assert status == 200, f"table create {name}: HTTP {status}"
elif verb == "drop":
    status, _ = call("DELETE", f"{base}/tables/{tbl}?purge=true")
    assert status in (204, 404), f"table drop {name}: HTTP {status}"
elif verb == "count":
    status, body = call("GET", f"{base}/tables/{tbl}")
    assert status == 200, f"load {name}: HTTP {status}"
    print(len((body.get("metadata") or {}).get("snapshots", [])))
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
set_conf() {
    psql_run -q -c "ALTER SYSTEM SET $1 = '$2'"
}
reload_conf() {
    psql_run -q -c "SELECT pg_reload_conf()" >/dev/null
}
reset_conf() {
    for g in publish_max_lag publish_max_delay publish_target_bytes; do
        psql_run -q -c "ALTER SYSTEM RESET lakehouse.$g" || true
    done
    psql_run -q -c "SELECT pg_reload_conf()" >/dev/null || true
}
trap reset_conf EXIT
unpublished() {
    psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments
        WHERE relid = '$1'::regclass AND NOT published"
}

echo "== publication scheduler: age rule, size rule, manual publish =="
psql_run -q -c "CREATE EXTENSION IF NOT EXISTS lakehouse"
reset_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "5s" ] && [ "$(psql_val "SHOW lakehouse.publish_max_lag")" = "30s" ] \
    || { echo "FAIL: the server must start with publish_max_delay=5 and publish_max_lag=30 in postgresql.conf"; exit 1; }
DELAY=5

for t in "$REM_TRICKLE" "$REM_BIG" "$REM_SMALL" "$REM_LATE"; do
    rest drop "$t" || true
    rest create "$t"
done
[ -f "$SERVER_LOG" ] || { echo "FAIL: no server log at the given path"; exit 1; }
# usage: failed_lines <log line to start after> <relid>
failed_lines() {
    tail -n +$(($1 + 1)) "$SERVER_LOG" | grep -c "publish of $2 failed" || true
}

psql_run -q <<EOF
DROP TABLE IF EXISTS pub_dl_trickle, pub_dl_big, pub_dl_small, pub_dl_late,
    pub_dl_broken, pub_dl_out CASCADE;
DROP FOREIGN DATA WRAPPER IF EXISTS pubdeadline_wrapper CASCADE;
CREATE FOREIGN DATA WRAPPER pubdeadline_wrapper
    HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER pubdeadline_srv FOREIGN DATA WRAPPER pubdeadline_wrapper
    OPTIONS (endpoint '$CAT_URI',
             warehouse 'smoke',
             s3_endpoint '$S3_URI');
CREATE USER MAPPING FOR CURRENT_USER SERVER pubdeadline_srv
    OPTIONS (s3_access_key 'lakehouse-test',
             s3_secret_key 'lakehouse-test-password');
CREATE TABLE pub_dl_trickle (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_dl_big (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_dl_small (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_trickle'::regclass, '$REM_TRICKLE', 'pubdeadline_srv');
SELECT lakehouse.attach_table('pub_dl_big'::regclass, '$REM_BIG', 'pubdeadline_srv');
SELECT lakehouse.attach_table('pub_dl_small'::regclass, '$REM_SMALL', 'pubdeadline_srv');
CREATE TABLE pub_dl_late (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_late'::regclass, '$REM_LATE', 'pubdeadline_srv');
CREATE TABLE pub_dl_broken (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_broken'::regclass, '$REM_BROKEN', 'pubdeadline_srv');
-- did not opt in: the worker never takes it, and its old segment must not
-- count toward the next deadline
CREATE TABLE pub_dl_out (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('pub_dl_out'::regclass, '$NS.never_created_either', 'pubdeadline_srv');
INSERT INTO pub_dl_broken VALUES (1, 'no-remote-table');
INSERT INTO pub_dl_out VALUES (1, 'not-opted-in');
EOF
BROKEN_RELID=$(psql_val "SELECT 'pub_dl_broken'::regclass::oid")
psql_run -q -c "SELECT lakehouse.start_publisher()" >/dev/null
deadline=$(( $(date +%s) + 20 ))
while [ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event = 'Extension'")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no sleeping lakehouse publisher"; exit 1; }
    sleep 1
done

# --- A. one row a second: published about once per delay window ---------------
MAX_AGE=0
i=0
LOOP_START=$(date +%s)
while [ "$i" -lt "$RUN_SECONDS" ]; do
    i=$((i + 1))
    psql_run -q -c "INSERT INTO pub_dl_trickle VALUES ($i, 'row-$i')"
    AGE=$(psql_val "SELECT coalesce(ceil(extract(epoch FROM clock_timestamp() - min(staged_at))), 0)::int
        FROM lakehouse.lakehouse_delta_segments
        WHERE relid = 'pub_dl_trickle'::regclass AND NOT published")
    [ "$AGE" -gt "$MAX_AGE" ] && MAX_AGE=$AGE
    sleep 1
done
LOOP_SECONDS=$(( $(date +%s) - LOOP_START ))
deadline=$(( $(date +%s) + DELAY + AGE_SLACK + 5 ))
while [ "$(unpublished pub_dl_trickle)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the last rows were not published within the delay"; exit 1; }
    sleep 1
done
[ "$MAX_AGE" -le $((DELAY + AGE_SLACK)) ] \
    || { echo "FAIL: an unpublished segment reached ${MAX_AGE}s with publish_max_delay=${DELAY}s"; exit 1; }
SNAPS=$(rest count "$REM_TRICKLE")
# one publish per delay window of the loop as it really ran, plus the first
# and the last
[ "$SNAPS" -ge 2 ] && [ "$SNAPS" -le $((LOOP_SECONDS / DELAY + 2)) ] \
    || { echo "FAIL: $RUN_SECONDS inserts over ${LOOP_SECONDS}s gave $SNAPS snapshots at a ${DELAY}s delay"; exit 1; }
[ "$(psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_dl_trickle'::regclass")" = "$RUN_SECONDS" ] \
    || { echo "FAIL: the trickle table does not hold $RUN_SECONDS segments"; exit 1; }
echo "age rule: $RUN_SECONDS segments over ${LOOP_SECONDS}s in $SNAPS snapshots, oldest unpublished age at most ${MAX_AGE}s (limit $((DELAY + AGE_SLACK))s) OK"

# --- A2. the worker wakes at the deadline of a table it left --------------------
set_conf lakehouse.publish_max_delay 10
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "10s" ] \
    || { echo "FAIL: the reload did not set publish_max_delay to 10s"; exit 1; }
# the reload woke the worker: it scanned, found nothing and sleeps 10 s
sleep 1
MARK=$(wc -l < "$SERVER_LOG")
psql_run -q -c "INSERT INTO pub_dl_trickle VALUES (1000, 'one-late-row')"
STAGED=$(date +%s)
deadline=$((STAGED + 30))
while [ "$(unpublished pub_dl_trickle)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the late row was not published within 30s"; exit 1; }
    sleep 1
done
WAITED=$(( $(date +%s) - STAGED ))
[ "$WAITED" -ge 8 ] || { echo "FAIL: the late row was published after ${WAITED}s, before its 10s delay"; exit 1; }
[ "$WAITED" -le 15 ] || { echo "FAIL: the late row waited ${WAITED}s with publish_max_delay=10s"; exit 1; }
# the failing table is due at every cycle: its log lines count the cycles
CYCLES=$(failed_lines "$MARK" "$BROKEN_RELID")
[ "$CYCLES" -ge 1 ] && [ "$CYCLES" -le 4 ] \
    || { echo "FAIL: the worker ran $CYCLES cycles while one row waited ${WAITED}s for its deadline"; exit 1; }
[ "$(unpublished pub_dl_out)" = "1" ] \
    || { echo "FAIL: the table that did not opt in was published"; exit 1; }
echo "deadline: a row staged during the sleep was published after ${WAITED}s at a 10s delay, in $CYCLES cycles OK"

# --- A3. the sleep runs to the deadline, with no scan in between ---------------
# A reload right after the insert makes the worker scan while the row is new:
# it must then sleep the row's whole 10 s, not look again every second.
MARK=$(wc -l < "$SERVER_LOG")
psql_run -q -c "INSERT INTO pub_dl_trickle VALUES (1001, 'seen-young')"
STAGED=$(date +%s)
reload_conf
deadline=$((STAGED + 30))
while [ "$(unpublished pub_dl_trickle)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the row seen young was not published within 30s"; exit 1; }
    sleep 1
done
WAITED=$(( $(date +%s) - STAGED ))
CYCLES=$(failed_lines "$MARK" "$BROKEN_RELID")
[ "$WAITED" -ge 8 ] && [ "$WAITED" -le 15 ] \
    || { echo "FAIL: the row seen young waited ${WAITED}s with publish_max_delay=10s"; exit 1; }
[ "$CYCLES" -ge 2 ] && [ "$CYCLES" -le 4 ] \
    || { echo "FAIL: the worker ran $CYCLES cycles between seeing a new row and its 10s deadline"; exit 1; }
echo "sleep to the deadline: a row the worker saw young was published after ${WAITED}s, in $CYCLES cycles OK"

# --- D. a segment committed during a slow cycle ---------------------------------
set_conf lakehouse.publish_max_delay 5
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "5s" ] \
    || { echo "FAIL: the reload did not set publish_max_delay back to 5s"; exit 1; }
sleep 2
# another session holds the trickle table's publish lock for HOLD seconds
HOLD=14
psql_run -q -c "SELECT pg_advisory_lock('pub_dl_trickle'::regclass::oid::bigint)" -c "SELECT pg_sleep($HOLD)" >/dev/null &
HOLDER=$!
deadline=$(( $(date +%s) + 10 ))
while [ "$(psql_val "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
        AND objid = 'pub_dl_trickle'::regclass::oid")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the lock holder did not start"; exit 1; }
    sleep 1
done
psql_run -q -c "INSERT INTO pub_dl_trickle VALUES (2000, 'behind-the-lock')"
# the worker takes the trickle table at its 5 s deadline and waits on the lock
sleep 8
psql_run -q -c "INSERT INTO pub_dl_late VALUES (1, 'committed-during-the-cycle')"
sleep 4
[ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event_type = 'Lock'")" = "1" ] \
    || { echo "FAIL: the worker is not waiting on the held publish lock"; exit 1; }
[ "$(unpublished pub_dl_late)" = "1" ] \
    || { echo "FAIL: the late table was published while the worker waited on the lock"; exit 1; }
wait "$HOLDER"
RELEASED=$(date +%s)
deadline=$((RELEASED + 20))
while [ "$(unpublished pub_dl_late)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the late table was not published within 20s of the release"; exit 1; }
    sleep 0.25
done
AFTER=$(( $(date +%s) - RELEASED ))
# one sleep floor and two publishes; a worker that slept the delay again
# needs 5 s and more
[ "$AFTER" -le 3 ] \
    || { echo "FAIL: the table that passed its deadline during a slow cycle waited ${AFTER}s after it"; exit 1; }
[ "$(unpublished pub_dl_trickle)" = "0" ] \
    || { echo "FAIL: the row behind the lock was not published"; exit 1; }
echo "slow cycle: a table that passed its deadline during a ${HOLD}s cycle was published ${AFTER}s after it OK"

# --- B. size rule; the small table is left to coalesce -------------------------
set_conf lakehouse.publish_max_delay 60
set_conf lakehouse.publish_max_lag 2
set_conf lakehouse.publish_target_bytes 1MB
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "1min" ] && [ "$(psql_val "SHOW lakehouse.publish_target_bytes")" = "1MB" ] \
    || { echo "FAIL: the reload did not change the scheduler settings"; exit 1; }
# let the worker take the reload and settle into its 2 s scan
sleep 3
# about a tenth of the target: far above the target read in the wrong unit
psql_run -q -c "INSERT INTO pub_dl_small SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 400) g"
# two segments, each under the target, that pass it only together
psql_run -q -c "INSERT INTO pub_dl_big SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 3000) g" \
    -c "INSERT INTO pub_dl_big SELECT g, repeat(md5(g::text), 8) FROM generate_series(3001, 6000) g"
BIG_BYTES=$(psql_val "SELECT sum(octet_length(payload)) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_dl_big'::regclass")
BIG_LARGEST=$(psql_val "SELECT max(octet_length(payload)) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_dl_big'::regclass")
SMALL_BYTES=$(psql_val "SELECT sum(octet_length(payload)) FROM lakehouse.lakehouse_delta_segments WHERE relid = 'pub_dl_small'::regclass")
[ "$BIG_BYTES" -ge 1048576 ] && [ "$BIG_LARGEST" -lt 1048576 ] \
    && [ "$SMALL_BYTES" -lt 1048576 ] && [ "$SMALL_BYTES" -ge 65536 ] \
    || { echo "FAIL: payload sizes do not straddle the 1 MiB target (sum $BIG_BYTES, largest $BIG_LARGEST, small $SMALL_BYTES)"; exit 1; }
deadline=$(( $(date +%s) + 12 ))
while [ "$(unpublished pub_dl_big)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the table over the size target was not published within 12s"; exit 1; }
    sleep 1
done
[ "$(rest count "$REM_BIG")" = "1" ] || { echo "FAIL: the big table does not have exactly one snapshot"; exit 1; }
# three more scans: the small table is under both rules and must stay
sleep 7
[ "$(unpublished pub_dl_small)" = "1" ] && [ "$(rest count "$REM_SMALL")" = "0" ] \
    || { echo "FAIL: the small table was published before either rule held"; exit 1; }
echo "size rule: $BIG_BYTES bytes in two segments (largest $BIG_LARGEST) published at once; $SMALL_BYTES bytes left to coalesce OK"

# --- C. a manual publish ignores the scheduler ---------------------------------
[ "$(psql_val "SELECT lakehouse.publish_staged('pub_dl_small'::regclass)")" = "1" ] \
    || { echo "FAIL: manual publish_staged did not publish the waiting segment"; exit 1; }
[ "$(rest count "$REM_SMALL")" = "1" ] || { echo "FAIL: the small table has no snapshot after the manual publish"; exit 1; }
echo "manual publish_staged drains a table that is not due OK"

reset_conf
psql_run -q -c "DROP TABLE pub_dl_trickle, pub_dl_big, pub_dl_small, pub_dl_late, pub_dl_broken, pub_dl_out CASCADE"
for t in "$REM_TRICKLE" "$REM_BIG" "$REM_SMALL" "$REM_LATE"; do
    rest drop "$t"
done

echo "publication scheduler acceptance: ALL CHECKS PASSED"
