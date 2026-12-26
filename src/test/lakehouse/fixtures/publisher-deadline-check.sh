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
#   D. slow cycles: another session holds a table's publish lock, so the
#      worker's cycle for it lasts as long as the fixture wants.
#      D1: a row committed to a second table during that cycle passes its
#      deadline; when the hold ends the worker takes it at its next cycle, one
#      sleep floor later, not one whole delay later.
#      D2: a table the slow cycle left young is still published at its own
#      deadline, because the cycle's time comes off the sleep to it;
#   B. size rule, and leaving the others to coalesce: with the delay at 60 s
#      and the scan at 2 s, a table whose unpublished payload passes
#      publish_target_bytes only as the sum of two segments is published
#      within a few scans, while a table of about a tenth of the target,
#      staged just before it, stays unpublished across those same scans
#      (before the rule, every scan drained both);
#   C. a manual lakehouse.publish_staged ignores the scheduler.
#   O. a library newer than the extension's SQL (0.5): on a fresh cluster the
#      fixture creates the extension at 0.5 first. The worker then publishes a
#      healthy table and retries a failing one at every cycle, with no record,
#      and takes up the record after ALTER EXTENSION UPDATE without a restart;
#   F. each table by its own policy, in one worker: with the instance at 60 s,
#      a table whose row says 5 s and one whose server says 5 s (both opted
#      in through their rows, extension 0.11) are
#      published at their deadline, a table that says 20 s waits for its own,
#      and a table with the age off stays, older than all of them, until its
#      rows reach its size. The scan interval is 30 s, so the worker finds the
#      5 s tables only because it scans as often as the shortest delay asks;
#   I. who drives the scan: a table with the age off and a table that opted
#      out by its option, both at a short delay, do not make the worker scan
#      more often;
#   G. the instance's delay bounds the scan while no table follows it: a table
#      created after a scan does, and its first row is published at its
#      deadline, where a worker bound by the tables it knows is 15 s late;
#   H. the worker and the status view ask a table for its policy without
#      opening it: a session that holds a table against readers delays
#      neither, and the worker keeps scanning at that table's delay meanwhile.
#      The lookup of a table's server reads lakehouse.managed_tables: a timeout
#      of a wait for that table ends the statement, and is not taken for
#      options that cannot be read;
#   E. the record of attempts, the backoff and the status view (0.6), the
#      one-second wait for a held state row, and a publish of nothing that
#      clears a failure count.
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

NS=${NS:-pubdeadline}
REM_TRICKLE="$NS.trickle"
REM_BIG="$NS.big"
REM_SMALL="$NS.small"
REM_LATE="$NS.late"
REM_QUICK="$NS.quick"
REM_SLOW="$NS.slow"
REM_SIZED="$NS.sized"
REM_VIASRV="$NS.via_server"
REM_FRESH="$NS.fresh"
# never created in the catalog: every publish of its table fails
REM_BROKEN="$NS.never_created"
# created late, in case E: its table fails until then
REM_FLAKY="$NS.flaky"
# never created: the table of case E's held state row
REM_HELD="$NS.held_never_created"
# application_name of the session that holds a state row in case E
ROWHOLDER_APP=pub_dl_rowholder
# application_name of the session that holds a table against readers in case H
TABLEHOLDER_APP=pub_dl_tableholder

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
    psql_run -q -c "ALTER SYSTEM RESET log_min_messages" || true
    psql_run -q -c "SELECT pg_reload_conf()" >/dev/null || true
}
HOLDER=
TABLEHOLDER=
cleanup() {
    psql_run -q -c "DROP SCHEMA IF EXISTS lh_test CASCADE" >/dev/null 2>&1 || true
    # End the table lock holder's session in the server too (case H)
    if [ -n "$TABLEHOLDER" ]; then
        psql_val "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE application_name = '$TABLEHOLDER_APP'" >/dev/null 2>&1 || true
        kill "$TABLEHOLDER" 2>/dev/null || true
    fi
    # End the holder's session in the server too: killing its client leaves
    # the backend asleep with the lock, and a rerun would wait behind it.
    if [ -n "$HOLDER" ]; then
        psql_val "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND granted
            AND objid = 'pub_dl_trickle'::regclass::oid" >/dev/null 2>&1 || true
        kill "$HOLDER" 2>/dev/null || true
    fi
    psql_val "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
        WHERE application_name = '$ROWHOLDER_APP'" >/dev/null 2>&1 || true
    reset_conf
}
trap cleanup EXIT
unpublished() {
    psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments
        WHERE relid = '$1'::regclass AND NOT published"
}

echo "== publication scheduler: age rule, size rule, manual publish =="
# case O needs the extension at 0.5 under this library: possible only where
# the fixture creates it, as on CI's fresh cluster
OLD_SQL=0
if [ -z "$(psql_val "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")" ]; then
    psql_run -q -c "CREATE EXTENSION lakehouse VERSION '0.5'"
    OLD_SQL=1
fi
reset_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "5s" ] && [ "$(psql_val "SHOW lakehouse.publish_max_lag")" = "30s" ] \
    || { echo "FAIL: the server must start with publish_max_delay=5 and publish_max_lag=30 in postgresql.conf"; exit 1; }
DELAY=5
# the worker logs one DEBUG1 line per cycle: the cycle counts below read it
set_conf log_min_messages debug1
reload_conf

for t in "$REM_TRICKLE" "$REM_BIG" "$REM_SMALL" "$REM_LATE"; do
    rest drop "$t" || true
    rest create "$t"
done
rest drop "$REM_FLAKY" || true
[ -f "$SERVER_LOG" ] || { echo "FAIL: no server log at the given path"; exit 1; }
# usage: failed_lines <log line to start after> <relid>
failed_lines() {
    tail -n +$(($1 + 1)) "$SERVER_LOG" | grep -c "publish of $2 failed" || true
}
# usage: cycle_lines <log line to start after>
cycle_lines() {
    tail -n +$(($1 + 1)) "$SERVER_LOG" | grep -c "lakehouse publisher: cycle with" || true
}

psql_run -q <<EOF
DROP TABLE IF EXISTS pub_dl_quick, pub_dl_slow, pub_dl_sized, pub_dl_viasrv,
    pub_dl_fresh;
DROP TABLE IF EXISTS pub_dl_trickle, pub_dl_big, pub_dl_small, pub_dl_late,
    pub_dl_broken, pub_dl_out, pub_dl_flaky, pub_dl_held CASCADE;
DO \$\$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pub_dl_reader') THEN
        DROP OWNED BY pub_dl_reader;
        DROP ROLE pub_dl_reader;
    END IF;
END \$\$;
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

# --- O. library newer than the extension's SQL ----------------------------------
if [ "$OLD_SQL" = "1" ]; then
    psql_run -q -c "INSERT INTO pub_dl_late VALUES (0, 'published-at-0.5')"
    deadline=$(( $(date +%s) + 40 ))
    while [ "$(grep -c "publish of $BROKEN_RELID failed, retrying next cycle" "$SERVER_LOG" || true)" -lt 2 ] \
            || [ "$(unpublished pub_dl_late)" != "0" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: at extension 0.5 the worker did not publish the healthy table and retry the failing one twice within 40s"; exit 1; }
        sleep 1
    done
    [ "$(grep -c "retrying after its backoff\|could not record" "$SERVER_LOG" || true)" = "0" ] \
        || { echo "FAIL: at extension 0.5 the worker tried to keep a record"; exit 1; }
    psql_run -q -c "ALTER EXTENSION lakehouse UPDATE"
    [ "$(psql_val "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")" = "0.12" ] \
        || { echo "FAIL: the extension did not update to 0.12"; exit 1; }
    deadline=$(( $(date +%s) + 20 ))
    while [ "$(psql_val "SELECT count(*) FROM lakehouse.publisher_state
            WHERE relid = $BROKEN_RELID AND consecutive_failures > 0")" = "0" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the running worker kept no record within 20s of the update to 0.6"; exit 1; }
        sleep 1
    done
    echo "extension 0.5 under this library: publishes, retries each cycle, no record; record starts after the update OK"
else
    # a run that failed inside this case left the extension at 0.5
    psql_run -q -c "ALTER EXTENSION lakehouse UPDATE"
    echo "extension 0.5 under this library: SKIPPED (the extension existed before this run)"
fi

psql_run -q -f "$(dirname "$0")/published-segments.sql"   # lh_test.segments: the ledger with what a publish deleted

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
[ "$(psql_val "SELECT count(*) FROM lh_test.segments WHERE relid = 'pub_dl_trickle'::regclass")" = "$RUN_SECONDS" ] \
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
CYCLES=$(cycle_lines "$MARK")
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
CYCLES=$(cycle_lines "$MARK")
[ "$WAITED" -ge 8 ] && [ "$WAITED" -le 15 ] \
    || { echo "FAIL: the row seen young waited ${WAITED}s with publish_max_delay=10s"; exit 1; }
[ "$CYCLES" -ge 2 ] && [ "$CYCLES" -le 4 ] \
    || { echo "FAIL: the worker ran $CYCLES cycles between seeing a new row and its 10s deadline"; exit 1; }
echo "sleep to the deadline: a row the worker saw young was published after ${WAITED}s, in $CYCLES cycles OK"

# --- D. slow cycles ----------------------------------------------------------------
# Another session holds a table's publish lock, so the worker's cycle for that
# table lasts until this fixture ends the hold. Every step waits for an event,
# and the waits are measured on the server's clock.
# usage: hold_lock <table>: returns once the lock is held
hold_lock() {
    psql_run -q -c "SELECT pg_advisory_lock('$1'::regclass::oid::bigint)" -c "SELECT pg_sleep(300)" >/dev/null 2>&1 &
    HOLDER=$!
    deadline=$(( $(date +%s) + 30 ))
    while [ "$(psql_val "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted
            AND objid = '$1'::regclass::oid")" = "0" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the lock holder did not start"; exit 1; }
        sleep 1
    done
}
# usage: release_lock <table>: ends the holder's session
release_lock() {
    psql_val "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND granted
        AND objid = '$1'::regclass::oid" >/dev/null
    wait "$HOLDER" 2>/dev/null || true
    HOLDER=
}
worker_waits_on_lock() {
    deadline=$(( $(date +%s) + 40 ))
    while [ "$(psql_val "SELECT count(*) FROM pg_stat_activity
            WHERE backend_type = 'lakehouse publisher' AND wait_event_type = 'Lock'")" = "0" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the worker did not reach the held publish lock"; exit 1; }
        sleep 1
    done
}
# usage: age_reaches <table> <seconds>: the oldest unpublished segment is that old
age_reaches() {
    deadline=$(( $(date +%s) + 40 ))
    while [ "$(psql_val "SELECT coalesce(bool_or(clock_timestamp() - staged_at >= interval '$2 seconds'), false)
            FROM lakehouse.lakehouse_delta_segments WHERE relid = '$1'::regclass AND NOT published")" != "t" ]; do
        [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: $1 has no unpublished segment $2 s old"; exit 1; }
        sleep 1
    done
}
now_epoch() {
    psql_val "SELECT extract(epoch FROM clock_timestamp())"
}
# usage: within <epoch> <seconds>: the server's clock is within that of the epoch
within() {
    psql_val "SELECT extract(epoch FROM clock_timestamp()) - $1 <= $2"
}
elapsed() {
    psql_val "SELECT round((extract(epoch FROM clock_timestamp()) - $1)::numeric, 1)"
}

# D1. a segment committed during the cycle is past its deadline when the cycle
# ends: the next cycle starts one sleep floor later, not one delay later.
# The delay stays at 10 s, so a worker that slept the delay again is 10 s
# late and a loaded machine has room.
hold_lock pub_dl_trickle
psql_run -q -c "INSERT INTO pub_dl_trickle VALUES (2000, 'behind-the-lock')"
worker_waits_on_lock
psql_run -q -c "INSERT INTO pub_dl_late VALUES (1, 'committed-during-the-cycle')"
age_reaches pub_dl_late 11
[ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event_type = 'Lock'")" = "1" ] \
    && [ "$(unpublished pub_dl_late)" = "1" ] \
    || { echo "FAIL: the late table was taken while the worker waited on the lock"; exit 1; }
RELEASED=$(now_epoch)
release_lock pub_dl_trickle
deadline=$(( $(date +%s) + 20 ))
while [ "$(unpublished pub_dl_late)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the late table was not published within 20s of the release"; exit 1; }
    sleep 1
done
# one sleep floor, two publishes and one poll; a worker that slept the delay
# again needs 10 s and more
[ "$(within "$RELEASED" 6)" = "t" ] \
    || { echo "FAIL: the table that passed its deadline during a slow cycle waited $(elapsed "$RELEASED")s after it"; exit 1; }
AFTER=$(elapsed "$RELEASED")
[ "$(unpublished pub_dl_trickle)" = "0" ] \
    || { echo "FAIL: the row behind the lock was not published"; exit 1; }
echo "slow cycle: a table that passed its deadline during the cycle was published within ${AFTER}s of its end OK"

# D2. a table the slow cycle LEFT keeps its deadline: the cycle's time comes
# off the sleep to it. The young table is staged 10 s after the locked one,
# so the scan that takes the locked one leaves it with about 10 s to go; the
# hold ends about 9 s into the cycle. A worker that slept on without the
# cycle's time would be about 9 s late.
set_conf lakehouse.publish_max_delay 20
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "20s" ] \
    || { echo "FAIL: the reload did not set publish_max_delay to 20s"; exit 1; }
sleep 2
hold_lock pub_dl_trickle
psql_run -q -c "INSERT INTO pub_dl_trickle VALUES (3000, 'behind-the-lock-again')"
age_reaches pub_dl_trickle 10
psql_run -q -c "INSERT INTO pub_dl_late VALUES (2, 'left-young-by-the-slow-cycle')"
YOUNG=$(psql_val "SELECT extract(epoch FROM max(staged_at)) FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'pub_dl_late'::regclass AND NOT published")
worker_waits_on_lock
[ "$(within "$YOUNG" 13)" = "t" ] \
    || { echo "FAIL: the worker reached the lock too late for this case ($(elapsed "$YOUNG")s after the young row)"; exit 1; }
age_reaches pub_dl_late 19
[ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event_type = 'Lock'")" = "1" ] \
    && [ "$(unpublished pub_dl_late)" = "1" ] \
    || { echo "FAIL: the slow cycle ended, or the young table was published, before the hold ended"; exit 1; }
release_lock pub_dl_trickle
deadline=$(( $(date +%s) + 25 ))
while [ "$(unpublished pub_dl_late)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the young table was not published within 25s of the release"; exit 1; }
    sleep 1
done
# its deadline is 20 s; a worker that slept on without the cycle's time needs
# about 29 s
[ "$(within "$YOUNG" 26)" = "t" ] \
    || { echo "FAIL: a table the slow cycle left was published $(elapsed "$YOUNG")s after staging at a 20s delay"; exit 1; }
echo "slow cycle: a table it left was published $(elapsed "$YOUNG")s after staging at a 20s delay OK"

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

# --- E. the record of attempts, the backoff and the status view ------------------
set_conf lakehouse.publish_max_delay 5
set_conf lakehouse.publish_max_lag 30
psql_run -q -c "ALTER SYSTEM RESET lakehouse.publish_target_bytes"
reload_conf
# The table that failed since the start: every failure in the log is on its
# record, and the backoff kept them few. Without it the worker would have
# tried at every cycle of this run.
# (failures at extension 0.5, in case O, were not recorded and say "next cycle")
recorded_lines() {
    grep -c "publish of $1 failed, retrying after its backoff" "$SERVER_LOG" || true
}
B_LINES=$(recorded_lines "$BROKEN_RELID")
B_FAILS=$(psql_val "SELECT consecutive_failures FROM lakehouse.publication_status
    WHERE relation = 'pub_dl_broken'::regclass")
[ "$B_LINES" = "$(recorded_lines "$BROKEN_RELID")" ] || B_FAILS=$(psql_val "SELECT consecutive_failures
    FROM lakehouse.publication_status WHERE relation = 'pub_dl_broken'::regclass")
[ "$B_FAILS" = "$(recorded_lines "$BROKEN_RELID")" ] && [ "$B_FAILS" -ge 3 ] && [ "$B_FAILS" -le 9 ] \
    || { echo "FAIL: the table failing since the start has $B_FAILS failures on record, $(recorded_lines "$BROKEN_RELID") in the log (3 to 9 expected)"; exit 1; }

# A new failing table and a healthy one staged together. The failing one is
# retried 2, 4 and 8 seconds after its first three failures; the healthy one
# is published at its deadline meanwhile.
psql_run -q <<EOF
CREATE TABLE pub_dl_flaky (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_flaky'::regclass, '$REM_FLAKY', 'pubdeadline_srv');
EOF
GAPS=$(psql_run -tAq <<'EOF'
CREATE TEMP TABLE seen (n integer PRIMARY KEY, at timestamptz);
INSERT INTO pub_dl_flaky VALUES (1, 'fails-until-created');
INSERT INTO pub_dl_late VALUES (20, 'healthy-beside-it');
DO $$
DECLARE
    r record;
BEGIN
    FOR i IN 1..300 LOOP
        SELECT consecutive_failures AS n, last_attempt_at AS at INTO r
          FROM lakehouse.publication_status WHERE relation = 'pub_dl_flaky'::regclass;
        IF r.n > 0 THEN
            INSERT INTO seen VALUES (r.n, r.at) ON CONFLICT DO NOTHING;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM lakehouse.lakehouse_delta_segments
                        WHERE relid = 'pub_dl_late'::regclass AND NOT published) THEN
            INSERT INTO seen VALUES (0, clock_timestamp()) ON CONFLICT DO NOTHING;
        END IF;
        EXIT WHEN r.n >= 4;
        PERFORM pg_sleep(0.2);
    END LOOP;
END $$;
SELECT concat_ws(' ',
    (SELECT count(*) FROM seen WHERE n BETWEEN 1 AND 4),
    round(extract(epoch FROM (SELECT at FROM seen WHERE n = 2) - (SELECT at FROM seen WHERE n = 1))::numeric, 1),
    round(extract(epoch FROM (SELECT at FROM seen WHERE n = 3) - (SELECT at FROM seen WHERE n = 2))::numeric, 1),
    round(extract(epoch FROM (SELECT at FROM seen WHERE n = 4) - (SELECT at FROM seen WHERE n = 3))::numeric, 1),
    round(extract(epoch FROM (SELECT at FROM seen WHERE n = 0)
        - (SELECT max(staged_at) FROM lh_test.segments
            WHERE relid = 'pub_dl_late'::regclass))::numeric, 1));
EOF
)
set -- $GAPS
[ "$#" = "5" ] && [ "$1" = "4" ] \
    || { echo "FAIL: the failing table's four attempts and the healthy table's publish were not all seen ($GAPS)"; exit 1; }
[ "$(psql_val "SELECT $2 BETWEEN 2 AND 4.5 AND $3 BETWEEN 4 AND 7 AND $4 BETWEEN 8 AND 12")" = "t" ] \
    || { echo "FAIL: the retries came ${2}s, ${3}s and ${4}s apart (2, 4 and 8 expected)"; exit 1; }
[ "$(psql_val "SELECT $5 BETWEEN 4 AND 9")" = "t" ] \
    || { echo "FAIL: the healthy table beside a failing one was published ${5}s after staging at a 5s delay"; exit 1; }
echo "backoff: retries ${2}s, ${3}s and ${4}s apart; the healthy table beside it published after ${5}s OK"

# A cycle that runs inside a backoff must still wake when the backoff ends.
# After the fifth failure (a 32 s backoff) the delay is raised to 25 s: the
# reload makes the worker scan at once, inside the backoff, and its fallback
# sleep is then 25 s. The sixth attempt must come when the backoff ends, not
# two fallback sleeps after the reload (about 50 s).
deadline=$(( $(date +%s) + 40 ))
while [ "$(psql_val "SELECT consecutive_failures FROM lakehouse.publication_status
        WHERE relation = 'pub_dl_flaky'::regclass")" -lt 5 ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no fifth failure within 40s"; exit 1; }
    sleep 1
done
set_conf lakehouse.publish_max_delay 25
reload_conf
FIFTH=$(psql_val "SELECT last_attempt_at FROM lakehouse.publication_status
    WHERE relation = 'pub_dl_flaky'::regclass AND consecutive_failures = 5")
[ -n "$FIFTH" ] || { echo "FAIL: the failing table is not at its fifth failure after the reload"; exit 1; }
deadline=$(( $(date +%s) + 70 ))
while [ "$(psql_val "SELECT consecutive_failures FROM lakehouse.publication_status
        WHERE relation = 'pub_dl_flaky'::regclass")" -lt 6 ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no sixth attempt within 70s of the reload"; exit 1; }
    sleep 1
done
SIXTH_GAP=$(psql_val "SELECT round(extract(epoch FROM last_attempt_at - '$FIFTH'::timestamptz)::numeric, 1)
    FROM lakehouse.publication_status WHERE relation = 'pub_dl_flaky'::regclass")
[ "$(psql_val "SELECT $SIXTH_GAP BETWEEN 32 AND 40")" = "t" ] \
    || { echo "FAIL: the sixth attempt came ${SIXTH_GAP}s after the fifth (32s backoff, a scan inside it)"; exit 1; }
echo "backoff: a scan inside a 32s backoff still woke at its end (${SIXTH_GAP}s) OK"

[ "$(psql_val "SELECT auto_publish AND due AND pending_segments = 1 AND pending_rows = 1
        AND pending_bytes > 0 AND oldest_age > interval '10 seconds'
        AND consecutive_failures >= 4 AND last_error_sqlstate ~ '^[0-9A-Z]{5}\$'
        AND length(last_error) > 0 AND last_success_at IS NULL
        AND retry_after = last_attempt_at + make_interval(secs => least(2 ^ consecutive_failures, 300))
      FROM lakehouse.publication_status WHERE relation = 'pub_dl_flaky'::regclass")" = "t" ] \
    || { echo "FAIL: the status view does not show the failing table's pending work and last failure"; exit 1; }
# due says the rules hold; auto_publish says whether the worker acts on it
[ "$(psql_val "SELECT NOT auto_publish AND due AND pending_segments = 1 AND last_attempt_at IS NULL
        AND consecutive_failures = 0 AND retry_after IS NULL
      FROM lakehouse.publication_status WHERE relation = 'pub_dl_out'::regclass")" = "t" ] \
    || { echo "FAIL: the status view does not show the table that did not opt in"; exit 1; }
# rows are limited to the tables the caller may SELECT
# (a role reaches the view once it has USAGE on the schema, as for every
# object of the extension)
psql_run -q -c "CREATE ROLE pub_dl_reader" -c "GRANT USAGE ON SCHEMA lakehouse TO pub_dl_reader"
[ "$(psql_val "SET ROLE pub_dl_reader; SELECT count(*) FROM lakehouse.publication_status")" = "0" ] \
    || { echo "FAIL: a role with no privilege sees rows of the status view"; exit 1; }
psql_run -q -c "GRANT SELECT ON pub_dl_flaky TO pub_dl_reader"
[ "$(psql_val "SET ROLE pub_dl_reader; SELECT string_agg(relation::text, ',') FROM lakehouse.publication_status")" = "pub_dl_flaky" ] \
    || { echo "FAIL: a role with SELECT on one table does not see exactly its row"; exit 1; }
echo "status view: pending work, last failure and retry time; rows by SELECT privilege OK"

# a manual publish ignores the backoff and, on success, ends it
rest create "$REM_FLAKY"
[ "$(psql_val "SELECT retry_after > clock_timestamp() + interval '5 seconds'
      FROM lakehouse.publication_status WHERE relation = 'pub_dl_flaky'::regclass")" = "t" ] \
    || { echo "FAIL: the failing table is not in a backoff before the manual publish"; exit 1; }
[ "$(psql_val "SELECT lakehouse.publish_staged('pub_dl_flaky'::regclass)")" = "1" ] \
    || { echo "FAIL: a manual publish of a table in backoff did not publish its segment"; exit 1; }
[ "$(psql_val "SELECT consecutive_failures = 0 AND last_error IS NULL AND last_error_sqlstate IS NULL
        AND retry_after IS NULL AND last_success_at IS NOT NULL AND pending_segments = 0 AND NOT due
      FROM lakehouse.publication_status WHERE relation = 'pub_dl_flaky'::regclass")" = "t" ] \
    || { echo "FAIL: a successful manual publish did not clear the failure record"; exit 1; }
FLAKY_RELID=$(psql_val "SELECT 'pub_dl_flaky'::regclass::oid")
psql_run -q -c "DROP TABLE pub_dl_flaky"
[ "$(psql_val "SELECT count(*) FROM lakehouse.publisher_state WHERE relid = $FLAKY_RELID")" = "0" ] \
    || { echo "FAIL: a dropped table kept its state row"; exit 1; }
psql_run -q -c "DROP OWNED BY pub_dl_reader" -c "DROP ROLE pub_dl_reader"
rest drop "$REM_FLAKY"
echo "manual publish ends a backoff; a dropped table loses its record OK"

# A state row held by another session: the worker waits one second for it,
# logs that it could not record, and goes on to the other tables.
set_conf lakehouse.publish_max_delay 5
reload_conf
psql_run -q <<EOF
CREATE TABLE pub_dl_held (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_held'::regclass, '$REM_HELD', 'pubdeadline_srv');
INSERT INTO pub_dl_held VALUES (1, 'its-state-row-gets-held');
EOF
HELD_RELID=$(psql_val "SELECT 'pub_dl_held'::regclass::oid")
deadline=$(( $(date +%s) + 30 ))
while [ "$(psql_val "SELECT count(*) FROM lakehouse.publisher_state WHERE relid = $HELD_RELID")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no first failure of the held table within 30s"; exit 1; }
    sleep 1
done
PGAPPNAME=$ROWHOLDER_APP "$PSQL" -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" -q \
    -c "BEGIN" \
    -c "SELECT 1 FROM lakehouse.publisher_state WHERE relid = $HELD_RELID FOR UPDATE" \
    -c "SELECT pg_sleep(300)" >/dev/null 2>&1 &
ROWHOLDER=$!
rowholder_asleep() {
    psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE application_name = '$ROWHOLDER_APP' AND wait_event = 'PgSleep'"
}
deadline=$(( $(date +%s) + 30 ))
while [ "$(rowholder_asleep)" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the state row holder did not start"; exit 1; }
    sleep 1
done
HELD_FAILS=$(psql_val "SELECT consecutive_failures FROM lakehouse.publisher_state WHERE relid = $HELD_RELID")
deadline=$(( $(date +%s) + 45 ))
while [ "$(grep -c "could not record the failed publish of $HELD_RELID" "$SERVER_LOG" || true)" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: with its state row held, the worker did not give up the record within 45s"; exit 1; }
    sleep 1
done
psql_run -q -c "INSERT INTO pub_dl_late VALUES (30, 'healthy-beside-a-held-row')"
deadline=$(( $(date +%s) + 12 ))
while [ "$(unpublished pub_dl_late)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: a held state row kept the worker from a healthy table for 12s"; exit 1; }
    sleep 1
done
[ "$(rowholder_asleep)" = "1" ] || { echo "FAIL: the state row holder ended before the check"; exit 1; }
[ "$(psql_val "SELECT consecutive_failures FROM lakehouse.publisher_state WHERE relid = $HELD_RELID")" = "$HELD_FAILS" ] \
    || { echo "FAIL: the held state row changed under its holder"; exit 1; }
psql_val "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
    WHERE application_name = '$ROWHOLDER_APP'" >/dev/null
wait "$ROWHOLDER" 2>/dev/null || true
echo "held state row: the worker went on without the record and published a healthy table OK"

# A publish that finds nothing clears a failure count, and writes no row for
# a table that has none.
psql_run -q -c "DELETE FROM lakehouse.lakehouse_delta_segments WHERE relid = $HELD_RELID"
# A cycle that found the table before the DELETE may publish nothing itself
# and clear the count. Let the worker go back to sleep, with nothing pending
# for this table, and then set the count the manual publish must clear.
deadline=$(( $(date +%s) + 30 ))
while [ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event = 'Extension'")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the worker did not go back to sleep within 30s"; exit 1; }
    sleep 1
done
psql_run -q -c "UPDATE lakehouse.publisher_state SET consecutive_failures = 3,
    last_error_sqlstate = 'XX000', last_error = 'set by the fixture' WHERE relid = $HELD_RELID"
[ "$(psql_val "SELECT consecutive_failures FROM lakehouse.publisher_state WHERE relid = $HELD_RELID")" = "3" ] \
    || { echo "FAIL: the held table has no failure count before the empty publish"; exit 1; }
[ "$(psql_val "SELECT lakehouse.publish_staged('pub_dl_held'::regclass)")" = "0" ] \
    || { echo "FAIL: a publish of nothing did not report 0"; exit 1; }
[ "$(psql_val "SELECT consecutive_failures = 0 AND last_error IS NULL AND last_success_at IS NOT NULL
      FROM lakehouse.publisher_state WHERE relid = $HELD_RELID")" = "t" ] \
    || { echo "FAIL: a publish of nothing did not clear the failure count"; exit 1; }
SMALL_RELID=$(psql_val "SELECT 'pub_dl_small'::regclass::oid")
psql_run -q -c "DELETE FROM lakehouse.publisher_state WHERE relid = $SMALL_RELID"
[ "$(psql_val "SELECT lakehouse.publish_staged('pub_dl_small'::regclass)")" = "0" ] \
    && [ "$(psql_val "SELECT count(*) FROM lakehouse.publisher_state WHERE relid = $SMALL_RELID")" = "0" ] \
    || { echo "FAIL: a publish of nothing wrote a state row for a table without one"; exit 1; }
psql_run -q -c "DROP TABLE pub_dl_held"
echo "a publish of nothing clears a failure count and writes no new row OK"

# --- F. each table by its own policy ---------------------------------------------
set_conf lakehouse.publish_max_delay 60
set_conf lakehouse.publish_max_lag 30
reload_conf
for t in "$REM_QUICK" "$REM_SLOW" "$REM_SIZED" "$REM_VIASRV"; do
    rest drop "$t" || true
    rest create "$t"
done
psql_run -q <<EOF
CREATE SERVER pubdeadline_srv2 FOREIGN DATA WRAPPER pubdeadline_wrapper
    OPTIONS (endpoint '$CAT_URI', warehouse 'smoke', s3_endpoint '$S3_URI',
             publish_max_delay '5s');
CREATE USER MAPPING FOR CURRENT_USER SERVER pubdeadline_srv2
    OPTIONS (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
-- These two opt in through their rows (lakehouse.set_table_option, extension
-- 0.11), below: no other table asks for a scan every 5 s, so they are
-- published in time only if the worker asks the tables that opted in that way.
CREATE TABLE pub_dl_quick (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged');
CREATE TABLE pub_dl_slow (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on', publish_max_delay = '20s');
CREATE TABLE pub_dl_viasrv (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged');
-- on the 5 s server too: the table's own option wins
CREATE TABLE pub_dl_sized (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on',
          publish_max_delay = 'off', publish_target_bytes = '1MB');
SELECT lakehouse.attach_table('pub_dl_quick'::regclass, '$REM_QUICK', 'pubdeadline_srv');
SELECT lakehouse.attach_table('pub_dl_slow'::regclass, '$REM_SLOW', 'pubdeadline_srv');
SELECT lakehouse.attach_table('pub_dl_viasrv'::regclass, '$REM_VIASRV', 'pubdeadline_srv2');
SELECT lakehouse.attach_table('pub_dl_sized'::regclass, '$REM_SIZED', 'pubdeadline_srv2');
SELECT lakehouse.set_table_option('pub_dl_quick', 'auto_publish', 'on');
SELECT lakehouse.set_table_option('pub_dl_quick', 'publish_max_delay', '5s');
SELECT lakehouse.set_table_option('pub_dl_viasrv', 'auto_publish', 'on');
EOF
# one scan after the tables exist: from then on the worker scans every 5 s
psql_run -q -c "SELECT pg_reload_conf()" > /dev/null
sleep 2
psql_run -q -c "INSERT INTO pub_dl_sized VALUES (1, 'waits-for-size')"
WAITS=$(psql_run -tAq <<'EOF'
CREATE TEMP TABLE done (name text PRIMARY KEY, at timestamptz);
INSERT INTO pub_dl_quick VALUES (1, 'x');
INSERT INTO pub_dl_viasrv VALUES (1, 'x');
INSERT INTO pub_dl_slow VALUES (1, 'x');
DO $$
BEGIN
    FOR i IN 1..200 LOOP
        INSERT INTO done SELECT t, clock_timestamp()
          FROM unnest(ARRAY['pub_dl_quick', 'pub_dl_viasrv', 'pub_dl_slow', 'pub_dl_sized']) t
         WHERE NOT EXISTS (SELECT 1 FROM lakehouse.lakehouse_delta_segments
                            WHERE relid = t::regclass AND NOT published)
        ON CONFLICT DO NOTHING;
        EXIT WHEN (SELECT count(*) FROM done) >= 3;
        PERFORM pg_sleep(0.2);
    END LOOP;
END $$;
SELECT string_agg(coalesce(round(extract(epoch FROM d.at - (SELECT min(staged_at) FROM lh_test.segments
                                                  WHERE relid = t::regclass)))::text, '-'), ' ' ORDER BY o)
  FROM unnest(ARRAY['pub_dl_quick', 'pub_dl_viasrv', 'pub_dl_slow', 'pub_dl_sized']) WITH ORDINALITY u(t, o)
  LEFT JOIN done d ON d.name = t;
EOF
)
set -- $WAITS
[ "$1" != "-" ] && [ "$1" -ge 5 ] && [ "$1" -le 12 ] \
    || { echo "FAIL: a table at 5s by its row was published after ${1}s (waits: $WAITS)"; exit 1; }
[ "$2" != "-" ] && [ "$2" -ge 5 ] && [ "$2" -le 12 ] \
    || { echo "FAIL: a table whose server says 5s was published after ${2}s (waits: $WAITS)"; exit 1; }
[ "$3" != "-" ] && [ "$3" -ge 20 ] && [ "$3" -le 27 ] \
    || { echo "FAIL: a table at 20s was published after ${3}s (waits: $WAITS)"; exit 1; }
[ "$4" = "-" ] || { echo "FAIL: a table with the age off was published by age, after ${4}s"; exit 1; }
[ "$(psql_val "SELECT concat_ws(' ', due, max_delay IS NULL, max_delay_source, target_bytes, oldest_age > '20 s')
      FROM lakehouse.publication_status WHERE relation = 'pub_dl_sized'::regclass")" = "f t table 1048576 t" ] \
    || { echo "FAIL: the status view does not show the waiting table and its policy"; exit 1; }
psql_run -q -c "INSERT INTO pub_dl_sized SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 6000) g"
deadline=$(( $(date +%s) + 14 ))
while [ "$(unpublished pub_dl_sized)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the table that waits for its size was not published within 14s of reaching it"; exit 1; }
    sleep 1
done
[ "$(rest count "$REM_SIZED")" = "1" ] || { echo "FAIL: the sized table does not have exactly one snapshot"; exit 1; }
psql_run -q -c "DROP TABLE pub_dl_quick, pub_dl_viasrv"
for t in "$REM_QUICK" "$REM_VIASRV"; do
    rest drop "$t"
done
echo "own policy: waits of 5s, server 5s and 20s tables were $1 $2 $3 s; a size-only table waited for its size OK"
# --- I. who drives the scan -------------------------------------------------------
# What opted in now says how long to wait: 20 s for one table, an hour for the
# others. The instance's delay is 60 s and the scan interval 30 s, so the
# worker scans every 20 s. A table with the age off waits for its size, and a
# table that opted out by its option says 5 s: neither is the worker's to
# publish, and neither may make it scan more often (every second, or every
# 5 s). The option must be there: the worker asks only tables that carry it.
psql_run -q <<EOF
DROP TABLE pub_dl_broken;
ALTER TABLE pub_dl_trickle SET (publish_max_delay = '1h');
ALTER TABLE pub_dl_big SET (publish_max_delay = '1h');
ALTER TABLE pub_dl_small SET (publish_max_delay = '1h');
ALTER TABLE pub_dl_late SET (publish_max_delay = '1h');
ALTER TABLE pub_dl_out SET (auto_publish = 'off', publish_max_delay = '5s');
INSERT INTO pub_dl_sized VALUES (2, 'waits-on-for-its-size');
EOF
# one scan with these tables in place, then a quiet 12 s
psql_run -q -c "SELECT pg_reload_conf()" >/dev/null
sleep 1
MARK=$(wc -l < "$SERVER_LOG")
sleep 12
CYCLES=$(cycle_lines "$MARK")
[ "$CYCLES" -le 1 ] \
    || { echo "FAIL: the worker ran $CYCLES cycles in 12s with nothing due sooner than 20s"; exit 1; }
[ "$(unpublished pub_dl_sized)" = "1" ] || { echo "FAIL: the table with the age off was published"; exit 1; }
[ "$(unpublished pub_dl_out)" = "1" ] || { echo "FAIL: the table that did not opt in was published"; exit 1; }
echo "scan bounds: $CYCLES cycles in 12s while a table with the age off and one that opted out waited OK"
# --- G. the instance's delay bounds the scan while no table follows it ----------
# Every table that opted in says how long to wait, and the scan interval is
# 30 s. A table created after a scan follows the instance, 5 s here, so the
# worker must look again within its delay to see the table's first row in
# time. A worker bound by the tables it knows alone sleeps 20 s, and publishes
# that row about 15 s late.
set_conf lakehouse.publish_max_delay 5
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "5s" ] \
    || { echo "FAIL: the reload did not set publish_max_delay to 5s"; exit 1; }
# the worker scanned at the reload; from then on it scans at least every 5 s
sleep 2
rest drop "$REM_FRESH" || true
rest create "$REM_FRESH"
psql_run -q <<EOF
CREATE TABLE pub_dl_fresh (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_dl_fresh'::regclass, '$REM_FRESH', 'pubdeadline_srv');
INSERT INTO pub_dl_fresh VALUES (1, 'first-row-of-a-new-table');
EOF
FRESH=$(psql_val "SELECT extract(epoch FROM min(staged_at)) FROM lakehouse.lakehouse_delta_segments
    WHERE relid = 'pub_dl_fresh'::regclass")
deadline=$(( $(date +%s) + 20 ))
while [ "$(unpublished pub_dl_fresh)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the first row of a table created after a scan was not published within 20s"; exit 1; }
    sleep 1
done
[ "$(within "$FRESH" 12)" = "t" ] \
    || { echo "FAIL: the first row of a table created after a scan waited $(elapsed "$FRESH")s at the instance's 5s"; exit 1; }
echo "instance delay: the first row of a table created after a scan was published $(elapsed "$FRESH")s after staging, at the instance's 5s OK"
# --- H. a table locked against readers --------------------------------------------
# The worker and the status view ask a table for its policy in the catalogs,
# never by opening it. A session holds this table against readers for 7 s and
# commits a row before it lets go: the view answers at once, the worker keeps
# scanning at the table's 5 s meanwhile, and the row is published at the next
# scan, not a whole scan interval later.
set_conf lakehouse.publish_max_delay 60
psql_run -q -c "ALTER TABLE pub_dl_fresh SET (publish_max_delay = '5s')"
reload_conf
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "1min" ] \
    || { echo "FAIL: the reload did not set publish_max_delay back to 60s"; exit 1; }
# one scan with these settings: from now on the worker scans every 5 s
sleep 2
PGAPPNAME=$TABLEHOLDER_APP "$PSQL" -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" -q \
    -c "BEGIN" \
    -c "LOCK TABLE pub_dl_fresh IN ACCESS EXCLUSIVE MODE" \
    -c "INSERT INTO pub_dl_fresh VALUES (2, 'committed-under-the-lock')" \
    -c "SELECT pg_sleep(7)" -c "COMMIT" >/dev/null 2>&1 &
TABLEHOLDER=$!
deadline=$(( $(date +%s) + 30 ))
while [ "$(psql_val "SELECT count(*) FROM pg_locks WHERE locktype = 'relation' AND granted
        AND relation = 'pub_dl_fresh'::regclass AND mode = 'AccessExclusiveLock'")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the table lock holder did not start"; exit 1; }
    sleep 0.2
done
MARK=$(wc -l < "$SERVER_LOG")
# the view, from another session, does not wait for the lock
VIEW=$(psql_run -tAq -c "SET lock_timeout = '5s'" -c "SELECT concat_ws(' ', due, max_delay, max_delay_source, pending_segments)
    FROM lakehouse.publication_status WHERE relation = 'pub_dl_fresh'::regclass") \
    || { echo "FAIL: the status view waited for a table that is locked against readers"; exit 1; }
[ "$VIEW" = "f 00:00:05 table 0" ] \
    || { echo "FAIL: the status view says '$VIEW' for the locked table (f 00:00:05 table 0 expected)"; exit 1; }
wait "$TABLEHOLDER" 2>/dev/null || true
TABLEHOLDER=
COMMITTED=$(now_epoch)
[ "$(cycle_lines "$MARK")" -ge 1 ] \
    || { echo "FAIL: the worker ran no scan while a table was locked against readers"; exit 1; }
deadline=$(( $(date +%s) + 20 ))
while [ "$(unpublished pub_dl_fresh)" != "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the row committed under the lock was not published within 20s"; exit 1; }
    sleep 1
done
[ "$(within "$COMMITTED" 12)" = "t" ] \
    || { echo "FAIL: the row committed under the lock waited $(elapsed "$COMMITTED")s, at a 5s delay"; exit 1; }
[ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event_type = 'Lock'")" = "0" ] \
    || { echo "FAIL: the worker waits for a lock"; exit 1; }
echo "locked table: the status view answered at once, the worker kept scanning, and the row committed under the lock was published $(elapsed "$COMMITTED")s after its commit OK"
# pub_dl_fresh leaves its size to its server, so its policy needs managed_tables
PGAPPNAME=$TABLEHOLDER_APP "$PSQL" -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" -q \
    -c "BEGIN" -c "LOCK TABLE lakehouse.managed_tables IN ACCESS EXCLUSIVE MODE" \
    -c "SELECT pg_sleep(5)" -c "COMMIT" >/dev/null 2>&1 &
TABLEHOLDER=$!
deadline=$(( $(date +%s) + 30 ))
while [ "$(psql_val "SELECT count(*) FROM pg_locks WHERE locktype = 'relation' AND granted
        AND relation = 'lakehouse.managed_tables'::regclass AND mode = 'AccessExclusiveLock'")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the holder of managed_tables did not start"; exit 1; }
    sleep 0.2
done
for setting in statement_timeout lock_timeout; do
    if ANSWER=$(psql_run -tAq -c "SET $setting = '1s'" \
            -c "SELECT concat_ws(' ', max_delay, target_bytes_source) FROM lakehouse.publish_policy('pub_dl_fresh')" 2>&1); then
        echo "FAIL: $setting did not end a policy lookup that waited: it answered '$ANSWER'"; exit 1
    fi
    case "$ANSWER" in
        *"due to statement timeout"*|*"due to lock timeout"*) ;;
        *) echo "FAIL: a policy lookup that waited failed for another reason: $ANSWER"; exit 1 ;;
    esac
done
wait "$TABLEHOLDER" 2>/dev/null || true
TABLEHOLDER=
echo "policy lookup: a statement timeout and a lock timeout each ended a wait for managed_tables OK"
psql_run -q -c "DROP TABLE pub_dl_fresh, pub_dl_slow, pub_dl_sized" -c "DROP SERVER pubdeadline_srv2 CASCADE" 2>/dev/null
for t in "$REM_FRESH" "$REM_SLOW" "$REM_SIZED"; do
    rest drop "$t"
done

reset_conf
psql_run -q -c "DROP TABLE pub_dl_trickle, pub_dl_big, pub_dl_small, pub_dl_late, pub_dl_out CASCADE"
for t in "$REM_TRICKLE" "$REM_BIG" "$REM_SMALL" "$REM_LATE"; do
    rest drop "$t"
done

echo "publication scheduler acceptance: ALL CHECKS PASSED"
