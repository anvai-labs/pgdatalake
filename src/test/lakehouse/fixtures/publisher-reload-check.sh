#!/bin/sh
# Publisher worker acceptance (module 04, spec 15 §4): the background worker
#
#   1. follows a configuration reload: a worker sleeping a LONG
#      lakehouse.publish_max_lag wakes on SIGHUP, publishes, and sleeps the new
#      lag from then on (a background worker ignores SIGHUP unless it installs
#      a handler; before the fix the tables below stayed unpublished for the
#      whole long lag);
#   2. takes tables by the EARLIEST unpublished segment of each: three tables
#      get their catalog snapshots in the order of their first staged
#      segments. That order is neither their OID order nor its reverse, and
#      the table staged first also holds the latest segment, so an order by
#      relation, by relation descending or by the latest segment fails;
#   3. logs WHY a publish failed, and for WHICH table: the line for a table
#      attached to a remote table that does not exist carries the SQLSTATE
#      and the message it raised, and no other table gets such a line;
#   4. never spins: with publish_max_lag = 0 the failing table is retried
#      about once a second, not in a tight loop.
#
# Runs against the LIVE fixture stack (Lakekeeper + SeaweedFS). Python 3
# stdlib only. Requires a postgres with the lakehouse extension PRELOADED, the
# publisher ENABLED and a LONG lag, on its own cluster, with its log file.
# The lag goes in postgresql.conf, NOT on the command line: a -c setting
# outranks the configuration files, so no reload could change it.
#   echo "lakehouse.publish_max_lag = 600" >> "$PGDATA/postgresql.conf"
#   echo "lakehouse.publish_max_delay = 300" >> "$PGDATA/postgresql.conf"
# (the worker sleeps the shorter of the two, and with the long delay no
# staged table is due before the reload; the reload lowers the delay to 5 s
# with the lag, so the tables are due soon after it)
#   pg_ctl ... -l "$SERVER_LOG" -o "-c shared_preload_libraries=lakehouse \
#                    -c lakehouse.publisher_enabled=on \
#                    -c lakehouse.publish_database=$PGDATABASE"
# The fixture changes lakehouse.publish_max_lag and lakehouse.publish_max_delay
# with ALTER SYSTEM and resets them before it exits, pass or fail. Re-runnable: cleans up first.
set -eu

PGHOST=${PGHOST:-localhost}
PGPORT=${PGPORT:-52018}
PGUSER=${PGUSER:-postgres}
PGDATABASE=${PGDATABASE:-postgres}
PSQL=${PSQL:-psql}
CAT_URI=${CAT_URI:-http://localhost:8181/catalog}
S3_URI=${S3_URI:-http://localhost:9000}
RELOAD_WAIT=${RELOAD_WAIT:-30}
SERVER_LOG=${SERVER_LOG:?SERVER_LOG must name the postmaster log of this server}

NS=pubreload
REM_FIRST="$NS.staged_first"
REM_SECOND="$NS.staged_second"
REM_THIRD="$NS.staged_third"
REM_BAD="$NS.never_created"

# usage: rest create <ns.table> | drop <ns.table> | first_ms <ns.table>
# first_ms prints "<snapshot count> <timestamp-ms of the oldest snapshot>"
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
elif verb == "first_ms":
    status, body = call("GET", f"{base}/tables/{tbl}")
    assert status == 200, f"load {name}: HTTP {status}"
    snaps = (body.get("metadata") or {}).get("snapshots", [])
    stamps = sorted(s["timestamp-ms"] for s in snaps)
    print(len(snaps), stamps[0] if stamps else -1)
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
set_lag() {
    psql_run -q -c "ALTER SYSTEM SET lakehouse.publish_max_lag = $1"
    psql_run -q -c "ALTER SYSTEM SET lakehouse.publish_max_delay = 5"
    psql_run -q -c "SELECT pg_reload_conf()" >/dev/null
}
reset_lag() {
    psql_run -q -c "ALTER SYSTEM RESET lakehouse.publish_max_lag" || true
    psql_run -q -c "ALTER SYSTEM RESET lakehouse.publish_max_delay" || true
    psql_run -q -c "ALTER SYSTEM RESET log_min_messages" || true
    psql_run -q -c "SELECT pg_reload_conf()" >/dev/null || true
}
CAUSE_FILE=$(mktemp)
trap 'reset_lag; psql_run -q -c "DROP SCHEMA IF EXISTS lh_test CASCADE" || true; rm -f "$CAUSE_FILE"' EXIT
# the failed-publish lines for one relation written after log line $1
failed_lines() {
    tail -n +$(($1 + 1)) "$SERVER_LOG" | grep -c "publish of $2 failed" || true
}

echo "== publisher reload, order, cause and floor =="
[ -f "$SERVER_LOG" ] || { echo "FAIL: no server log at the given path"; exit 1; }
psql_run -q -c "CREATE EXTENSION IF NOT EXISTS lakehouse"
psql_run -q -f "$(dirname "$0")/published-segments.sql"   # lh_test.segments: the ledger with what a publish deleted
reset_lag
LAG=$(psql_val "SHOW lakehouse.publish_max_lag")
[ "$LAG" = "10min" ] || { echo "FAIL: the server must start with lakehouse.publish_max_lag=600, it shows $LAG"; exit 1; }
[ "$(psql_val "SHOW lakehouse.publish_max_delay")" = "5min" ] \
    || { echo "FAIL: the server must start with lakehouse.publish_max_delay=300"; exit 1; }
[ "$(psql_val "SELECT source FROM pg_settings WHERE name = 'lakehouse.publish_max_lag'")" = "configuration file" ] \
    || { echo "FAIL: lakehouse.publish_max_lag must come from postgresql.conf, a command-line value cannot be reloaded"; exit 1; }

for t in "$REM_FIRST" "$REM_SECOND" "$REM_THIRD" "$REM_BAD"; do
    rest drop "$t" || true
done
for t in "$REM_FIRST" "$REM_SECOND" "$REM_THIRD"; do
    rest create "$t"
done

psql_run -q <<EOF
DROP TABLE IF EXISTS pub_reload_a, pub_reload_b, pub_reload_c, pub_reload_bad CASCADE;
DROP FOREIGN DATA WRAPPER IF EXISTS pubreload_wrapper CASCADE;
CREATE FOREIGN DATA WRAPPER pubreload_wrapper
    HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER pubreload_srv FOREIGN DATA WRAPPER pubreload_wrapper
    OPTIONS (endpoint '$CAT_URI',
             warehouse 'smoke',
             s3_endpoint '$S3_URI');
CREATE USER MAPPING FOR CURRENT_USER SERVER pubreload_srv
    OPTIONS (s3_access_key 'lakehouse-test',
             s3_secret_key 'lakehouse-test-password');
-- created a, b, c (ascending OIDs); staged b, a, c, then b again
CREATE TABLE pub_reload_a (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_reload_b (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_reload_c (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
CREATE TABLE pub_reload_bad (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', auto_publish = 'on');
SELECT lakehouse.attach_table('pub_reload_b'::regclass, '$REM_FIRST', 'pubreload_srv');
SELECT lakehouse.attach_table('pub_reload_a'::regclass, '$REM_SECOND', 'pubreload_srv');
SELECT lakehouse.attach_table('pub_reload_c'::regclass, '$REM_THIRD', 'pubreload_srv');
SELECT lakehouse.attach_table('pub_reload_bad'::regclass, '$REM_BAD', 'pubreload_srv');
EOF
[ "$(psql_val "SELECT 'pub_reload_a'::regclass::oid < 'pub_reload_b'::regclass::oid
                   AND 'pub_reload_b'::regclass::oid < 'pub_reload_c'::regclass::oid")" = "t" ] \
    || { echo "FAIL: the three relations must have ascending OIDs"; exit 1; }
BAD_RELID=$(psql_val "SELECT 'pub_reload_bad'::regclass::oid")

# The worker must be asleep in its long lag before anything is staged: start
# it, then wait until it reports itself and has finished its first cycle.
psql_run -q -c "SELECT lakehouse.start_publisher()" >/dev/null
deadline=$(( $(date +%s) + 20 ))
while [ "$(psql_val "SELECT count(*) FROM pg_stat_activity
        WHERE backend_type = 'lakehouse publisher' AND wait_event = 'Extension'")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no sleeping lakehouse publisher"; exit 1; }
    sleep 1
done

psql_run -q -c "INSERT INTO pub_reload_b VALUES (1, 'staged-first')"
sleep 1
psql_run -q -c "INSERT INTO pub_reload_bad VALUES (2, 'no-remote-table')"
psql_run -q -c "INSERT INTO pub_reload_a VALUES (3, 'staged-second')"
sleep 1
psql_run -q -c "INSERT INTO pub_reload_c VALUES (4, 'staged-third')"
sleep 1
psql_run -q -c "INSERT INTO pub_reload_b VALUES (5, 'staged-last')"
# by earliest segment: b, a, c; by latest segment: a, c, b; by OID: a, b, c
[ "$(psql_val "SELECT string_agg(relid::regclass::text, ' ' ORDER BY first), string_agg(relid::regclass::text, ' ' ORDER BY last)
    FROM (SELECT relid, min(staged_at) AS first, max(staged_at) AS last FROM lakehouse.lakehouse_delta_segments
          WHERE relid IN ('pub_reload_a'::regclass, 'pub_reload_b'::regclass, 'pub_reload_c'::regclass)
          GROUP BY relid) s")" = "pub_reload_b pub_reload_a pub_reload_c|pub_reload_a pub_reload_c pub_reload_b" ] \
    || { echo "FAIL: staging order was not recorded as intended"; exit 1; }
# control: the sleeping worker has not taken them
sleep 3
[ "$(psql_val "SELECT count(*) FROM lakehouse.lakehouse_delta_segments
    WHERE relid IN ('pub_reload_a'::regclass, 'pub_reload_b'::regclass, 'pub_reload_c'::regclass, 'pub_reload_bad'::regclass)
      AND NOT published")" = "5" ] \
    || { echo "FAIL: a worker in its 600 s sleep published before the reload"; exit 1; }
echo "four tables staged while the worker sleeps its 600 s lag OK"

# --- 1. the reload wakes the worker and shortens its lag ----------------------
MARK=$(wc -l < "$SERVER_LOG")
set_lag 1
[ "$(psql_val "SHOW lakehouse.publish_max_lag")" = "1s" ] \
    || { echo "FAIL: the reload did not change lakehouse.publish_max_lag"; exit 1; }
deadline=$(( $(date +%s) + RELOAD_WAIT ))
while [ "$(psql_val "SELECT count(*) = 4 AND bool_and(published AND published_snapshot_id IS NOT NULL)
        FROM lh_test.segments
        WHERE relid IN ('pub_reload_a'::regclass, 'pub_reload_b'::regclass, 'pub_reload_c'::regclass)")" != "t" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: the worker did not follow the reload within ${RELOAD_WAIT}s"; exit 1; }
    sleep 1
done
echo "reload: the sleeping worker woke and published the three tables OK"

# --- 2. earliest unpublished segment first ------------------------------------
FIRST=$(rest first_ms "$REM_FIRST")
SECOND=$(rest first_ms "$REM_SECOND")
THIRD=$(rest first_ms "$REM_THIRD")
[ "${FIRST%% *}" = "1" ] && [ "${SECOND%% *}" = "1" ] && [ "${THIRD%% *}" = "1" ] \
    || { echo "FAIL: expected one snapshot per table, got '$FIRST', '$SECOND' and '$THIRD'"; exit 1; }
[ "${FIRST##* }" -lt "${SECOND##* }" ] && [ "${SECOND##* }" -lt "${THIRD##* }" ] \
    || { echo "FAIL: tables were not published in the order of their earliest segments (${FIRST##* }, ${SECOND##* }, ${THIRD##* })"; exit 1; }
echo "order: three tables published by earliest staged segment OK"

# --- 3. the failure names its cause and its table -----------------------------
deadline=$(( $(date +%s) + RELOAD_WAIT ))
while [ "$(failed_lines "$MARK" "$BAD_RELID")" = "0" ]; do
    [ "$(date +%s)" -ge "$deadline" ] && { echo "FAIL: no failed-publish line for the table without a remote"; exit 1; }
    sleep 1
done
# the first such line, with the line after it
tail -n +$((MARK + 1)) "$SERVER_LOG" | grep -m1 -A1 "publish of $BAD_RELID failed" > "$CAUSE_FILE"
grep -qE "DETAIL: +The publish raised 08000: .*object not found.*/tables/never_created" "$CAUSE_FILE" \
    || { echo "FAIL: the failed-publish line does not carry the cause (08000, the missing remote table)"; exit 1; }
OTHERS=$(tail -n +$((MARK + 1)) "$SERVER_LOG" | grep -E "publish of [0-9]+ failed" | grep -vc "publish of $BAD_RELID failed" || true)
[ "$OTHERS" = "0" ] \
    || { echo "FAIL: $OTHERS failed-publish lines name a table whose publish did not fail"; exit 1; }
[ "$(psql_val "SELECT published FROM lakehouse.lakehouse_delta_segments WHERE relid = $BAD_RELID::oid")" = "f" ] \
    || { echo "FAIL: the failing table's segment was marked published"; exit 1; }
echo "cause: the failed publish logs its SQLSTATE and message under its own table OK"

# --- 4. a zero lag does not spin ----------------------------------------------
# The failing table backs off (module 04c, slice 3), so its failure lines no
# longer count the cycles: the worker's DEBUG1 line per cycle does.
psql_run -q -c "ALTER SYSTEM SET log_min_messages = 'debug1'"
set_lag 0
sleep 2
MARK=$(wc -l < "$SERVER_LOG")
sleep 5
N=$(tail -n +$((MARK + 1)) "$SERVER_LOG" | grep -c "lakehouse publisher: cycle with" || true)
[ "$N" -ge 2 ] || { echo "FAIL: only $N cycles in 5 s at lag 0, the worker is not cycling"; exit 1; }
[ "$N" -le 8 ] || { echo "FAIL: $N cycles in 5 s at lag 0, the worker spins"; exit 1; }
echo "floor: $N cycles in 5 s at lag 0 OK"

reset_lag
psql_run -q -c "DROP TABLE pub_reload_a, pub_reload_b, pub_reload_c, pub_reload_bad CASCADE"
for t in "$REM_FIRST" "$REM_SECOND" "$REM_THIRD"; do
    rest drop "$t"
done

echo "publisher reload acceptance: ALL CHECKS PASSED"
