#!/bin/sh
# A standby session cannot register the publisher (04b, "A lost tail on a
# bound table"; 06i's hold). lakehouse.start_publisher() returns false while
# recovery is in progress, so no worker registered on a standby starts at
# promotion, before the operator's hold. Without the preload the setting
# is not defined and the worker's switch keeps its default (on) on a standby,
# so the setting alone cannot say so.
#
#   1. a primary and a streaming standby (pg_basebackup -R), neither with
#      the library preloaded
#   2. on the standby: start_publisher() returns false and no publisher runs
#   3. promote: still no publisher, well past a worker's start
#   4. positive control on the promoted server: start_publisher() returns
#      true and the worker appears, so steps 2 and 3 were not vacuous
#
# Usage: publisher-standby-check.sh <empty directory> <first port>
# Uses initdb, pg_ctl, pg_basebackup and psql from PATH; contacts no catalog.
set -eu

DIR=${1:?usage: publisher-standby-check.sh <empty directory> <first port>}
PORT=${2:?usage: publisher-standby-check.sh <empty directory> <first port>}
STANDBY_PORT=$((PORT + 1))
WAIT=${PUBLISHER_WAIT:-6}
DB_USER=${PGUSER:-postgres}

mkdir -m 700 "$DIR/socket"
cleanup() {
    pg_ctl -D "$DIR/standby" -m immediate -w stop >/dev/null 2>&1 || true
    pg_ctl -D "$DIR/primary" -m immediate -w stop >/dev/null 2>&1 || true
}
trap cleanup EXIT

q() {
    psql -X -A -t -v ON_ERROR_STOP=1 -h "$DIR/socket" -p "$1" -U "$DB_USER" -d postgres -c "$2"
}

publishers() {
    q "$1" "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'lakehouse publisher'"
}

initdb -D "$DIR/primary" -A trust -U "$DB_USER" --no-locale >/dev/null
pg_ctl -D "$DIR/primary" -l "$DIR/primary.log" \
    -o "-k $DIR/socket -p $PORT -c listen_addresses=''" -w start >/dev/null
q "$PORT" "CREATE EXTENSION lakehouse" >/dev/null
pg_basebackup -h "$DIR/socket" -p "$PORT" -U "$DB_USER" -D "$DIR/standby" -R -X stream
chmod 700 "$DIR/standby"
pg_ctl -D "$DIR/standby" -l "$DIR/standby.log" \
    -o "-k $DIR/socket -p $STANDBY_PORT -c listen_addresses=''" -w start >/dev/null

test "$(q "$STANDBY_PORT" "SELECT pg_is_in_recovery()")" = "t"
started=$(q "$STANDBY_PORT" "SELECT lakehouse.start_publisher()")
test "$started" = "f" || { echo "FAIL: a standby session registered the publisher ($started)"; exit 1; }
test "$(publishers "$STANDBY_PORT")" = "0" || { echo "FAIL: a publisher runs on the standby"; exit 1; }

pg_ctl -D "$DIR/standby" -w promote >/dev/null
test "$(q "$STANDBY_PORT" "SELECT pg_is_in_recovery()")" = "f"
sleep "$WAIT"
test "$(publishers "$STANDBY_PORT")" = "0" || {
    echo "FAIL: a publisher registered on the standby started at promotion"; exit 1; }

# Positive control: out of recovery the same call registers the worker.
test "$(q "$STANDBY_PORT" "SELECT lakehouse.start_publisher()")" = "t" || {
    echo "FAIL: the promoted server did not register the publisher"; exit 1; }
seen=0
for _ in $(seq 1 "$WAIT"); do
    if [ "$(publishers "$STANDBY_PORT")" != "0" ]; then seen=1; break; fi
    sleep 1
done
test "$seen" = 1 || { echo "FAIL: the positive control's publisher never appeared"; exit 1; }

echo "publisher-standby: standby_start=false standby_workers=0 promoted_workers=0 control_start=true control_worker=yes"
