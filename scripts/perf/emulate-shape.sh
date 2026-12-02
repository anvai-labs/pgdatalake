#!/usr/bin/env bash
# Shape emulation (spec 21 §14.1a): run the fork's postgres in a
# cgroup-constrained container that chroots into the HOST userland —
# exact library compatibility, while --cpuset-cpus/--memory emulate
# the target instance's shape. Joins the pgdatalake_default network so
# the recorded s3:9000 locations and the lakekeeper catalog resolve
# natively. Usage: emulate-shape.sh <profile> [port]
#   profiles: m7i.2xl r7g.2xl m7i.4xl-cap
set -euo pipefail

PROFILE="${1:?profile required: m7i.2xl|r7g.2xl|m7i.4xl-cap}"
PORT="${2:-5596}"
NAME="pg-emulate-$(echo "$PROFILE" | tr '.' '-')"
case "$PROFILE" in
  # MEM ceilings are HOST-relative (the emulation host's RAM bounds the
  # emulated shape); override via EMUL_CPUS/EMUL_MEM when porting hosts
  m7i.2xl)    CPUS="${EMUL_CPUS:-0-7}";  MEM="${EMUL_MEM:-28g}" ;;  # ds3 host: 30Gi total
  r7g.2xl)    CPUS="${EMUL_CPUS:-0-7}";  MEM="${EMUL_MEM:-64g}" ;;  # true r7g.2xl: 64 GiB
  m7i.4xl-cap) CPUS="${EMUL_CPUS:-0-15}"; MEM="${EMUL_MEM:-24g}" ;;  # memory capped by host
  *) echo "unknown profile $PROFILE"; exit 1 ;;
esac

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" \
  --network pgdatalake_default \
  --cpuset-cpus="$CPUS" --memory="$MEM" --memory-swap="$MEM" \
  -p "$PORT:5596" \
  -v /:/host \
  ubuntu:24.04 sleep infinity

# chroot into the host userland as the host user; everything below
# runs with the container's cpuset/memory limits applied.
docker exec "$NAME" bash -c '
  set -euo pipefail
  chroot /host /usr/bin/setpriv --reuid='"$(id -u)"' --regid='"$(id -g)"' --init-groups /bin/bash -s' <<'INSIDE'
set -euo pipefail
export PATH=/home/vsingh/pginstall/usr/local/pgsql/bin:$PATH
export PORT=5596
DATADIR=/home/vsingh/emul-data
rm -rf "$DATADIR"; mkdir -p "$DATADIR"

if [ ! -s "$DATADIR/PG_VERSION" ]; then
  initdb -D "$DATADIR" -A trust -U vsingh --no-locale >/dev/null
fi
pg_ctl -D "$DATADIR" -l "$DATADIR/../emul-pg.log" -o "-k /tmp -p $PORT -c listen_addresses='*' -c shared_preload_libraries=lakehouse -c lakehouse.publisher_enabled=off" -w start
sleep 2
psql -h /tmp -p $PORT -U vsingh -d postgres -qAt -c "SELECT 1" >/dev/null && echo "emulated postgres up on $PORT"

# lakehouse extension + foreign schema (endpoints remapped to the
# compose network names this container can resolve)
CREATEDB=0
psql -h /tmp -p $PORT -U vsingh -d postgres -qAt -c "SELECT 1 FROM pg_database WHERE datname='emul'" | grep -q 1 || CREATEDB=1
if [ "$CREATEDB" = 1 ]; then
  psql -h /tmp -p 5596 -U vsingh -d postgres -qAt -c "CREATE DATABASE emul TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'"
  psql -h /tmp -p 5596 -U vsingh -d emul -qAt -c "CREATE EXTENSION lakehouse; ALTER EXTENSION lakehouse UPDATE TO '1.27'"
fi
echo "emulate-shape: $NAME ready (profile=$PROFILE cpus=$CPUS mem=$MEM port=$PORT)"
INSIDE
echo "container $NAME running; postgres published on host port $PORT"
