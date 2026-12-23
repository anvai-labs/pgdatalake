#!/bin/sh
# One-time Lakekeeper fixture setup: bootstrap + create the `smoke` warehouse
# pointing at the SeaweedFS S3 fixture. Idempotent. Run by `make lakehouse-up`
# after Lakekeeper is serving (M1 slice 1 verification: GET /v1/config).
#
# Route notes (Lakekeeper 0.15): management API lives under /management/v1;
# the catalog API under /catalog/v1; GET /catalog/v1/config REQUIRES a
# `warehouse` query parameter (profile quirk, doc 03 §2).
#
# Environment, both for tests of this script:
#   LAKEHOUSE_FIXTURE_CATALOG         catalog address (default
#       http://localhost:8181). It moves this script only: `make lakehouse-up`
#       still checks the health of the default address before it runs this.
#   LAKEHOUSE_FIXTURE_WAREHOUSE_WAIT  seconds during which a 412 answer to the
#       warehouse creation is tried again (default 60; 0 = one try).
set -eu

LK=${LAKEHOUSE_FIXTURE_CATALOG:-http://localhost:8181}
WAIT=${LAKEHOUSE_FIXTURE_WAREHOUSE_WAIT:-60}
case "$WAIT" in
  ''|*[!0-9]*) echo "lakekeeper-setup: LAKEHOUSE_FIXTURE_WAREHOUSE_WAIT must be a whole number of seconds, got '$WAIT'" >&2; exit 2 ;;
esac
WH_NAME=smoke

# 1. Bootstrap (idempotent: 204 first time, then "already bootstrapped").
curl -sf -X POST "$LK/management/v1/bootstrap" \
  -H 'Content-Type: application/json' \
  -d '{"accept-telemetry": false, "accept-terms-of-use": true,
       "new-user": {"name": "smoke-admin", "email": "smoke@example.com"}}' \
  > /dev/null 2>&1 || true

# 2. Create the warehouse (skip if it already exists). Lakekeeper probes the
# store when it creates a warehouse and answers 412 when the probe fails or
# runs out of time. One cause is a store that is slow or still starting, so a
# 412 is tried again until $WAIT seconds have passed since the first try.
# A probe that times out holds its answer for about 20 s (two thirds of
# Lakekeeper's request limit), so with the default the script gives up
# after about 80 s at most, in three or four tries.
START=$(date +%s)
N=0
while :; do
  CODE=$(curl -s -o /tmp/lk-wh-create.json -w '%{http_code}' -X POST \
    "$LK/management/v1/warehouse" \
    -H 'Content-Type: application/json' \
    -d "{\"warehouse-name\": \"$WH_NAME\",
         \"storage-profile\": {\"type\": \"s3\", \"region\": \"us-east-1\",
           \"bucket\": \"warehouse\", \"endpoint\": \"http://s3:9000\",
           \"path-style-access\": true, \"sts-enabled\": false},
         \"storage-credential\": {\"type\": \"s3\", \"credential-type\": \"access-key\",
           \"aws-access-key-id\": \"lakehouse-test\",
           \"aws-secret-access-key\": \"lakehouse-test-password\"}}")
  N=$((N + 1))
  SPENT=$(($(date +%s) - START))
  if [ "$CODE" != 412 ] || [ "$SPENT" -ge "$WAIT" ]; then break; fi
  echo "lakekeeper-setup: the catalog's store probe failed (HTTP 412) on try $N, ${SPENT}s of ${WAIT}s used; trying again" >&2
  sleep 2
done
if [ "$CODE" = 409 ] || grep -qE "already exists|StorageProfileOverlap" /tmp/lk-wh-create.json 2>/dev/null; then
  echo "lakekeeper: warehouse '$WH_NAME' already exists"
elif [ "$CODE" != 200 ] && [ "$CODE" != 201 ]; then
  cat /tmp/lk-wh-create.json; echo
  echo "lakekeeper-setup: warehouse creation failed (HTTP $CODE)" >&2
  exit 1
fi

# 3. Smoke the catalog config endpoint the way the Rust client calls it.
curl -sf "$LK/catalog/v1/config?warehouse=$WH_NAME" > /dev/null
echo "lakekeeper: bootstrapped, warehouse '$WH_NAME' ready, /v1/config OK"

# 4. Fixture table analytics.events (idempotent: exists tolerated) —
# used by slice-3 verification (`cargo run --example fetch_config`).
PREFIX=$(curl -sf "$LK/catalog/v1/config?warehouse=$WH_NAME" | python3 -c "import json,sys; print(json.load(sys.stdin)['defaults']['prefix'])")
curl -sf -X POST "$LK/catalog/v1/$PREFIX/namespaces" \
  -H 'Content-Type: application/json' \
  -d '{"namespace": ["analytics"]}' > /dev/null 2>&1 || true
CODE=$(curl -s -o /tmp/lk-tbl-create.json -w '%{http_code}' -X POST \
  "$LK/catalog/v1/$PREFIX/namespaces/analytics/tables" \
  -H 'Content-Type: application/json' \
  -d '{"name": "events", "schema": {"type": "struct", "schema-id": 0,
       "identifier-field-ids": [1], "fields": [
         {"id": 1, "name": "id", "required": true, "type": "long"},
         {"id": 2, "name": "at", "required": false, "type": "timestamptz"}]},
       "properties": {}}')
if [ "$CODE" = 200 ] || [ "$CODE" = 409 ]; then
  echo "lakekeeper: table analytics.events ready (HTTP $CODE)"
else
  cat /tmp/lk-tbl-create.json 2>/dev/null; echo
  echo "lakekeeper-setup: table creation failed (HTTP $CODE)" >&2
  exit 1
fi
