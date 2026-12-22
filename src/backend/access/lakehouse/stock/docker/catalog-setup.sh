#!/bin/sh
# Quickstart only: bootstrap Lakekeeper, create the warehouse "demo" on the
# bundled S3-compatible store, and create one empty Iceberg table,
# demo.events (id long, at timestamptz). Safe to run again.
set -eu

LK=${LK:-http://lakekeeper:8181}

i=0
until curl -sf "$LK/health" >/dev/null; do
    i=$((i + 1))
    [ "$i" -le 60 ] || { echo "catalog-setup: Lakekeeper did not become healthy" >&2; exit 1; }
    sleep 1
done

curl -s -o /dev/null -X POST "$LK/management/v1/bootstrap" \
    -H 'Content-Type: application/json' \
    -d '{"accept-terms-of-use": true}' || true

# The catalog probes the store when it creates a warehouse and answers 412
# while the store is still starting: try again for a while.
i=0
while :; do
code=$(curl -s -o /tmp/warehouse.json -w '%{http_code}' -X POST "$LK/management/v1/warehouse" \
    -H 'Content-Type: application/json' \
    -d '{"warehouse-name": "demo",
         "storage-profile": {"type": "s3", "region": "us-east-1", "bucket": "warehouse",
                             "endpoint": "http://s3:9000", "path-style-access": true,
                             "sts-enabled": false},
         "storage-credential": {"type": "s3", "credential-type": "access-key",
                                "aws-access-key-id": "quickstart",
                                "aws-secret-access-key": "quickstart-password"}}')
    i=$((i + 1))
    if [ "$code" != 412 ] || [ "$i" -ge 30 ]; then break; fi
    sleep 2
done
case "$code" in
    200|201|409) ;;
    *) if grep -qE 'already exists|StorageProfileOverlap' /tmp/warehouse.json; then :; else
           cat /tmp/warehouse.json >&2; echo "catalog-setup: warehouse creation failed (HTTP $code)" >&2; exit 1
       fi ;;
esac

prefix=$(curl -sf "$LK/catalog/v1/config?warehouse=demo" | sed -n 's/.*"prefix":"\([^"]*\)".*/\1/p')
[ -n "$prefix" ] || { echo "catalog-setup: the catalog returned no warehouse prefix" >&2; exit 1; }

curl -s -o /dev/null -X POST "$LK/catalog/v1/$prefix/namespaces" \
    -H 'Content-Type: application/json' -d '{"namespace": ["demo"]}' || true
code=$(curl -s -o /tmp/table.json -w '%{http_code}' -X POST "$LK/catalog/v1/$prefix/namespaces/demo/tables" \
    -H 'Content-Type: application/json' \
    -d '{"name": "events",
         "schema": {"type": "struct", "fields": [
             {"id": 1, "name": "id", "required": false, "type": "long"},
             {"id": 2, "name": "at", "required": false, "type": "timestamptz"}]},
         "properties": {"format-version": "2"}}')
case "$code" in
    200|409) echo "catalog-setup: warehouse demo and table demo.events are ready" ;;
    *) cat /tmp/table.json >&2; echo "catalog-setup: table creation failed (HTTP $code)" >&2; exit 1 ;;
esac
