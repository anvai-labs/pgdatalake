#!/bin/sh
# Fixture usability smoke: one put/get roundtrip against EVERY fixture store
# (specs/lakehouse/10-testing.md §1 — Azurite and fake-gcs are mandatory
# parity targets, so they must be proven usable in CI-fast, not just up).
#
# Run by `make lakehouse-up` after the containers are healthy; can also be
# re-run standalone: src/test/lakehouse/fixtures/smoke.sh
set -eu

# Makefile pins the compose project (-p pgdatalake), so the network name is
# deterministic; the label query handles custom COMPOSE_PROJECT_NAME setups.
# (docker compose ls --format json emits no "Network" key — the old
# auto-detection here was dead code that always fell back.)
NET=$(docker network ls --filter label=com.docker.compose.project=pgdatalake --format '{{.Name}}' 2>/dev/null | head -1)
NET=${NET:-pgdatalake_default}

RCLONE_ENV="-e RCLONE_CONFIG_S3_TYPE=s3 -e RCLONE_CONFIG_S3_PROVIDER=Other
 -e RCLONE_CONFIG_S3_ACCESS_KEY_ID=lakehouse-test
 -e RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=lakehouse-test-password
 -e RCLONE_CONFIG_S3_ENDPOINT=http://s3:9000
 -e RCLONE_CONFIG_AZ_TYPE=azureblob
 -e RCLONE_CONFIG_AZ_ACCOUNT=devstoreaccount1
 -e RCLONE_CONFIG_AZ_KEY=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==
 -e RCLONE_CONFIG_AZ_ENDPOINT=http://azurite:10000/devstoreaccount1"

RCLONE_IMAGE=${LAKEHOUSE_FIXTURE_RCLONE_IMAGE:-rclone/rclone:latest}
rclone() { docker run --rm -i --network "$NET" $RCLONE_ENV "$RCLONE_IMAGE" "$@"; }

# --- S3 (SeaweedFS) ---------------------------------------------------------
rclone mkdir s3:warehouse
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
echo "s3 smoke $STAMP" | rclone rcat s3:warehouse/_smoke/latest.txt
[ "$(rclone cat s3:warehouse/_smoke/latest.txt)" = "s3 smoke $STAMP" ]
echo "s3: put/get OK"

# --- ADLS Gen2 parity target (Azurite blob) ---------------------------------
rclone mkdir az:warehouse
echo "azurite smoke $(date -u +%Y%m%dT%H%M%SZ)" | rclone rcat az:warehouse/_smoke/latest.txt
rclone cat az:warehouse/_smoke/latest.txt > /dev/null
echo "azurite: put/get OK"

# --- GCS parity target (fake-gcs-server) ------------------------------------
# JSON API roundtrip via curl: create bucket (idempotent), upload, download.
GCS=http://127.0.0.1:4443
curl -sf -X POST -H 'Content-Type: application/json' \
  -d '{"name":"warehouse"}' "$GCS/storage/v1/b" > /dev/null || true
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
curl -sf -X POST \
  --data-binary "gcs smoke $STAMP" \
  "$GCS/upload/storage/v1/b/warehouse/o?uploadType=media&name=_smoke/latest.txt" > /dev/null
BODY=$(curl -sf "$GCS/storage/v1/b/warehouse/o/_smoke/latest.txt?alt=media")
[ "$BODY" = "gcs smoke $STAMP" ]
echo "fake-gcs: put/get OK"

echo "fixture smoke: all stores roundtrip OK"
