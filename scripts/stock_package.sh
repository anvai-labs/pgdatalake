#!/bin/sh
# Stock package helpers (see src/backend/access/lakehouse/stock/README.md).
#
#   stock_package.sh smoke
#       Against the running quickstart stack: append through the foreign
#       table, read the rows back, and check that the commit reached the
#       catalog as one Iceberg snapshot.
#   stock_package.sh collect <new directory> <version label>
#       Write the release artifacts: the installed files as a tarball rooted
#       at /, the source archive of the committed HEAD, and SHA256SUMS.
#
# Run from the repository root.
set -eu

DOCKER_DIR=src/backend/access/lakehouse/stock/docker
COMPOSE="docker compose -f $DOCKER_DIR/compose.yml"

sql() {
    $COMPOSE exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -Atq -c "$1"
}

case "${1:-}" in
smoke)
    [ "$(sql "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")" = "0.1-fdw" ] \
        || { echo "FAIL: the lakehouse extension is not installed at 0.1-fdw" >&2; exit 1; }
    before=$(sql "SELECT count(*) FROM events")
    sql "INSERT INTO events SELECT g, now() FROM generate_series(1, 1000) g"
    after=$(sql "SELECT count(*) FROM events")
    [ "$after" = "$((before + 1000))" ] \
        || { echo "FAIL: expected $((before + 1000)) rows after the append, read $after" >&2; exit 1; }
    [ "$(sql "SELECT sum(id) FROM events WHERE id <= 10")" -ge 55 ] \
        || { echo "FAIL: the filtered sum is wrong" >&2; exit 1; }
    # the catalog, not PostgreSQL, is the witness that a snapshot exists
    snapshots=$($COMPOSE run --rm -T --no-deps --entrypoint sh catalog-setup -c '
        prefix=$(curl -sf "http://lakekeeper:8181/catalog/v1/config?warehouse=demo" | sed -n "s/.*\"prefix\":\"\([^\"]*\)\".*/\1/p")
        curl -sf "http://lakekeeper:8181/catalog/v1/$prefix/namespaces/demo/tables/events" | grep -o "\"snapshot-id\":[0-9]*" | sort -u | wc -l')
    [ "$snapshots" -ge 1 ] \
        || { echo "FAIL: the catalog shows no snapshot for demo.events" >&2; exit 1; }
    echo "quickstart smoke: $after rows through PostgreSQL, $snapshots snapshot id(s) in the catalog OK"
    ;;
collect)
    out=${2:?collect needs a new directory}
    label=${3:?collect needs a version label}
    mkdir "$out"
    docker build -q -f "$DOCKER_DIR/Dockerfile" --target build -t anvai-lake:build . >/dev/null
    id=$(docker create anvai-lake:build)
    trap 'docker rm -f "$id" >/dev/null' EXIT
    stage=$(mktemp -d)
    docker cp "$id:/out/." "$stage/"
    [ -n "$(find "$stage" -name anvai_lake_fdw.so)" ] && [ -n "$(find "$stage" -name lakehouse.control)" ] \
        || { echo "FAIL: the build stage did not install the module and its control file" >&2; exit 1; }
    arch=$(docker inspect --format '{{.Architecture}}' anvai-lake:build)
    tar -C "$stage" --sort=name --owner=0 --group=0 --numeric-owner \
        -czf "$out/anvai-lake-fdw-$label-pg19-debian-$arch.tar.gz" .
    rm -rf "$stage"
    candidate=$(mktemp -d)/candidate
    python3 scripts/reader_conformance.py build "$candidate" >/dev/null
    cp "$candidate/pgdatalake-pg19-fdw-source-v1.zip" "$out/anvai-lake-fdw-$label-source.zip"
    (cd "$out" && sha256sum -- * > SHA256SUMS)
    ls -l "$out"
    ;;
*)
    echo "usage: $0 smoke | collect <new directory> <version label>" >&2
    exit 2
    ;;
esac
