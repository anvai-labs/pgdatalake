#!/bin/sh
# Stock package helpers (see src/backend/access/lakehouse/stock/README.md).
#
#   stock_package.sh smoke
#       Against the running quickstart stack: append through the foreign
#       table, read the rows back, and check in the catalog that the append
#       is one new Iceberg snapshot that added exactly those rows.
#   stock_package.sh collect <new directory> <version label>
#       Write the package artifacts: the installed files as a tarball to
#       unpack at /, the source archive of the committed HEAD, and SHA256SUMS.
#   stock_package.sh verify <directory collect wrote>
#       Unpack the tarball over a plain PostgreSQL image, as the README
#       tells a user to, and create the extension there. It reads only that
#       directory and the base image pg-images names for the major in the
#       tarball's name (and, for 19, the Dockerfile's default, to compare).
#   stock_package.sh notices <tarball> [<new directory>]
#       The check collect makes: the tarball carries the notices of the
#       third-party code the module is built from. With a directory, the two
#       notices files are also written there. It needs no Docker.
#   stock_package.sh compose-env <major>
#       Print, as NAME=value lines, what selects a PostgreSQL major (17, 18 or
#       19) for the quickstart stack and for smoke and collect: PG_IMAGE,
#       QUICKSTART_PGDATA_MOUNT and STOCK_PG_MAJOR. It needs no Docker.
#   stock_package.sh majors
#       Check pg-images and print the majors it names as a JSON list, for the
#       package workflow's matrices. It needs no Docker.
#
# smoke and collect work on the major STOCK_PG_MAJOR names (19 when unset);
# verify takes the major from the tarball's name.
#
# Run from the repository root.
set -eu

DOCKER_DIR=src/backend/access/lakehouse/stock/docker
COMPOSE="docker compose -f $DOCKER_DIR/compose.yml"

# The majors the package is built for. pg-images names exactly these.
MAJORS="17 18 19"

is_major() {
    case " $MAJORS " in
    *" $1 "*) case "$1" in *" "*|"") return 1 ;; esac ;;
    *) return 1 ;;
    esac
}

# pg-images, read strictly; every reader goes through here. Each line is a
# comment, empty, or "<major> postgres:<major>@sha256:<64 hex digits>": any
# other line is refused, not skipped. No major twice, and the majors named
# are exactly $MAJORS. Prints the image lines. STOCK_PG_IMAGES names another
# file to read, for the script's own test.
read_images() {
    images_file=${STOCK_PG_IMAGES:-$DOCKER_DIR/pg-images}
    [ -r "$images_file" ] || { echo "FAIL: cannot read $images_file" >&2; exit 1; }
    seen=
    lineno=0
    while IFS= read -r line || [ -n "$line" ]; do
        lineno=$((lineno + 1))
        case "$line" in
        ''|'#'*) continue ;;
        esac
        printf '%s\n' "$line" | grep -Eqx '[0-9]+ postgres:[0-9]+@sha256:[0-9a-f]{64}' \
            || { echo "FAIL: pg-images line $lineno is not '<major> postgres:<major>@sha256:<64 hex digits>'" >&2; exit 1; }
        line_major=${line%% *}
        tag=${line#* postgres:}
        tag=${tag%%@*}
        [ "$line_major" = "$tag" ] \
            || { echo "FAIL: pg-images line $lineno pins postgres:$tag for PostgreSQL $line_major" >&2; exit 1; }
        is_major "$line_major" \
            || { echo "FAIL: pg-images line $lineno names PostgreSQL $line_major, which is not one of $MAJORS" >&2; exit 1; }
        case " $seen " in
        *" $line_major "*) echo "FAIL: pg-images line $lineno names PostgreSQL $line_major a second time" >&2; exit 1 ;;
        esac
        seen="$seen $line_major"
        printf '%s\n' "$line"
    done < "$images_file"
    for want in $MAJORS; do
        case " $seen " in
        *" $want "*) ;;
        *) echo "FAIL: pg-images has no line for PostgreSQL $want" >&2; exit 1 ;;
        esac
    done
}

# The pinned base image of a major, from pg-images. The line for 19 is also
# the Dockerfile's default; a difference between the two is refused.
pg_image() {
    is_major "$1" || { echo "FAIL: PostgreSQL major '$1' is not one of $MAJORS" >&2; exit 1; }
    images=$(read_images)
    image=$(printf '%s\n' "$images" | sed -n "s/^$1 //p")
    [ -n "$image" ] || { echo "FAIL: pg-images has no line for PostgreSQL $1" >&2; exit 1; }
    if [ "$1" = 19 ] && [ "$image" != "$(sed -n 's/^ARG PG_IMAGE=//p' "$DOCKER_DIR/Dockerfile")" ]; then
        echo "FAIL: the image for PostgreSQL 19 in pg-images is not the Dockerfile's default" >&2; exit 1
    fi
    printf '%s\n' "$image"
}

# Where the official image of a major keeps its data: 18 and later under
# /var/lib/postgresql, 17 in the volume it declares one level down.
pgdata_mount() {
    case "$1" in
    17) echo /var/lib/postgresql/data ;;
    *) echo /var/lib/postgresql ;;
    esac
}

# The lowest minor release of a major the package supports, as
# server_version_num (stock/README.md).
min_version_num() {
    case "$1" in
    17) echo 170006 ;;
    18) echo 180004 ;;
    *) echo "${1}0000" ;;
    esac
}

sql() {
    $COMPOSE exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -Atq -c "$1"
}

# The table's snapshots as the catalog reports them, one "id added" line
# each (the writer records no running total in the summary). The catalog, not PostgreSQL, is the witness.
# Through exec in a running service, never "compose run": run reconciles the
# project's network first, and with another QUICKSTART_SUBNET in this shell
# than the stack was started with it would replace the network under the
# running containers.
snapshots() {
    $COMPOSE exec -T s3 sh -c '
        set -e
        prefix=$(curl -sf "http://lakekeeper:8181/catalog/v1/config?warehouse=demo" |
                 tr -d " \n" | sed -n "s/.*\"prefix\":\"\([^\"]*\)\".*/\1/p")
        curl -sf "http://lakekeeper:8181/catalog/v1/$prefix/namespaces/demo/tables/events"' |
    python3 -c '
import json, sys
for s in json.load(sys.stdin)["metadata"].get("snapshots", []):
    print(s["snapshot-id"], s.get("summary", {}).get("added-records", "?"))'
}

# The distinct modification times of a tarball's members, one a line.
member_times() {
    python3 -c '
import sys, tarfile
with tarfile.open(sys.argv[1]) as t:
    print("\n".join(str(m) for m in sorted({m.mtime for m in t})))' "$1"
}

work=
container=
cleanup() {
    [ -z "$container" ] || docker rm -f "$container" >/dev/null 2>&1 || true
    [ -z "$work" ] || rm -rf "$work"
}
trap cleanup EXIT

# RULES §9: no artifact without the notices of the code it is built from.
# Both files, once each in the extension's documentation directory; the
# crate list has as many entries as its first line says.
check_notices() {
    notices_work=$(mktemp -d)
    tar -tzf "$1" > "$notices_work/members" \
        || { rm -rf "$notices_work"; echo "FAIL: the tarball cannot be listed" >&2; exit 1; }
    for name in lakehouse-third-party-notices.txt lakehouse-rust-library-notices.html; do
        grep -E "(^|/)doc/([^/]+/)*extension/$(printf '%s' "$name" | sed 's/\./\\./g')\$" \
            "$notices_work/members" > "$notices_work/found" || true
        if [ "$(grep -c . "$notices_work/found" || true)" != 1 ]; then
            rm -rf "$notices_work"
            echo "FAIL: the tarball does not carry exactly one $name in the extension's documentation" >&2; exit 1
        fi
        tar -xzOf "$1" "$(cat "$notices_work/found")" > "$notices_work/$name" \
            || { rm -rf "$notices_work"; echo "FAIL: $name cannot be read from the tarball" >&2; exit 1; }
    done
    named=$(sed -n '3s/^The locked dependency set of the module names the \([1-9][0-9]*\) third-party Rust crates below\.$/\1/p' \
        "$notices_work/lakehouse-third-party-notices.txt")
    listed=$(grep -c '^Licence: ' "$notices_work/lakehouse-third-party-notices.txt" || true)
    library=$(wc -c < "$notices_work/lakehouse-rust-library-notices.html")
    if [ -n "${2:-}" ]; then
        mkdir "$2" \
            && cp "$notices_work/lakehouse-third-party-notices.txt" \
                  "$notices_work/lakehouse-rust-library-notices.html" "$2/" \
            || { rm -rf "$notices_work"; echo "FAIL: the notices files cannot be written to $2" >&2; exit 1; }
    fi
    rm -rf "$notices_work"
    [ "$named" = "$listed" ] \
        || { echo "FAIL: the third-party notices file does not list the crates its first line counts" >&2; exit 1; }
    [ "$library" -gt 0 ] \
        || { echo "FAIL: the standard library notices file is empty" >&2; exit 1; }
}

case "${1:-}" in
notices)
    check_notices "${2:?notices needs a tarball}" "${3:-}"
    ;;
compose-env)
    major=${2:?compose-env needs a PostgreSQL major}
    image=$(pg_image "$major")
    echo "PG_IMAGE=$image"
    echo "QUICKSTART_PGDATA_MOUNT=$(pgdata_mount "$major")"
    echo "STOCK_PG_MAJOR=$major"
    ;;
majors)
    pg_image 19 >/dev/null
    echo "[$(echo "$MAJORS" | tr ' ' ,)]"
    ;;
smoke)
    major=${STOCK_PG_MAJOR:-19}
    pg_image "$major" >/dev/null
    running=$(sql "SELECT current_setting('server_version_num')")
    [ "$((running / 10000))" = "$major" ] \
        || { echo "FAIL: the stack runs PostgreSQL $((running / 10000)), expected $major" >&2; exit 1; }
    [ "$running" -ge "$(min_version_num "$major")" ] \
        || { echo "FAIL: the stack's PostgreSQL ($running) is older than the lowest supported release of $major" >&2; exit 1; }
    [ "$(sql "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")" = "0.1-fdw" ] \
        || { echo "FAIL: the lakehouse extension is not installed at 0.1-fdw" >&2; exit 1; }
    before=$(sql "SELECT count(*) FROM events")
    snaps_before=$(snapshots)
    sql "INSERT INTO events SELECT g, now() FROM generate_series(1, 1000) g"
    after=$(sql "SELECT count(*) FROM events")
    [ "$after" = "$((before + 1000))" ] \
        || { echo "FAIL: expected $((before + 1000)) rows after the append, read $after" >&2; exit 1; }
    # every run appends ids 1..1000, so the ids up to 10 sum to 55 per run
    [ "$(sql "SELECT sum(id) FROM events WHERE id <= 10")" = "$((55 * after / 1000))" ] \
        || { echo "FAIL: the filtered sum is wrong" >&2; exit 1; }
    snaps_after=$(snapshots)
    new=$(printf '%s\n' "$snaps_after" | grep -vxF -e "$snaps_before" || true)
    [ "$(printf '%s\n' "$snaps_after" | grep -c .)" = "$(($(printf '%s\n' "$snaps_before" | grep -c . || true) + 1))" ] \
        && [ "$(printf '%s\n' "$new" | grep -c .)" = 1 ] \
        || { echo "FAIL: the append is not exactly one new snapshot in the catalog" >&2; exit 1; }
    set -- $new
    [ "$2" = 1000 ] \
        || { echo "FAIL: the new snapshot records $2 added rows, expected 1000" >&2; exit 1; }
    echo "quickstart smoke: $after rows through PostgreSQL $major ($running); the catalog shows one new snapshot with 1000 added rows OK"
    ;;
collect)
    out=${2:?collect needs a new directory}
    label=${3:?collect needs a version label}
    major=${STOCK_PG_MAJOR:-19}
    base=$(pg_image "$major")
    mkdir "$out"
    work=$(mktemp -d)
    docker build -q -f "$DOCKER_DIR/Dockerfile" --build-arg "PG_IMAGE=$base" --target build -t anvai-lake:build . >/dev/null
    built=$(docker run --rm --entrypoint sh anvai-lake:build -c 'echo "$PG_MAJOR"')
    [ "$built" = "$major" ] \
        || { echo "FAIL: the build stage is PostgreSQL '$built', expected $major" >&2; exit 1; }
    container=$(docker create anvai-lake:build)
    mkdir "$work/stage"
    docker cp "$container:/out/." "$work/stage/"
    [ -n "$(find "$work/stage" -name anvai_lake_fdw.so)" ] && [ -n "$(find "$work/stage" -name lakehouse.control)" ] \
        || { echo "FAIL: the build stage did not install the module and its control file" >&2; exit 1; }
    arch=$(docker inspect --format '{{.Architecture}}' anvai-lake:build)
    os=$(docker run --rm --entrypoint sh anvai-lake:build -c '. /etc/os-release; echo "$ID$VERSION_ID"')
    tarball="$out/anvai-lake-fdw-$label-pg$major-$os-$arch.tar.gz"
    committed=$(git log -1 --format=%ct)
    [ -n "$committed" ] || { echo "FAIL: no commit time to date the tarball with" >&2; exit 1; }
    # The top-level entries, never "." itself: unpacked at /, an entry for
    # the archive root would set the mode and owner of /. Each command on
    # its own, so that a failing one stops the script.
    (cd "$work/stage" && tar --sort=name --owner=0 --group=0 --numeric-owner \
        --mtime="@$committed" -cf "$work/package.tar" -- *)
    gzip -n "$work/package.tar"
    mv "$work/package.tar.gz" "$tarball"
    tar -tzf "$tarball" > "$work/members"
    [ -s "$work/members" ] || { echo "FAIL: the tarball is empty" >&2; exit 1; }
    if grep -qxE '\.?/?' "$work/members"; then
        echo "FAIL: the tarball has an entry for its root" >&2; exit 1
    fi
    [ "$(member_times "$tarball")" = "$committed" ] \
        || { echo "FAIL: not every member of the tarball is dated with the commit ($committed)" >&2; exit 1; }
    check_notices "$tarball"
    python3 scripts/reader_conformance.py build "$work/candidate" >/dev/null
    cp "$work/candidate/pgdatalake-pg19-fdw-source-v1.zip" "$out/anvai-lake-fdw-$label-source.zip"
    (cd "$out" && sha256sum -- * > SHA256SUMS)
    ls -l "$out"
    ;;
verify)
    out=${2:?verify needs the directory collect wrote}
    (cd "$out" && sha256sum -c SHA256SUMS >/dev/null)
    tarball=$(ls "$out"/anvai-lake-fdw-*.tar.gz)
    [ "$(printf '%s\n' "$tarball" | grep -c .)" = 1 ] \
        || { echo "FAIL: $out does not hold exactly one tarball" >&2; exit 1; }
    # the major the tarball's name carries decides the image it is unpacked on
    major=$(basename "$tarball" | sed -n 's/^anvai-lake-fdw-.*-pg\([0-9][0-9]*\)-[^-]*-[^-]*\.tar\.gz$/\1/p')
    [ -n "$major" ] || { echo "FAIL: the tarball's name carries no PostgreSQL major: $tarball" >&2; exit 1; }
    base=$(pg_image "$major")
    container=$(docker run -d -e POSTGRES_PASSWORD=verify-password "$base")
    docker cp "$tarball" "$container:/tmp/package.tar.gz"
    mode=$(docker exec "$container" stat -c %a /)
    work=$(mktemp -d)
    dated=$(member_times "$tarball")
    [ "$(printf '%s\n' "$dated" | grep -c .)" = 1 ] && [ "$dated" -gt 1500000000 ] \
        || { echo "FAIL: the tarball's members do not carry one plausible date: $dated" >&2; exit 1; }
    failed=0
    docker exec "$container" tar -C / -xzf /tmp/package.tar.gz 2> "$work/tar.err" || failed=1
    if [ "$failed" = 1 ] || [ -s "$work/tar.err" ]; then
        cat "$work/tar.err" >&2
        echo "FAIL: unpacking the tarball failed or printed diagnostics" >&2; exit 1
    fi
    [ "$(docker exec "$container" stat -c %a /)" = "$mode" ] \
        || { echo "FAIL: unpacking the tarball changed the mode of /" >&2; exit 1; }
    # every unpacked file carries the date its member has
    tar -tzf "$tarball" | grep -v '/$' | sed 's|^|/|' > "$work/files"
    docker cp "$work/files" "$container:/tmp/package.files"
    # stat on its own, so that a listed file that is missing fails the check
    docker exec "$container" sh -c 'xargs -d "\n" stat -c %Y < /tmp/package.files > /tmp/package.times' \
        || { echo "FAIL: a file the tarball lists is not there after unpacking" >&2; exit 1; }
    found=$(docker exec "$container" sort -u /tmp/package.times)
    [ "$found" = "$dated" ] \
        || { echo "FAIL: the unpacked files are dated $(echo $found), their members $dated" >&2; exit 1; }
    i=0
    until docker exec "$container" env PGPASSWORD=verify-password psql -h 127.0.0.1 -U postgres -Atqc 'SELECT 1' >/dev/null 2>&1; do
        i=$((i + 1))
        [ "$i" -le 60 ] || { echo "FAIL: the plain PostgreSQL container did not start" >&2; exit 1; }
        sleep 1
    done
    version=$(docker exec "$container" psql -U postgres -v ON_ERROR_STOP=1 -Atqc \
        "CREATE EXTENSION lakehouse; SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'")
    [ "$version" = "0.1-fdw" ] \
        || { echo "FAIL: the unpacked package installed extension version '$version'" >&2; exit 1; }
    docker exec "$container" psql -U postgres -v ON_ERROR_STOP=1 -Atqc "SELECT lakehouse.version()" >/dev/null
    running=$(docker exec "$container" psql -U postgres -v ON_ERROR_STOP=1 -Atqc "SELECT current_setting('server_version_num')")
    [ "$((running / 10000))" = "$major" ] \
        || { echo "FAIL: the plain image runs PostgreSQL $((running / 10000)), the tarball is for $major" >&2; exit 1; }
    echo "package verify: unpacked over $base as a user would, / unchanged, extension 0.1-fdw created on PostgreSQL $running OK"
    ;;
*)
    echo "usage: $0 smoke | collect <new directory> <version label> | verify <directory> | notices <tarball> [<new directory>] | compose-env <major> | majors" >&2
    exit 2
    ;;
esac
