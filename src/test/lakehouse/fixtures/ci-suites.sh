# Sourced by the Bash integration steps. Call directly under errexit:
# using a function as an "if" condition disables errexit inside it.
run_fixture_pair() {
    local first second status=0
    "$1" &
    first=$!
    # Keep long JSON records from interleaving on the runner log.
    "$2" "${@:3}" > "$RUNNER_TEMP/$2.log" 2>&1 &
    second=$!
    # A bare wait or "wait pid1 pid2" can hide the first failure.
    wait "$first" || status=$?
    wait "$second" || status=$?
    cat "$RUNNER_TEMP/$2.log"
    return "$status"
}

predicate_checks() {
    local fixtures=src/test/lakehouse/fixtures options='' icu=()
    case "$1" in
        fork)
            options='-c shared_preload_libraries=lakehouse -c lakehouse.publisher_enabled=off -c lakehouse.scan_helper_server_limit=2'
            icu=(--require-icu)
            ;;
        pg17|pg18|pg19) ;;
        *) echo "Unknown predicate suite $1" >&2; return 1 ;;
    esac

    # These fixtures supply their own HTTP origins. Keep their helper
    # permits, cache state and parallel workers off the main postmaster.
    export PGHOST="$RUNNER_TEMP/predicate-smoke" PGPORT=52602
    mkdir -m 700 "$PGHOST"
    initdb -D "$PGHOST/data" -A trust -U "$PGUSER" --no-locale
    pg_ctl -D "$PGHOST/data" -l "$PGHOST/server.log" \
        -o "-k $PGHOST -p $PGPORT -c listen_addresses='' $options" -w start
    trap 'pg_ctl -D "$PGHOST/data" -m fast -w stop' EXIT

    python3 "$fixtures/text-order-pushdown-check.py" "${icu[@]}"
    python3 "$fixtures/fixture_suite.py" pushdown
    python3 "$fixtures/condition-pushdown-check.py"
    python3 "$fixtures/metadata-aggregates-check.py"
    python3 "$fixtures/top-n-pruning-check.py"
    python3 "$fixtures/membership-reduction-check.py"
    python3 "$fixtures/role-dependent-filters-check.py"
    python3 "$fixtures/narrow-kinds-check.py"
    python3 "$fixtures/wide-kinds-check.py"
    python3 "$fixtures/in-list-join-pruning-check.py"
    # On the two shorter stock jobs the main suite covers the remaining
    # predicates. Only PG19 and the fork exercise Bloom writes.
    if [[ "$1" == fork || "$1" == pg19 ]]; then
        python3 "$fixtures/managed-membership-check.py"
        python3 "$fixtures/start-value-pushdown-check.py" "${icu[@]}"
        python3 "$fixtures/bloom-pushdown-check.py"
        python3 "$fixtures/bloom-writer-check.py"
        python3 "$fixtures/page-skipping-check.py"
    fi
}

start_publisher() {
    export PGHOST="$RUNNER_TEMP/$1-smoke" PGPORT="$2"
    export SERVER_LOG="$PGHOST/server.log"
    mkdir -m 700 "$PGHOST"
    initdb -D "$PGHOST/data" -A trust -U "$PGUSER" --no-locale
    # Reload and deadline tests change these settings through ALTER SYSTEM.
    # Command-line overrides would prevent reloads from taking effect.
    local settings=""
    if [[ "$1" == scope || "$1" == discovery ]]; then
        settings="-c lakehouse.publish_max_lag=$3 -c lakehouse.publish_max_delay=$4"
    else
        printf '%s\n' "lakehouse.publish_max_lag = $3" "lakehouse.publish_max_delay = $4" >> "$PGHOST/data/postgresql.conf"
    fi
    pg_ctl -D "$PGHOST/data" -l "$SERVER_LOG" \
        -o "-k $PGHOST -p $PGPORT -c listen_addresses='' -c shared_preload_libraries=lakehouse -c lakehouse.publisher_enabled=on -c lakehouse.publish_database=postgres $settings" -w start
    trap 'pg_ctl -D "$PGHOST/data" -m fast -w stop' EXIT
}

stop_publisher() {
    pg_ctl -D "$PGHOST/data" -m fast -w stop
    trap - EXIT
}

publisher_checks() {
    start_publisher scope 52596 2 5
    sh src/test/lakehouse/fixtures/publisher-scope-check.sh
    stop_publisher

    # a table opts out while the worker waits on another one
    start_publisher discovery 52603 1 5
    python3 src/test/lakehouse/fixtures/publisher-discovery-check.py
    stop_publisher

    start_publisher reload 52600 600 300
    sh src/test/lakehouse/fixtures/publisher-reload-check.sh
    stop_publisher

    start_publisher deadline 52601 30 5
    sh src/test/lakehouse/fixtures/publisher-deadline-check.sh
    # PyIceberg reads a staged append (M2 gate). The fixture proves the
    # manual path and must refuse to run beside the publisher worker:
    # first prove that refusal on this server, whose worker is on
    python3 -m venv "$PDI_VENV"
    "$PDI_VENV/bin/pip" install --quiet 'pyiceberg[pyarrow]==0.10.0' 'pyarrow==20.0.0' 's3fs==2026.9.0'
    # the three pins leave their dependencies to the resolver: record them
    "$PDI_VENV/bin/pip" freeze
    guard_rc=0
    sh src/test/lakehouse/fixtures/staged-publish-check.sh > "$RUNNER_TEMP/staged-guard.log" 2>&1 || guard_rc=$?
    cat "$RUNNER_TEMP/staged-guard.log"
    [ "$guard_rc" -ne 0 ] || { echo "FAIL: the staged-publish fixture ran beside a publisher worker"; exit 1; }
    grep -q 'lakehouse publisher worker(s) running' "$RUNNER_TEMP/staged-guard.log"
    stop_publisher
    unset SERVER_LOG
    # a standby session cannot register the publisher (04b, 06i's hold)
    mkdir -m 700 "$RUNNER_TEMP/standby-smoke"
    sh src/test/lakehouse/fixtures/publisher-standby-check.sh "$RUNNER_TEMP/standby-smoke" 52597
}
