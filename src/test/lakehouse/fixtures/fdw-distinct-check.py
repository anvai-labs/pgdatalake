"""Explicit full-domain distinct statistics on a UUID-scoped Iceberg pin."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

sampling = import_module("fdw-sampling-check")


class HeldCatalog(dict):
    """Keep the table response pending until the cancelled backend exits."""

    def __init__(self, objects):
        super().__init__(objects)
        self.pending = Event()
        self.cancelled = True
        self.release = Event()
        self.release.set()

    def __getitem__(self, key):
        if key.startswith('/v1/local/') and not self.release.is_set():
            self.pending.set()
            self.release.wait(15)
            if self.cancelled:
                return None
        return super().__getitem__(key)


def cancel_refresh(sql, call, objects, calls):
    start = len(calls)
    objects.release.clear()
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(sql, call, app='held_distinct', error='57014')
        try:
            assert objects.pending.wait(10), calls[start:]
            assert sql("SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                       "WHERE application_name='held_distinct' AND state='active'") == 't'
            task.result(timeout=5)
        finally:
            objects.release.set()
    assert not any(p.startswith('/warehouse/') for _, p in calls[start:]), calls[start:]


# The columns of `edges` that a twin of it holds as int. The mixed one has both
# widths on each side of every pair and triple below.
TWINS = {
    "narrow_edges": ["signed", "at_limit", "over_limit", "empty_key", "narrow", "constant_per_key",
                     "changing", "sparse", "block_id", "rare"],
    "mixed_edges": ["at_limit", "narrow", "changing", "sparse"],
}


def edge_objects(directory, identity, name="edges", ints=()):
    # Reversed, overlapping domains at and immediately above capacity.
    low = -(1 << 31) if "signed" in ints else -(1 << 63)
    fields = [{"id": i, "name": column, "type": "long", "required": False}
              for i, column in enumerate(["signed", "at_limit", "over_limit", "empty_key", "narrow"], 1)]
    base = 1 << 14
    edges = [None, low, -low - 1, 0]
    files = [{"id": f"edge-{part}.parquet", "physical_fields": fields,
              "data_sequence_number": 1, "row_group_size": 2048,
              "rows": [(edges[i % 4], i % base, i, None, i % 3) for i in domain]}
             for part, domain in enumerate([range(base), range(base, 0, -1)])]
    # The deleted row exceeds the smallint range. Live NULLs and the
    # physical slot of the delete must be skipped before narrowing.
    files[0]["rows"][:0] = [(None, 0, 0, None, 50000)]
    # Identical marginal frequencies, different conditional distributions.
    # Second observations arrive in reverse order across a file boundary.
    for column in ["constant_per_key", "changing", "sparse", "block_id", "rare"]:
        fields.append({"id": len(fields) + 1, "name": column, "type": "long", "required": False})
    for part, file in enumerate(files):
        file["rows"] = [row + (key % 2, (key + part) % 2,
                              None if key % 4 == 0 or (part and key % 8 == 3) else int(part and key % 8 == 1),
                              key // 4, (key // 4 + int(part and key % 4 == 0)) % 2)
                        for row in file["rows"] for key in [row[1]]]
    for field in fields:
        field["type"] = "int" if field["name"] in ints else "long"
    vector = {
        "table": {"table_uuid": identity, "snapshot_id": "502", "schema_id": 1,
                  "ref": "main", "format_version": 2, "partition_spec": []},
        "schema": fields, "data_files": files, "position_deletes": [{"data_file": "edge-0.parquet", "positions": [0],
                              "data_sequence_number": 2}], "equality_deletes": [],
    }
    location = f"s3://warehouse/sampling/{name}"
    pointer = sampling.materialize(vector, directory, location)
    objects = {f"/warehouse/sampling/{name}/{p.relative_to(directory)}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    objects[f"/v1/local/namespaces/sampling/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata/{pointer.name}",
        "metadata": json.loads(pointer.read_text())}).encode()
    return objects


def check_edges(sql, endpoint, identity):
    sql(f"""
        CREATE SERVER edge_srv FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
           storage_root 's3://warehouse/sampling/edges', expected_table_uuid '{identity}',
           catalog_prefix 'local', s3_region 'us-east-1');
        CREATE USER MAPPING FOR CURRENT_USER SERVER edge_srv OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE edges (signed bigint, at_limit bigint, over_limit bigint, empty_key bigint, narrow smallint,
                                    constant_per_key bigint, changing bigint, sparse bigint, block_id bigint, rare bigint)
          SERVER edge_srv OPTIONS (table 'sampling.edges', snapshot_id '502');
        ANALYZE edges;
    """)
    assert sql("SELECT count(DISTINCT narrow) FROM edges") == '3'
    assert sql("SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['narrow'], 8)") == (
        'narrow|502|2|32768|32768|3|t')
    # Bootstrap a deliberately incompatible mapping without asking
    # ANALYZE to convert the live signed extrema first.
    sql("""CREATE FOREIGN TABLE incompatible (signed integer)
           SERVER edge_srv OPTIONS (table 'sampling.edges', snapshot_id '502');
           SELECT pg_catalog.pg_restore_attribute_stats(
             'schemaname', 'public', 'relname', 'incompatible', 'attname', 'signed',
             'inherited', false, 'n_distinct', 11::real)""")
    sql("SELECT * FROM lakehouse.refresh_distinct('incompatible', ARRAY['signed'], 8)", error='22003')
    assert sql("SELECT n_distinct FROM pg_stats WHERE tablename='incompatible'") == '11'
    rows = sql("""SELECT * FROM lakehouse.refresh_distinct('edges',
                  ARRAY['empty_key', 'over_limit', 'at_limit', 'signed'], 8)""").splitlines()
    assert rows[0] == 'empty_key|502|2|32768|0|0|t', rows
    assert rows[1].startswith('over_limit|502|2|32768|32768|') and rows[1].endswith('|f'), rows
    assert 16385 <= int(rows[1].split('|')[5]) < 17000
    assert rows[2:] == ['at_limit|502|2|32768|32768|16384|t',
                        'signed|502|2|32768|24576|3|t'], rows


def check_shadows(sql, calls, base, observe, sparse, selected, triples):
    # Pulled-up EXISTS and NOT EXISTS count left rows only. A NULL
    # component survives NOT EXISTS. Reversing refresh order must not
    # reverse the preserved side.
    exists = ("SELECT f.block_id FROM edges f WHERE f.rare=0 AND EXISTS "
              "(SELECT FROM calendar_keys d WHERE d.at_limit=0 AND "
              "f.block_id=d.block_id AND d.changing=f.sparse)")
    membership = [exists, exists.replace("AND EXISTS", "AND NOT EXISTS")]
    truth = [int(sql("SELECT count(*) FROM (" + q + ") s")) for q in membership]
    assert truth == [5, 16379], truth
    for order in [triples, selected + sparse.replace("'sparse'", "'sparse','rare'")]:
        messages = []
        start = len(calls)
        normal = sql(base + order + "".join("EXPLAIN (FORMAT JSON) " + q + ";" for q in membership))
        work = len(calls) - start
        start = len(calls)
        shadow = sql(base + observe + order + "".join(
            "EXPLAIN (FORMAT JSON) " + q + ";" for q in membership), messages=messages)
        assert normal == shadow and len(calls) - start == work
        observed = re.findall(r"membership shadow (semi|anti) rows=(\d+) shared_keys=(\d+)",
                              "\n".join(messages))
        assert observed == [("semi", "5", "2"), ("anti", "16379", "2")], observed

    scalar = "SELECT count(*),count(sparse),sum(sparse) FROM edges WHERE rare=0;"
    observe_scan = base + "SET LOCAL lakehouse.reader_shadow=on;"
    plain_scan = "SELECT sparse FROM edges WHERE rare=0;"
    for query_text, kind in [(scalar, "scalar"), (plain_scan, "filter")]:
        messages = []
        start = len(calls)
        scan_answer = sql(base + query_text, messages=messages)
        reads = sorted(calls[start:])
        assert not any("reader shadow" in m for m in messages)
        start = len(calls)
        assert sql(observe_scan + query_text, messages=messages) == scan_answer
        assert reads and sorted(calls[start:]) == reads
        log = [m for m in messages if "reader shadow" in m]
        assert len(log) == 1 and f"reader shadow {kind} " in log[0], log
        assert "survivors=16384 nonnull=10240" in log[0], log
        assert "tasks=2 tiles=1" in log[0] and "retained_bytes=131072" in log[0], log
        explain = "EXPLAIN (FORMAT JSON) " + query_text
        assert sql(base + explain) == sql(observe_scan + explain)

    for skipped in [scalar.replace("sum(sparse)", "sum(DISTINCT sparse)"),
                    scalar.replace("rare=0", "rare>0"), plain_scan[:-1] + " LIMIT 1",
                    "DECLARE short_read CURSOR FOR " + plain_scan +
                    " FETCH 1 FROM short_read; CLOSE short_read;"]:
        messages = []
        assert sql(base + skipped) == sql(observe_scan + skipped, messages=messages)
        assert not any("reader shadow" in m for m in messages)


def check_join_counts(sql, calls):
    # Distinct pins. The filtered dimension spans many more keys than
    # the fact. Both have deletes and dimension keys can repeat.
    sql("""CREATE FOREIGN TABLE sale_keys (sensor integer, bucket bigint)
             SERVER scoped OPTIONS (table 'sampling.events', snapshot_id '501');
           CREATE FOREIGN TABLE calendar_keys (at_limit integer, block_id bigint, changing bigint)
             SERVER edge_srv OPTIONS (table 'sampling.edges', snapshot_id '502');
           ANALYZE sale_keys; ANALYZE calendar_keys;
           GRANT SELECT ON sale_keys, calendar_keys TO reader;
           GRANT USAGE ON FOREIGN SERVER edge_srv TO reader""")
    if int(sql("SHOW server_version_num")) < 190000:
        # PostgreSQL 18 and older have no planner extension state: the estimates and
        # their capture are not built, and none of their settings exists.
        for name in ("join_count_mode", "join_count_estimates", "join_count_capture", "join_count_session",
                     "join_count_shadow", "reader_shadow"):
            try:
                sql(f"SHOW lakehouse.{name}")
            except RuntimeError as error:
                assert f'unrecognized configuration parameter "lakehouse.{name}"' in str(error), error
            else:
                raise AssertionError(f"lakehouse.{name} exists before PostgreSQL 19")
        return
    assert sql("SHOW lakehouse.join_count_mode") == "off"
    assert sql("SELECT count(*) FROM pg_settings WHERE name IN "
               "('lakehouse.join_count_shadow','lakehouse.join_count_estimates')") == "0"
    sql("SET lakehouse.join_count_mode=on", error="22023")
    sql("SET ROLE reader; SET lakehouse.join_count_mode=estimate", error="42501")
    assert sql("SET lakehouse.join_count_mode=estimate; BEGIN; "
               "SET LOCAL lakehouse.join_count_mode=shadow; SHOW lakehouse.join_count_mode; "
               "ROLLBACK; SHOW lakehouse.join_count_mode; RESET lakehouse.join_count_mode; "
               "SHOW lakehouse.join_count_mode").splitlines() == ["shadow", "estimate", "off"]
    assert sql("SHOW lakehouse.reader_shadow") == "off"
    sql("ALTER ROLE reader SET lakehouse.reader_shadow=on", error="22023")
    setup = """BEGIN;
        SET LOCAL max_parallel_workers_per_gather=0;
        SET LOCAL lakehouse.stats_source=recorded;
        SET LOCAL lakehouse.join_key_pruning=off;
        SET LOCAL lakehouse.join_count_mode=estimate;
        SELECT * FROM lakehouse.refresh_distinct('sale_keys', ARRAY['sensor'], 64);
        SELECT * FROM lakehouse.refresh_distinct('calendar_keys', ARRAY['at_limit','block_id'], 8);
    """
    query = "SELECT f.sensor FROM sale_keys f JOIN calendar_keys d ON f.sensor=d.at_limit WHERE d.block_id=0"
    actual = int(sql(f"SELECT count(*) FROM ({query}) s"))
    # The deleted extra copy of key zero would add tens of thousands.
    assert actual == 2 * sum(i % 7 <= 3 for i in range(20000, 360000)), actual

    def plans(prefix, queries):
        text = sql(prefix + "".join(
            "SELECT 'plan-start'; EXPLAIN (FORMAT JSON) " + q + ";" for q in queries))
        return [json.loads(part)[0]["Plan"]["Plan Rows"] for part in text.split("plan-start\n")[1:]]

    # Capture existing scans only when both actually run to exhaustion.
    plain = setup.split("SELECT *", 1)[0]
    capture = plain + "SET LOCAL lakehouse.join_count_capture=on;"
    sales = "SELECT sum(sensor) FROM sale_keys;"
    dates = "SELECT sum(block_id),sum(at_limit) FROM calendar_keys;"
    baseline = plans(plain, [query])
    assert baseline != [actual]
    assert plans(plain + sales + dates, [query]) == baseline
    for incomplete in ["SELECT sensor FROM sale_keys LIMIT 1;",
                       "SELECT sum(sensor) FROM sale_keys WHERE sensor > 0;",
                       "SAVEPOINT nested;" + sales + "RELEASE nested;"]:
        assert plans(capture + dates + incomplete, [query]) == baseline
    # A top N leaves out rows of the files it reads. The same scan is complete without it.
    best = "SELECT sensor FROM sale_keys ORDER BY sensor LIMIT 5"
    cut = capture + "SET LOCAL lakehouse.top_n_pruning=on;"
    scan = json.loads(sql(cut + "SELECT 'plan-start'; EXPLAIN (ANALYZE, FORMAT JSON) " + best).split("plan-start\n")[1])[0]["Plan"]
    while "Plans" in scan:
        scan, = scan["Plans"]
    # Nothing but the rows tells that this scan is not complete.
    assert scan["Iceberg rows skipped by top N"] > 0 == scan["Iceberg files skipped by top N"] == scan["Iceberg row groups pruned"], scan
    assert plans(capture + dates + best + ";", [query]) == [actual]
    assert plans(cut + dates + best + ";", [query]) == baseline
    # Nor is a reduced scan complete. No statement with GROUP BY is captured.
    sql("ALTER FOREIGN TABLE sale_keys ALTER sensor SET NOT NULL")
    groups = "SELECT sensor FROM sale_keys GROUP BY sensor HAVING count(DISTINCT bucket) > 1"
    strict = plans(plain, [query])
    for settings in (plain, capture):
        settings += "SET LOCAL lakehouse.membership_reduction=on;"
        text = sql(settings + "SELECT 'plan-start'; EXPLAIN (ANALYZE, FORMAT JSON) " + groups)
        assert "Iceberg membership rows read" in text, text
        assert plans(settings + dates + groups + ";", [query]) == strict, settings
    sql("ALTER FOREIGN TABLE sale_keys ALTER sensor DROP NOT NULL")
    start = len(calls)
    plans(plain + sales + dates, [])
    reads = len(calls) - start
    start = len(calls)
    captured = plans(capture + sales + dates, [query])
    assert captured == [actual], (captured, actual)
    assert reads > 0 and len(calls) - start == reads
    committed = "SET lakehouse.join_count_session=on;" + capture + dates + sales + "COMMIT;"
    assert plans(committed + plain, [query]) == [actual]
    partial = "DECLARE short_read CURSOR FOR SELECT sensor FROM sale_keys; FETCH 1 FROM short_read; CLOSE short_read;"
    assert plans(committed + capture + partial, [query]) == [actual]
    assert plans(capture + partial + sales + dates, [query]) == [actual]
    assert plans(committed + capture + sales, [query]) == baseline

    # psql's escaped semicolon keeps both reads in one simple query.
    settings = capture.replace("BEGIN;", "").replace("SET LOCAL", "SET")
    batch = sales.replace(";", r" \; ") + dates.replace(";", r" \; ")
    keep = settings + "SET lakehouse.join_count_session=on;"
    assert plans(keep + sales + dates + plain, [query]) == baseline
    assert plans(settings + batch, [query]) == baseline
    assert plans(keep + batch + "SELECT 1;" + plain, [query]) == [actual]
    one_message = settings + batch + r"SELECT 'plan-start' \; EXPLAIN (FORMAT JSON) " + query
    assert json.loads(sql(one_message).split("plan-start\n")[1])[0]["Plan"]["Plan Rows"] == actual

    control = [query + " AND f.sensor=1", query.replace(" JOIN ", " LEFT JOIN ").replace(
        " WHERE d.block_id=0", " AND d.block_id=0"), query.replace("block_id", "changing")]
    native = plans(setup + "SET LOCAL lakehouse.join_count_mode=off;", [query, *control])
    assert native[0] != actual, (native, actual)
    start = len(calls)
    plans(setup, [])
    refresh = len(calls) - start
    start = len(calls)
    checked = plans(setup, [query, query.replace("block_id=0", "block_id=100"), *control])
    assert checked == [actual, 1, *native[1:]], (checked, native, actual)
    assert refresh > 0 and len(calls) - start == refresh
    opposite = ("SELECT f.sensor FROM calendar_keys d JOIN sale_keys f "
                "ON d.at_limit=f.sensor WHERE 0=d.block_id")
    assert plans(setup, [opposite]) == [actual]

    # Gate 2 observes complete counts without changing sizing or fetching
    # statistics. Check both orientations and zero before the host floor.
    disabled = "SET LOCAL lakehouse.join_count_mode=off; SET LOCAL client_min_messages=debug1;"
    observe = "SET LOCAL lakehouse.join_count_mode=shadow;"
    empty = query.replace("block_id=0", "block_id=100")
    cases = [query, opposite, empty, *control, query.replace("f.sensor=d", "f.bucket=d")]

    def observe_plans(prefix, queries):
        messages = []
        start = len(calls)
        text = sql(prefix + "".join(
            "SELECT 'plan-start'; EXPLAIN (FORMAT JSON) " + q + ";" for q in queries),
            messages=messages)
        documents = [json.loads(part) for part in text.split("plan-start\n")[1:]]
        seen = re.findall(r"join shadow host=([0-9.e+]+) lower=(\d+) upper=(\d+)",
                          "\n".join(messages))
        return documents, seen, len(calls) - start

    normal, hidden, requests = observe_plans(setup + disabled, cases)
    shadow, reported, work = observe_plans(setup + disabled + observe, cases)
    assert normal == shadow and not hidden and work == requests == refresh
    assert reported == [(str(doc[0]["Plan"]["Plan Rows"]), str(n), str(n))
                        for doc, n in zip(normal, [actual, actual, 0])], reported
    # Collect both inputs without ever enabling live estimates. Discard
    # shadow evidence at commit, even with session retention enabled.
    probe = plain.replace("=estimate;", "=shadow;") + (
        "SET LOCAL client_min_messages=debug1; SET LOCAL lakehouse.join_count_capture=on;")
    shadow_queries = [query, opposite, empty]
    for scans in [sales + dates, dates + sales]:
        ref, silent, cost = observe_plans(plain + disabled + scans, shadow_queries)
        seen, diagnostics, work = observe_plans(probe + scans, shadow_queries)
        assert seen == ref and not silent and work == cost > 0
        assert diagnostics == reported, diagnostics
        assert plans(probe + scans + "SET LOCAL lakehouse.join_count_mode=estimate;",
                     [query]) == baseline
    assert not observe_plans(probe + dates + partial, [query])[1]
    # A cursor can consume all batches between two assignments. Neither
    # restoring the mode before CLOSE nor COMMIT may promote those counts.
    def moved(start_mode, during, restore):
        return (f"SET LOCAL lakehouse.join_count_mode={start_mode}; "
                "DECLARE moving CURSOR FOR SELECT sensor FROM sale_keys; "
                f"SET LOCAL lakehouse.join_count_{during}; MOVE FORWARD ALL FROM moving; "
                f"SET LOCAL lakehouse.join_count_{restore}; CLOSE moving;")

    for during, restore in [("mode=shadow", "mode=estimate"), ("mode=off", "mode=estimate"),
                            ("capture=off", "capture=on")]:
        scans = capture + dates + moved("estimate", during, restore)
        assert plans(scans, [query]) == baseline, during
        assert plans("SET lakehouse.join_count_session=on;" + scans + "COMMIT;" + plain,
                     [query]) == baseline, during
    assert not observe_plans(probe + dates + moved("shadow", "mode=estimate", "mode=shadow"), [query])[1]
    # A catalog change of an unrelated table also discards counts that are
    # being collected. The plan then has its ordinary estimate.
    sql("CREATE TABLE bystander (i int)")
    for change, expected in [("", [actual]),
                             ("ALTER TABLE bystander RENAME TO renamed;", baseline)]:
        scans = (capture + dates + "DECLARE held CURSOR FOR SELECT sensor FROM sale_keys; "
                 "MOVE 1 FROM held;" + change + "MOVE FORWARD ALL FROM held; CLOSE held;")
        assert plans(scans, [query]) == expected, change
    # Invalidate either side even when the OID and column names survive.
    for rel in ["sale_keys", "calendar_keys"]:
        ddl = (f"ALTER FOREIGN TABLE {rel} RENAME TO changed; "
               f"ALTER FOREIGN TABLE changed RENAME TO {rel};")
        assert not observe_plans(probe + dates + sales + ddl, [query])[1], rel
    # Off -> shadow must not complete a half capture with a retained pair.
    assert not observe_plans(committed + "COMMIT;" + probe + sales, [query])[1]
    assert not observe_plans("SET lakehouse.join_count_session=on;" + probe + dates + sales +
                             "COMMIT;" + probe, [query])[1]
    # Two bindings to the same position-deleted pin. Each live block
    # contains four copies per parity on both sides.
    left = "SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['block_id','constant_per_key'],8);"
    right = "SELECT * FROM lakehouse.refresh_distinct('calendar_keys', ARRAY['block_id','changing'],8);"
    joint = ("SELECT f.block_id FROM edges f JOIN calendar_keys d "
             "ON f.block_id=d.block_id AND d.changing=f.constant_per_key")
    flipped = ("SELECT f.block_id FROM calendar_keys d JOIN edges f "
               "ON f.constant_per_key=d.changing AND d.block_id=f.block_id")
    truth = int(sql("SELECT count(*) FROM (" + joint + ") j"))
    assert truth == 4096 * 2 * 4 * 4
    trials = [joint, flipped, joint.replace("d.changing", "d.at_limit"),
              joint.replace(" JOIN ", " LEFT JOIN "), joint.split(" AND ")[0],
              joint + " WHERE d.block_id=0", joint + " WHERE f.block_id>0",
              joint.replace("d.block_id AND d.changing", "d.changing AND d.block_id")]
    base = plain + disabled
    both = base + observe + left + right
    original, silent, reads = observe_plans(base + left + right, trials)
    observed, bounds, traffic = observe_plans(both, trials)
    assert observed == original and not silent and traffic == reads > 0
    assert bounds == [(str(doc[0]["Plan"]["Plan Rows"]), str(truth), str(truth))
                      for doc in original[:2]], bounds
    assert not observe_plans(base + observe + left, [joint])[1]
    assert observe_plans(base + observe + right + left, [joint])[1] == bounds[:1]
    for change in ["SET LOCAL lakehouse.join_count_mode=estimate;", "SAVEPOINT nested;",
                   "ALTER FOREIGN TABLE edges OPTIONS (SET snapshot_id '503');",
                   "COMMIT;" + base + observe]:
        assert not observe_plans(both + change, [joint])[1], change
    # Each at_limit value identifies a distinct pair. With 16384 pairs
    # the replacement exceeds the budget. Neither summary may be used.
    overflow = both + left.replace("constant_per_key", "at_limit")
    assert not observe_plans(overflow, [joint, joint.replace("constant_per_key", "at_limit")])[1]
    nulls = observe_plans(both.replace("constant_per_key", "empty_key"),
                          [joint.replace("constant_per_key", "empty_key")])[1]
    assert len(nulls) == 1 and nulls[0][1:] == ("0", "0"), nulls
    assert sql("SELECT count(*) FROM (" + joint.replace("constant_per_key", "empty_key")
               + ") j") == "0"

    # Filter the third column on both bindings to snapshot 502.
    # In block zero rare=0 leaves four sparse=0 and one sparse=1.
    # The two live calendar rows for key zero have opposite parity.
    sparse = left.replace("constant_per_key", "sparse")
    selected = right.replace("'changing'", "'changing','at_limit'")
    triples = sparse.replace("'sparse'", "'sparse','rare'") + selected
    pair = joint.replace("constant_per_key", "sparse")
    filtered = pair + " WHERE f.rare=0 AND d.at_limit=0"
    reverse = flipped.replace("constant_per_key", "sparse") + " WHERE 0=d.at_limit AND 0=f.rare"
    # In this block only a NULL sparse key survives rare=1.
    selections = [filtered, reverse, filtered.replace("rare=0", "rare=1")]
    counts = [int(sql("SELECT count(*) FROM (" + q + ") j")) for q in selections]
    assert counts == [5, 5, 0], counts
    ready = base + observe + triples
    _, silent, refresh_only = observe_plans(ready, [])
    original, hidden, reads = observe_plans(base + triples, selections)
    observed, bounds, traffic = observe_plans(ready, selections)
    assert observed == original and not hidden and not silent
    assert traffic == reads == refresh_only > 0
    assert bounds == [(str(doc[0]["Plan"]["Plan Rows"]), str(n), str(n))
                      for doc, n in zip(original, counts)], (bounds, counts)
    check_shadows(sql, calls, base, observe, sparse, selected, triples)
    refused = [pair, pair + " WHERE f.rare=0", pair + " WHERE d.at_limit=0",
               filtered.replace("rare=0", "rare>0"), filtered.replace("rare", "changing"),
               filtered + " AND d.changing>0", filtered + " AND f.changing>d.changing"]
    assert not observe_plans(ready, refused)[1]
    for change in [sparse, right, "SAVEPOINT nested;",
                   "ALTER FOREIGN TABLE calendar_keys OPTIONS (SET snapshot_id '503');",
                   "ALTER SERVER edge_srv OPTIONS (SET expected_table_uuid '" + str(uuid4()) + "');"]:
        assert not observe_plans(ready + change, [filtered, pair])[1], change
    # Every at_limit appears once per side at changing=0. All 16384
    # distinct matching pairs survive the filter, above the candidate cap.
    wide = right.replace("'changing'", "'at_limit','changing'")
    many = ("SELECT f.block_id FROM edges f JOIN calendar_keys d "
            "ON f.block_id=d.block_id AND f.at_limit=d.at_limit WHERE f.changing=0 AND d.changing=0")
    assert sql("SELECT count(*) FROM (" + many + ") j") == "16384"
    ready = base + observe + wide.replace("calendar_keys", "edges") + wide
    few = many.replace("d.changing=0", "d.changing=2")
    assert not observe_plans(ready, [many])[1]
    reports = observe_plans(ready, [few])[1]
    assert len(reports) == 1 and reports[0][1:] == ("0", "0"), reports

    # The selector reduces events to one row, but the limit applies
    # before filtering. A truncated refresh must not report even zero.
    large = ("ALTER FOREIGN TABLE events OPTIONS (ADD snapshot_id '501');"
             "SELECT * FROM lakehouse.refresh_distinct('events', ARRAY['bucket','sensor','serial_id'], 64);")
    narrow = ("SELECT f.bucket FROM events f JOIN calendar_keys d "
              "ON f.bucket=d.block_id AND f.sensor=d.changing WHERE f.serial_id=20000 AND d.at_limit=0")
    assert not observe_plans(base + observe + large + selected, [narrow])[1]

    # Only the current mode applies, in either transition direction.
    switched, diagnostics, _ = observe_plans(setup + observe + "SET LOCAL client_min_messages=debug1;", [query])
    assert diagnostics == reported[:1] and switched == normal[:1]
    sized, hidden, _ = observe_plans(setup + observe + "SET LOCAL lakehouse.join_count_mode=estimate; "
                                      "SET LOCAL client_min_messages=debug1;", [query])
    assert not hidden and sized[0][0]["Plan"]["Plan Rows"] == actual
    # A flag alone cannot populate either side. No reading on demand.
    _, absent, work = observe_plans(plain + disabled + observe, [query])
    assert not absent and not work
    assert not observe_plans(setup.replace("mode=estimate", "mode=off") + disabled + observe,
                             [query])[1]
    assert sql(setup + disabled + observe + "SELECT count(*) FROM (" + query +
               ") shadow_join").splitlines()[-1] == str(actual)
    for change in ("SET LOCAL ROLE reader;", "SAVEPOINT nested;",
                   "ALTER FOREIGN TABLE calendar_keys OPTIONS (SET snapshot_id '503');",
                   "ALTER SERVER edge_srv OPTIONS (SET expected_table_uuid '" + str(uuid4()) + "');",
                   "SET LOCAL plan_cache_mode=force_generic_plan; PREPARE probe(bigint) AS "
                   + query.replace("block_id=0", "block_id=$1") + ";"):
        command = "EXECUTE probe(0)" if "PREPARE" in change else query
        assert not observe_plans(setup + disabled + observe + change, [command])[1]

    assert plans(setup + "SAVEPOINT nested;", [query]) == native[:1]
    assert plans(setup + "SET LOCAL ROLE reader;", [query]) == native[:1]
    assert plans(setup + "ALTER SERVER edge_srv OPTIONS (SET warehouse 'changed');",
                 [query]) == native[:1]
    # Replacing a synopsis with an over-budget one must forget the old keys.
    for replacement in ["'sale_keys', ARRAY['bucket']",  # 34,000 distinct
                        "'sale_keys', ARRAY['sensor','bucket']"]:  # 340,000 rows
        assert plans(setup + f"SELECT * FROM lakehouse.refresh_distinct({replacement}, 64);",
                     [query]) == native[:1]
    # More than 4,096 matching rows on the dimension even though the
    # dimension itself fits. Compare with the same refreshed statistics.
    wide = setup.replace("'block_id'", "'changing'")
    assert plans(wide, [control[2]]) == plans(
        wide + "SET LOCAL lakehouse.join_count_mode=off;", [control[2]])
    for mode in ["force_generic_plan", "force_custom_plan"]:
        prepared = (f"SET LOCAL plan_cache_mode={mode}; PREPARE measured(bigint) AS "
                    + query.replace("block_id=0", "block_id=$1") + ";")
        assert plans(setup + prepared, ["EXECUTE measured(0)"]) == plans(
            setup + "SET LOCAL lakehouse.join_count_mode=off;" + prepared, ["EXECUTE measured(0)"])
    # Sizing must preserve pruning and cached plans must respect role changes.
    pruning = setup + "SET LOCAL lakehouse.join_key_pruning=on;"
    clustered = pruning.replace("'sale_keys', ARRAY['sensor']", "'edges', ARRAY['block_id']")
    clustered_query = query.replace("sale_keys", "edges").replace("sensor", "block_id")
    for mode in ("off", "estimate"):
        text = sql(clustered + f"SET LOCAL lakehouse.join_count_mode={mode};"
                   f"PREPARE clustered AS {clustered_query};"
                   "SELECT 'plan-start'; EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) EXECUTE clustered")
        plan = json.loads(text.split("plan-start\n")[1])[0]["Plan"]
        assert plan["Node Type"] == "Hash Join" and plan["Actual Rows"] == 64, mode
        probe = plan["Plans"][0]
        assert probe.get("Iceberg completed join bound") and probe["Actual Rows"] < 32768, mode
        if mode == "estimate":
            assert plan["Plan Rows"] == 64, plan["Plan Rows"]
    # RELOID callbacks for unrelated pg_class updates must leave
    # completed summaries intact. Either input must still fence the pair.
    for rel, expected in [("edges", actual), ("sale_keys", native[0]),
                          ("calendar_keys", native[0])]:
        result = plans(pruning + f"ALTER FOREIGN TABLE {rel} RENAME TO renamed;"
                       f"ALTER FOREIGN TABLE renamed RENAME TO {rel};", [query])
        assert result == [expected], (rel, result, expected)
    # Reuse the same two summaries across grouped queries. Compare the
    # input to grouping, not the number of groups produced.
    grouped = query + " GROUP BY f.sensor"
    rollup = query + " GROUP BY ROLLUP(f.sensor)"

    def grouped_rows(mode):
        statements = [grouped, grouped.replace("block_id=0", "block_id=100"), rollup]
        text = sql(pruning + f"SET LOCAL lakehouse.join_count_mode={mode};" + "".join(
            "SELECT 'plan-start'; EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + q + ";"
            for q in statements))
        rows = []
        for part in text.split("plan-start\n")[1:]:
            node = json.loads(part)[0]["Plan"]
            while "Join Type" not in node:
                node, = node["Plans"]
            rows.append((node["Plan Rows"], node["Actual Rows"]))
        return rows

    ordinary = grouped_rows("off")
    assert ordinary[0][0] != actual and ordinary[2][0] != actual, ordinary
    sized_groups = grouped_rows("estimate")
    assert sized_groups == [(actual, actual), (1, 0), ordinary[2]], sized_groups

    sized = plans(pruning, [query])
    assert sized == [actual], (sized, actual)
    prepared = pruning + f"PREPARE sized AS {query};"
    assert plans(prepared, ["EXECUTE sized", "EXECUTE sized"]) == [actual, actual]
    assert plans(prepared, ["EXECUTE sized; SET LOCAL ROLE reader", "EXECUTE sized"]) == [
        actual, native[0]]
    for end in ["COMMIT", "ROLLBACK"]:
        second = setup.split("SELECT *", 1)[0]
        assert plans(setup + end + ";" + second, [query]) == native[:1]
    # Only a committed pair can cross into later explicit transactions.
    retain = "SET lakehouse.join_count_session=on;" + setup
    local = setup.replace("BEGIN;", "BEGIN; SET LOCAL lakehouse.join_count_session=on;")
    assert plans(local + "COMMIT; SET lakehouse.join_count_session=on;" + second,
                 [query]) == native[:1]
    sql("ALTER ROLE reader SET lakehouse.join_count_session=on", error="22023")
    sql("ALTER ROLE reader SET lakehouse.join_count_mode=shadow", error="22023")
    committed = retain + "COMMIT;" + second
    start = len(calls)
    plans(committed, [])
    collected = len(calls) - start
    kept, reports, work = observe_plans(committed + disabled + observe, [query])
    assert reports == reported[:1] and kept == normal[:1] and work == collected
    start = len(calls)
    reused = plans(committed, [query + "; COMMIT;" + second, opposite])
    assert reused == [actual, actual], reused
    assert collected > 0 and len(calls) - start == collected
    assert plans(second, [query]) == native[:1]  # separate backend
    assert plans(committed + "COMMIT; DISCARD ALL; SET lakehouse.join_count_session=on;" +
                 second, [query]) == native[:1]
    inspect = "SELECT count(*) FROM pg_backend_memory_contexts WHERE name='lakehouse join counts';"
    assert sql(committed + inspect + "RESET lakehouse.join_count_session;" +
               inspect).splitlines()[-2:] == ["2", "0"]
    assert plans(retain + "ROLLBACK;" + second, [query]) == native[:1]
    assert plans(setup + "SET lakehouse.join_count_session=on; COMMIT;" + second,
                 [query]) == native[:1]
    for change in [
            "SET LOCAL ROLE reader;",
            "SET lakehouse.join_count_session=off; SET lakehouse.join_count_session=on;",
            "ALTER FOREIGN TABLE calendar_keys OPTIONS (SET snapshot_id '503');",
            "ALTER SERVER edge_srv OPTIONS (SET warehouse 'changed');",
            "SELECT * FROM lakehouse.refresh_distinct('sale_keys', ARRAY['sensor'], 64);",
            "SET LOCAL lakehouse.join_count_mode=off;"]:
        assert plans(committed + change, [query]) == native[:1], change
    assert plans(committed + "ROLLBACK;" + second, [query]) == native[:1]

    assert plans(setup + "ALTER FOREIGN TABLE calendar_keys OPTIONS (SET snapshot_id '503');",
                 [query]) == native[:1]


def pair_plan(sql, table, key, value, settings, messages=None):
    if messages is None:
        messages = []
    query = f"""WITH pairs AS (SELECT a.{key} FROM {table} a, {table} b
                     WHERE a.{key}=b.{key} AND a.{value}<>b.{value})
               SELECT count(*) FROM {table} WHERE {key} IN (SELECT {key} FROM pairs)
                 AND {key} IN (SELECT {key} FROM pairs)"""
    plan = sql(settings + "SET client_min_messages=debug1; "
               "SET lakehouse.grouped_membership=auto; EXPLAIN (COSTS OFF) " + query,
               messages=messages)
    work = re.search(r"CTE producer rows (\d+) vs (\d+),", "\n".join(messages))
    assert work, messages
    paired = any("paired membership comparisons" in m for m in messages)
    return int(work[1]), int(work[2]), "Filter: (count(DISTINCT" in plan, paired


def sparse_objects(directory, identity):
    names = ["k", "hot", "stable", "rare", "three", "wide"]
    fields = [{"id": i, "name": name, "type": "long", "required": False}
              for i, name in enumerate(names, 1)]
    # Eight live rows per key, spread across four files. The hot variant
    # coalesces 5,000 keys into rank(2), outside the bottom-k sample.
    files = [{"id": f"sparse-{part}.parquet", "physical_fields": fields,
              "data_sequence_number": 1, "row_group_size": 4096,
              "rows": [(k, 2 if k < 5000 else k, k % 2, int(j == 0 and k % 200 == 0),
                        None if j >= 6 else ([-(1 << 63), (1 << 63) - 1][j]
                                              if j < 2 and k % 200 == 0 else 0),
                        j if k % 200 == 0 else 0)
                       for k in range(40000) for j in (part, part + 4)]}
             for part in range(4)]
    vector = {
        "table": {"table_uuid": identity, "snapshot_id": "503", "schema_id": 1,
                  "ref": "main", "format_version": 2, "partition_spec": []},
        "schema": fields, "data_files": files, "position_deletes": [], "equality_deletes": [],
    }
    location = "s3://warehouse/sampling/sketch"
    pointer = sampling.materialize(vector, directory, location)
    objects = {f"/warehouse/sampling/sketch/{p.relative_to(directory)}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    objects["/v1/local/namespaces/sampling/tables/sketch"] = json.dumps({
        "metadata-location": f"{location}/metadata/{pointer.name}",
        "metadata": json.loads(pointer.read_text())}).encode()
    return objects


def check_sparse(sql, endpoint, identity, calls):
    sql(f"""
        CREATE SERVER sketch_srv FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
           storage_root 's3://warehouse/sampling/sketch', expected_table_uuid '{identity}',
           catalog_prefix 'local', s3_region 'us-east-1');
        CREATE USER MAPPING FOR CURRENT_USER SERVER sketch_srv OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE sketch (k bigint, hot bigint, stable bigint, rare bigint,
                                     three bigint, wide bigint)
          SERVER sketch_srv OPTIONS (table 'sampling.sketch', snapshot_id '503');
        ANALYZE sketch;
    """)
    disabled = "SET lakehouse.stats_source=recorded; "
    enabled = disabled + "SET lakehouse.group_estimates=on; "
    for key, value, truth in [("k", "stable", 0), ("k", "rare", 2800), ("k", "three", 3600),
                              ("k", "wide", None), ("hot", "rare", None)]:
        sql(enabled + f"SELECT * FROM lakehouse.refresh_distinct('sketch', ARRAY['{key}','{value}'], 64)")
        start = len(calls)
        measured = pair_plan(sql, "sketch", key, value, enabled)
        fallback = pair_plan(sql, "sketch", key, value, disabled)
        assert len(calls) == start and not fallback[3]
        if truth is None:
            # Too many values in a retained group or unrepresentative sample.
            assert not measured[3], (key, value, measured)
            continue
        assert measured[3] and measured[2], (key, value, measured)
        tight = pair_plan(sql, "sketch", key, value, enabled + "SET work_mem='64kB'; ")
        assert tight == measured, (key, value, tight)
        costly = pair_plan(sql, "sketch", key, value, enabled + "SET cpu_operator_cost=0.020; ")
        assert costly[:2] == measured[:2] and not costly[2] and costly[3], costly
        if truth:
            assert abs(measured[0] / truth - 1) < .25, (value, measured)
        else:
            assert 0 < measured[0] < 200 and fallback[0] > 500000, (measured, fallback)
        assert int(sql(f"SELECT count(*) FROM sketch a, sketch b WHERE a.k=b.k "
                       f"AND a.{value}<>b.{value}")) == truth


def check_hash_cost(sql, enabled):
    # Two rows per key. The 65,536 matches all fail the residual test.
    # Keep sort memory fixed while varying only the hash budget.
    def costs(settings, extra):
        messages = []
        pair_plan(sql, "edges", "at_limit", "constant_per_key",
                  settings + "SET work_mem='64kB'; SET seq_page_cost=1; "
                  "SET cpu_operator_cost=0.0025; SET cpu_tuple_cost=0.01; " + extra, messages)
        m = re.search(r"CTE producer rows .*?, costs ([0-9.]+) vs ([0-9.]+),", "\n".join(messages))
        assert m, messages
        return float(m[1]), float(m[2])

    small = "SET hash_mem_multiplier=1; "
    large = "SET hash_mem_multiplier=128; "
    disabled = "SET lakehouse.stats_source=recorded; "
    assert costs(disabled, small) == costs(disabled, large)
    batched = costs(enabled, small)
    resident = costs(enabled, large)
    no_hash = small + "SET enable_hashjoin=off; "
    unpriced = costs(enabled, no_hash)
    # Isolate residual visits by excluding the hash build.
    higher = costs(enabled, no_hash + "SET cpu_tuple_cost=0.02; ")
    assert abs(higher[0] - unpriced[0] - 65536 * .01) < .02, (higher, unpriced)
    assert batched[1] == resident[1] == unpriced[1]
    # One build, two hash computations, then one write and one read
    # per side on overflow. Both inputs project two int8 attributes.
    rows = 32768
    block = int(sql("SHOW block_size"))
    pages = (rows * (24 + 16) + block - 1) // block
    assert abs(batched[0] - resident[0] - 4 * pages) < .02, (batched, resident)
    assert abs(resident[0] - unpriced[0] - rows * (.01 + 2 * .0025)) < .02, (resident, unpriced)


def check_pairs(sql, calls):
    enabled = "SET lakehouse.group_estimates=on; SET lakehouse.stats_source=recorded; "
    # Each block has eight live rows. Both columns have an even global
    # split, yet within each block the splits are 4:4 and 1:7 respectively.
    for key, value, groups, pairs in [("block_id", "changing", 4096, 131072),
                                       ("block_id", "rare", 4096, 57344),
                                       ("at_limit", "sparse", 2048, 4096),
                                       ("at_limit", "constant_per_key", 0, 0)]:
        sql(enabled + f"SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['{key}','{value}'], 8)")
        assert int(sql(f"SELECT count(*) FROM edges a, edges b WHERE a.{key}=b.{key} "
                       f"AND a.{value}<>b.{value}")) == pairs
        start = len(calls)
        measured = pair_plan(sql, "edges", key, value, enabled)
        assert measured[:2] == (pairs, groups) and measured[3], (key, value, measured)
        if value == "constant_per_key":
            check_hash_cost(sql, enabled)
        if key == "block_id":
            # The second scan dominates at default costs. Make sorting
            # dearer to expose the crossover between the two multiplicities.
            assert measured[2], measured
            costly = pair_plan(sql, "edges", key, value, enabled + "SET cpu_operator_cost=0.030; ")
            assert costly[2] == (value == "changing"), costly
        fallback = pair_plan(sql, "edges", key, value, "SET lakehouse.stats_source=recorded; ")
        assert fallback[0] != pairs and not fallback[3], fallback
        assert len(calls) == start

    # The sample may miss all non-NULL values of either column. Keep the
    # actual source and distinct checks, but trust full-stream pair counts.
    for column in ("changing", "block_id"):
        sql(f"""SELECT pg_catalog.pg_restore_attribute_stats(
            'schemaname', 'public', 'relname', 'edges', 'attname', '{column}',
            'inherited', false, 'null_frac', 1.0::real)""")
        sql(enabled + "SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['block_id','changing'], 8)")
        for source in ("dynamic", "recorded"):
            actual = pair_plan(sql, "edges", "block_id", "changing", enabled.replace("recorded", source))
            assert actual == (131072, 4096, True, True), actual
        sql(f"ANALYZE edges ({column})")

    # Three live non-NULL keys with 4096 observations of each value.
    sql(enabled + "SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['signed','changing'], 8)")
    actual = pair_plan(sql, "edges", "signed", "changing", enabled)
    assert actual == (3 * 2 * 4096**2, 3, True, True), actual

    # Emulate the previous binary's statistics in this disposable cluster.
    # Old estimates survive an upgrade. Only a new refresh adds pair costs.
    where = ("starelid='edges'::regclass AND staattnum=(SELECT attnum FROM pg_attribute "
             "WHERE attrelid='edges'::regclass AND attname='at_limit') AND NOT stainherit")
    slot = sql("SELECT array_position(ARRAY[stakind1,stakind2,stakind3,stakind4,stakind5], "
               "21873::smallint) FROM pg_statistic WHERE " + where)
    assert slot in ("1", "2", "3", "4", "5"), slot
    sql(f"UPDATE pg_statistic SET stanumbers{slot}=ARRAY[746501::real] || "
        f"stanumbers{slot}[2:8] WHERE " + where)
    legacy = pair_plan(sql, "edges", "at_limit", "constant_per_key", enabled)
    assert legacy[1] == 0 and not legacy[3] and legacy[0] > 0, legacy
    sql(enabled + "SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['at_limit','changing'], 8)")
    assert pair_plan(sql, "edges", "at_limit", "changing", enabled)[3]


SHADOW = """BEGIN;
    SET LOCAL max_parallel_workers_per_gather=0;
    SET LOCAL lakehouse.stats_source=recorded;
    SET LOCAL lakehouse.join_key_pruning=off;
    SET LOCAL lakehouse.join_count_mode=shadow;
    SET LOCAL client_min_messages=debug1;
"""


def shadows(sql, prefix, query, kind="join"):
    """What the counts collected by `prefix` say of a query, without an effect on its plan."""
    pattern = {"join": r"join shadow host=[0-9.e+]+ lower=(\d+) upper=(\d+)",
               "membership": r"membership shadow (semi|anti) rows=(\d+) "}[kind]
    messages = []
    sql(SHADOW + prefix + "EXPLAIN (FORMAT JSON) " + query, messages=messages)
    return re.findall(pattern, "\n".join(messages))


def refresh(table, keys, target=8):
    array = ",".join(f"'{key}'" for key in keys)
    return f"SELECT * FROM lakehouse.refresh_distinct('{table}', ARRAY[{array}], {target});"


def check_widths(sql, endpoint, identities):
    """An int key gives the statistics and the join counts of an equal bigint one."""
    columns = {"narrow_edges": "integer", "mixed_edges": "bigint"}
    names = ["signed", "at_limit", "over_limit", "empty_key", "narrow", "constant_per_key",
             "changing", "sparse", "block_id", "rare"]
    for name, identity in identities.items():
        kinds = ", ".join(f"{c} {'smallint' if c == 'narrow' else columns[name]}" for c in names)
        sql(f"""
            CREATE SERVER {name}_srv FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
               storage_root 's3://warehouse/sampling/{name}', expected_table_uuid '{identity}',
               catalog_prefix 'local', s3_region 'us-east-1');
            CREATE USER MAPPING FOR CURRENT_USER SERVER {name}_srv OPTIONS
              (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
            CREATE FOREIGN TABLE {name} ({kinds})
              SERVER {name}_srv OPTIONS (table 'sampling.{name}', snapshot_id '502');
            ANALYZE {name};
        """)

    enabled = "SET lakehouse.group_estimates=on; SET lakehouse.stats_source=recorded; "

    for keys in [["narrow"], ["empty_key", "over_limit", "at_limit"], ["block_id", "sparse", "rare"]]:
        expected = sql(refresh("edges", keys))
        for name in TWINS:
            assert sql(refresh(name, keys)) == expected, (name, keys)
    for key, value in [("block_id", "changing"), ("block_id", "rare"), ("at_limit", "sparse"),
                       ("at_limit", "constant_per_key")]:
        measured = []
        for name in ["edges", *TWINS]:
            sql(enabled + refresh(name, [key, value]))
            pairs, groups, _, paired = pair_plan(sql, name, key, value, enabled)
            # After the version come four words that name the table and the pin.
            numbers = sql(f"""SELECT (ARRAY[stanumbers1::text, stanumbers2::text, stanumbers3::text,
                    stanumbers4::text, stanumbers5::text])[array_position(
                    ARRAY[stakind1, stakind2, stakind3, stakind4, stakind5], 21873::smallint)]::real[]
                FROM pg_statistic WHERE starelid='{name}'::regclass AND staattnum=(SELECT attnum FROM pg_attribute
                    WHERE attrelid='{name}'::regclass AND attname='{key}')""").strip("{}").split(",")
            assert len(numbers) > 5, numbers
            del numbers[1:5]
            measured.append((pairs, groups, paired, numbers))
        assert measured[0] == measured[1] == measured[2], (key, value, measured)
    # Both ends of an int keep their sign, and a value past the column's type fails.
    assert sql(refresh("narrow_edges", ["signed"])) == "signed|502|2|32768|24576|3|t"
    sql(enabled + refresh("narrow_edges", ["signed", "changing"]))
    assert pair_plan(sql, "narrow_edges", "signed", "changing", enabled) == (3 * 2 * 4096**2, 3, True, True)
    sql("CREATE FOREIGN TABLE narrow_signed (signed smallint) SERVER narrow_edges_srv "
        "OPTIONS (table 'sampling.narrow_edges', snapshot_id '502')")
    sql("""SELECT pg_catalog.pg_restore_attribute_stats(
             'schemaname', 'public', 'relname', 'narrow_signed', 'attname', 'signed',
             'inherited', false, 'n_distinct', 11::real)""")
    sql(refresh("narrow_signed", ["signed"]), error="22003")
    if int(sql("SHOW server_version_num")) < 190000:
        return                                  # no join counts there

    # Every width of a key, its second and its selector, on both sides.
    sides = [("narrow_edges", "edges"), ("edges", "mixed_edges"), ("mixed_edges", "narrow_edges")]
    for left, right in sides:
        joint = (f"SELECT f.block_id FROM {left} f JOIN {right} d "
                 "ON f.block_id=d.block_id AND d.changing=f.sparse")
        filtered = joint + " WHERE f.rare={} AND d.at_limit=0"
        for query, first, second in [
                (joint, ["block_id", "sparse"], ["block_id", "changing"]),
                (filtered.format(0), ["block_id", "sparse", "rare"], ["block_id", "changing", "at_limit"]),
                (filtered.format(1), ["block_id", "sparse", "rare"], ["block_id", "changing", "at_limit"])]:
            actual = sql(f"SELECT count(*) FROM ({query}) j")
            assert query == joint or actual == ("5" if "rare=0" in query else "0"), (query, actual)
            assert shadows(sql, refresh(left, first) + refresh(right, second), query) == [(actual, actual)], query

        # The same counts from the batches of two ordinary scans.
        query = f"SELECT f.block_id FROM {left} f JOIN {right} d ON f.block_id=d.at_limit WHERE d.block_id=7"
        actual = sql(f"SELECT count(*) FROM ({query}) j")
        assert int(actual) > 0
        scans = ("SET LOCAL lakehouse.join_count_capture=on;"
                 f"SELECT sum(block_id) FROM {left}; SELECT sum(block_id),sum(at_limit) FROM {right};")
        assert shadows(sql, scans, query) == [(actual, actual)], query

    # A row without a key keeps only its selector, whose width need not be the
    # key's: an int key with a bigint selector, then the other way round.
    for left in TWINS:
        for keys, selector, expected in [(["sparse", "block_id", "rare"], "rare", "16384"),
                                         (["block_id", "sparse", "changing"], "changing", "16381")]:
            query = (f"SELECT f.block_id FROM {left} f WHERE f.{selector}=1 AND NOT EXISTS (SELECT FROM edges d "
                     "WHERE d.at_limit=0 AND f.sparse=d.changing AND d.block_id=f.block_id)")
            actual = sql(f"SELECT count(*) FROM ({query}) a")
            assert actual == expected, (left, keys, actual)
            same = ["changing" if key == "sparse" else key for key in keys[:2]] + ["at_limit"]
            assert shadows(sql, refresh(left, keys) + refresh("edges", same), query, "membership") == [
                ("anti", actual)], (left, keys)


def kind_objects(directory, identity):
    """Small numbers in both widths with deleted ones past smallint, and digits in a string."""
    fields = [{"id": i, "name": name, "type": kind, "required": False} for i, (name, kind) in enumerate(
        [("k", "long"), ("small32", "int"), ("small64", "long"), ("live32", "int"), ("live64", "long"),
         ("digits", "string"), ("seven", "long")], 1)]

    def row(n, dead):
        past = 40000 if n % 2 else -32769
        return (n % 100, past if dead else n % 50, past if dead else n % 50,
                40000 if n == 2999 else n % 50, 40000 if n == 2999 else n % 50, str(n % 50), n % 7)

    # One deleted row in a batch, and then a batch with few rows that live.
    gone = [[10], [n for n in range(1000) if n % 5]]
    files = [{"id": f"kinds-{part}.parquet", "physical_fields": fields, "data_sequence_number": 1,
              "row_group_size": 1000, "rows": [row(first + n, n in gone[part]) for n in range(count)]}
             for part, (first, count) in enumerate([(0, 3000), (3000, 1000)])]
    vector = {
        "table": {"table_uuid": identity, "snapshot_id": "504", "schema_id": 1,
                  "ref": "main", "format_version": 2, "partition_spec": []},
        "schema": fields, "data_files": files, "equality_deletes": [],
        "position_deletes": [{"data_file": file["id"], "positions": positions, "data_sequence_number": 2}
                             for file, positions in zip(files, gone)],
    }
    location = "s3://warehouse/sampling/kinds"
    pointer = sampling.materialize(vector, directory, location)
    objects = {f"/warehouse/sampling/kinds/{p.relative_to(directory)}": p.read_bytes()
               for p in directory.rglob("*") if p.is_file()}
    objects["/v1/local/namespaces/sampling/tables/kinds"] = json.dumps({
        "metadata-location": f"{location}/metadata/{pointer.name}",
        "metadata": json.loads(pointer.read_text())}).encode()
    return objects


def check_kinds(sql, endpoint, identity):
    """Which columns the collectors take: any integer, whatever its deleted rows hold, and nothing else."""
    sql(f"""
        CREATE SERVER kinds_srv FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
           storage_root 's3://warehouse/sampling/kinds', expected_table_uuid '{identity}',
           catalog_prefix 'local', s3_region 'us-east-1');
        CREATE USER MAPPING FOR CURRENT_USER SERVER kinds_srv OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
    """)

    def table(name, columns):
        sql(f"CREATE FOREIGN TABLE {name} ({columns}) SERVER kinds_srv "
            "OPTIONS (table 'sampling.kinds', snapshot_id '504')")

    # The text of a string column converts, so an ordinary scan reads it as a number.
    table("digits", "k bigint, digits bigint")
    sql("ANALYZE digits")
    assert sql("SELECT sum(digits) FROM digits") == str(
        sum(n % 50 for n in range(3000) if n != 10) + sum(n % 50 for n in range(0, 1000, 5)))
    for keys in (["digits"], ["k", "digits"], ["digits", "k"]):
        messages = []
        sql(refresh("digits", keys), error="0A000", messages=messages)
        assert any('distinct column "digits" requires native integer batches' in m for m in messages), messages
    assert sql(refresh("digits", ["k"])) == "k|504|2|3199|3199|100|t"
    if int(sql("SHOW server_version_num")) < 190000:
        return                                  # no join counts there

    capture = "SET LOCAL lakehouse.join_count_capture=on;"
    # The first column of a scan of two is the key, the second the filter.
    table("plain_fact", "k bigint")
    table("plain_keys", "k bigint, seven bigint")
    sql("ANALYZE plain_fact; ANALYZE plain_keys")
    plain = "SELECT sum(k) FROM plain_fact;"
    for width in ("32", "64"):
        small, live = f"small{width}", f"live{width}"
        table(f"fact{width}", f"{small} smallint")
        table(f"key{width}", f"{small} smallint, k bigint")
        table(f"filter{width}", f"k bigint, {small} smallint")
        table(f"past{width}", f"k bigint, {live} smallint")
        sql(f"ANALYZE fact{width}; ANALYZE key{width}; ANALYZE filter{width}")
        for query, scans in [
                (f"SELECT FROM fact{width} f JOIN plain_keys d ON f.{small}=d.k WHERE d.seven=3",
                 f"SELECT sum({small}) FROM fact{width}; SELECT sum(k),sum(seven) FROM plain_keys;"),
                (f"SELECT FROM plain_fact f JOIN key{width} d ON f.k=d.{small} WHERE d.k=7",
                 plain + f"SELECT sum({small}),sum(k) FROM key{width};"),
                (f"SELECT FROM plain_fact f JOIN filter{width} d ON f.k=d.k WHERE d.{small}=5",
                 plain + f"SELECT sum(k),sum({small}) FROM filter{width};")]:
            actual = sql(f"SELECT count(*) FROM ({query}) j")
            assert int(actual) > 0, query
            assert shadows(sql, capture + scans, query) == [(actual, actual)], query
        # A live value out of range still fails the scan.
        sql(SHADOW + capture + f"SELECT sum(k),sum({live}) FROM past{width};", error="22003")
    # A string is not counted, as the key or as the filter.
    table("digits_key", "digits bigint, k bigint")
    sql("ANALYZE digits_key")
    for query, scans in [
            ("SELECT FROM plain_fact f JOIN digits d ON f.k=d.k WHERE d.digits=5",
             "SELECT sum(k),sum(digits) FROM digits;"),
            ("SELECT FROM plain_fact f JOIN digits_key d ON f.k=d.digits WHERE d.k=7",
             "SELECT sum(digits),sum(k) FROM digits_key;")]:
        assert shadows(sql, capture + plain + scans, query) == [], query


def check_groups(sql, calls, identity, objects):
    enabled = "SET lakehouse.group_estimates=on; "
    refresh = "SELECT * FROM lakehouse.refresh_distinct('edges', ARRAY['at_limit','{}'], 8)"
    query = ("SELECT at_limit FROM edges WHERE at_limit IS NOT NULL "
             "GROUP BY at_limit HAVING count(DISTINCT {}) > 1")

    def estimate(statement, prefix=enabled):
        plan = sql(prefix + "SET lakehouse.stats_source=recorded; EXPLAIN (FORMAT JSON) " + statement)
        return json.loads(plan)[0]["Plan"]["Plan Rows"]

    fallback = estimate(query.format("changing"), "")
    assert fallback == 5461, fallback
    assert sql("SHOW lakehouse.group_estimates") == "off"
    sql(refresh.format("changing"))
    assert estimate(query.format("changing")) == fallback
    for name, expected in [("changing", 16384), ("constant_per_key", 0), ("sparse", 2048)]:
        q = query.format(name)
        assert int(sql(f"SELECT count(*) FROM ({q}) g")) == expected
        sql(enabled + refresh.format(name))
        start = len(calls)
        observed = estimate(q)
        assert observed == max(1, expected), (name, observed, expected)
        assert estimate(q.replace("> 1", ">= 2::bigint")) == observed
        assert estimate(q, "") == fallback
        for other in [q.replace("> 1", "> 2"), q.replace("DISTINCT ", ""),
                      q.replace("IS NOT NULL", "IS NOT NULL AND narrow=1"),
                      q.replace(name, "narrow"),
                      q.replace(") > 1", ") FILTER (WHERE narrow=1) > 1"),
                      q.replace("IS NOT NULL", "IS NOT NULL AND at_limit < 1000"),
                      q.replace(" > 1", " > 1 AND count(*) > 1")]:
            assert estimate(other) == estimate(other, ""), other
        assert len(calls) == start
    q = query.format("sparse")
    sql("BEGIN; " + enabled + refresh.format("changing") + "; ROLLBACK")
    assert estimate(q) == 2048
    sql("ALTER FOREIGN TABLE edges OPTIONS (SET snapshot_id '503')")
    assert estimate(q) == fallback
    sql("ALTER FOREIGN TABLE edges OPTIONS (SET snapshot_id '502')")
    assert estimate(q) == 2048
    sql("GRANT SELECT (at_limit, sparse) ON edges TO reader")
    assert estimate(q, enabled + "SET ROLE reader; ") == fallback
    # A prepared plan must follow table-level SELECT across SET ROLE in
    # both directions, including a reader with sufficient column grants.
    plans = sql(enabled + "SET lakehouse.stats_source=recorded; PREPARE g AS " + q +
                "; EXPLAIN EXECUTE g; SET ROLE reader; EXPLAIN EXECUTE g; "
                "RESET ROLE; EXPLAIN EXECUTE g")
    assert [line.split('rows=')[1].split()[0] for line in plans.splitlines()
            if line.startswith("GroupAggregate")] == ["2048", "5461", "2048"], plans
    # Core can remove a redundant key IS NOT NULL restriction.
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN at_limit SET NOT NULL")
    assert estimate(q) == 2048
    assert estimate(q.replace(" WHERE at_limit IS NOT NULL", "")) == 2048
    filtered = q.replace("IS NOT NULL", "IS NOT NULL AND narrow = 2")
    assert estimate(filtered) == estimate(filtered, "")
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN at_limit DROP NOT NULL")
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN sparse SET STATISTICS 0")
    assert estimate(q) == fallback
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN sparse SET STATISTICS -1")
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN at_limit SET (n_distinct=42)")
    assert estimate(q) == fallback
    sql("ALTER FOREIGN TABLE edges ALTER COLUMN at_limit RESET (n_distinct)")
    sql("ALTER FOREIGN TABLE edges RENAME COLUMN sparse TO renamed")
    assert estimate(q.replace("sparse", "renamed")) == fallback
    sql("ALTER FOREIGN TABLE edges RENAME COLUMN renamed TO sparse")
    sql(f"ALTER SERVER edge_srv OPTIONS (SET expected_table_uuid '{uuid4()}')")
    assert estimate(q) == fallback
    sql(f"ALTER SERVER edge_srv OPTIONS (SET expected_table_uuid '{identity}')")
    assert estimate(q) == 2048
    sql("ANALYZE edges")
    assert estimate(q) == estimate(q, "")
    # Stale sampled null_frac cannot overrule an exact empty domain.
    sql("""SELECT pg_catalog.pg_restore_attribute_stats(
             'schemaname', 'public', 'relname', 'edges', 'attname', 'empty_key',
             'inherited', false, 'null_frac', 0.0::real)""")
    sql(enabled + refresh.format("sparse").replace("at_limit", "empty_key"))
    empty = q.replace("at_limit", "empty_key")
    assert estimate(empty, "") > 1
    assert estimate(empty) == 1
    # The relation lock does not serialize ALTER SERVER. Pause the scan
    # after option resolution and change the expected UUID in a peer.
    objects.cancelled = False
    objects.pending.clear()
    objects.release.clear()
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(sql, enabled + refresh.format("sparse"))
        try:
            assert objects.pending.wait(10)
            sql("SET lock_timeout='3s'; ALTER SERVER edge_srv OPTIONS "
                f"(SET expected_table_uuid '{uuid4()}')")
        finally:
            objects.release.set()
        task.result(timeout=15)
    assert estimate(q) == fallback
    sql(f"ALTER SERVER edge_srv OPTIONS (SET expected_table_uuid '{identity}')")
    assert estimate(q) == 2048


def check(sql, endpoint, identity, calls, objects):
    sql(f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER scoped FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
          (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}',
           storage_root '{sampling.LOCATION}', expected_table_uuid '{identity}',
           catalog_prefix 'local', s3_region 'us-east-1');
        CREATE USER MAPPING FOR CURRENT_USER SERVER scoped OPTIONS
          (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE events (serial_id bigint, bucket bigint, sensor integer, label text)
          SERVER scoped OPTIONS (table 'sampling.events', snapshot_id '501');
    """)
    call = "SELECT * FROM lakehouse.refresh_distinct('events', ARRAY['sensor','bucket'], 64)"
    if int(sql("SHOW server_version_num")) < 180000:
        # PostgreSQL 17 has no pg_restore_attribute_stats: the refresh refuses.
        try:
            sql(call)
        except RuntimeError as error:
            assert "0A000" in str(error) and "requires PostgreSQL 18 or later" in str(error), error
        else:
            raise AssertionError("refresh_distinct ran on PostgreSQL 17")
        for name in ("group_estimates", "join_count_mode", "join_count_estimates", "join_count_capture", "join_count_session",
                     "join_count_shadow", "reader_shadow"):
            try:
                sql(f"SHOW lakehouse.{name}")
            except RuntimeError as error:
                assert f'unrecognized configuration parameter "lakehouse.{name}"' in str(error), error
            else:
                raise AssertionError(f"lakehouse.{name} is defined on PostgreSQL 17")
        return False
    # A virtual expression can shadow a physical key of the same name.
    # Even imported statistics must not make it eligible for projection.
    sql("""CREATE FOREIGN TABLE generated_keys (
               serial_id bigint, bucket bigint GENERATED ALWAYS AS (serial_id % 2) VIRTUAL)
           SERVER scoped OPTIONS (table 'sampling.events', snapshot_id '501');
           SELECT pg_catalog.pg_restore_attribute_stats(
               'schemaname', 'public', 'relname', 'generated_keys', 'attname', 'bucket',
               'inherited', false, 'n_distinct', 2::real)""")
    assert sql("SELECT count(DISTINCT bucket) FROM generated_keys") == '2'
    start = len(calls)
    sql("SELECT * FROM lakehouse.refresh_distinct('generated_keys', ARRAY['bucket'], 64)", error='0A000')
    assert sql("SELECT n_distinct FROM pg_stats WHERE tablename='generated_keys'") == '2'
    assert len(calls) == start
    sql(call, error="55000")
    sql("SET lakehouse.analyze_budget_mb=1; ANALYZE events")
    stats = """SELECT json_object_agg(attname, json_build_array(n_distinct, null_frac,
                correlation, histogram_bounds::text, most_common_vals::text)) FROM pg_stats
                WHERE schemaname='public' AND tablename='events'"""
    before = json.loads(sql(stats))
    cancel_refresh(sql, call, objects, calls)
    assert json.loads(sql(stats)) == before
    assert 0 < before['bucket'][0] < 20000, before
    start = len(calls)
    rows = sql(call).splitlines()
    print(rows)
    assert len(rows) == 2
    assert rows[0] == "sensor|501|12|340000|340000|7|t", rows
    key = rows[1].split('|')
    assert key[:5] == ['bucket', '501', '12', '340000', '340000'] and key[-1] == 'f'
    nd = int(key[5])
    assert 33000 < nd < 35000, rows
    files = {p for m, p in calls[start:] if m == 'GET' and '/data/part-' in p}
    assert len(files) == sampling.FILES, files
    start = len(calls)
    after = json.loads(sql(stats))
    assert after['bucket'][0] == nd and after['sensor'][0] == 7
    assert after['bucket'][1:] == before['bucket'][1:]
    assert after['label'] == before['label'] and after['serial_id'] == before['serial_id']
    plan = sql("SET lakehouse.stats_source=recorded; EXPLAIN (FORMAT JSON) "
               "SELECT bucket FROM events GROUP BY bucket")
    assert abs(json.loads(plan)[0]['Plan']['Plan Rows'] - nd) <= 1, plan
    assert len(calls) == start
    sql(call.replace(', 64)', ', 1)'), error='54000')
    assert not any('/data/part-' in p for _, p in calls[start:])
    start = len(calls)
    for bad, code in [("ARRAY['sensor','sensor']", '22023'), ("ARRAY['label']", '0A000'),
                      ("ARRAY['absent']", '42703'), ("ARRAY[NULL]::text[]", '22023'),
                      ("ARRAY[]::text[]", '22023')]:
        sql(call.replace("ARRAY['sensor','bucket']", bad), error=code)
    sql("BEGIN READ ONLY; " + call, error='25006')
    sql("ALTER FOREIGN TABLE events ALTER COLUMN bucket SET STATISTICS 0")
    sql(call, error='22023')
    sql("ALTER FOREIGN TABLE events ALTER COLUMN bucket SET STATISTICS -1")
    sql("ALTER FOREIGN TABLE events ALTER COLUMN bucket SET (n_distinct=47)")
    sql(call, error='22023')
    sql("ALTER FOREIGN TABLE events ALTER COLUMN bucket RESET (n_distinct)")
    sql("CREATE ROLE reader; GRANT USAGE ON SCHEMA lakehouse TO reader; GRANT SELECT ON events TO reader")
    sql("SET ROLE reader; " + call, error='42501')
    sql("GRANT EXECUTE ON FUNCTION lakehouse.refresh_distinct(regclass,text[],integer) TO reader")
    sql("SET ROLE reader; " + call, error='42501')
    assert len(calls) == start
    missing = sorted(files)[-1]
    saved = objects.pop(missing)
    try:
        sql(call, error='22000')
    finally:
        objects[missing] = saved
    assert json.loads(sql(stats)) == after
    sql("SET lakehouse.analyze_budget_mb=1; ANALYZE events")
    partial = json.loads(sql(stats))
    assert partial['bucket'][0] < 20000
    assert sql("BEGIN; " + call + "; ROLLBACK").splitlines() == rows
    assert json.loads(sql(stats)) == partial
    # Core enforces MAINTAIN when importing statistics. Reject a revoked
    # owner before a potentially expensive remote scan.
    sql("""GRANT USAGE ON FOREIGN SERVER scoped TO reader;
           CREATE USER MAPPING FOR reader SERVER scoped OPTIONS
             (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
           ALTER FOREIGN TABLE events OWNER TO reader;
           REVOKE MAINTAIN ON events FROM reader""")
    start = len(calls)
    sql("SET ROLE reader; " + call, error='42501')
    assert len(calls) == start, len(calls) - start
    sql("GRANT MAINTAIN ON events TO reader")
    # Supplying a saved OID bypasses the usual name lookup at entry.
    # The statistics import resolves names and checks its own function ACL.
    oid = int(sql("SELECT 'events'::regclass::oid"))
    by_oid = call.replace("'events'", f"{oid}::regclass")
    sql("CREATE SCHEMA private_data; ALTER FOREIGN TABLE events SET SCHEMA private_data")
    sql("SET ROLE reader; " + by_oid, error='42501')
    assert len(calls) == start, len(calls) - start
    sql("ALTER FOREIGN TABLE private_data.events SET SCHEMA public")
    restore = 'pg_catalog.pg_restore_attribute_stats(VARIADIC "any")'
    sql(f"REVOKE EXECUTE ON FUNCTION {restore} FROM PUBLIC")
    sql("SET ROLE reader; " + call, error='42501')
    assert len(calls) == start, len(calls) - start
    sql(f"GRANT EXECUTE ON FUNCTION {restore} TO reader")
    assert sql("SET ROLE reader; " + call).splitlines() == rows
    # More keys than slots. Every live bucket has all seven sensors.
    enabled = "SET ROLE reader; SET lakehouse.group_estimates=on; "
    sql(enabled + call.replace("'sensor','bucket'", "'bucket','sensor'"))
    start = len(calls)
    for mode in ("dynamic", "recorded"):
        plan = sql(enabled + f"SET lakehouse.stats_source={mode}; EXPLAIN (FORMAT JSON) "
                   "SELECT bucket FROM events WHERE bucket IS NOT NULL "
                   "GROUP BY bucket HAVING count(DISTINCT sensor)>1")
        assert abs(json.loads(plan)[0]['Plan']['Plan Rows'] - nd) <= 2, plan
    assert len(calls) == start
    # Each bucket has ten rows distributed 2,2,2,1,1,1,1 across sensors.
    pairs, groups, grouped, paired = pair_plan(sql, "events", "bucket", "sensor", enabled)
    assert abs(pairs / (34000 * 84) - 1) < .04 and grouped and paired, (pairs, groups)
    assert len(calls) == start
    # Seven hot keys. The joint domain alone triggers promotion. The
    # ordered count exceeds 32 bits even after excluding equal buckets.
    sql(enabled + call)
    pairs, groups, grouped, paired = pair_plan(sql, "events", "sensor", "bucket", enabled)
    quotient, remainder = divmod(340000, 7)
    same_sensor = 7 * quotient**2 + remainder * (2 * quotient + 1)
    assert paired and groups == 7 and grouped
    assert abs(pairs / (same_sensor - 34000 * 16) - 1) < .04, pairs
    # A unique key has no eligible pairs. The two noisy moments nearly
    # cancel. Keep marginal costing rather than trusting their difference.
    sql(enabled + call.replace("'sensor','bucket'", "'serial_id','bucket'"))
    assert not pair_plan(sql, "events", "serial_id", "bucket", enabled)[3]
    sql("ALTER FOREIGN TABLE events OPTIONS (DROP snapshot_id)")
    start = len(calls)
    sql(call, error='22023')
    assert len(calls) == start


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError("distinct checks require assertions")
    parser = argparse.ArgumentParser()
    parser.add_argument('--bindir', type=Path, required=True)
    parser.add_argument('--module', type=Path, required=True)
    args = parser.parse_args()
    identity = str(uuid4())
    with TemporaryDirectory() as tmp:
        objects = HeldCatalog(sampling.fixture(Path(tmp) / "events", identity))
        other = str(uuid4())
        objects.update(edge_objects(Path(tmp) / "edges", other))
        twins = {name: str(uuid4()) for name in TWINS}
        for name, ints in TWINS.items():
            objects.update(edge_objects(Path(tmp) / name, twins[name], name, ints))
        kinds = str(uuid4())
        objects.update(kind_objects(Path(tmp) / "kinds", kinds))
        sketch = str(uuid4())
        objects.update(sparse_objects(Path(tmp) / "sketch", sketch))
        # A catalog change by autovacuum discards counts being collected, and
        # the exact estimates below then fail. check_join_counts makes such a
        # change itself.
        with (sampling.origins(objects) as (endpoint, calls),
              sampling.cluster(args.bindir, args.module, 4, autovacuum=False) as sql):
            if check(sql, endpoint, identity, calls, objects) is False:
                print("distinct refresh: refused on PostgreSQL 17")
                raise SystemExit(0)
            check_edges(sql, endpoint, other)
            check_join_counts(sql, calls)
            check_groups(sql, calls, other, objects)
            check_pairs(sql, calls)
            check_widths(sql, endpoint, twins)
            check_kinds(sql, endpoint, kinds)
            check_sparse(sql, endpoint, sketch, calls)
