"""Check protected column reads against Parquet chunk offsets on a private cluster."""

from importlib import import_module
from itertools import product
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq


class TracedFile(bytes):
    """The loopback origin serves range requests by slicing its object."""

    def __getitem__(self, key):
        if isinstance(key, slice):
            self.ranges.append((key.start, key.stop))
        return super().__getitem__(key)


def multiple_files(fixture, login, reload_gate, mode="off"):
    # A concurrent open may prefetch footers. Every file still needs
    # the same group guard, even when manifest bounds exclude the file.
    responses, objects = [], {}
    bands = {n: fixture.bounds(n + 1, n + 2) for n in range(0, 60, 10)}
    with fixture.enrolled_database(bands=bands, responses=responses,
                                   object_store=objects) as (db, role, calls):
        fixture.sql(db, f"""
            ALTER ROLE {role} LOGIN;
            ALTER TABLE managed SET (managed_rls=on);
            ALTER ROLE {role} SET lakehouse.parquet_metadata_cache={mode};
            ALTER ROLE {role} SET lakehouse.read_profile=on;
            GRANT EXECUTE ON FUNCTION lakehouse.cache_memory_stats() TO {role};
            INSERT INTO managed VALUES (1, NULL, 99);
            ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
            ALTER TABLE managed FORCE ROW LEVEL SECURITY;
            CREATE POLICY visible ON managed FOR SELECT USING (id < 3);
        """)
        with login(db, role) as reader:
            reload_gate(reader, "on", hints="on")
            reader("SET max_parallel_workers_per_gather=0")
            assert reader("SHOW lakehouse.parquet_metadata_cache") == [mode]
            files = {key for key in objects if key.endswith(".parquet")}
            for width in (1, 4):
                reader(f"SET lakehouse.file_open_concurrency={width}")
                responses.clear()
                assert sorted(reader("SELECT extra FROM managed")) == ["11", "12", "13", "99"]
                totals = {key: sum(n for _, name, n in responses if name == key) for key in files}
                for key, size in totals.items():
                    footer = pq.read_metadata(pa.BufferReader(objects[key])).serialized_size + 8
                    assert (size > footer if key.endswith("band-0.parquet") else size == footer), (
                        width, size, footer)
            # A concurrent staged commit is invisible to an old snapshot.
            # Then check the new snapshot and a policy change on the same files.
            reader("BEGIN ISOLATION LEVEL REPEATABLE READ")
            assert sorted(reader("SELECT extra FROM managed")) == ["11", "12", "13", "99"]
            fixture.sql(db, "INSERT INTO managed VALUES (1, NULL, 88)")
            assert sorted(reader("SELECT extra FROM managed")) == ["11", "12", "13", "99"]
            reader("COMMIT")
            assert sorted(reader("SELECT extra FROM managed")) == ["11", "12", "13", "88", "99"]
            fixture.sql(db, "ALTER POLICY visible ON managed USING (id < 1)")
            assert reader("SELECT extra FROM managed") == []
            # Rebind both policy and projection in this backend. Each file
            # has one NULL pad, and both staged rows have NULL pads.
            fixture.sql(db, "ALTER POLICY visible ON managed USING (pad IS NULL)")
            for key in files:
                objects[key] = TracedFile(objects[key])
                objects[key].ranges = []
            work = "SELECT lakehouse.cache_memory_stats()->'parquet_metadata'"
            before = json.loads(reader(work)[0])
            responses.clear()
            ids = sorted(reader("SELECT id FROM managed"))
            assert ids == ["1", "1", "1", "11", "21", "31", "41", "51"], (mode, ids)
            after = json.loads(reader(work)[0])
            # Each scoped open must acquire and parse its own footer.
            expected = dict(opens=len(files), parses=len(files), hits=0,
                            admissions=len(files) if mode == "full" else 0)
            delta = {key: after[key] - before[key] for key in expected}
            assert delta == expected, (mode, delta)
            for key in files:
                data = objects[key]
                total = sum(n for _, name, n in responses if name == key)
                assert total == sum(hi - lo for lo, hi in data.ranges) > 0
                chunks = parquet_chunks(pq.read_metadata(pa.BufferReader(data)))
                assert touched_chunks(chunks, data.ranges) == {(0, "id"), (0, "pad")}, (mode, key)
            fixture.sql(db, "ALTER POLICY visible ON managed USING (id < 3)")
            # A staged answer and a disjoint manifest cannot hide a missing file.
            del objects[next(key for key in files if key.endswith("band-50.parquet"))]
            reader("SELECT count(*) FROM managed", "LD001")


def indexed_pages(fixture, login, reload_gate):
    """One group and one column isolate page skipping from group and column selection."""
    write = pq.write_table
    count = 131072
    for indexed in (False, True):
        objects, responses = {}, []

        def one_group(table, path, **kwargs):
            write(table, path, row_group_size=count, data_page_size=8192,
                  use_dictionary=False, compression="NONE", write_page_index=indexed, **kwargs)

        with (patch.object(pq, "write_table", one_group),
              fixture.enrolled_database(columns=[("id", "long", pa.int64(), range(count))],
                                        descriptor="id bigint", responses=responses,
                                        object_store=objects) as (db, role, calls)):
            path, = (key for key in objects if key.endswith(".parquet"))
            data = objects[path] = TracedFile(objects[path])
            data.ranges = []
            meta = pq.read_metadata(pa.BufferReader(data))
            assert meta.num_row_groups == 1
            column = meta.row_group(0).column(0)
            assert column.has_column_index == column.has_offset_index == indexed
            fixture.sql(db, f"""
                ALTER ROLE {role} LOGIN;
                ALTER TABLE managed SET (managed_rls=on);
                ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
                ALTER TABLE managed FORCE ROW LEVEL SECURITY;
                CREATE POLICY visible ON managed FOR SELECT USING (id < 3);
            """)
            with login(db, role) as reader:
                reload_gate(reader, "on", hints="on")
                reader("SET max_parallel_workers_per_gather=0")
                for mode in ("off", "on"):
                    reader(f"SET lakehouse.rowgroup_pruning={mode}")
                    data.ranges.clear()
                    responses.clear()
                    assert sorted(reader("SELECT id FROM managed")) == ["0", "1", "2"]
                    middle = column.data_page_offset + column.total_compressed_size // 2
                    touched = any(start <= middle < end for start, end in data.ranges)
                    size = sum(n for _, key, n in responses if key == path)
                    print(json.dumps(dict(case="protected-pages", indexed=indexed,
                                          mode=mode, bytes=size, middle=touched)))
                    assert size > 0 and data.ranges
                    assert touched == (mode == "off" or not indexed), data.ranges[:8]


def bloom_membership(fixture, login, reload_gate):
    """A hole inside min/max can be skipped only with trustworthy membership evidence."""
    write = pq.write_table
    # A lone filter requires at least 1 MiB of column payload to be worth a request.
    for count, filtered in ((131072, False), (65536, True), (131072, True)):
        values = [2 * (i % 512) for i in range(count)]
        objects, responses = {}, []

        def one_group(table, path, **kwargs):
            if filtered:
                kwargs["bloom_filter_options"] = {"id": {"ndv": 512, "fpp": 0.0001}}
            write(table, path, row_group_size=count, use_dictionary=False,
                  compression="NONE", write_page_index=False, **kwargs)

        with (patch.object(pq, "write_table", one_group),
              fixture.enrolled_database(columns=[("id", "long", pa.int64(), values)],
                                        descriptor="id bigint", responses=responses,
                                        object_store=objects) as (db, role, calls)):
            path, = (key for key in objects if key.endswith(".parquet"))
            data = objects[path] = TracedFile(objects[path])
            data.ranges = []
            meta = pq.read_metadata(pa.BufferReader(data))
            assert meta.num_row_groups == 1
            column = meta.row_group(0).column(0)
            assert not column.has_column_index and not column.has_offset_index
            assert column.statistics.min < 256 < 257 < column.statistics.max
            start = column.data_page_offset
            end = start + column.total_compressed_size
            footer = len(data) - meta.serialized_size - 8
            assert (footer > end) == filtered
            assert (column.total_compressed_size >= 1024 * 1024) == (count == 131072)
            fixture.sql(db, f"""
                ALTER ROLE {role} LOGIN;
                ALTER TABLE managed SET (managed_rls=on);
                ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
                ALTER TABLE managed FORCE ROW LEVEL SECURITY;
                CREATE POLICY visible ON managed FOR SELECT USING (id = 257);
            """)
            with login(db, role) as reader:
                reload_gate(reader, "on", hints="on")
                reader("SET max_parallel_workers_per_gather=0")
                for key in (257, 256):
                    if key == 256:
                        fixture.sql(db, "ALTER POLICY visible ON managed USING (id = 256)")
                    for mode in ("off", "on"):
                        reader(f"SET lakehouse.rowgroup_pruning={mode}")
                        data.ranges.clear()
                        responses.clear()
                        assert reader("SELECT count(*) FROM managed") == [str(values.count(key))]
                        touched = any(a < end and b > start for a, b in data.ranges)
                        size = sum(n for _, name, n in responses if name == path)
                        fetched = filtered and any(a < footer and b > end for a, b in data.ranges)
                        print(json.dumps(dict(case="protected-bloom", bloom=filtered, rows=count,
                                              fetched=fetched, mode=mode, present=key == 256,
                                              bytes=size, payload=touched)))
                        assert size > 0 and data.ranges
                        assert fetched == (filtered and count == 131072 and mode == "on"), data.ranges[:8]
                        assert touched == (not fetched or key == 256), data.ranges[:8]


def truth_table(fixture, login, reload_gate):
    # Exhaust the three-valued Boolean domain for two operands. Compare
    # row identities, since equal counts could conceal a swapped row.
    pairs = list(product((False, None, True), repeat=2))
    columns = [("id", "long", pa.int64(), list(range(len(pairs)))),
               ("a", "boolean", pa.bool_(), [a for a, _ in pairs]),
               ("b", "boolean", pa.bool_(), [b for _, b in pairs])]
    write = pq.write_table

    def single_rows(table, path, **kwargs):
        write(table, path, row_group_size=1, **kwargs)

    with (patch.object(pq, "write_table", single_rows),
          fixture.enrolled_database(columns=columns, descriptor="id bigint, a boolean, b boolean")
          as (db, role, _)):
        fixture.sql(db, f"""
            ALTER ROLE {role} LOGIN;
            CREATE TABLE reference_rows AS
              SELECT ((i-1)*3+j-1)::bigint AS id, a, b
              FROM unnest(ARRAY[false,NULL,true]) WITH ORDINALITY l(a,i)
              CROSS JOIN unnest(ARRAY[false,NULL,true]) WITH ORDINALITY r(b,j);
            GRANT SELECT ON reference_rows TO {role};
            ALTER TABLE managed SET (managed_rls=on);
            ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
            ALTER TABLE managed FORCE ROW LEVEL SECURITY;
            CREATE POLICY visible ON managed FOR SELECT USING (true);
        """)
        with login(db, role) as reader:
            reload_gate(reader, "on", hints="on")
            reader("SET max_parallel_workers_per_gather=0")
            for expr in ("a AND b", "a OR b", "NOT a", "NOT (a OR b)", "NOT (a AND b)",
                         "(a OR b) AND NOT b", "a OR (a AND b)", "a OR NOT a",
                         "a IS NULL OR b IS NOT NULL", "a IS DISTINCT FROM b",
                         "COALESCE(a,b)", "a OR b IS UNKNOWN"):
                fixture.sql(db, f"ALTER POLICY visible ON managed USING ({expr})")
                expected = sorted(reader(f"SELECT id FROM reference_rows WHERE {expr}"))
                for mode in ("off", "on"):
                    reader(f"SET lakehouse.rowgroup_pruning={mode}")
                    assert sorted(reader("SELECT id FROM managed")) == expected, (expr, mode)
                    assert reader("SELECT count(*) FROM managed") == [str(len(expected))], (expr, mode)


def scalar_cases(fixture, login, reload_gate):
    # Each column has two disjoint groups. Compare logical results with
    # hints disabled and measure reads from the same object in both modes.
    columns = [
        ("flag", "boolean", pa.bool_(), [True, True, False, False]),
        ("score", "double", pa.float64(), [None, None, 1.0, float("nan")]),
    ]
    write = pq.write_table
    responses = []

    def two_groups(table, path, **kwargs):
        write(table, path, row_group_size=2, **kwargs)

    with (patch.object(pq, "write_table", two_groups),
          fixture.enrolled_database(columns=columns, descriptor="flag boolean, score float8",
                                    responses=responses) as (db, role, calls)):
        fixture.sql(db, f"""
            ALTER ROLE {role} LOGIN;
            ALTER TABLE managed SET (managed_rls=on);
            ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
            ALTER TABLE managed FORCE ROW LEVEL SECURITY;
            CREATE POLICY visible ON managed FOR SELECT USING (true);
        """)
        with login(db, role) as reader:
            assert reader("SHOW lakehouse.managed_rls_read_hints") == ["off"]
            reload_gate(reader, "on", hints="on")
            reader("SET max_parallel_workers_per_gather=0")
            for expression, expected, narrower in (
                ("flag", 2, True), ("NOT flag", 2, True),
                ("score IS NULL", 2, True), ("score IS NOT NULL", 2, True),
                # PostgreSQL sorts NaN above all finite doubles.
                ("score > 42", 1, False),
            ):
                fixture.sql(db, f"ALTER POLICY visible ON managed USING ({expression})")
                sizes = []
                for mode in ("off", "on"):
                    reader(f"SET lakehouse.rowgroup_pruning={mode}")
                    calls.clear()
                    responses.clear()
                    assert reader("SELECT count(*) FROM managed") == [str(expected)]
                    sizes.append(sum(n for _, key, n in responses if key.endswith(".parquet")))
                assert 0 < sizes[1] < sizes[0]
                # Compare to a full projection of just this policy column.
                field = "flag" if "flag" in expression else "score"
                fixture.sql(db, f"ALTER POLICY visible ON managed USING ({field} IS NULL OR {field} IS NOT NULL)")
                responses.clear()
                assert reader("SELECT count(*) FROM managed") == ["4"]
                full = sum(n for _, key, n in responses if key.endswith(".parquet"))
                assert (sizes[1] < full if narrower else sizes[1] == full), (expression, sizes, full)


def decimal_conversion(fixture, login, reload_gate):
    """A protected projection or disjoint group must preserve numeric errors."""
    with fixture.enrolled_database(**fixture.decimal_input(True)) as (db, role, _):
        fixture.sql(db, f"""
            ALTER ROLE {role} LOGIN;
            ALTER TABLE managed SET (managed_rls=on);
            ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
            ALTER TABLE managed FORCE ROW LEVEL SECURITY;
            CREATE POLICY visible ON managed FOR SELECT USING (id > 0);
        """)
        with login(db, role) as reader:
            for mode in ("off", "on"):
                reload_gate(reader, "on", hints=mode)
                reader("SELECT extra FROM managed WHERE id=2", "22003")
                reader("SELECT amount FROM managed WHERE id=9", "22003")


def parquet_chunks(meta):
    for group in range(meta.num_row_groups):
        rg = meta.row_group(group)
        for i in range(rg.num_columns):
            col = rg.column(i)
            start = col.dictionary_page_offset if col.has_dictionary_page else col.data_page_offset
            yield group, col.path_in_schema, start, start + col.total_compressed_size


def touched_chunks(chunks, ranges):
    return {(g, name) for g, name, lo, hi in chunks
            if any(start < hi and end > lo for start, end in ranges)}


def covers_chunk(ranges, start, end):
    for lo, hi in sorted(ranges):
        if lo > start:
            break
        start = max(start, hi)
    return start >= end


def v3_fallback(fixture, login, reload_gate):
    """A protected v3 cut retains all chunks, including the deleted row's group."""
    assert covers_chunk([(93, 182), (4, 93)], 4, 182)
    assert not covers_chunk([(4, 92), (93, 182)], 4, 182)
    guard = fixture.guard
    rls = import_module("managed-rls-check")
    for pin in (guard.V3_PARENT, guard.V3_CHILD):
        child = pin == guard.V3_CHILD
        with fixture.disposable() as (db, role), TemporaryDirectory() as tmp:
            root = f"s3://warehouse/{db}"
            route = f"/v1/enrolled/namespaces/{db}/tables/events"
            objects, pointer, _, _ = guard.anchor_objects(Path(tmp), root, pin, side=("int", 40000))
            files = {}
            for path in objects:
                if path.endswith(".parquet"):
                    files[path] = objects[path] = TracedFile(objects[path])
                    files[path].ranges = []
            assert len(files) == 2
            responses = []
            with guard.origins(objects, route, pointer, responses=responses) as (origin, calls):
                fixture.sql(db, "CREATE EXTENSION lakehouse")
                binding = {"catalog_endpoint": origin, "object_endpoint": origin, "catalog_prefix": "enrolled",
                           "storage_root": root, "table_uuid": guard.V3_UUID}
                fixture.reader.enroll_managed_reader(db, role, binding, "score bigint, side integer", 0, 0, pin)
                fixture.sql(db, f"""
                    ALTER ROLE {role} LOGIN;
                    ALTER TABLE managed SET (managed_rls=on);
                    GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
                    CREATE TABLE reference_rows(score bigint);
                    INSERT INTO reference_rows VALUES (10),(20),(20),(30);
                    GRANT SELECT ON reference_rows TO {role};
                """)
                if child:
                    fixture.sql(db, "DELETE FROM reference_rows WHERE score=30")
                for table in ("managed", "reference_rows"):
                    fixture.sql(db, f"""
                        ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                        ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                        CREATE POLICY visible ON {table} FOR SELECT USING (score=20);
                    """)
                with login(db, role) as reader:
                    reader("SET lakehouse.rowgroup_pruning=on")
                    for hints in ("off", "on"):
                        reload_gate(reader, "on", hints=hints)
                        for score, rows in ((20, ["20", "20"]), (30, [] if child else ["30"])):
                            for table in ("managed", "reference_rows"):
                                fixture.sql(db, f"ALTER POLICY visible ON {table} USING (score={score})")
                            for target, expected in (("score", rows), ("count(*)", [str(len(rows))])):
                                query = f"SELECT {target} FROM managed"
                                assert reader(f"SELECT {target} FROM reference_rows") == expected
                                calls.clear()
                                responses.clear()
                                for data in files.values():
                                    data.ranges.clear()
                                assert reader(query) == expected
                                assert any(m == "GET" and p.endswith(".puffin") for m, p in calls) == child
                                assert rls.current_cut(reader)["pin"] == pin
                                for path, data in files.items():
                                    total = sum(n for _, key, n in responses if key == path)
                                    assert total == sum(hi - lo for lo, hi in data.ranges) > 0
                                    meta = pq.read_metadata(pa.BufferReader(data))
                                    for group, name, start, end in parquet_chunks(meta):
                                        assert covers_chunk(data.ranges, start, end), (
                                            pin, hints, score, target, group, name, data.ranges)
                        plan = reader("EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) SELECT count(*) FROM managed")
                        aggregate = json.loads("\n".join(plan))[0]["Plan"]
                        assert aggregate["Node Type"] == "Aggregate"
                        scan, = aggregate["Plans"]
                        assert scan["Node Type"] == "Seq Scan" and scan["Filter"] == "(score = 30)"
                        assert scan["Rows Removed by Filter"] == 3
                        # File a contains only scores 10 and 20. It still must be opened.
                        missing, = (p for p in files if p.endswith("/a.parquet"))
                        del objects[missing]
                        reader("SELECT count(*) FROM managed", "LD001")
                        objects[missing] = files[missing]
                        if child:
                            vector, = (p for p in objects if p.endswith(".puffin"))
                            with patch.dict(objects):
                                del objects[vector]
                                reader("SELECT count(*) FROM managed", "55000")
                            assert reader("SELECT count(*) FROM managed") == ["0"]
            print("protected v3 fallback passed", pin, flush=True)


def check():
    if not __debug__:
        raise RuntimeError("protected projection checks require assertions")
    rls = import_module("managed-rls-check")
    with rls.cluster() as reload_gate:
        fixture = import_module("managed-projection-check")
        preflight = import_module("managed-rls-preflight")
        login = import_module("scoped-read-check").login
        scalar_cases(fixture, login, reload_gate)
        decimal_conversion(fixture, login, reload_gate)
        v3_fallback(fixture, login, reload_gate)
        truth_table(fixture, login, reload_gate)
        multiple_files(fixture, login, reload_gate)
        multiple_files(fixture, login, reload_gate, mode="full")
        indexed_pages(fixture, login, reload_gate)
        bloom_membership(fixture, login, reload_gate)
        objects, responses = {}, []
        published = list(range(10_000))
        write = pq.write_table

        def sorted_groups(table, path, **kwargs):
            write(table.sort_by([("id", "ascending")]), path, row_group_size=1000,
                  write_page_index=True, **kwargs)

        with (patch.object(pq, "write_table", sorted_groups),
              patch.object(fixture, "ID", (*fixture.ID[:3], [i % 100 for i in published])),
              patch.object(fixture, "PAD", (*fixture.PAD[:3], [None] * len(published))),
              patch.object(fixture, "EXTRA", (*fixture.EXTRA[:3], published)),
              fixture.enrolled_database(responses=responses, object_store=objects)
              as (db, role, calls)):
            path, = (key for key in objects if key.endswith(".parquet"))
            data = objects[path] = TracedFile(objects[path])
            data.ranges = []
            meta = pq.read_metadata(pa.BufferReader(data))
            assert meta.num_row_groups == 10
            chunks = list(parquet_chunks(meta))
            for group in range(meta.num_row_groups):
                rg = meta.row_group(group)
                stats = rg.column(0).statistics
                assert (stats.min, stats.max) == (group * 10, group * 10 + 9)

            def policy(expression):
                fixture.sql(db, f"ALTER POLICY visible ON managed USING ({expression})")

            fixture.sql(db, f"""
                ALTER ROLE {role} LOGIN;
                ALTER TABLE managed SET (managed_rls=on);
                ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
                ALTER TABLE managed FORCE ROW LEVEL SECURITY;
                CREATE POLICY visible ON managed FOR SELECT USING (id < 1);
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
            """)
            with login(db, role) as reader:
                reload_gate(reader, "on", hints="on")
                reader("SET max_parallel_workers_per_gather=0")
                reader("SET plan_cache_mode=force_generic_plan")
                reader("PREPARE tally AS SELECT count(*) FROM managed")

                def verify(statement, expected, columns, groups=10):
                    calls.clear()
                    responses.clear()
                    data.ranges.clear()
                    actual = reader(statement)
                    assert sorted(actual) == sorted(map(str, expected)), statement
                    preflight.check_origin(db, calls, responses)
                    cut = rls.current_cut(reader)
                    assert cut["pin"] == fixture.analyze.HEAD and len(cut["overlay"]) == mixed
                    # Refuse unobserved full GETs as well as any overlap with a skipped chunk.
                    total = sum(n for _, key, n in responses if key == path)
                    assert total == sum(end - start for start, end in data.ranges) > 0
                    expected_groups = range(groups) if isinstance(groups, int) else groups
                    touched = touched_chunks(chunks, data.ranges)
                    assert touched == {(g, col) for g in expected_groups for col in columns}, (
                        statement, mixed, touched, columns, groups)
                    print(json.dumps(dict(case="protected-projection", mixed=mixed,
                                          statement=statement, rows=len(actual),
                                          columns=sorted(columns), groups=groups, parquet_bytes=total)), flush=True)
                    return total

                for mixed in (False, True):
                    if mixed:
                        # Duplicate a published row, add another authorized row and a hidden one.
                        fixture.sql(db, "INSERT INTO managed VALUES (0,NULL,0),(0,7,10100),(99,8,10199)")
                    values = published + ([0, 10100, 10199] if mixed else [])
                    narrow = [i for i in values if i % 100 == 0]
                    count_bytes = []
                    for limit in (1, 90):
                        policy(f"id < {limit}")
                        visible = [i for i in values if i % 100 < limit]
                        groups = (limit + 9) // 10
                        count_bytes.append(verify("EXECUTE tally", [len(visible)], {"id"}, groups))
                        verify("SELECT extra FROM managed", visible, {"id", "extra"}, groups)
                        verify("SELECT count(*) FROM managed WHERE id < 1", [len(narrow)], {"id"}, 1)
                    assert count_bytes[0] < count_bytes[1], (mixed, count_bytes)
                    verify("SELECT m FROM managed m WHERE id < 1",
                           [f"(0,{7 if i == 10100 else ''},{i})" for i in narrow], {"id", "pad", "extra"})
                    # The cached count now needs an otherwise unreferenced payload column.
                    policy("id < 90 AND extra < 13")
                    verify("EXECUTE tally", [sum(i < 13 for i in values)], {"id", "extra"}, 2)
                    policy("(id >= 10 AND id < 20) OR id < 15 OR id = 99")
                    union = [i for i in values if i % 100 < 20 or i % 100 == 99]
                    verify("SELECT extra FROM managed", union, {"id", "extra"}, [0, 1, 9])
                    verify("EXECUTE tally", [len(union)], {"id"}, [0, 1, 9])
                    # Unsupported arithmetic in one arm retains the entire disjunction.
                    policy("id < 1 OR id % 20 = 7")
                    verify("EXECUTE tally", [sum(i % 100 == 0 or i % 20 == 7 for i in values)], {"id"})
                    policy("id < 1")
                    verify("EXECUTE tally", [len(narrow)], {"id"}, 1)
                    # The physical target list shortcut belongs only to plain count(*).
                    assert reader("SELECT count(*) FILTER (WHERE extra = 0) FROM managed") == [
                        str(1 + mixed)]
                    assert reader("SELECT sum(extra) FROM managed") == [str(sum(narrow))]
                    assert reader("SELECT count(pad) FROM managed") == [str(int(mixed))]
                    # A row-independent policy needs only a batch length.
                    # The narrowest field is all NULL in the published file.
                    policy("true")
                    verify("EXECUTE tally", [len(values)], {"pad"})
                    # No published group has a non-NULL pad. The local
                    # overlay still contributes both non-NULL values.
                    policy("pad IS NOT NULL OR id < 1")
                    verify("EXECUTE tally", [len(narrow) + mixed], {"id", "pad"}, 1)
                    policy("id < 0")
                    assert reader("EXECUTE tally") == ["0"]
                    policy("id < 1")
                    all_columns = {"id", "pad", "extra"}
                    reader("SET lakehouse.rowgroup_pruning=off")
                    verify("EXECUTE tally", [len(narrow)], all_columns)
                    reader("RESET lakehouse.rowgroup_pruning")
                    reload_gate(reader, "on", hints="off")
                    verify("EXECUTE tally", [len(narrow)], all_columns)
                    reload_gate(reader, "on", hints="on")
                    verify("EXECUTE tally", [len(narrow)], {"id"}, 1)
                    fixture.sql(db, f"REVOKE SELECT ON managed FROM {role}")
                    calls.clear()
                    responses.clear()
                    reader("EXECUTE tally", "42501")
                    assert not calls and not responses
                    fixture.sql(db, f"GRANT SELECT ON managed TO {role}")


if __name__ == "__main__":
    check()
