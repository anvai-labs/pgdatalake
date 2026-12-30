"""Untimed PostgreSQL protected query preflight on a disposable fork cluster."""

from collections import Counter
from importlib import import_module
import json
from unittest.mock import patch


def check_origin(db, calls, responses):
    assert Counter(calls) == Counter((method, path) for method, path, _ in responses)
    for route in (f"/v1/enrolled/namespaces/{db}/tables/events",
                  f"/warehouse/{db}/metadata/metadata.json"):
        assert calls.count(("GET", route)) == 1
        assert any(method == "GET" and path == route and size > 0
                   for method, path, size in responses)


def check_policy_change(reader, sql, db, role, calls, responses, rls, baseline, broad, narrow):
    pid = reader("SELECT pg_backend_pid()")
    reader("SET max_parallel_workers_per_gather=0")

    def verify(rows):
        for query, expected in (("extra", rows), ("count(*)", [len(rows)])):
            calls.clear()
            responses.clear()
            assert sorted(map(int, reader(f"SELECT {query} FROM managed"))) == expected
            check_origin(db, calls, responses)
            assert rls.current_cut(reader) == baseline

    verify(broad)
    sql(db, f"REVOKE SELECT ON managed FROM {role}")
    for query in ("extra", "count(*)"):
        calls.clear()
        responses.clear()
        reader(f"SELECT {query} FROM managed", "42501")
        assert not calls and not responses
    sql(db, f"""
        BEGIN;
        ALTER POLICY visible ON managed USING (id < 1);
        GRANT SELECT ON managed TO {role};
        COMMIT;
    """)
    verify(narrow)
    assert reader("SELECT pg_backend_pid()") == pid


def check(*, observer=None):
    if not __debug__:
        raise RuntimeError("preflight requires Python assertions")
    rls = import_module("managed-rls-check")
    with rls.cluster(scope=observer.scope if observer else None) as reload_gate:
        fixture = import_module("managed-projection-check")
        login = import_module("scoped-read-check").login
        # Duplicate the first hundred payloads in staging. Every policy
        # bucket has one duplicate whose multiplicity must be preserved.
        published = list(range(10_000))
        hints = observer is not None and observer.hints
        if hints:
            published.sort(key=lambda i: i % 100)
        staged = list(range(100))
        responses = []
        objects = {}
        with (patch.object(fixture, "ID", (*fixture.ID[:3], [i % 100 for i in published])),
              patch.object(fixture, "PAD", (*fixture.PAD[:3], [None] * len(published))),
              patch.object(fixture, "EXTRA", (*fixture.EXTRA[:3], published)),
              fixture.enrolled_database(responses=responses, object_store=objects,
                                        row_group_size=1000 if hints else None)
              as (db, role, calls)):
            sql = fixture.sql
            sql(db, f"""
                ALTER ROLE {role} LOGIN;
                CREATE TABLE reference_rows(id bigint, pad integer, extra bigint);
                INSERT INTO reference_rows SELECT i%100,NULL,i FROM generate_series(0,9999) i;
                ALTER TABLE managed SET (managed_rls=on);
                GRANT SELECT ON reference_rows TO {role};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
            """)
            for table in ("reference_rows", "managed"):
                sql(db, f"""
                    INSERT INTO {table} SELECT i,NULL,i FROM generate_series(0,99) i;
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table} FOR SELECT USING (id < 1);
                """)
            with login(db, role) as reader:
                reload_gate(reader, "on")
            data, = (v for k, v in objects.items() if k.endswith(".parquet"))
            file_size = len(data)
            if hints:
                import pyarrow as pa
                import pyarrow.parquet as pq
                meta = pq.read_metadata(pa.BufferReader(data))
                assert meta.num_row_groups == 10
                for index in range(10):
                    group = meta.row_group(index)
                    stats = group.column(0).statistics
                    assert group.num_rows == 1000 and (stats.min, stats.max) == (10 * index, 10 * index + 9)
            baseline = None
            for percent in (1, 90):
                if percent == 90:
                    sql(db, """
                        BEGIN;
                        ALTER POLICY visible ON reference_rows USING (id < 90);
                        ALTER POLICY visible ON managed USING (id < 90);
                        COMMIT;
                    """)
                rows = sorted(i for i in published + staged if i % 100 < percent)
                assert len(rows) == 101 * percent
                for query, expected in (("extra", rows), ("count(*)", [len(rows)])):
                    schedule = observer.schedule() if observer else [(0, "reference_rows"), (0, "managed")]
                    if hints:
                        with login(db, role) as control:
                            calls.clear()
                            responses.clear()
                            assert sorted(map(int, control(f"SELECT {query} FROM reference_rows"))) == expected
                            assert not calls and not responses
                    for pair, arm in schedule:
                        table = "managed" if hints else arm
                        if hints:
                            with login(db, role) as control:
                                reload_gate(control, "on", hints=arm)
                        with login(db, role) as reader:
                            assert reader("SHOW lakehouse.managed_rls") == ["on"]
                            assert reader("SHOW lakehouse.managed_rls_read_hints") == [arm if hints else "off"]
                            if hints:
                                assert reader("SHOW lakehouse.rowgroup_pruning") == ["on"]
                            assert reader("SELECT lakehouse.managed_read_cut_evidence() IS NULL") == ["t"]
                            reader("SET max_parallel_workers_per_gather=0")
                            assert reader("SHOW max_parallel_workers_per_gather") == ["0"]
                            statement = f"SELECT {query} FROM {table}"
                            if observer:
                                observer.prepare(reader)
                            pid = reader("SELECT pg_backend_pid()")
                            phases = ("first", "repeat") if observer and observer.reuse else ("first",)
                            for phase in phases:
                                calls.clear()
                                responses.clear()
                                if observer and pair:
                                    actual, metrics = observer.execute(reader, statement)
                                else:
                                    actual, metrics = reader(statement), {}
                                assert reader("SELECT pg_backend_pid()") == pid
                                assert sorted(map(int, actual)) == expected
                                if table == "reference_rows":
                                    assert not calls and not responses
                                else:
                                    # Last-cut evidence persists between statements. Require
                                    # an independent catalog observation in this window.
                                    check_origin(db, calls, responses)
                                    cut = rls.current_cut(reader)
                                    assert cut["pin"] == fixture.analyze.HEAD and len(cut["overlay"]) == 1
                                    if baseline is None:
                                        baseline = cut
                                    assert cut == baseline
                                    payload = sum(n for _, path, n in responses if path.endswith(".parquet"))
                                    assert payload > 0 or phase == "repeat"
                                    if not observer or not (observer.reuse or hints):
                                        print(json.dumps({"case": "protected-preflight", "percent": percent,
                                                          "query": query, "authorized_rows": len(rows),
                                                          "requests": len(calls), "parquet_bytes": payload,
                                                          "file_bytes": file_size, "cut": cut}), flush=True)
                                if observer:
                                    observer.record(pair, percent, query, table, metrics, responses,
                                                    len(rows), phase, hints=arm if hints else None)
            if observer and (observer.reuse or hints):
                if hints:
                    with login(db, role) as control:
                        reload_gate(control, "on", hints="on")
                with login(db, role) as reader:
                    check_policy_change(reader, sql, db, role, calls, responses, rls, baseline,
                                        rows, sorted(i for i in published + staged if i % 100 == 0))


if __name__ == "__main__":
    check()
