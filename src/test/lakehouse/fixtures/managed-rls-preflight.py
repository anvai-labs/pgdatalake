"""Untimed PostgreSQL protected query preflight on a disposable fork cluster."""

from importlib import import_module
import json
from unittest.mock import patch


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
        staged = list(range(100))
        responses = []
        objects = {}
        with (patch.object(fixture, "ID", (*fixture.ID[:3], [i % 100 for i in published])),
              patch.object(fixture, "PAD", (*fixture.PAD[:3], [None] * len(published))),
              patch.object(fixture, "EXTRA", (*fixture.EXTRA[:3], published)),
              fixture.enrolled_database(responses=responses, object_store=objects)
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
            file_size, = (len(data) for path, data in objects.items() if path.endswith(".parquet"))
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
                    for pair, table in schedule:
                        with login(db, role) as reader:
                            assert reader("SHOW lakehouse.managed_rls") == ["on"]
                            assert reader("SELECT lakehouse.managed_read_cut_evidence() IS NULL") == ["t"]
                            reader("SET max_parallel_workers_per_gather=0")
                            assert reader("SHOW max_parallel_workers_per_gather") == ["0"]
                            calls.clear()
                            responses.clear()
                            statement = f"SELECT {query} FROM {table}"
                            if observer:
                                observer.prepare(reader)
                            if observer and pair:
                                actual, metrics = observer.execute(reader, statement)
                            else:
                                actual, metrics = reader(statement), {}
                            assert sorted(map(int, actual)) == expected
                            if observer:
                                assert len(calls) == len(responses)
                                observer.record(pair, percent, query, table, metrics, responses, len(rows))
                            if table == "reference_rows":
                                assert not calls and not responses
                                continue
                            cut = rls.current_cut(reader)
                            assert cut["pin"] == fixture.analyze.HEAD and len(cut["overlay"]) == 1
                            if baseline is None:
                                baseline = cut
                            assert cut == baseline
                            assert len(calls) == len(responses)
                            payload = sum(n for _, path, n in responses if path.endswith(".parquet"))
                            assert payload > 0
                            print(json.dumps({"case": "protected-preflight", "percent": percent,
                                              "query": query, "authorized_rows": len(rows),
                                              "requests": len(calls), "parquet_bytes": payload,
                                              "file_bytes": file_size, "cut": cut}), flush=True)


if __name__ == "__main__":
    check()
