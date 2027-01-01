#!/usr/bin/env python3
"""The grouped membership rewrite under managed capture, across a publication.

Each scan of a capture-bound table chooses its own snapshot and takes the rows
that are not yet in it from this server. The rewrite puts one scan where the
self-join had two, so it may rely on equal rows only, never on equal snapshots.

The catalog gateway publishes the pending rows before it answers the second
scan of one statement. Its scans then read different snapshots, and the answer
stays the count that Python forms from the rows. Trino only writes the base.
Once per mode, each in a namespace of its own.
"""

import argparse
import importlib
import json
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from publication_fixture import sql

held = importlib.import_module("managed-cut-sql-check")
cut, restart, login, trino = held.cut, held.restart, held.login, held.trino
member = importlib.import_module("managed-membership-check")

# Keys 1 and 3 have two values in the base. The pending rows give key 2 its
# second value and bring key 9. Key 8 keeps one value.
BASE = [(k, v) for k in range(1, 9) for v in ((1, 2) if k in (1, 3) else (5, 5))]
PENDING = [(2, 6), (9, 1), (9, 2), (8, 5)]


def rows(values):
    return ", ".join(f"({k}, {v})" for k, v in values)


def exercise(name, reader, worker, mode):
    relation = f"iceberg.{name}.events"
    trino(f"CREATE TABLE {relation} (k bigint, v bigint) WITH (format_version=2)")
    trino(f"INSERT INTO {relation} VALUES {rows(BASE)}")
    history = f'SELECT snapshot_id FROM iceberg.{name}."events$refs" WHERE name=\'main\''
    parent = trino(history)
    route, _, metadata = restart.enrolled_metadata(name)
    table, root = metadata["table-uuid"], metadata["location"].rstrip("/")
    incarnation, binding, operation = (str(uuid4()) for _ in range(3))
    prefix = route.split("/namespaces/", 1)[0].removeprefix("/catalog/v1").lstrip("/")
    request, armed, answered = cut.trino_fixture.catalog_request, [], []

    def between_scans(method, path, *args):
        if method == "GET" and armed:
            answered.append(path)
            if len(answered) == 2:
                armed.pop()()
        return request(method, path, *args)

    with patch.object(cut.trino_fixture, "catalog_request", between_scans), \
            cut.dropped_catalog_reply(route) as (endpoint, posts, reads):
        approval = restart.approved_target(name, endpoint, prefix, table, table, root, binding, incarnation)
        sql(name, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER cut_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE TABLE events(k bigint, v bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('events', '{name}.events', 'cut_catalog');
            GRANT SELECT ON events TO {reader};
            GRANT USAGE ON SCHEMA lakehouse TO {reader};
            GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {reader};
            SELECT lakehouse.enroll_managed_capture_with_anchor('events', '{name}.events',
                'cut_catalog', '{incarnation}', '{binding}', '{table}', '{table}', '{root}', 0, 0, {parent});
            SELECT lakehouse.grant_publication_send('{binding}', '{prefix}', 'us-east-1')""")
        held.install_reader_grant(name, binding, reader, prefix)
        query = member.ask("events")
        before = member.count([(k, v, None) for k, v in BASE])
        after = member.count([(k, v, None) for k, v in BASE + PENDING])
        assert before != after

        with login(name, reader) as run:
            def pin():
                return json.loads(run("SELECT lakehouse.managed_read_cut_evidence()")[0])["pin"]

            run(f"SET lakehouse.grouped_membership = {mode}")
            plan = "\n".join(run("EXPLAIN (COSTS OFF, VERBOSE) " + query))
            grouped, scans = member.GROUPED in plan, plan.count(" on public.events")
            assert (grouped, scans) == ((False, 3) if mode == "off" else (True, 2)), plan
            assert run(query) == [before]

            sql(name, f"INSERT INTO events VALUES {rows(PENDING)}")
            assert run(query) == [after]
            assert pin() == int(parent)

            segments = sql(name, "SELECT string_agg(seg_id::text, ',') FROM " + held.SEG)
            sql(name, f"SELECT lakehouse.claim_managed_publication('{operation}', ARRAY[{segments}]::bigint[])")

            def publish():
                hint = json.loads(sql(name, "SELECT row_to_json(c) FROM "
                                      "lakehouse.discover_managed_publication_claims(NULL, 16) c"))
                assert cut.run_worker(worker, name, operation, approval, hint,
                                      columns=["k", "v"]) == "hold dispatch_unknown"

            armed.append(publish)
            got = run(query)
            assert not armed and len(posts) == 1 and 200 <= posts[0][0] < 300, posts
            child = trino(history)
            # The last scan read the new snapshot, the first one the old.
            assert child != parent and pin() == int(child), (pin(), parent, child)
            assert got == [after], (mode, got, after)
            assert run(query) == [after]
    print(json.dumps({"case": "publication-between-scans", "mode": mode, "scans": scans,
                      "pins": [int(parent), int(child)], "answers": [before, after]}), flush=True)


def drill(worker, mode):
    name = f"membership_{mode}_" + uuid4().hex[:12]
    reader = name + "_reader"
    trino(f"CREATE SCHEMA iceberg.{name}")
    try:
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(name, f"CREATE ROLE {reader} LOGIN")
            exercise(name, reader, worker, mode)
        finally:
            sql("postgres", f"DROP DATABASE {name} WITH (FORCE)")
            sql("postgres", f"DROP ROLE IF EXISTS {reader}")
    finally:
        trino(f"DROP TABLE IF EXISTS iceberg.{name}.events; DROP SCHEMA iceberg.{name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", required=True, type=Path)
    worker = parser.parse_args().worker.resolve()
    for mode in ("off", "force"):
        drill(worker, mode)


if __name__ == "__main__":
    main()
