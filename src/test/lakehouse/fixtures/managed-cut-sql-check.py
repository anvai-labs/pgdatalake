"""Drive the lost-reply managed cut through ordinary bound TableAM SQL.

One writer POST is accepted behind the catalog reply-loss barrier; three
held reader snapshots observe the accepted append at exactly one
compatible pin each ([10], [10,20], [10,20,20]) with recorded pin and
overlay evidence, zero reader POSTs and one observation GET per scan.
A forced rescan keeps the original cut with zero catalog resolutions;
denied, expired and uncertifiable enrollments never emit a row.
"""

import argparse
import hashlib
import importlib
import json
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

from publication_fixture import HDR, SEG, sql

cut = importlib.import_module("managed-cut-check")
restart = importlib.import_module("bound-publication-restart")

login = importlib.import_module("scoped-read-check").login
trino = restart.trino

PROFILE = "lakehouse_publication_credentials"


def retention_key(table, pin):
    """The key of a cut's hold (module retention): the first 64 bits of
    SHA-256(0x01 || table UUID || pin, big-endian), as pg_locks shows an
    advisory lock on one bigint (classid high, objid low) and as SQL takes it."""
    digest = hashlib.sha256(b"\x01" + UUID(table).bytes + int(pin).to_bytes(8, "big", signed=True)).digest()
    key = int.from_bytes(digest[:8], "big")
    return key >> 32, key & 0xFFFFFFFF, int.from_bytes(digest[:8], "big", signed=True)


def holds(db, pid):
    """The advisory locks of one backend: (classid, objid, mode), single-bigint keys only."""
    rows = sql(db, f"""
        SELECT classid::bigint, objid::bigint, mode FROM pg_locks
        WHERE locktype = 'advisory' AND objsubid = 1 AND granted AND pid = {pid}
        ORDER BY 1, 2""")
    return [(int(a), int(b), mode) for a, b, mode in (row.split("|") for row in rows.splitlines())]


def reader_mapping(db, reader, server):
    return sql(db, f"""
        SELECT m.oid FROM pg_user_mapping m
        JOIN pg_foreign_server s ON s.oid = m.umserver
        JOIN pg_roles r ON r.oid = m.umuser
        WHERE s.srvname = '{server}' AND r.rolname = '{reader}'
    """)


def install_reader_grant(db, binding, reader, prefix, *, purpose="read", server="reader_credentials",
                         ttl="15 minutes"):
    if sql(db, f"SELECT count(*) FROM pg_foreign_server WHERE srvname = '{server}'") != "1":
        sql(db, f"CREATE SERVER {server} FOREIGN DATA WRAPPER {PROFILE};")
    sql(db, f"""
        CREATE USER MAPPING IF NOT EXISTS FOR {reader} SERVER {server} OPTIONS (
            purpose '{purpose}', token 'fixture-read', s3_access_key 'lakehouse-reader',
            s3_secret_key 'lakehouse-reader-password');
    """)
    mapping = reader_mapping(db, reader, server)
    sql(db, f"SELECT lakehouse.grant_managed_read('{binding}', '{reader}', {mapping}, "
            f"catalog_prefix => '{prefix}', ttl => interval '{ttl}')")
    return mapping


def protected_reads(db, reader, worker, operation, approval, posts, reads, windows):
    # The heap shares both writer transactions and each reader's snapshot.
    # Each new row has the same value, so losing multiplicity fails parity.
    check_plan = importlib.import_module("managed-rls-check").check_plan

    def compare(run, size, pin, overlay, *, pending, phase):
        expected = {"pin": int(pin), "proved": pending, "overlay": [int(i) for i in overlay]}
        for query, want in (("id", ["20"] * size), ("count(*)", [str(size)])):
            assert run(f"SELECT {query} FROM reference_rows") == want
            assert run(f"SELECT {query} FROM events") == want
            state = json.loads(run("SELECT lakehouse.managed_read_cut_evidence()")[0])
            assert state == expected, (state, expected)
            check_plan(run, f"SELECT {query} FROM events", "events", size, 1, 20,
                       phase, count=query == "count(*)", cut=state)

    for window in windows:
        compare(*window, pending=True, phase="pending")
    lookup = json.loads(sql(db, "SELECT row_to_json(c) FROM "
                                "lakehouse.discover_managed_publication_claims(NULL, 16) c"))
    assert (lookup["operation_id"], lookup["mode"]) == (operation, "lookup")
    fresh, size, child, overlay = windows[-1]
    assert cut.run_worker(worker, db, operation, approval, lookup) == f"verified {child} 2"
    for window in windows:
        compare(*window, pending=False, phase="verified")

    # Reuse the backend after advancing to a snapshot that sees verification.
    fresh("COMMIT")
    compare(fresh, size, child, overlay, pending=False, phase="new-snapshot")
    fresh("SET plan_cache_mode = force_generic_plan")
    for table in ("events", "reference_rows"):
        fresh(f"PREPARE read_{table} AS SELECT id FROM {table}")
        assert fresh(f"EXECUTE read_{table}") == ["20", "20"]
    sql(db, f"REVOKE SELECT ON events, reference_rows FROM {reader}")
    start = len(reads)
    for table in ("events", "reference_rows"):
        fresh(f"EXECUTE read_{table}", "42501")
    assert len(reads) == start
    sql(db, f"GRANT SELECT ON events, reference_rows TO {reader}")
    for table in ("events", "reference_rows"):
        assert fresh(f"EXECUTE read_{table}") == ["20", "20"]
    assert len(posts) == 1
    print(json.dumps({"case": "protected-publication", "visible_counts": [0, 1, 2],
                      "catalog_posts": len(posts), "revoked": "42501"}), flush=True)


def exercise(db, namespace, writer, reader, owner, worker, nouser, protected):
    relation = f"iceberg.{namespace}.events"
    trino(f"CREATE TABLE {relation} (id bigint) WITH (format_version=2)")
    trino(f"INSERT INTO {relation} VALUES (10)")
    history = f'SELECT snapshot_id FROM iceberg.{namespace}."events$refs" WHERE name=\'main\''
    parent = trino(history)
    route, _, metadata = restart.enrolled_metadata(namespace)
    authority = metadata["table-uuid"]
    incarnation, binding = str(uuid4()), str(uuid4())
    table = metadata["table-uuid"]
    root = metadata["location"]
    prefix = route.split("/namespaces/", 1)[0].removeprefix("/catalog/v1").lstrip("/")

    with cut.dropped_catalog_reply(route) as (endpoint, posts, reads):
        approval = restart.approved_target(namespace, endpoint, prefix, authority, table,
                                           root.rstrip("/"), binding, incarnation)
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER cut_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke',
                 s3_endpoint 'http://127.0.0.1:9000');
            CREATE TABLE events(id bigint) USING lakehouse WITH (write_mode='staged');
            SELECT lakehouse.attach_table('events', '{namespace}.events', 'cut_catalog');
            GRANT INSERT, SELECT ON events TO {writer}, {reader};
            GRANT USAGE ON SCHEMA lakehouse TO {reader};
            GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {reader};
            SELECT lakehouse.enroll_managed_capture_with_anchor('events', '{namespace}.events',
                'cut_catalog', '{incarnation}', '{binding}', '{authority}', '{table}',
                '{root.rstrip("/")}', 0, 0, {parent});
            SELECT lakehouse.grant_publication_send('{binding}', '{prefix}', 'us-east-1');
        """)

        # Baseline: unadmitted bound scan keeps the historical 0A000, and a
        # declined scan makes zero catalog requests.
        baseline = len(reads)
        sql(db, f"SET ROLE {reader}; SELECT id FROM events ORDER BY id;", error="0A000")
        assert len(reads) == baseline, reads
        print(json.dumps({"case": "baseline-0a000-untouched", "catalog_gets": 0}), flush=True)

        install_reader_grant(db, binding, reader, prefix)

        # Plain EXPLAIN opens no objects even with the grant present.
        explain_reads = len(reads)
        sql(db, f"SET ROLE {reader}; EXPLAIN SELECT id FROM events;")
        assert len(reads) == explain_reads, reads

        # Structural grant rejections: a wrong-purpose mapping and a PUBLIC
        # mapping are refused by the grant function itself.
        sql(db, f"""
            CREATE SERVER wrong_purpose FOREIGN DATA WRAPPER {PROFILE};
            CREATE USER MAPPING FOR {reader} SERVER wrong_purpose OPTIONS (
                purpose 'send', token 'fixture-send', s3_access_key 'lakehouse-test',
                s3_secret_key 'lakehouse-test-password');
        """)
        sql(db, f"SELECT lakehouse.grant_managed_read('{binding}', '{reader}', "
                f"{reader_mapping(db, reader, 'wrong_purpose')})", error="42501")
        sql(db, f"""
            CREATE SERVER public_purpose FOREIGN DATA WRAPPER {PROFILE};
            CREATE USER MAPPING FOR PUBLIC SERVER public_purpose OPTIONS (
                purpose 'read', token 'fixture-read', s3_access_key 'lakehouse-reader',
                s3_secret_key 'lakehouse-reader-password');
        """)
        public_mapping = sql(db, """
            SELECT m.oid FROM pg_user_mapping m
            JOIN pg_foreign_server s ON s.oid = m.umserver
            WHERE s.srvname = 'public_purpose'
        """)
        sql(db, f"SELECT lakehouse.grant_managed_read('{binding}', '{reader}', {public_mapping})",
            error="42501")

        mirror = ""
        if protected:
            sql(db, f"""
                CREATE TABLE reference_rows(id bigint);
                INSERT INTO reference_rows VALUES (10);
                GRANT SELECT ON reference_rows TO {reader};
                GRANT INSERT ON reference_rows TO {writer};
                ALTER TABLE events SET (managed_rls=on);
            """)
            for table_name in ("events", "reference_rows"):
                sql(db, f"""
                    ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table_name} FOR SELECT USING (id=20);
                    CREATE POLICY append ON {table_name} FOR INSERT TO {writer} WITH CHECK (true);
                """)
            mirror = "INSERT INTO reference_rows VALUES (20);"

        # Two writer commits behind three held reader snapshots; ledger
        # instrumentation uses admin sessions inside the same visibility
        # windows (the reader itself never touches the ledger).
        with login(db, reader) as before_r:
            before_r("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            before_r("SELECT 1 AS held")
            with login(db, owner) as view_before:
                view_before("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                before_view = cut.ledger_snapshot(view_before, binding)
            assert before_view[1] == {}, before_view
            sql(db, f"BEGIN; SET LOCAL ROLE {writer}; INSERT INTO events VALUES (20); {mirror} COMMIT;")
            with login(db, reader) as between_r:
                between_r("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                between_r("SELECT 1 AS held")
                with login(db, owner) as view_middle:
                    view_middle("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    middle_view = cut.ledger_snapshot(view_middle, binding)
                    first_id, = middle_view[1]
                    assert middle_view[1] == {first_id: ([20], False)}, middle_view
                    sql(db, f"""
                        BEGIN; SET LOCAL ROLE {writer};
                        INSERT INTO events VALUES (20); {mirror}
                        SAVEPOINT thrown_away; INSERT INTO events VALUES (99);
                        ROLLBACK TO thrown_away; COMMIT;
                    """)
                    with login(db, reader) as fresh_r:
                        fresh_r("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        fresh_r("SELECT 1 AS held")
                        with login(db, owner) as view_fresh:
                            view_fresh("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            fresh_view = cut.ledger_snapshot(view_fresh, binding)
                            late_id, = fresh_view[1].keys() - {first_id}
                            assert fresh_view[1] == {first_id: ([20], False),
                                                     late_id: ([20], False)}, fresh_view

                            # One accepted writer POST behind the barrier.
                            operation = str(uuid4())
                            sql(db, f"SELECT lakehouse.claim_managed_publication('{operation}', "
                                    f"ARRAY[{first_id},{late_id}]::bigint[])")
                            hint = json.loads(sql(db, "SELECT row_to_json(c) FROM "
                                                      "lakehouse.discover_managed_publication_claims"
                                                      "(NULL, 16) c"))
                            assert hint["binding_id"] == binding, hint
                            assert cut.run_worker(worker, db, operation, approval, hint) \
                                == "hold dispatch_unknown"
                            assert len(posts) == 1 and 200 <= posts[0][0] < 300
                            child = trino(history)
                            assert child != parent
                            assert sql(db, f"""
                                SELECT a.expected_parent = {parent}
                                       AND a.proposed_snapshot_id = {child}
                                       AND c.verified_snapshot_id IS NULL
                                FROM lakehouse.publication_attempts a
                                JOIN {HDR} c USING (operation_id)
                                WHERE a.operation_id='{operation}'
                            """) == "t"

                            if protected:
                                protected_reads(db, reader, worker, operation, approval, posts, reads, (
                                    (before_r, 0, parent, []),
                                    (between_r, 1, parent, [first_id]),
                                    (fresh_r, 2, child, []),
                                ))
                                return  # drill() owns cleanup even on early exit

                            # The drill: three held snapshots, one cut each.
                            scan_reads = len(reads)
                            expected = (
                                (before_r, ["10"], parent, []),
                                (between_r, ["10", "20"], parent, [first_id]),
                                (fresh_r, ["10", "20", "20"], child, []),
                            )
                            for scanner, rows, pin, overlay in expected:
                                evidence = json.loads(
                                    scanner("SELECT lakehouse.managed_read_cut_evidence()")[0]) \
                                    if False else None
                                got = scanner("SELECT id FROM events ORDER BY id")
                                state = json.loads(
                                    scanner("SELECT lakehouse.managed_read_cut_evidence()")[0])
                                assert got == rows, (repr(got), repr(rows), state)
                                assert state == {"pin": int(pin), "proved": True,
                                                 "overlay": [int(i) for i in overlay]}, state
                            assert len(reads) - scan_reads == 3, reads[scan_reads:]
                            assert reads[scan_reads:] == [(route, "Bearer fixture-read")] * 3, reads
                            assert len(posts) == 1

                            # The hold (module retention): each cut holds one
                            # shared advisory lock on the key of its table
                            # and pin, and no other. Two readers of one pin
                            # share it; an exclusive taker is kept out.
                            pids = {r: int(r("SELECT pg_backend_pid()")[0])
                                    for r in (before_r, between_r, fresh_r)}
                            for scanner, _, pin, _ in expected:
                                high, low, _ = retention_key(table, pin)
                                assert holds(db, pids[scanner]) == [(high, low, "ShareLock")], \
                                    (pin, holds(db, pids[scanner]))
                            for pin in (parent, child):
                                assert sql(db, f"SELECT pg_try_advisory_xact_lock({retention_key(table, pin)[2]})") == "f"
                            print(json.dumps({"case": "retention-hold", "pins": [int(parent), int(child)],
                                              "holders": 3}), flush=True)

                            # Managed COUNT red case: bound COUNT must
                            # produce the same multiplicity as the
                            # resolved scan under each held snapshot —
                            # base rows plus overlay members, same
                            # installed cut, same admission. (Red while
                            # bound COUNT declines with 0A000.)
                            count_reads = len(reads)
                            for scanner, want, pin, overlay in (
                                    (before_r, 1, parent, []),
                                    (between_r, 2, parent, [first_id]),
                                    (fresh_r, 3, child, [])):
                                got_n = int(scanner("SELECT count(*) FROM events")[0])
                                assert got_n == want, (got_n, want)
                                if scanner is fresh_r:
                                    plan = "\n".join(
                                        scanner("EXPLAIN (COSTS OFF, VERBOSE) "
                                                "SELECT count(*) FROM events"))
                                    assert "managed_count_cut" in plan, plan
                                state = json.loads(
                                    scanner("SELECT lakehouse.managed_read_cut_evidence()")[0])
                                assert state["pin"] == int(pin), state
                                assert state["overlay"] == [int(i) for i in overlay], state
                            assert len(reads) - count_reads == 3, reads[count_reads:]
                            print(json.dumps({"case": "managed-count-cut",
                                              "counts": [1, 2, 3],
                                              "reader_catalog_gets":
                                                  len(reads) - count_reads}), flush=True)
                            print(json.dumps({"case": "managed-cut-sql-drill", "parent": parent,
                                              "child": child, "first_id": first_id,
                                              "late_id": late_id, "catalog_posts": len(posts),
                                              "reader_catalog_gets": len(reads) - scan_reads}),
                                  flush=True)

                            # A grantee with SELECT, a read grant and NOTHING on
                            # the extension's schema takes the cut count too:
                            # the rewrite resolves managed_count_cut from the
                            # catalog, not through the parser's name resolution,
                            # whose schema-USAGE check a swallowed lookup used to
                            # turn into the ordinary file-reading aggregate.
                            sql(db, f"GRANT SELECT ON events TO {nouser};")
                            install_reader_grant(db, binding, nouser, prefix)
                            assert sql(db, f"SELECT has_schema_privilege('{nouser}', 'lakehouse', 'USAGE')") == "f"
                            want = int(sql(db, f"SET ROLE {reader}; SELECT count(*) FROM events"))
                            nouser_reads = len(reads)
                            plan = sql(db, f"SET ROLE {nouser}; EXPLAIN (COSTS OFF, VERBOSE) "
                                            "SELECT count(*) FROM events")
                            assert "managed_count_cut" in plan, plan
                            got = int(sql(db, f"SET ROLE {nouser}; SELECT count(*) FROM events"))
                            assert got == want, (got, want)
                            assert len(reads) - nouser_reads == 1, reads[nouser_reads:]
                            print(json.dumps({"case": "managed-count-cut-without-schema-usage",
                                              "count": got, "catalog_gets": 1}), flush=True)

                            # The scoped FDW opens the same publication at an exact
                            # pin. It cannot infer the held TableAM snapshot's overlay.
                            sql(db, f"""
                                CREATE SERVER pinned_catalog FOREIGN DATA WRAPPER lakehouse_fdw
                                OPTIONS (endpoint '{endpoint}', warehouse 'smoke',
                                    catalog_prefix '{prefix}', expected_table_uuid '{table}',
                                    storage_root '{root.rstrip("/")}', s3_region 'us-east-1',
                                    s3_endpoint 'http://127.0.0.1:9000');
                                CREATE USER MAPPING FOR {reader} SERVER pinned_catalog
                                OPTIONS (token 'fixture-read', s3_access_key 'lakehouse-reader',
                                    s3_secret_key 'lakehouse-reader-password');
                                CREATE FOREIGN TABLE published_parent(id bigint)
                                SERVER pinned_catalog OPTIONS (table '{namespace}.events',
                                    snapshot_id '{parent}');
                                CREATE FOREIGN TABLE published_child(id bigint)
                                SERVER pinned_catalog OPTIONS (table '{namespace}.events',
                                    snapshot_id '{child}');
                                GRANT USAGE ON FOREIGN SERVER pinned_catalog TO {reader};
                                GRANT SELECT ON published_parent, published_child TO {reader};
                            """)
                            fdw_reads = len(reads)
                            published = []
                            with login(db, reader) as fdw_reader:
                                for name, pin, rows in (("published_parent", parent, ["10"]),
                                                        ("published_child", child, ["10", "20", "20"])):
                                    got = fdw_reader(f"SELECT id FROM {name} ORDER BY id")
                                    reference = trino(f"SELECT id FROM {relation} "
                                                      f"FOR VERSION AS OF {pin} ORDER BY id").splitlines()
                                    assert got == reference == rows, (name, pin, got, reference, rows)
                                    published.append([int(value) for value in got])
                            assert reads[fdw_reads:] == [(route, "Bearer fixture-read")] * 2, reads[fdw_reads:]
                            assert len(posts) == 1, posts
                            print(json.dumps({"case": "published-pins-versus-held-cut",
                                              "published": published,
                                              "held": list(map(int, expected[1][1])),
                                              "fdw_catalog_gets": len(reads) - fdw_reads}), flush=True)

                            # Rescan keeps the cut with zero catalog
                            # resolutions. The rescan must happen INSIDE
                            # one open statement: hold a cursor over a
                            # nested loop whose INNER side is the bound
                            # scan, FETCH 1 (installs the cut, executor
                            # suspends mid-loop), move the catalog head,
                            # then FETCH ALL — the resumed executor runs a
                            # genuine ExecReScan of the inner scan with the
                            # retained cut. (A scroll cursor's backward
                            # fetch would be served from a tuplestore and
                            # never re-run the scan; a fresh statement
                            # would re-admit and re-observe.)
                            drill_query = ("WITH x AS MATERIALIZED "
                                           "(SELECT generate_series(1, 2) i) "
                                           "SELECT e.id FROM x, events e "
                                           "WHERE e.id > x.i - 100")
                            plan = "\n".join(fresh_r(f"EXPLAIN (COSTS OFF) {drill_query}"))
                            assert "Nested Loop" in plan, plan
                            assert plan.index("CTE Scan on x") < plan.index("Seq Scan on events e"), plan
                            fresh_r(f"DECLARE drill CURSOR FOR {drill_query}")
                            assert fresh_r("FETCH 1 IN drill") == ["10"]
                            rescan_reads = len(reads)
                            trino(f"INSERT INTO {relation} VALUES (30)")
                            head_after = trino(history)
                            assert head_after != child
                            rest = fresh_r("FETCH ALL IN drill")
                            assert sorted(int(v) for v in rest) == [10, 20, 20, 20, 20], rest
                            rescan_state = json.loads(
                                fresh_r("SELECT lakehouse.managed_read_cut_evidence()")[0])
                            assert rescan_state == {"pin": int(child), "proved": True,
                                                    "overlay": []}, rescan_state
                            assert len(reads) == rescan_reads, reads[rescan_reads:]
                            fresh_r("CLOSE drill")
                            print(json.dumps({"case": "rescan-retained-cut", "head_moved_to": head_after,
                                              "catalog_resolutions": 0}), flush=True)

                            # Mid-window revocation: admission ran at
                            # DECLARE (ExecutorStart); revoke the grant
                            # before the first FETCH. The cut install's
                            # fresh-snapshot re-admission must see the
                            # revocation — a held REPEATABLE READ snapshot
                            # must not keep it invisible — and refuse
                            # before any row is served. Exactly one
                            # observation GET is spent; zero rows.
                            fresh_r("DECLARE midwin CURSOR FOR "
                                    "SELECT id FROM events ORDER BY id")
                            midwin_reads = len(reads)
                            import os as _os
                            if _os.getenv("DRILL_DEBUG"):
                                print("REVOKE:", sql(db, f"""
                                    SELECT lakehouse.revoke_managed_read('{binding}', '{reader}'),
                                           txid_current()::text AS revoke_xid"""), flush=True)
                                print("ROW_VERSIONS:", sql(db, f"""
                                    SELECT xmin::text::bigint AS ver, revoked
                                    FROM lakehouse.managed_read_grants
                                    WHERE binding_id='{binding}'"""), flush=True)
                                print("ADMIN_ADMIT:", sql(db,
                                    "SELECT count(*) FROM "
                                    f"lakehouse.admit_managed_read('events'::regclass, "
                                    f"'{reader}'::regrole)"), flush=True)
                            else:
                                sql(db, f"SELECT lakehouse.revoke_managed_read('{binding}', '{reader}')")
                            fresh_r("FETCH ALL IN midwin", sqlstate="55000")
                            assert len(reads) - midwin_reads == 1, reads[midwin_reads:]
                            print(json.dumps({"case": "midwindow-revocation",
                                              "reader_catalog_gets": 1, "rows_served": 0}),
                                  flush=True)
                            fresh_r("COMMIT")

                        # --- RC statement-isolation campaign (Read
                        # Committed: a fresh compatible cut per statement,
                        # repeated accesses within one statement share it,
                        # no lost or double-counted rows). The RC reader
                        # session runs WITHOUT an explicit transaction.
                        # Re-grant first: the mid-window case revoked.
                        install_reader_grant(db, binding, reader, prefix)
                        with login(db, reader) as rc_r:
                            # rc1: fresh fallback cut (head is past the
                            # accepted child from the rescan case) — count
                            # is the resolved scan's multiplicity.
                            rc1_reads = len(reads)
                            rc1 = int(rc_r("SELECT count(*) FROM events")[0])
                            rc1_state = json.loads(
                                rc_r("SELECT lakehouse.managed_read_cut_evidence()")[0])
                            assert rc1 == 3, (rc1, rc1_state)
                            assert rc1_state == {"pin": int(parent), "proved": False,
                                                 "overlay": [int(first_id),
                                                             int(late_id)]}, rc1_state
                            assert len(reads) - rc1_reads == 1, reads[rc1_reads:]

                            # rc2: an external publication between
                            # statements → the next statement re-installs
                            # FRESH (RC per-statement semantics, one more
                            # observation GET) and lands on the same
                            # conservative fallback: the trino row is
                            # unprovable, so the retained parent and its
                            # proven overlay are stable across statements.
                            trino(f"INSERT INTO {relation} VALUES (40)")
                            rc2 = int(rc_r("SELECT count(*) FROM events")[0])
                            rc2_state = json.loads(
                                rc_r("SELECT lakehouse.managed_read_cut_evidence()")[0])
                            assert rc2 == 3, (rc2, rc2_state)
                            assert rc2_state == rc1_state, (rc1_state, rc2_state)
                            assert len(reads) - rc1_reads == 2, reads[rc1_reads:]

                            # rc3: portal-suspended statement — a cursor over a
                            # self-join suspends the statement after the
                            # cut installs; the head moves (another
                            # external publication); the resumed statement
                            # keeps its cut (zero re-resolutions) and the
                            # join neither loses nor double-counts rows:
                            # every id pairs with itself exactly once per
                            # side.
                            rc3_reads = len(reads)
                            rc_r("BEGIN")
                            rc_r("DECLARE rcj CURSOR FOR "
                                 "SELECT e1.id FROM events e1, events e2 "
                                 "WHERE e1.id = e2.id ORDER BY e1.id")
                            got = rc_r("FETCH 1 IN rcj")
                            assert len(got) == 1, got
                            trino(f"INSERT INTO {relation} VALUES (50)")
                            rest = rc_r("FETCH ALL IN rcj")
                            ids = sorted(int(v) for v in got + rest)
                            # no lost or double-counted rows: the self-join
                            # multiset must equal the resolved view's
                            # multiset squared (M[v]^2 pairs per value v)
                            view = sorted(int(v) for v in
                                          rc_r("SELECT id FROM events "
                                               "ORDER BY id"))
                            from collections import Counter
                            m = Counter(view)
                            want = sorted(v for v, n in m.items()
                                          for _ in range(n * n))
                            assert ids == want, (ids, want, view)
                            # 2 observation GETs (one per scan descriptor,
                            # each deterministically resolving the same
                            # cut under the statement snapshot) + 1 for
                            # the verification read above; a shared
                            # per-statement cut cache is a follow-up band
                            assert len(reads) - rc3_reads == 3, reads[rc3_reads:]
                            rc_r("CLOSE rcj")
                            rc_r("COMMIT")
                            print(json.dumps({"case": "rc-statement-campaign",
                                              "rc1_count": rc1, "rc2_count": rc2,
                                              "rc2_state": rc2_state,
                                              "rc3_pairs": len(ids),
                                              "rc3_gets": len(reads) - rc3_reads}),
                                  flush=True)

                        # The hold belongs to the transaction. Taken by a
                        # statement inside a savepoint, or by the first FETCH
                        # of an older cursor inside one, it outlives the
                        # savepoint's rollback and the cursor, and ends with
                        # the transaction.
                        with login(db, reader) as direct:
                            pid = int(direct("SELECT pg_backend_pid()")[0])
                            direct("BEGIN")
                            direct("SAVEPOINT inner_cut")
                            assert direct("SELECT count(*) FROM events") == ["3"]
                            pin = json.loads(direct("SELECT lakehouse.managed_read_cut_evidence()")[0])["pin"]
                            high, low, signed = retention_key(table, pin)
                            assert holds(db, pid) == [(high, low, "ShareLock")], holds(db, pid)
                            direct("ROLLBACK TO inner_cut")
                            assert holds(db, pid) == [(high, low, "ShareLock")], holds(db, pid)
                            assert sql(db, f"SELECT pg_try_advisory_xact_lock({signed})") == "f"
                            direct("COMMIT")
                            assert holds(db, pid) == [], holds(db, pid)
                        with login(db, reader) as older:
                            pid = int(older("SELECT pg_backend_pid()")[0])
                            older("BEGIN")
                            older("DECLARE older_cut CURSOR FOR SELECT id FROM events")
                            assert holds(db, pid) == [], holds(db, pid)
                            older("SAVEPOINT inner_fetch")
                            assert len(older("FETCH 1 IN older_cut")) == 1
                            assert holds(db, pid) == [(high, low, "ShareLock")], holds(db, pid)
                            older("ROLLBACK TO inner_fetch")
                            assert holds(db, pid) == [(high, low, "ShareLock")], holds(db, pid)
                            assert len(older("FETCH ALL IN older_cut")) == 2
                            older("CLOSE older_cut")
                            assert holds(db, pid) == [(high, low, "ShareLock")], holds(db, pid)
                            older("COMMIT")
                            assert holds(db, pid) == [], holds(db, pid)
                        print(json.dumps({"case": "retention-hold-savepoint", "pin": pin}), flush=True)

                        # Release the held snapshots (their AccessShare
                        # locks would block the rotation's exclusive lock).
                        held_before = holds(db, pids[before_r])
                        assert len(held_before) == 1, held_before
                        before_r("COMMIT")
                        assert holds(db, pids[before_r]) == []
                        assert holds(db, pids[between_r]) == held_before
                        between_r("COMMIT")
                        assert holds(db, pids[between_r]) == []
                        # with its last holder gone the key is free
                        assert sql(db, f"SELECT pg_try_advisory_xact_lock({retention_key(table, parent)[2]})") == "t"
                        assert pin == int(parent), (pin, parent)
                        # A cut that meets an exclusive holder of its key
                        # waits for it: lock_timeout ends the wait, and once
                        # the holder is gone the same transaction reads.
                        with login(db, owner) as remover, login(db, reader) as waiter:
                            remover("BEGIN")
                            remover(f"SELECT pg_advisory_xact_lock({signed})")  # the key of `pin`, which a new reader selects
                            waiter("BEGIN")
                            waiter("SET LOCAL lock_timeout = '400ms'")
                            waiter("SAVEPOINT refused")
                            waited = monotonic()
                            waiter("SELECT count(*) FROM events", sqlstate="55P03")
                            # it waited for its timeout: it did not fail at once
                            assert monotonic() - waited >= 0.4, monotonic() - waited
                            waiter("ROLLBACK TO refused")
                            remover("COMMIT")
                            assert waiter("SELECT count(*) FROM events") == ["3"]
                            assert json.loads(waiter("SELECT lakehouse.managed_read_cut_evidence()")[0])["pin"] == pin
                            waiter("COMMIT")
                        print(json.dumps({"case": "retention-hold-wait", "pin": pin}), flush=True)

                        # Denied and expired scans decline with zero origin
                        # requests.
                        sql(db, f"SELECT lakehouse.revoke_managed_read('{binding}', '{reader}')")
                        with login(db, reader) as denied:
                            denied("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            denied_reads = len(reads)
                            denied("SELECT id FROM events ORDER BY id", sqlstate="0A000")
                            assert len(reads) == denied_reads, reads
                            denied("COMMIT")
                        install_reader_grant(db, binding, reader, prefix,
                                             server="reader_credentials_v2", ttl="1 second")
                        sleep(1.5)
                        with login(db, reader) as expired:
                            expired("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            expired_reads = len(reads)
                            expired("SELECT id FROM events ORDER BY id", sqlstate="0A000")
                            assert len(reads) == expired_reads, reads
                            expired("COMMIT")
                        sql(db, "DROP SERVER reader_credentials_v2 CASCADE")

                        # Nested SPI: a scan inside a plpgsql DO block
                        # installs the same cut, and the next statement
                        # keeps the reader identity and its snapshot.
                        install_reader_grant(db, binding, reader, prefix)
                        with login(db, reader) as nested:
                            nested("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            nested("SELECT 1 AS held")
                            nested("DO $$ BEGIN PERFORM 1 FROM events LIMIT 1; END $$")
                            # After the rescan's Trino insert moved the
                            # head past the accepted child, the #88 verifier
                            # (head-only proof) declines and the cut falls
                            # back to the retained parent with the full
                            # overlay — the recorded unknown-head fallback.
                            nested_state = json.loads(
                                nested("SELECT lakehouse.managed_read_cut_evidence()")[0])
                            assert nested_state == {"pin": int(parent), "proved": False,
                                                    "overlay": [int(first_id), int(late_id)]}, \
                                nested_state
                            assert nested("SELECT id FROM events ORDER BY id") \
                                == ["10", "20", "20"]
                            assert nested("SELECT current_user") == [reader]
                            nested("COMMIT")
                        assert len(posts) == 1

                        # Scope rotation under a held snapshot (the
                        # expired-compatible-parent shape): the segments are
                        # sealed, so the reachable consistency error is the
                        # rotated generation — a reader holding the
                        # pre-rotation snapshot sees no anchor for the new
                        # binding in its statement snapshot and must report
                        # a consistency error by its first fetch, zero rows.
                        reclaim_reads = len(reads)
                        successor = str(uuid4())
                        with login(db, reader) as broken:
                            broken("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                            broken("SELECT 1 AS held")
                            import os as _os
                            if _os.getenv("DRILL_DEBUG"):
                                print("S1:", broken("SELECT pg_current_snapshot()::text"), flush=True)
                            sql(db, f"""
                                SELECT lakehouse.revoke_managed_capture('events', '{binding}', 1);
                                SELECT lakehouse.enroll_managed_capture('events',
                                    '{namespace}.events', 'cut_catalog', '{incarnation}',
                                    '{successor}', 2, '{authority}', '{table}',
                                    '{root.rstrip("/")}', 0, 0);
                            """)
                            install_reader_grant(db, successor, reader, prefix,
                                                 server="reader_credentials_v3")
                            import os as _os
                            if _os.getenv("DRILL_DEBUG"):
                                print("STATE:", sql(db,
                                    "SELECT json_build_object('active', active_binding_id::text, "
                                    "'generation', generation, 'successor', "
                                    f"'{successor}') FROM lakehouse.managed_capture_state "
                                    "WHERE relid='events'::regclass"), flush=True)
                                print("ADMITS:", sql(db,
                                    "SELECT grant_managed_read_response FROM "
                                    "(SELECT lakehouse.admit_managed_read('events', "
                                    f"'{reader}'::regrole) AS grant_managed_read_response) q"), flush=True)
                            if _os.getenv("DRILL_DEBUG"):
                                print("S2:", broken("SELECT pg_current_snapshot()::text"), flush=True)
                            broken("SAVEPOINT rotated")
                            broken("SELECT id FROM events ORDER BY id", sqlstate="55000")
                            broken("ROLLBACK TO SAVEPOINT rotated")
                            assert broken("SELECT current_user") == [reader]
                            broken("COMMIT")
                        assert len(posts) == 1
                        import os as _os
                        if _os.getenv("DRILL_DEBUG"):
                            print("READS:", reads[reclaim_reads:], flush=True)
                        assert len(reads) - reclaim_reads == 0, \
                            "rotated-scope consistency error must precede any origin request"
                        print(json.dumps({"case": "nested-spi-denials-rotated-scope",
                                          "reader_catalog_posts": 0,
                                          "rotated_scope_sqlstate": "55000",
                                          "reader_catalog_gets_during_consistency_error": len(reads) - reclaim_reads}), flush=True)

    trino(f"DROP TABLE IF EXISTS {relation}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", required=True, type=Path)
    parser.add_argument("--protected", action="store_true",
                        help="run the forced RLS variant in its own disposable postmaster")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("the SQL drill requires Python assertions")
    if args.protected:
        with importlib.import_module("managed-rls-check").cluster() as reload_gate:
            with login("postgres", "postgres") as admin:
                reload_gate(admin, "on")
            drill(args.worker.resolve(), True)
    else:
        drill(args.worker.resolve(), False)


def drill(worker, protected):
    namespace = "managed_sql_" + uuid4().hex[:12]
    writer, reader = namespace + "_writer", namespace + "_reader"
    nouser = namespace + "_nouser"
    owner = sql("postgres", "SELECT current_user")
    trino(f"CREATE SCHEMA iceberg.{namespace}")
    try:
        sql("postgres", f"CREATE DATABASE {namespace} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        sql(namespace, f"CREATE ROLE {writer}; CREATE ROLE {reader} LOGIN; CREATE ROLE {nouser} LOGIN")
        try:
            exercise(namespace, namespace, writer, reader, owner, worker, nouser, protected)
        finally:
            sql("postgres", f"DROP DATABASE {namespace} WITH (FORCE)")
            sql("postgres", f"DROP ROLE IF EXISTS {writer}, {reader}, {nouser}")
    finally:
        trino(f"DROP TABLE IF EXISTS iceberg.{namespace}.events; DROP SCHEMA iceberg.{namespace}")


if __name__ == "__main__":
    main()
