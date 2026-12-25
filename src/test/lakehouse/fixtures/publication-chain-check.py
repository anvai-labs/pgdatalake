"""The ledger's knowledge of main, as the dispatcher's walk receives it.

04b, "A lost tail on a bound table", stage 1. A dispatcher walks main from
the head and stops at the first snapshot its lineage verified there, or at
the lineage's anchor. The chain names the 512 most recent of those snapshots
by sequence number on main. Snapshot ids are random, so the newest may have
the smallest id. Publications verified before 0.2 are ordered by the upgrade
from their retained proposals, and later ones when they are verified.
Another lineage's publications on the same remote table are not this
lineage's knowledge. No catalog or storage is contacted: the server options
name an endpoint that is never opened.
"""

import argparse
import importlib
import os
import subprocess
import uuid

from publication_fixture import HDR, PSQL, SEG, sql

admission = importlib.import_module("publication-admission-check")

ENDPOINT = "http://127.0.0.1:9/catalog"
TOP = 9_000_000_000_000_000_000  # snapshot ids are 19 digits in practice
KEPT = 512


def body(snapshot, sequence):
    update = ('{"action":"add-snapshot","snapshot":{"snapshot-id":%d,"sequence-number":%d}}'
              % (snapshot, sequence))
    return f"convert_to('{{\"updates\":[{update}]}}', 'UTF8')"


def verify(db, binding, relation, authority, table, snapshot, sequence, raw=None):
    """Record one verified publication the way finalize leaves it: the claim,
    its attempt with the retained proposal, then the claim verified."""
    op = str(uuid.uuid4())
    proposal = raw if raw is not None else body(snapshot, sequence)
    sql(db, f"""
        INSERT INTO {HDR} (operation_id, authority_id, table_uuid, relid, input_digest,
                           capture_binding_id)
        VALUES ('{op}', '{authority}', '{table}', '{relation}'::regclass,
                sha256('{op}'::text::bytea), '{binding}');
        INSERT INTO lakehouse.publication_attempts
            (operation_id, owner_generation, expected_parent, proposed_snapshot_id,
             proposal_digest, proposal_body, capture_binding_id)
        VALUES ('{op}', 1, NULL, {snapshot}, sha256({proposal}), {proposal}, '{binding}');
        UPDATE {HDR} SET verified_snapshot_id = {snapshot} WHERE operation_id = '{op}';
    """)
    return op


def enroll(db, relation, incarnation, binding, authority, table, anchor):
    sql(db, f"""
        CREATE TABLE {relation}(id bigint) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('{relation}', 'chain.events', 'chain_catalog');
        SELECT lakehouse.enroll_managed_capture_with_anchor('{relation}', 'chain.events',
            'chain_catalog', '{incarnation}', '{binding}', '{authority}', '{table}',
            's3://chain/events', 0, 0, {anchor});
        SELECT lakehouse.grant_publication_send('{binding}', 'chain', 'us-east-1');
    """)


def run(db):
    authority, table, incarnation, binding = [str(uuid.uuid4()) for _ in range(4)]
    anchor = 5000
    sql(db, f"""
        CREATE EXTENSION lakehouse VERSION '0.1';
        CREATE SERVER chain_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{ENDPOINT}', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9');
    """)
    enroll(db, "events", incarnation, binding, authority, table, anchor)
    sql(db, f"INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid, "
            "capture_binding_id) OVERRIDING SYSTEM VALUE VALUES "
            f"(7001, 'events'::regclass, '[[20]]', 1, '{authority}', '{table}', '{binding}')")
    # 300 publications verified under 0.1, each newer one with a smaller id,
    # and one whose retained proposal names no sequence number.
    for sequence in range(300):
        verify(db, binding, "events", authority, table, TOP - sequence, sequence)
    unordered = 2_000_000
    verify(db, binding, "events", authority, table, unordered, None, raw="'\\x78'::bytea")

    sql(db, "ALTER EXTENSION lakehouse UPDATE TO '0.2'")
    recency = "SELECT count(*) FROM lakehouse.publication_verified_recency"
    assert sql(db, recency) == "301", sql(db, recency)

    # 300 more verified under 0.2, recorded as each is verified.
    for sequence in range(300, 600):
        verify(db, binding, "events", authority, table, TOP - sequence, sequence)
    # Another lineage published the same remote table from a second local
    # table, most recently of all. Its publication is not this lineage's
    # knowledge, and this lineage's are not its own.
    other_incarnation, other_binding = str(uuid.uuid4()), str(uuid.uuid4())
    enroll(db, "events2", other_incarnation, other_binding, authority, table, anchor)
    other_op = verify(db, other_binding, "events2", authority, table, 6001, 10_000)
    assert sql(db, recency) == "602", sql(db, recency)

    # The claim under test is this lineage's open claim.
    op = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.claim_managed_publication('{op}', ARRAY[7001]::bigint[])")

    chain = ("SELECT anchor_snapshot || '|' || array_length(verified_snapshots, 1) || '|' || "
             "verified_snapshots[1] || '|' || verified_snapshots[512] || '|' || "
             f"({unordered} = ANY(verified_snapshots)) "
             f"FROM lakehouse.load_managed_publication_chain('{op}')")
    newest, oldest_kept = TOP - 599, TOP - (600 - KEPT)
    expected = f"{anchor}|{KEPT}|{newest}|{oldest_kept}|false"
    assert sql(db, chain) == expected, (sql(db, chain), expected)
    order = (f"SELECT verified_snapshots = ARRAY(SELECT ({TOP} - s)::bigint FROM generate_series(599, "
             f"{600 - KEPT}, -1) s) FROM lakehouse.load_managed_publication_chain('{op}')")
    assert sql(db, order) == "t"
    # The job carries the chain as load_native_send_scope renders it; a full
    # chain of 19-digit ids stays inside the 12 KiB the native parse allows
    # it (MAX_CHAIN_BYTES), beside the target's own bound.
    rendered = int(sql(db, "SELECT length(jsonb_build_object('anchor', anchor_snapshot, "
                           "'verified', to_jsonb(verified_snapshots))::text) "
                           f"FROM lakehouse.load_managed_publication_chain('{op}')"))
    assert rendered <= 12 * 1024, rendered

    # The other lineage's view, read through its verified publication's claim.
    other = ("SELECT anchor_snapshot || '|' || verified_snapshots::text "
             f"FROM lakehouse.load_managed_publication_chain('{other_op}')")
    assert sql(db, other) == f"{anchor}|{{6001}}", sql(db, other)

    # The index can supply the chain's order without a sort, so a ledger
    # of any size need not read every verified publication. Statistics
    # decide whether the planner prefers it on a small table, so the check
    # analyses first and takes the alternatives away; it is the same on
    # every run, whatever autovacuum has done.
    plan = sql(db, "ANALYZE lakehouse.publication_verified_recency;\n"
                   "SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_sort = off;\n"
                   "EXPLAIN (COSTS OFF) SELECT snapshot_id FROM "
                   "lakehouse.publication_verified_recency r "
                   f"WHERE authority_id = '{authority}' AND table_uuid = '{table}' "
                   f"AND incarnation_id = '{incarnation}' "
                   "ORDER BY sequence_number DESC NULLS LAST LIMIT 512")
    assert "Index Scan using publication_verified_recent" in plan and "Sort" not in plan, plan
    # 0.3 stamps every member of a bound claim and caps a new bound claim at
    # 256 members. The update refuses on no publication's shape: two claims
    # of 257 members, made at 0.2, come through it. Each is then sent
    # unstamped and judged by its whole-list digest, as at 0.2, so a tail
    # that returns the attempted one to unsent strands nothing.
    wide_authority, wide_table = str(uuid.uuid4()), str(uuid.uuid4())
    wide_incarnation, wide_binding = str(uuid.uuid4()), str(uuid.uuid4())
    enroll(db, "events3", wide_incarnation, wide_binding, wide_authority, wide_table, anchor)
    sql(db, f"INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid, "
            "capture_binding_id) OVERRIDING SYSTEM VALUE "
            f"SELECT 8000 + i, 'events3'::regclass, '[[1]]', 1, '{wide_authority}', '{wide_table}', "
            f"'{wide_binding}' FROM generate_series(1, 257) i")
    wide = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.claim_managed_publication('{wide}', "
            "ARRAY(SELECT 8000 + i FROM generate_series(1, 257) i)::bigint[])")
    # The second 257-member claim already holds an attempt.
    pend_authority, pend_table = str(uuid.uuid4()), str(uuid.uuid4())
    pend_incarnation, pend_binding = str(uuid.uuid4()), str(uuid.uuid4())
    enroll(db, "events4", pend_incarnation, pend_binding, pend_authority, pend_table, anchor)
    sql(db, f"INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid, "
            "capture_binding_id) OVERRIDING SYSTEM VALUE "
            f"SELECT 8300 + i, 'events4'::regclass, '[[1]]', 1, '{pend_authority}', '{pend_table}', "
            f"'{pend_binding}' FROM generate_series(1, 257) i")
    pending = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.claim_managed_publication('{pending}', "
            "ARRAY(SELECT 8300 + i FROM generate_series(1, 257) i)::bigint[])")
    admission.acquire(db, pending)
    sql(db, f"INSERT INTO lakehouse.publication_attempts (operation_id, owner_generation, "
            f"expected_parent, proposed_snapshot_id, proposal_digest, proposal_body, capture_binding_id) "
            f"VALUES ('{pending}', 1, {anchor}, 8300, decode(repeat('ab', 32), 'hex'), "
            f"decode('7b7d', 'hex'), '{pend_binding}')")
    sql(db, "ALTER EXTENSION lakehouse UPDATE TO '0.3'")
    assert sql(db, "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'") == "0.3"

    def stamp(operation):
        return sql(db, f"SELECT coalesce(lakehouse.publication_stamp_ledger('{operation}'), '-')")

    ledger = sql(db, "SELECT lakehouse.ledger_identity()::text")
    # A claim of more than 256 members names no ledger, so its job carries
    # none and it is sent unstamped; one of a single member is stamped.
    assert (stamp(wide), stamp(pending)) == ("-", "-"), (stamp(wide), stamp(pending))
    assert stamp(op) == ledger, (stamp(op), ledger)
    # A missing operation names no ledger either.
    assert stamp(str(uuid.uuid4())) == "-"
    # The boundary: a claim of exactly 256 members is stamped.
    edge_authority, edge_table = str(uuid.uuid4()), str(uuid.uuid4())
    edge_incarnation, edge_binding = str(uuid.uuid4()), str(uuid.uuid4())
    enroll(db, "events5", edge_incarnation, edge_binding, edge_authority, edge_table, anchor)
    sql(db, f"INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid, "
            "capture_binding_id) OVERRIDING SYSTEM VALUE "
            f"SELECT 8600 + i, 'events5'::regclass, '[[1]]', 1, '{edge_authority}', '{edge_table}', "
            f"'{edge_binding}' FROM generate_series(1, 257) i")
    edge = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.claim_managed_publication('{edge}', "
            "ARRAY(SELECT 8600 + i FROM generate_series(1, 256) i)::bigint[])")
    assert stamp(edge) == ledger, (stamp(edge), ledger)
    # Re-claiming a wide claim with its own members returns its digest: the
    # cap binds a new claim only, so the scheduler's claim-then-dispatch retry
    # still works for a claim made below 0.3.
    wide_digest = sql(db, f"SELECT encode(input_digest, 'hex') FROM {HDR} WHERE operation_id = '{wide}'")
    assert sql(db, f"SELECT encode(lakehouse.claim_managed_publication('{wide}', "
                   "ARRAY(SELECT 8000 + i FROM generate_series(1, 257) i)::bigint[]), 'hex')") == wide_digest
    # Both claim entry points share one function, so an owner's direct call
    # is capped like the scheduler's.
    direct = subprocess.run(PSQL + ["-d", db], capture_output=True, text=True, timeout=35,
                            input=f"SELECT lakehouse.claim_publication_inputs('{uuid.uuid4()}', "
                                  f"'{wide_authority}', '{wide_table}', 'events3'::regclass, "
                                  f"ARRAY(SELECT 8000 + i FROM generate_series(1, 257) i)::bigint[], "
                                  f"'{wide_binding}');")
    assert direct.returncode and "ERROR:  22023:" in direct.stderr, direct.stderr
    assert "claim requires a binding and 1 to 256 segment IDs" in direct.stderr, direct.stderr
    # The lookup-only claim came through the update untouched, and discovery
    # offers it as a lookup, never as a send.
    assert sql(db, "SELECT count(*) FROM lakehouse.publication_attempts "
                   f"WHERE operation_id = '{pending}'") == "1"
    assert sql(db, "SELECT mode FROM lakehouse.discover_managed_publication_claims(NULL, 1024) "
                   f"WHERE operation_id = '{pending}'") == "lookup"
    # The chain is unchanged by the update.
    assert sql(db, chain) == expected, (sql(db, chain), expected)

    print(f"chain: verified=601 kept={KEPT} newest={newest} smallest_id_first=yes chain_bytes={rendered} "
          "backfilled=301 unordered_last=yes other_lineage_excluded=yes index_order=yes "
          "update_never_blocks=yes wide_claims_unstamped=yes boundary_256_stamped=yes "
          "entry_point_capped=yes catalog_requests=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.parse_args()
    admin = os.environ.get("PGDATABASE", "postgres")
    name = "chain_smoke_" + uuid.uuid4().hex
    sql(admin, f"CREATE DATABASE {name}")
    try:
        run(name)
    finally:
        sql(admin, f"DROP DATABASE {name} WITH (FORCE)")
