"""A bound carrier that a lost WAL tail orphaned is adopted, not sent again.

04b, "A lost tail on a bound table", stage 1. A restore or a lossy promotion
can take a bound operation's claim, or its attempt, while the catalog keeps
the carrier it committed. The SQL recorded here finalizes that operation
against its own carrier with no catalog request, and the managed read then
certifies the pin. No catalog or storage is contacted: the server options
name an endpoint that is never opened.
"""

import argparse
import os
import uuid

from publication_fixture import HDR, MEM, SEG, sql

ENDPOINT = "http://127.0.0.1:9/catalog"


def run(db):
    authority, table, incarnation, binding, carrier = [str(uuid.uuid4()) for _ in range(5)]
    op = str(uuid.uuid4())
    anchor, parent, carried = 5000, 5000, 5001
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER adopt_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{ENDPOINT}', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9');
        CREATE TABLE events(id bigint) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('events', 'adopt.events', 'adopt_catalog');
        SELECT lakehouse.enroll_managed_capture_with_anchor('events', 'adopt.events',
            'adopt_catalog', '{incarnation}', '{binding}', '{authority}', '{table}',
            's3://adopt/events', 0, 0, {anchor});
        SELECT lakehouse.grant_publication_send('{binding}', 'adopt', 'us-east-1');
        INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid,
                           capture_binding_id) OVERRIDING SYSTEM VALUE VALUES
            (7001, 'events'::regclass, '[[20]]', 1, '{authority}', '{table}', '{binding}'),
            (7002, 'events'::regclass, '[[21]]', 1, '{authority}', '{table}', '{binding}');
    """)
    digest = sql(db, "SELECT encode(lakehouse.claim_managed_publication("
                     f"'{op}', ARRAY[7001, 7002]::bigint[]), 'hex')")
    assert sql(db, f"SELECT lakehouse.advance_publication_generation('{op}', 0)") == "1"

    def adopt_sql(generation="1", auth=None, snapshot=None, par=None,
                  evidence=None, operation=None):
        auth = f"'{authority}'" if auth is None else auth
        snapshot = str(carried) if snapshot is None else snapshot
        par = str(parent) if par is None else par
        evidence = f"decode('{digest}', 'hex')" if evidence is None else evidence
        operation = f"'{carrier}'" if operation is None else operation
        return ("SELECT lakehouse.adopt_carried_publication("
                f"'{op}', {generation}, {auth}, '{table}', {snapshot}, {par}, "
                f"{evidence}, {operation})")

    def adopt(**kwargs):
        return sql(db, adopt_sql(**kwargs))

    def attempt_count():
        return sql(db, f"SELECT count(*) FROM lakehouse.publication_attempts "
                       f"WHERE operation_id = '{op}'")

    chain = ("SELECT anchor_snapshot, verified_snapshots "
             f"FROM lakehouse.load_managed_publication_chain('{op}')")
    # The ledger knows its anchor and no verified publication.
    assert sql(db, chain) == f"{anchor}|{{}}", sql(db, chain)

    # Before adoption the carried pin has no local evidence.
    walk = ("SELECT snapshot_id, additions FROM lakehouse.get_managed_read_additions("
            f"'events'::regclass, '{binding}'::uuid, ARRAY[{carried}, {anchor}]::bigint[])")
    assert sql(db, walk) == f"{anchor}|{{}}\n{carried}|", sql(db, walk)

    # Refused: a stale generation, evidence that is not the claim's, and an
    # invalid identity. Each leaves the operation unsent.
    refused = 0
    for statement, code in (
            (adopt_sql(generation="0"), "40001"),
            (adopt_sql(generation="2"), "40001"),
            (adopt_sql(auth=f"'{uuid.uuid4()}'"), "22023"),
            (adopt_sql(evidence="sha256('other'::bytea)"), "22023"),
            (adopt_sql(snapshot="0"), "22023"),
            (adopt_sql(par=str(carried)), "22023"),
            (adopt_sql(par="NULL"), "22023"),
            (adopt_sql(operation="NULL"), "22023"),
    ):
        sql(db, statement, error=code)
        refused += 1
    assert attempt_count() == "0"
    assert sql(db, f"SELECT count(*) FROM {SEG} WHERE seg_id IN (7001, 7002) "
                   "AND NOT published") == "2"

    # Adopted: the attempt the tail took, the members published at the
    # carrier, and the claim verified there.
    assert adopt() == "2"
    assert sql(db, f"SELECT published, published_snapshot_id FROM {SEG} "
                   "WHERE seg_id IN (7001, 7002) ORDER BY seg_id") == "t|5001\nt|5001"
    assert sql(db, f"SELECT verified_snapshot_id FROM {HDR} WHERE operation_id = '{op}'") == "5001"
    evidence = (f"jsonb_build_object('adopted', true, 'carrier-operation', '{carrier}'::uuid, "
                f"'input-sha256', '{digest}', 'snapshot', {carried}::bigint, "
                f"'parent', {parent}::bigint)")
    assert sql(db, "SELECT convert_from(proposal_body, 'UTF8')::jsonb = " + evidence
                   + " AND proposal_digest = sha256(proposal_body) "
                   f"AND expected_parent = {parent} AND proposed_snapshot_id = {carried} "
                   f"AND capture_binding_id = '{binding}' AND owner_generation = 1 "
                   f"FROM lakehouse.publication_attempts WHERE operation_id = '{op}'") == "t"

    # A lost reply repeats the adoption unchanged; nothing else may record an
    # intent for the operation afterwards.
    assert adopt() == "2"
    assert attempt_count() == "1"
    sql(db, adopt_sql(snapshot="5002", par=str(carried)), error="55000")
    sql(db, "CALL lakehouse.authorize_publication_send("
            f"'{op}', 1::bigint, decode('{digest}', 'hex'), {parent}::bigint, 5002::bigint, "
            "sha256('x'::bytea), '\\x78'::bytea, NULL)", error="55000")

    # The managed read now certifies the carried pin, with exactly the
    # operation's members, and the ledger knows it verified.
    assert sql(db, walk) == f"{anchor}|{{}}\n{carried}|{{7001,7002}}", sql(db, walk)
    assert sql(db, chain) == f"{anchor}|{{5001}}", sql(db, chain)
    assert sql(db, f"SELECT count(*) FROM {MEM} WHERE operation_id = '{op}'") == "2"

    # Another lineage published the same remote table, from a second local
    # table, and verified snapshot 6001. It is that lineage's knowledge, not
    # this claim's, and its pin is not certified for this lineage's binding.
    other_binding, other_incarnation, other_op = [str(uuid.uuid4()) for _ in range(3)]
    sql(db, f"""
        CREATE TABLE events2(id bigint) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('events2', 'adopt.events', 'adopt_catalog');
        SELECT lakehouse.enroll_managed_capture_with_anchor('events2', 'adopt.events',
            'adopt_catalog', '{other_incarnation}', '{other_binding}', '{authority}', '{table}',
            's3://adopt/events', 0, 0, {anchor});
        SELECT lakehouse.grant_publication_send('{other_binding}', 'adopt', 'us-east-1');
        INSERT INTO {SEG} (seg_id, relid, payload, row_count, authority_id, table_uuid,
                           capture_binding_id, published, published_snapshot_id)
        OVERRIDING SYSTEM VALUE VALUES
            (7003, 'events2'::regclass, '[[22]]', 1, '{authority}', '{table}', '{other_binding}',
             true, 6001);
        INSERT INTO lakehouse.publication_claims
            (operation_id, authority_id, table_uuid, relid, input_digest, capture_binding_id,
             verified_snapshot_id)
        VALUES ('{other_op}', '{authority}', '{table}', 'events2'::regclass, sha256('other'::bytea),
                '{other_binding}', 6001);
        INSERT INTO {MEM} (seg_id, operation_id) VALUES (7003, '{other_op}');
        INSERT INTO lakehouse.publication_attempts
            (operation_id, owner_generation, expected_parent, proposed_snapshot_id, proposal_digest,
             proposal_body, capture_binding_id)
        VALUES ('{other_op}', 1, {anchor}, 6001, sha256('x'::bytea), '\\x78'::bytea,
                '{other_binding}');
    """)
    assert sql(db, chain) == f"{anchor}|{{5001}}", sql(db, chain)
    other = ("SELECT coalesce(anchor_snapshot::text, '') || '|' || verified_snapshots::text "
             f"FROM lakehouse.load_managed_publication_chain('{other_op}')")
    assert sql(db, other) == f"{anchor}|{{6001}}", sql(db, other)
    above = ("SELECT snapshot_id, additions FROM lakehouse.get_managed_read_additions("
             f"'events'::regclass, '{binding}'::uuid, ARRAY[6001, {carried}, {anchor}]::bigint[])")
    assert sql(db, above) == f"{anchor}|{{}}\n{carried}|{{7001,7002}}\n6001|", sql(db, above)
    print(f"adopt: refused={refused} members=2 snapshot={carried} pin_certified=yes "
          f"other_lineage_excluded=yes catalog_requests=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.parse_args()
    admin = os.environ.get("PGDATABASE", "postgres")
    name = "adopt_smoke_" + uuid.uuid4().hex
    sql(admin, f"CREATE DATABASE {name}")
    try:
        run(name)
    finally:
        sql(admin, f"DROP DATABASE {name} WITH (FORCE)")
