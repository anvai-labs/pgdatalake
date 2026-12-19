"""04b, "A lost tail on a bound table", stage 4: a drained table is enrolled
again as a new lineage anchored at the lake's head, so its reads leave the
overlay. The old lineage's rows, anchor and claim history stay, and the new
lineage owns no older row. Nothing here contacts a catalog.
"""
import argparse
import json
import os
import subprocess
import uuid

from publication_fixture import HDR, MEM, PSQL, SEG, sql

ENDPOINT = "http://127.0.0.1:9/catalog"
ROOT = "s3://reenrol/events"
PREFIX = "reenrol"
SERVER = "reenrol_catalog"
IDENTITY = "reenrol.events"
ANCHOR = 5000
HEAD = 7000
EMPTY_BODY = "convert_to('{\"updates\":[]}', 'UTF8')"
ROLES = ("reenrol_stale_reader, reenrol_reader, reenrol_reader_two, reenrol_revoked_reader, "
          "reenrol_expired_reader, reenrol_sender, reenrol_sender_old, "
          "reenrol_lookup, reenrol_lookup_old, reenrol_operator")


def attempt(db, statement):
    """Run one statement and return psql's result, error or not."""
    return subprocess.run(PSQL + ["-d", db], input=statement, text=True,
                          capture_output=True, timeout=35)


def refuses(db, statement, sqlstate, message):
    result = attempt(db, statement)
    assert result.returncode and f"ERROR:  {sqlstate}:" in result.stderr, result.stderr
    assert message in result.stderr, result.stderr


def as_operator(db, statement):
    """Run one statement in a session that logs in as the operator's role."""
    return subprocess.run(PSQL + ["-d", db, "-U", "reenrol_operator"], input=statement,
                          text=True, capture_output=True, timeout=35)


def published(db, seg, binding, authority, table, snapshot, parent="NULL"):
    """Leave one bound row as a finished publication leaves it: a verified
    claim with its attempt, and the row published at its snapshot."""
    op = str(uuid.uuid4())
    sql(db, f"""
        INSERT INTO {HDR} (operation_id, authority_id, table_uuid, relid, input_digest,
                           capture_binding_id)
        VALUES ('{op}', '{authority}', '{table}', 'events'::regclass,
                sha256('{op}'::text::bytea), '{binding}');
        INSERT INTO {MEM} (seg_id, operation_id) VALUES ({seg}, '{op}');
        INSERT INTO lakehouse.publication_attempts
            (operation_id, owner_generation, expected_parent, proposed_snapshot_id,
             proposal_digest, proposal_body, capture_binding_id)
        VALUES ('{op}', 1, {parent}, {snapshot}, sha256({EMPTY_BODY}), {EMPTY_BODY}, '{binding}');
        UPDATE {HDR} SET verified_snapshot_id = {snapshot} WHERE operation_id = '{op}';
        UPDATE {SEG} SET published = true, published_snapshot_id = {snapshot} WHERE seg_id = {seg};
    """)


def captured(db):
    """The one unpublished bound segment of events, and its id."""
    ids = sql(db, "SELECT seg_id FROM lakehouse.lakehouse_delta_segments "
                  "WHERE relid='events'::regclass AND NOT published ORDER BY seg_id")
    assert ids.count("\n") == 0 and ids, ids
    return int(ids)


def run(db):
    authority, table, first, incarnation, other = (str(uuid.uuid4()) for _ in range(5))
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER {SERVER} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS (
            endpoint '{ENDPOINT}', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9');
        CREATE TABLE events(id bigint) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('events', '{IDENTITY}', '{SERVER}');
        SELECT lakehouse.enroll_managed_capture_with_anchor('events', '{IDENTITY}', '{SERVER}',
            '{incarnation}', '{first}', '{authority}', '{table}', '{ROOT}', 0, 0, {ANCHOR});
        SELECT lakehouse.grant_publication_send('{first}', '{PREFIX}', 'us-east-1');
        CREATE SERVER reenrol_credentials FOREIGN DATA WRAPPER lakehouse_publication_credentials;
        -- The stale reader is created first, so that its grant, which cannot
        -- be given, is read before the others. Two more grants are carried
        -- after it: the loop must go on past a reported grant, and past a
        -- carried one. With the first two roles swapped the pin still holds.
        CREATE ROLE reenrol_stale_reader LOGIN;
        CREATE ROLE reenrol_reader LOGIN;
        CREATE ROLE reenrol_reader_two LOGIN;
        CREATE ROLE reenrol_revoked_reader LOGIN;
        CREATE ROLE reenrol_expired_reader LOGIN;
        CREATE ROLE reenrol_sender LOGIN;
        CREATE ROLE reenrol_sender_old LOGIN;
        CREATE USER MAPPING FOR reenrol_stale_reader SERVER reenrol_credentials OPTIONS (
            purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_reader SERVER reenrol_credentials OPTIONS (
            purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_reader_two SERVER reenrol_credentials OPTIONS (
            purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_revoked_reader SERVER reenrol_credentials OPTIONS (
            purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_expired_reader SERVER reenrol_credentials OPTIONS (
            purpose 'read', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_sender SERVER reenrol_credentials OPTIONS (
            purpose 'send', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_sender_old SERVER reenrol_credentials OPTIONS (
            purpose 'send', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        SELECT lakehouse.grant_managed_read('{first}', 'reenrol_stale_reader', umid, '{PREFIX}')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_stale_reader';
        -- The carried readers' grants run for two hours: a carry that gave
        -- them the grant function's default of fifteen minutes is seen.
        SELECT lakehouse.grant_managed_read('{first}', 'reenrol_reader', umid, '{PREFIX}',
                                           'us-east-1', interval '2 hours')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_reader';
        SELECT lakehouse.grant_managed_read('{first}', 'reenrol_reader_two', umid, '{PREFIX}',
                                           'us-east-1', interval '2 hours')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_reader_two';
        -- A revoked grant and an expired one must not follow the table.
        SELECT lakehouse.grant_managed_read('{first}', 'reenrol_revoked_reader', umid, '{PREFIX}')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_revoked_reader';
        SELECT lakehouse.revoke_managed_read('{first}', 'reenrol_revoked_reader');
        SELECT lakehouse.grant_managed_read('{first}', 'reenrol_expired_reader', umid, '{PREFIX}')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_expired_reader';
        UPDATE lakehouse.managed_read_grants
           SET expires_at = clock_timestamp() - interval '1 minute'
         WHERE binding_id = '{first}' AND reader_role = 'reenrol_expired_reader'::regrole;
        -- Native send approvals never follow the table: the receipt counts the
        -- ones that stand, and not the ones that expired.
        INSERT INTO lakehouse.publication_native_send_grants
        SELECT '{first}', umuser, umid, clock_timestamp() + interval '1 hour', '{{}}'::jsonb
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials' AND usename = 'reenrol_sender';
        INSERT INTO lakehouse.publication_native_send_grants
        SELECT '{first}', umuser, umid, clock_timestamp() - interval '1 hour', '{{}}'::jsonb
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials' AND usename = 'reenrol_sender_old';
        CREATE ROLE reenrol_lookup LOGIN;
        CREATE ROLE reenrol_lookup_old LOGIN;
        CREATE SERVER reenrol_lookup_credentials FOREIGN DATA WRAPPER lakehouse_publication_credentials;
        CREATE USER MAPPING FOR reenrol_lookup SERVER reenrol_lookup_credentials OPTIONS (
            purpose 'lookup', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        CREATE USER MAPPING FOR reenrol_lookup_old SERVER reenrol_lookup_credentials OPTIONS (
            purpose 'lookup', token 'fixture', s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        INSERT INTO lakehouse.publication_lookup_grants
        SELECT '{first}', umuser, umid, clock_timestamp() + interval '1 hour'
          FROM pg_user_mappings WHERE srvname = 'reenrol_lookup_credentials'
            AND usename = 'reenrol_lookup';
        INSERT INTO lakehouse.publication_lookup_grants
        SELECT '{first}', umuser, umid, clock_timestamp() - interval '1 hour'
          FROM pg_user_mappings WHERE srvname = 'reenrol_lookup_credentials'
            AND usename = 'reenrol_lookup_old';
        CREATE TABLE other(id bigint) USING lakehouse WITH (write_mode='staged');
        SELECT lakehouse.attach_table('other', 'reenrol.other', '{SERVER}');
        SELECT lakehouse.enroll_managed_capture_with_anchor('other', 'reenrol.other', '{SERVER}',
            '{uuid.uuid4()}', '{other}', '{uuid.uuid4()}', '{uuid.uuid4()}',
            's3://reenrol/other', 0, 0, {ANCHOR});
        -- Another table's read grant and approvals stand beside these: each
        -- carry and the count read this table's old binding alone. Its
        -- lookup approval is another role's: the carry's key would swallow a
        -- duplicate of the first table's role and hide a carry that reads
        -- every binding.
        SELECT lakehouse.grant_managed_read('{other}', 'reenrol_revoked_reader', umid, '{PREFIX}')
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials'
            AND usename = 'reenrol_revoked_reader';
        INSERT INTO lakehouse.publication_native_send_grants
        SELECT '{other}', umuser, umid, clock_timestamp() + interval '1 hour', '{{}}'::jsonb
          FROM pg_user_mappings WHERE srvname = 'reenrol_credentials' AND usename = 'reenrol_sender';
        INSERT INTO lakehouse.publication_lookup_grants
        SELECT '{other}', umuser, umid, clock_timestamp() + interval '1 hour'
          FROM pg_user_mappings WHERE srvname = 'reenrol_lookup_credentials'
            AND usename = 'reenrol_lookup_old';
        SELECT lakehouse.revoke_managed_capture('other',
            (SELECT active_binding_id FROM lakehouse.managed_capture_state WHERE relid = 'other'::regclass), 1);
    """)
    reenrol = "SELECT lakehouse.reenrol_managed_capture('events', '{}', '{}', {})"
    fresh, binding = str(uuid.uuid4()), str(uuid.uuid4())
    state = ("SELECT active_binding_id || '|' || incarnation_id || '|' || generation "
             "FROM lakehouse.managed_capture_state WHERE relid = 'events'::regclass")

    # Nothing may move while a row the ledger still holds is unpublished: the
    # publisher drains the table first.
    sql(db, "INSERT INTO events VALUES (1)")
    first_row = captured(db)
    refuses(db, reenrol.format(fresh, binding, HEAD), "55000",
            "re-enrollment requires every bound row of the table to be published")
    # The finished publication was built on the lineage's anchor.
    published(db, first_row, first, authority, table, 6000, parent=ANCHOR)

    # A second publication of the table, built on a snapshot another writer
    # left. The ledger's record orders the two by main's sequence numbers.
    sql(db, "INSERT INTO events VALUES (2)")
    second_row = captured(db)
    published(db, second_row, first, authority, table, 6500, parent=9000)
    sql(db, "UPDATE lakehouse.publication_verified_recency SET sequence_number = 10 WHERE snapshot_id = 6000; "
            "UPDATE lakehouse.publication_verified_recency SET sequence_number = 20 WHERE snapshot_id = 6500")

    # Nor while any publication of the table is open: here a claim a refusal
    # holds, with no attempt.
    held = str(uuid.uuid4())
    sql(db, f"""
        INSERT INTO {HDR} (operation_id, authority_id, table_uuid, relid, input_digest,
                           capture_binding_id, refused_snapshot_id)
        VALUES ('{held}', '{authority}', '{table}', 'events'::regclass,
                sha256('{held}'::text::bytea), '{first}', 6500);
    """)
    refuses(db, reenrol.format(fresh, binding, HEAD), "55000",
            "re-enrollment requires no open publication for the table")
    sql(db, f"DELETE FROM {HDR} WHERE operation_id = '{held}'")

    # The head must be main's, read after the drain. The procedure reads no
    # catalog, but this ledger published 6000 on the attested 5000, so it
    # refuses that head: anchored there, the rows published at 6000 would be
    # served by neither the lake nor the overlay.
    refuses(db, reenrol.format(fresh, binding, ANCHOR), "55000",
            "re-enrollment requires main's current head: "
            "this ledger published snapshot 6000 above the attested snapshot 5000")
    # And one followed by a later publication through another writer's
    # snapshot: no attempt was built on 6000, but the ledger's record shows
    # it verified 6500 after 6000.
    refuses(db, reenrol.format(fresh, binding, 6000), "55000",
            "re-enrollment requires main's current head: "
            "this ledger verified a publication of the table after the attested snapshot 6000")
    assert sql(db, state) == f"{first}|{incarnation}|1", sql(db, state)

    # The head is attested, and the lineage and the binding are new.
    refuses(db, reenrol.format(fresh, binding, 0), "22023",
            "re-enrollment requires the lake head the operator attests")
    refuses(db, reenrol.format(fresh, first, HEAD), "22023",
            "re-enrollment requires a new lineage and a new binding")
    refuses(db, reenrol.format(incarnation, binding, HEAD), "22023",
            "re-enrollment requires a new lineage and a new binding")
    refuses(db, reenrol.format(fresh, fresh, HEAD), "22023",
            "re-enrollment requires a new lineage and a new binding")
    # Capture transitions run in READ COMMITTED, and on an enrolled table.
    refuses(db, f"BEGIN ISOLATION LEVEL REPEATABLE READ; {reenrol.format(fresh, binding, HEAD)}",
            "25001", "managed capture transitions require READ COMMITTED")
    refuses(db, f"SELECT lakehouse.reenrol_managed_capture('other', '{fresh}', '{binding}', {HEAD})",
            "55000", "managed capture has no active binding to re-enrol")

    # The procedure runs under a fixed search_path, as enrolment does, and,
    # unlike enrolment, as its owner. An operator who is neither a superuser
    # nor the extension's owner holds USAGE on the schema and EXECUTE, and
    # nothing else: no privilege on the staged table, on a ledger table, or
    # on a reader's mapping. Without EXECUTE the call is refused before the
    # table is locked or read; with EXECUTE alone this operator performs the
    # re-enrolment the rest of the fixture inspects.
    call = reenrol.format(fresh, binding, HEAD)
    sql(db, "CREATE ROLE reenrol_operator LOGIN; GRANT USAGE ON SCHEMA lakehouse TO reenrol_operator")
    denied = as_operator(db, call)
    assert denied.returncode, denied.stdout
    assert "ERROR:  42501: permission denied for function reenrol_managed_capture" in denied.stderr, denied.stderr
    assert sql(db, state) == f"{first}|{incarnation}|1", sql(db, state)
    # One standing read grant can no longer be given: its mapping is no
    # longer a reader's. It is reported, and does not stop the table.
    sql(db, "ALTER USER MAPPING FOR reenrol_stale_reader SERVER reenrol_credentials "
            "OPTIONS (SET purpose 'send')")
    sql(db, "GRANT EXECUTE ON FUNCTION lakehouse.reenrol_managed_capture(regclass, uuid, uuid, bigint) "
            "TO reenrol_operator")
    done = as_operator(db, call)
    assert done.returncode == 0, done.stderr
    receipt = json.loads(done.stdout.strip())
    # Named, and only that one: every other grant was carried.
    uncarried = receipt.pop("read_grants_not_carried")
    assert [grant["reader_role"] for grant in uncarried] == ["reenrol_stale_reader"], (uncarried, receipt)
    assert "purpose=read" in uncarried[0]["reason"], uncarried
    assert receipt == {
        "retired_binding": first,
        "retired_incarnation": incarnation,
        "retired_generation": 1,
        "binding_id": binding,
        "incarnation_id": fresh,
        "anchor": HEAD,
        "read_grants_carried": 2,
        "lookup_grants_carried": 1,
        "send_grant_carried": True,
        "native_approvals_to_repeat": 1,
    }, receipt

    # The table is a new lineage at its first generation, anchored at the
    # attested head; the operator's standing decisions followed it, and the
    # retired lineage's send grant went with it. The grant that could not be
    # given stayed where it was, and so did the revoked one, the expired one
    # and the expired lookup approval. What follows the table keeps its
    # expiry, and another table's approvals are left alone.
    assert sql(db, state) == f"{binding}|{fresh}|1", sql(db, state)
    anchors = sql(db, "SELECT binding_id || '|' || snapshot_id FROM lakehouse.managed_read_anchors "
                      f"WHERE binding_id IN ('{first}', '{binding}') ORDER BY binding_id")
    assert anchors.split("\n") == sorted([f"{first}|{ANCHOR}", f"{binding}|{HEAD}"]), anchors
    grants = sql(db, "SELECT binding_id || '|' || reader_role::regrole::text || '|' || revoked::text "
                     "FROM lakehouse.managed_read_grants "
                     f"WHERE binding_id IN ('{first}', '{binding}') ORDER BY binding_id")
    assert sorted(grants.split("\n")) == sorted([
        f"{first}|reenrol_reader|false", f"{first}|reenrol_stale_reader|false",
        f"{first}|reenrol_revoked_reader|true", f"{first}|reenrol_expired_reader|false",
        f"{first}|reenrol_reader_two|false",
        f"{binding}|reenrol_reader|false", f"{binding}|reenrol_reader_two|false"]), grants
    # A carried read grant expires when the old one would have, to the second;
    # a carried lookup approval at the old one's instant.
    kept = sql(db, f"SELECT abs(extract(epoch FROM (carried.expires_at - old.expires_at))) < 1 "
                   f"FROM lakehouse.managed_read_grants carried "
                   f"JOIN lakehouse.managed_read_grants old ON old.binding_id = '{first}' "
                   f"  AND old.reader_role = carried.reader_role "
                   f"WHERE carried.binding_id = '{binding}'")
    assert kept == "t\nt", kept
    lookups = sql(db, "SELECT binding_id || '|' || worker_role::regrole::text || '|' || "
                      "(expires_at > clock_timestamp())::text FROM lakehouse.publication_lookup_grants "
                      f"WHERE binding_id IN ('{first}', '{binding}')")
    assert sorted(lookups.split("\n")) == sorted([
        f"{first}|reenrol_lookup|true", f"{first}|reenrol_lookup_old|false",
        f"{binding}|reenrol_lookup|true"]), lookups
    carried = sql(db, f"SELECT mapping_id = (SELECT mapping_id FROM lakehouse.publication_lookup_grants "
                      f"WHERE binding_id = '{first}' AND worker_role = 'reenrol_lookup'::regrole) "
                      f"FROM lakehouse.publication_lookup_grants WHERE binding_id = '{binding}'")
    assert carried == "t", carried
    carried = sql(db, f"SELECT expires_at = (SELECT expires_at FROM lakehouse.publication_lookup_grants "
                      f"WHERE binding_id = '{first}' AND worker_role = 'reenrol_lookup'::regrole) "
                      f"FROM lakehouse.publication_lookup_grants WHERE binding_id = '{binding}'")
    assert carried == "t", carried
    others = sql(db, f"SELECT (SELECT count(*) FROM lakehouse.managed_read_grants "
                     f"WHERE binding_id = '{other}' AND NOT revoked) "
                     f"+ (SELECT count(*) FROM lakehouse.publication_native_send_grants "
                     f"WHERE binding_id = '{other}') "
                     f"+ (SELECT count(*) FROM lakehouse.publication_lookup_grants "
                     f"WHERE binding_id = '{other}')")
    assert others == "3", others
    sends = sql(db, "SELECT capture_binding_id || '|' || revoked::text "
                    f"FROM lakehouse.publication_send_grants WHERE capture_binding_id IN "
                    f"('{first}', '{binding}') ORDER BY capture_binding_id")
    assert sends.split("\n") == sorted([f"{first}|true", f"{binding}|false"]), sends

    # Nothing of the old lineage moved: its row keeps its binding, and the new
    # lineage's reads do not see it.
    old_row = sql(db, f"SELECT capture_binding_id || '|' || published::text "
                      f"FROM {SEG} WHERE seg_id = {first_row}")
    assert old_row == f"{first}|true", old_row
    visible = "SELECT count(*) FROM lakehouse.get_managed_read_visible_segments('events', '{}')"
    assert sql(db, visible.format(binding)) == "0"
    scope = sql(db, "SELECT anchor_snapshot || '|' || incarnation_id "
                    f"FROM lakehouse.get_managed_read_scope('events', '{binding}')")
    assert scope == f"{HEAD}|{fresh}", scope
    additions = sql(db, "SELECT snapshot_id || '|' || coalesce(array_to_string(additions, ','), '-') "
                        f"FROM lakehouse.get_managed_read_additions('events', '{binding}', ARRAY[{HEAD}])")
    assert additions == f"{HEAD}|", additions
    # A pin below the new anchor is not a pin of this lineage: reads at
    # snapshots older than the head are no longer served with an overlay.
    refuses(db, f"SELECT * FROM lakehouse.get_managed_read_additions('events', '{binding}', ARRAY[6000])",
            "22023", "managed read pins must be distinct and end at the enrollment snapshot")

    # New rows are captured for the new lineage, published with the carried
    # send grant, and judged from the new anchor.
    sql(db, "INSERT INTO events VALUES (3)")
    row = captured(db)
    assert sql(db, f"SELECT capture_binding_id FROM {SEG} WHERE seg_id = {row}") == binding
    assert sql(db, visible.format(binding)) == "1"
    op = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.claim_managed_publication('{op}', ARRAY[{row}]::bigint[])")
    assert sql(db, f"SELECT mode FROM lakehouse.discover_managed_publication_claims(NULL, 16) "
                   f"WHERE operation_id = '{op}'") == "send"
    assert sql(db, f"SELECT coalesce(anchor_snapshot::text, '') || '|' || verified_snapshots::text "
                   f"FROM lakehouse.load_managed_publication_chain('{op}')") == f"{HEAD}|{{}}"
    # With a row unpublished again the table cannot be enrolled twice.
    refuses(db, f"SELECT lakehouse.reenrol_managed_capture('events', '{uuid.uuid4()}', "
                f"'{uuid.uuid4()}', {HEAD})", "55000",
            "re-enrollment requires every bound row of the table to be published")

    # A retired lineage is never the next generation of the one that
    # replaced it. At generation 2 only the lineage's continuity refuses: the
    # state holds no active binding and the generation follows.
    sql(db, f"SELECT lakehouse.revoke_managed_capture('events', '{binding}', 1)")
    refuses(db, f"SELECT lakehouse.enroll_managed_capture('events', '{IDENTITY}', '{SERVER}', "
                f"'{incarnation}', '{uuid.uuid4()}', 2, '{authority}', '{table}', '{ROOT}', 0, 0)",
            "55000", "revoke the active binding before enrolling the next generation")
    second = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.enroll_managed_capture('events', '{IDENTITY}', '{SERVER}', "
            f"'{fresh}', '{second}', 2, '{authority}', '{table}', '{ROOT}', 0, 0)")
    assert sql(db, "SELECT s.anchor_snapshot || '|' || b.generation "
                   f"FROM lakehouse.get_managed_read_scope('events', '{second}') s "
                   f"JOIN lakehouse.managed_capture_bindings b ON b.binding_id = '{second}'") == f"{HEAD}|2"
    # And a retired lineage is never enrolled again once the state holds no
    # lineage, which is where the procedure leaves it: the rule that refuses
    # an incarnation which already has a binding. A fresh one is enrolled.
    sql(db, f"SELECT lakehouse.revoke_managed_capture('events', '{second}', 2)")
    sql(db, "UPDATE lakehouse.managed_capture_state "
            "SET incarnation_id = NULL, generation = 0, active_binding_id = NULL "
            "WHERE relid = 'events'::regclass")
    refuses(db, f"SELECT lakehouse.enroll_managed_capture('events', '{IDENTITY}', '{SERVER}', "
                f"'{incarnation}', '{uuid.uuid4()}', 1, '{authority}', '{table}', '{ROOT}', 0, 0)",
            "55000", "revoke the active binding before enrolling the next generation")
    third = str(uuid.uuid4())
    sql(db, f"SELECT lakehouse.enroll_managed_capture('events', '{IDENTITY}', '{SERVER}', "
            f"'{third}', '{uuid.uuid4()}', 1, '{authority}', '{table}', '{ROOT}', 0, 0)")
    # The new binding keeps the old binding's publication server, never one
    # the caller names. With that server gone the table is not enrolled
    # against anything else, even when it is drained.
    sql(db, f"""
        UPDATE {HDR} SET verified_snapshot_id = 8000 WHERE operation_id = '{op}';
        UPDATE {SEG} SET published = true, published_snapshot_id = 8000 WHERE seg_id = {row};
        DROP SERVER {SERVER};
    """)
    refuses(db, f"SELECT lakehouse.reenrol_managed_capture('events', '{uuid.uuid4()}', "
                f"'{uuid.uuid4()}', {HEAD})", "55000",
            "re-enrollment requires the table's publication server to exist")
    # A refusal reaches the operator with EXECUTE alone, with no privilege to
    # read the binding whose server is gone.
    gone = as_operator(db, f"SELECT lakehouse.reenrol_managed_capture('events', '{uuid.uuid4()}', "
                           f"'{uuid.uuid4()}', {HEAD})")
    assert gone.returncode, gone.stdout
    assert "ERROR:  55000: re-enrollment requires the table's publication server to exist" in gone.stderr, gone.stderr
    print(json.dumps({"case": "reenrol", "anchor": HEAD, "read_grants_carried": 2,
                      "lookup_grants_carried": 1, "send_grant_carried": True,
                      "revoked_and_expired_grants_left": True, "native_approvals_to_repeat": 1,
                      "two_grants_carried_past_a_reported_one": True, "expiry_kept": True,
                      "other_binding_left_alone": True,
                      "old_rows_kept": True, "old_rows_invisible": True,
                      "new_capture_on_new_lineage": True, "stale_head_refused": True,
                      "uncarried_read_grant_reported": True,
                      "operator_with_execute_only": True, "public_refused": True,
                      "retired_lineage_never_reenrolled": True, "server_required": True,
                      "catalog_requests": 0}, sort_keys=True))


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    admin = os.environ.get("PGDATABASE", "postgres")
    name = "reenrol_" + uuid.uuid4().hex
    sql(admin, f"CREATE DATABASE {name}")
    try:
        run(name)
    finally:
        # A failure before the operator role exists must not be masked by
        # the teardown: report the first error, not a missing role.
        sql(admin, f"DROP DATABASE {name} WITH (FORCE)")
        sql(admin, f"DROP ROLE IF EXISTS {ROLES}")
