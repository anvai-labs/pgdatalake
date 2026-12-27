"""Prove one native publication send across PostgreSQL and catalog reply loss."""

import argparse
import importlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import select
import subprocess
from threading import Event, Thread
import time

from publication_fixture import HDR, MEM, PSQL, SEG, sql

admission = importlib.import_module("publication-admission-check")
hold = importlib.import_module("native-managed-send-hold-check")
prepare = importlib.import_module("native-managed-prepare-check")
restart = importlib.import_module("bound-publication-restart")
cut = importlib.import_module("managed-cut-check")

DISPATCH = "lakehouse.dispatch_managed_publication_send"
ATTEMPTS = "lakehouse.publication_attempts"
WORKER = ("EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database() "
          "AND backend_type='lakehouse managed send dispatch'")


PROFILE = "lakehouse_publication_credentials"
SEND_SESSION = "fixture-send-session"
LOOKUP_SESSION = "fixture-lookup-session"


@contextmanager
def scoped_session_store(root):
    # Require the exact purpose-specific session headers before forwarding
    # complete requests to the real S3 fixture for SigV4 and object policy.
    prefix = "/" + root.removeprefix("s3://") + "/"
    observations = []

    class Gateway(BaseHTTPRequestHandler):
        def do_GET(self):
            self.forward()

        def do_HEAD(self):
            self.forward()

        def do_PUT(self):
            self.forward()

        def forward(self):
            signature = self.headers.get("Authorization", "")
            match = re.search(r"\bCredential=([^/ ]+).*?SignedHeaders=([^, ]+)", signature)
            key = match[1] if match else ""
            covered = match[2].split(";") if match else []
            token = self.headers.get("x-amz-security-token")
            allowed = (
                (key == "lakehouse-test" and token == SEND_SESSION)
                or (key == "lakehouse-reader" and token == LOOKUP_SESSION and self.command != "PUT")
            )
            if not allowed or not self.path.startswith(prefix) or "x-amz-security-token" not in covered:
                observations.append((self.command, key, 403))
                self.send_error(403)
                return

            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            connection = HTTPConnection("127.0.0.1", 9000, timeout=5)
            try:
                connection.request(self.command, self.path, body=body, headers=dict(self.headers))
                origin = connection.getresponse()
                response = origin.read()
                observations.append((self.command, key, origin.status))
                self.send_response(origin.status)
                for name, value in origin.getheaders():
                    if name.lower() not in {"connection", "transfer-encoding", "content-length"}:
                        self.send_header(name, value)
                length = origin.getheader("Content-Length", "0") if self.command == "HEAD" else str(len(response))
                self.send_header("Content-Length", length)
                self.end_headers()
                if response:
                    self.wfile.write(response)
            finally:
                connection.close()

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Gateway) as gateway:
        thread = Thread(target=gateway.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{gateway.server_port}", observations
        finally:
            gateway.shutdown()
            thread.join()


def install_session_mappings(db, role, lookup):
    sql(db, f"""
        CREATE SERVER session_send FOREIGN DATA WRAPPER {PROFILE};
        CREATE SERVER session_lookup FOREIGN DATA WRAPPER {PROFILE};
        CREATE USER MAPPING FOR {role} SERVER session_send OPTIONS (
            purpose 'send', token 'fixture-send', s3_access_key 'lakehouse-test',
            s3_secret_key 'lakehouse-test-password', s3_session_token '{SEND_SESSION}');
        CREATE USER MAPPING FOR {lookup} SERVER session_lookup OPTIONS (
            purpose 'lookup', token 'fixture-lookup', s3_access_key 'lakehouse-reader',
            s3_secret_key 'lakehouse-reader-password', s3_session_token '{LOOKUP_SESSION}');
    """)
    assert sql(db, f"SELECT fdwhandler FROM pg_foreign_data_wrapper WHERE fdwname='{PROFILE}'") == "0"
    sql(db, f"CREATE SERVER invalid_session_options FOREIGN DATA WRAPPER {PROFILE} "
            "OPTIONS (s3_session_token 'fixture-unused')", error="HV00D")
    sql(db, f"ALTER USER MAPPING FOR {role} SERVER prepare_credentials "
            "OPTIONS (ADD s3_session_token 'fixture-unused')", error="HV00D")
    sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send "
            "OPTIONS (SET purpose 'invalid')", error="22023")


def install(db, role, lookup):
    restart.install_native_lookup_role(db, lookup)
    prepare.install(db, role)
    sql(db, f"""
        ALTER ROLE {role} SET synchronous_commit TO off;
        GRANT EXECUTE ON FUNCTION {restart.NATIVE_LOOKUP}(uuid,bigint) TO {lookup};
        GRANT EXECUTE ON FUNCTION lakehouse.load_native_send_scope(uuid,bigint),
            lakehouse.get_publication_send_binding(uuid,bigint),
            lakehouse.lock_publication_send_grant(uuid,oid),
            lakehouse.lock_active_publication_binding(uuid,oid) TO {role};
        GRANT EXECUTE ON PROCEDURE lakehouse.authorize_publication_send({hold.SEND_ARGS}) TO {role};
        GRANT SELECT ON {HDR}, {MEM}, {SEG}, {ATTEMPTS}, lakehouse.publication_send_grants,
            lakehouse.managed_capture_bindings, lakehouse.managed_capture_state,
            lakehouse.publication_binding_descriptors TO {role};
        GRANT UPDATE (owner_generation) ON {HDR} TO {role};
        GRANT UPDATE (seg_id) ON {MEM} TO {role};
        GRANT UPDATE (published) ON {SEG} TO {role};
        GRANT UPDATE (revoked) ON lakehouse.publication_send_grants TO {role};
        GRANT UPDATE (active_binding_id) ON lakehouse.managed_capture_state TO {role};
        GRANT INSERT ON {ATTEMPTS} TO {role};
    """)


def cancel(db, app):
    assert sql(db, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                   f"WHERE datname=current_database() AND application_name='{app}'") == "t"


def pause_provider(db, call, op, forward, before_release, expected):
    """Hold the first provider GET after the initial local locks were released."""
    gate = Event()
    release = Event()

    def paused(method, path, body=b"", headers=None):
        if method == "GET" and not gate.is_set():
            gate.set()
            assert release.wait(15)
        return forward(method, path, body, headers)

    restart.catalog_request = paused
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            launch = pool.submit(sql, db, call, expected, "native_send_fault")
            try:
                if not gate.wait(10):
                    launch.result(timeout=1)
                    raise AssertionError("native preparation did not reach the catalog")
                before_release(launch)
            finally:
                release.set()
            launch.result(timeout=15)
        hold.wait_for(db, f"NOT {WORKER})")
        assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id='{op}'") == "0"
    finally:
        restart.catalog_request = forward


def lost_authorization(db, role, call, read_retained):
    # Suppress the top-level CALL result after the actual synchronous WAL COMMIT.
    sql(db, f"""
        ALTER PROCEDURE lakehouse.authorize_publication_send({hold.SEND_ARGS}) RENAME TO fixture_authorize;
        CREATE PROCEDURE lakehouse.authorize_publication_send(
            op uuid, generation bigint, input_hash bytea, parent bigint, proposed bigint,
            proposal_hash bytea, body bytea, OUT intent_xid xid)
        LANGUAGE plpgsql AS $$
        BEGIN
            CALL lakehouse.fixture_authorize(op, generation, input_hash, parent, proposed,
                                             proposal_hash, body, intent_xid);
            PERFORM pg_sleep(30);
        END $$;
        REVOKE ALL ON PROCEDURE lakehouse.authorize_publication_send({hold.SEND_ARGS}) FROM PUBLIC;
        GRANT EXECUTE ON PROCEDURE lakehouse.authorize_publication_send({hold.SEND_ARGS}) TO {role};
    """)
    with ThreadPoolExecutor(max_workers=1) as pool:
        launch = pool.submit(sql, db, call, "57014", "native_send_lost_ack")
        try:
            hold.wait_for(db, WORKER + " AND wait_event='PgSleep')")
            retained = read_retained()
        finally:
            cancel(db, "native_send_lost_ack")
        launch.result(timeout=10)
    hold.wait_for(db, f"NOT {WORKER})")
    return retained


@contextmanager
def retain_dispatch_wal(db):
    # pg_walinspect reads the same interval on both sides of crash recovery.
    # The disposable database name is unique per case. Reserve before sampling its start LSN.
    sql(db, f"SELECT pg_create_physical_replication_slot('{db}', true)")
    try:
        yield
    finally:
        sql(db, f"SELECT pg_drop_replication_slot('{db}')")


def rewind(db, op, members, *, drop_claim=False):
    """Leave the ledger as a lost tail does: the attempt the carrier proves is
    gone, the claim is unsent and its members are staged again. With
    `drop_claim` the claim left with the tail too."""
    lost = f"DELETE FROM {MEM} WHERE operation_id='{op}'; DELETE FROM {HDR} WHERE operation_id='{op}';" \
        if drop_claim else ""
    sql(db, f"""
        ALTER TABLE lakehouse.publication_attempts DISABLE TRIGGER guard_publication_attempt;
        DELETE FROM {ATTEMPTS} WHERE operation_id = '{op}';
        ALTER TABLE lakehouse.publication_attempts ENABLE TRIGGER guard_publication_attempt;
        UPDATE {HDR} SET verified_snapshot_id = NULL WHERE operation_id = '{op}';
        {lost}
        UPDATE {SEG} SET published = false, published_snapshot_id = NULL
         WHERE seg_id = ANY(ARRAY[{",".join(str(member) for member in members)}]::bigint[]);
    """)


def lost_tail(db, role, lookup, op, first, late, binding, generation, snapshot, parent,
              posts, reads, send_server, target):
    """04b, "A lost tail on a bound table": the catalog keeps a carrier while
    recovery loses the claim's attempt, then the claim itself. The native
    dispatcher rebuilds the carrier's proposal and records it like any
    proposal, and sends nothing. The claim stays unverified until the lookup
    role confirms the carrier against the catalog. A claim of other members
    above it is refused by name."""
    shipped, loaded = len(posts), len(reads)
    sql(db, f"""
        INSERT INTO {prepare.GRANTS}
        SELECT '{binding}', umuser, umid, clock_timestamp() + interval '5 minutes',
            '{json.dumps(target)}'::jsonb
        FROM pg_user_mappings WHERE usename='{role}' AND srvname='{send_server}';
        GRANT EXECUTE ON FUNCTION {prepare.PREPARE}(uuid,bigint) TO {role};
    """)

    def dispatch(operation, owner):
        return f"SET ROLE {role}; SELECT {DISPATCH}('{operation}', {owner});"

    def recorded(operation):
        body = "convert_from(proposal_body, 'UTF8')::jsonb #> '{updates,0,snapshot}'"
        return sql(db, f"SELECT coalesce(expected_parent::text, '-') || '|' || proposed_snapshot_id || '|' || "
                       f"({body} ->> 'snapshot-id') || '|' || "
                       f"({body} #>> '{{summary,pgdatalake.operation-id}}') || '|' || "
                       f"(proposal_digest = sha256(proposal_body)) "
                       f"FROM {ATTEMPTS} WHERE operation_id = '{operation}'")

    def unverified(operation):
        return sql(db, f"SELECT coalesce(verified_snapshot_id::text, '-') FROM {HDR} "
                       f"WHERE operation_id='{operation}'")

    def carried(operation, owner):
        """Prepare-only reports the carrier and records nothing; dispatch
        records the rebuilt proposal for lookup and sends nothing."""
        diagnostic = json.loads(sql(db, f"SET ROLE {role}; SELECT {prepare.PREPARE}('{operation}', {owner})"))
        assert diagnostic == {"status": "carried", "carried_snapshot": str(snapshot)}, diagnostic
        assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{operation}'") == "0"
        receipt = json.loads(sql(db, dispatch(operation, owner)))
        assert int(receipt.pop("intent_xid")) >= 3, receipt
        assert receipt == {"status": "carried", "snapshot_id": str(snapshot), "lookup_only": True}, receipt
        assert recorded(operation) == f"{parent}|{snapshot}|{snapshot}|{op}|true", recorded(operation)
        # 04b stage 2: the carrier the first dispatch sent stamps its member
        # under this ledger, with the digest SQL derives from the sealed
        # member inputs the claim folded.
        summary = "convert_from(proposal_body, 'UTF8')::jsonb #> '{updates,0,snapshot,summary}'"
        stamps = sql(db, f"SELECT ({summary} ->> 'pgdatalake.send-ledger-id') || '|' || "
                         f"({summary} ->> 'pgdatalake.send-segment-ids') || '|' || "
                         f"({summary} ->> 'pgdatalake.send-segment-digests') || '|' || "
                         f"({summary} ? 'pgdatalake.ledger-id') "
                         f"FROM {ATTEMPTS} WHERE operation_id = '{operation}'")
        expected = sql(db, "SELECT lakehouse.ledger_identity()::text || '|' || seg_id || '|' || "
                           "encode(substr(sha256(int8send(seg_id) || int4send(row_count) || payload_digest), 1, 8), 'hex') "
                           f"|| '|false' FROM {SEG} WHERE seg_id = {first}")
        assert stamps == expected, (stamps, expected)
        # Recorded is not verified: the members stay staged until lookup.
        assert unverified(operation) == "-"
        assert sql(db, f"SELECT published FROM {SEG} WHERE seg_id={first}") == "f"
        verified = json.loads(sql(db, f"SET ROLE {lookup}; SELECT {restart.NATIVE_LOOKUP}('{operation}', {owner})"))
        assert verified == {"status": "verified", "owner_generation": str(owner + 1),
                            "snapshot_id": str(snapshot), "members": 1}, verified
        assert unverified(operation) == str(snapshot)
        assert sql(db, f"SELECT published_snapshot_id FROM {SEG} WHERE seg_id={first}") == str(snapshot)

    # The attempt left with the tail; the claim survived.
    rewind(db, op, [first])
    # It needs no file, so a writer option that cannot be used does not stop it.
    sql(db, "ALTER TABLE events SET (parquet_bloom_columns='gone')")
    carried(op, generation)
    sql(db, "ALTER TABLE events RESET (parquet_bloom_columns)")
    # The claim is complete. A stray lookup wake is refused like any complete
    # operation's, and makes no catalog request.
    settled = len(reads)
    sql(db, f"SET ROLE {lookup}; SELECT {restart.NATIVE_LOOKUP}('{op}', {generation + 1})", error="55000")
    assert len(reads) == settled, reads[settled:]

    # The claim left with the tail too: a new claim of the same member. The
    # carrier names the lost operation; its input digest is this claim's.
    rewind(db, op, [first], drop_claim=True)
    second = admission.identifier()
    sql(db, admission.managed_claim(second, first))
    admission.acquire(db, second)
    carried(second, 1)

    # A carrier another ledger published. The ledger identity is what makes a
    # carrier ours, so moving the sequence to another value simulates exactly
    # that: the carrier on main keeps the stamps it was sent with, and this
    # database no longer names them. It is restored below, where the same
    # carrier is this ledger's own and is judged member by member.
    own_ledger = sql(db, "SELECT lakehouse.ledger_identity()::text")
    sql(db, f"SELECT setval('lakehouse.ledger_identity_seq', {int(own_ledger) + 1})")

    # Other members above a carrier this ledger cannot attribute: refused by
    # name, and nothing is authorized or sent.
    rewind(db, second, [first], drop_claim=True)
    third = admission.identifier()
    third_digest = sql(db, admission.managed_claim(third, first, late))
    admission.acquire(db, third)

    def mode(operation):
        return sql(db, "SELECT mode FROM lakehouse.discover_managed_publication_claims(NULL, 1024) "
                       f"WHERE operation_id = '{operation}'")

    def refuse(operation):
        refused = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                                 input=dispatch(operation, 1), env=dict(os.environ, PGAPPNAME="lost_tail"))
        assert refused.returncode and "ERROR:  55000:" in refused.stderr, refused.stderr
        assert f"snapshot {snapshot} on main holds rows this ledger cannot attribute" in refused.stderr, refused.stderr
        assert "DETAIL:  A lost WAL tail may have left a carrier this ledger cannot name." in refused.stderr, refused.stderr
        # A recorded hold is not a race: only a genuine decline says so.
        assert "no hold was recorded" not in refused.stderr, refused.stderr

    def held():
        return sql(db, f"SELECT coalesce(refused_snapshot_id::text, '-') FROM {HDR} WHERE operation_id = '{third}'")

    assert (mode(third), held()) == ("send", "-")

    def open_session(user, statement):
        session = subprocess.Popen(PSQL + ["-d", db, "-U", user], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                   env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
        session.stdin.write("BEGIN;\n" + statement)
        session.stdin.flush()
        return session

    def printed(session):
        ready, _, _ = select.select([session.stdout], [], [], 30)
        assert ready, "an open session printed nothing in time"
        return session.stdout.readline()

    def close(session):
        # The session's streams end only once it has exited: read them after.
        session.stdin.write("\\q\n")
        session.stdin.flush()
        assert session.wait(timeout=10) == 0
        assert session.stderr.read() == ""

    row = f"SELECT operation_id FROM {HDR} WHERE operation_id = '{third}'"
    # The recorder refuses a caller the send grant does not name without
    # locking the claim, so such a caller cannot block the dispatcher.
    # Control first: a session that does hold the row makes NOWAIT fail.
    for user, statement, output, locked in [
        ("postgres", f"{row} FOR UPDATE;\n", third, True),
        (lookup, f"SELECT lakehouse.record_publication_refusal('{third}', 1, {snapshot});\n", "f", False),
    ]:
        session = open_session(user, statement)
        try:
            assert printed(session).strip() == output, (user, statement)
            probe = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                                   input=f"{row} FOR UPDATE NOWAIT")
            if locked:
                assert probe.returncode and "55P03" in probe.stderr, probe.stderr
            else:
                assert probe.returncode == 0 and probe.stdout.strip() == third, probe.stderr
        finally:
            close(session)
    assert held() == "-"
    # Any role may call the recorder, but it acts only for the role the send
    # grant names, judged by the session user: a session that logs in as the
    # lookup role holds no grant and records nothing. (A SET ROLE from the
    # superuser's session would not do: its session user is the superuser.)
    outsider = subprocess.run(PSQL + ["-d", db, "-U", lookup], text=True, capture_output=True,
                              timeout=35, env=dict(os.environ, PGCONNECT_TIMEOUT="5"),
                              input=f"SELECT lakehouse.record_publication_refusal('{third}', 1, {snapshot});")
    assert outsider.returncode == 0 and outsider.stdout.strip() == "f", outsider.stderr
    assert held() == "-"
    # The prepare-only diagnostic records nothing, so its refusal must not
    # claim a race that never happened.
    diagnostic = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                                input=f"SET ROLE {role}; SELECT {prepare.PREPARE}('{third}', 1);")
    assert diagnostic.returncode and "ERROR:  55000:" in diagnostic.stderr, diagnostic.stderr
    assert f"snapshot {snapshot} on main holds rows this ledger cannot attribute" in diagnostic.stderr
    assert "no hold was recorded" not in diagnostic.stderr, diagnostic.stderr
    refuse(third)
    # 0.3: the refusal holds the operation. Discovery reports it as 'hold',
    # and a dispatch is refused as held before any catalog request.
    assert (mode(third), held()) == ("hold", str(snapshot))
    # Nor can a body prepared before the hold be authorized on its own.
    call, _ = admission.authorization(third, third_digest, 9_000)
    standalone = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35, input=call)
    assert standalone.returncode and "ERROR:  55000:" in standalone.stderr, standalone.stderr
    assert f"managed publication is held: snapshot {snapshot} on main refused it" in standalone.stderr, standalone.stderr
    assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{third}'") == "0"
    before_held = len(reads)
    sql(db, dispatch(third, 1), error="55000")
    assert len(reads) == before_held, reads[before_held:]
    # Only the operator releases it; the next dispatch judges main again.
    sql(db, f"SET ROLE {role}; SELECT lakehouse.release_publication_refusal('{third}')", error="42501")
    assert sql(db, f"SELECT lakehouse.release_publication_refusal('{third}')") == str(snapshot)
    assert sql(db, f"SELECT coalesce(lakehouse.release_publication_refusal('{third}')::text, '-')") == "-"
    assert (mode(third), held()) == ("send", "-")
    refuse(third)
    assert (mode(third), held()) == ("hold", str(snapshot))
    assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{third}'") == "0"
    staged = sql(db, f"SELECT string_agg(published::text || ':' || coalesce(published_snapshot_id::text, '-'), "
                     f"',' ORDER BY seg_id) FROM {SEG} WHERE seg_id IN ({first}, {late})")
    assert staged == "false:-,false:-", (staged, first, late)
    assert sql(db, "SELECT coalesce(anchor_snapshot::text, '') || '|' || verified_snapshots::text "
                   f"FROM lakehouse.load_managed_publication_chain('{third}')") == "|{}"
    assert len(posts) == shipped, posts

    # The recorder requires an unexpired grant, as the send scope does: a
    # retired dispatcher role records nothing.
    sql(db, f"SELECT lakehouse.release_publication_refusal('{third}')")
    sql(db, f"UPDATE {prepare.GRANTS} SET expires_at = clock_timestamp() - interval '1 minute' "
            f"WHERE binding_id = '{binding}'")
    expired = subprocess.run(PSQL + ["-d", db, "-U", role], text=True, capture_output=True,
                             timeout=35, env=dict(os.environ, PGCONNECT_TIMEOUT="5"),
                             input=f"SELECT lakehouse.record_publication_refusal('{third}', 1, {snapshot});")
    assert expired.returncode == 0 and expired.stdout.strip() == "f", expired.stderr
    assert held() == "-"
    sql(db, f"UPDATE {prepare.GRANTS} SET expires_at = clock_timestamp() + interval '5 minutes' "
            f"WHERE binding_id = '{binding}'")

    # A genuine decline: the generation advances while the catalog read is
    # paused, so the recorder refuses to hold and the detail says so.
    gate, release = Event(), Event()
    forward = restart.catalog_request

    def paused(method, path, body=b"", headers=None):
        if method == "GET" and not gate.is_set():
            gate.set()
            assert release.wait(15)
        return forward(method, path, body, headers)

    before_decline = len(reads)
    restart.catalog_request = paused
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            launch = pool.submit(subprocess.run, PSQL + ["-d", db], text=True, capture_output=True,
                                 timeout=35, input=dispatch(third, 1),
                                 env=dict(os.environ, PGAPPNAME="lost_tail_decline"))
            assert gate.wait(10), "the refused dispatch did not reach the catalog"
            assert sql(db, f"SELECT lakehouse.advance_publication_generation('{third}', 1)") == "2"
            release.set()
            declined = launch.result(timeout=20)
    finally:
        restart.catalog_request = forward
    hold.wait_for(db, f"NOT {WORKER})")
    assert declined.returncode and "ERROR:  55000:" in declined.stderr, declined.stderr
    assert "The operation or its approval changed during the dispatch, so no hold was recorded" \
        in declined.stderr, declined.stderr
    assert held() == "-"
    assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{third}'") == "0"
    assert len(reads) - before_decline == 1, reads[before_decline:]
    # Where the refusal block ends, so that the stage-3 steps below can
    # neither borrow a read from it nor lend it one: per carried claim one
    # load to prepare only, one to dispatch and one lookup; one load for each
    # refused send, for the prepare-only diagnostic and for the decline.
    block = reads[loaded:]
    assert ([bearer for _, bearer in block].count("Bearer fixture-send"),
            [bearer for _, bearer in block].count("Bearer fixture-lookup"),
            len(block)) == (8, 2, 10), block

    # 04b stage 3: the same carrier, now this ledger's own, is judged member
    # by member. It holds `first` and not `late`, so `first` is adopted there
    # and the claim is released for `late` to be claimed and sent again. The
    # decline left the claim at its second generation and unheld.
    sql(db, f"SELECT setval('lakehouse.ledger_identity_seq', {own_ledger})")
    assert sql(db, "SELECT lakehouse.ledger_identity()::text") == own_ledger
    untouched = ("false:-,false:-", "1|2|0")

    def pending():
        """Both members unpublished, and the claim with its two members."""
        staged = sql(db, f"SELECT string_agg(published::text || ':' || coalesce(published_snapshot_id::text, '-'), "
                         f"',' ORDER BY seg_id) FROM {SEG} WHERE seg_id IN ({first}, {late})")
        rows = sql(db, f"SELECT (SELECT count(*) FROM {HDR} WHERE operation_id = '{third}') || '|' || "
                       f"(SELECT count(*) FROM {MEM} WHERE operation_id = '{third}') || '|' || "
                       f"(SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{third}')")
        return staged, rows

    # A database still at 0.3, with these binaries, has no function to adopt
    # with. Neither the prepare-only diagnostic nor a dispatch reports an
    # adoption there: both say the extension is short and nothing is adopted.
    assert sql(db, "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'") == "0.3"
    assert pending() == untouched, pending()
    before_short = len(reads)
    short = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                           input=f"SET ROLE {role}; SELECT {prepare.PREPARE}('{third}', 2);")
    assert short.returncode, short.stdout
    assert "ERROR:  42883: managed publication adoption requires extension 0.4" in short.stderr, short.stderr
    assert f"DETAIL:  Snapshot {snapshot} on main already holds 1 member(s) of this claim" in short.stderr, short.stderr
    assert "Nothing was recorded." in short.stderr and "is held" not in short.stderr, short.stderr
    assert pending() == untouched, pending()
    # A dispatch is held there, as a refusal at 0.3 holds it. Left
    # dispatchable, a retry after the carrier expired would send the claim
    # whole: the cut must stay the hazard 0.3 closed, not become a new one,
    # until the extension is updated.
    held_dispatch = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                                   input=dispatch(third, 2), env=dict(os.environ, PGAPPNAME="lost_tail"))
    assert held_dispatch.returncode, held_dispatch.stdout
    assert "ERROR:  42883: managed publication adoption requires extension 0.4" in held_dispatch.stderr, held_dispatch.stderr
    assert (f"DETAIL:  Snapshot {snapshot} on main already holds 1 member(s) of this claim, so nothing is sent. "
            "The database has no lakehouse.adopt_carried_members, so nothing was adopted. The operation is "
            "held, as a refusal at 0.3 holds it, until the extension is updated and "
            "lakehouse.release_publication_refusal releases it. Update the extension and dispatch again."
            ) in held_dispatch.stderr, held_dispatch.stderr
    assert pending() == untouched, pending()
    assert (mode(third), held()) == ("hold", str(snapshot))
    assert len(reads) - before_short == 2, reads[before_short:]
    sql(db, "ALTER EXTENSION lakehouse UPDATE TO '0.4'")
    assert sql(db, "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse'") == "0.4"
    # The hold outlives the update: a dispatch is refused as held before any
    # catalog request, and only the operator's release lets the next dispatch
    # adopt.
    before_release = len(reads)
    sql(db, dispatch(third, 2), error="55000")
    assert len(reads) == before_release, reads[before_release:]
    assert sql(db, f"SELECT lakehouse.release_publication_refusal('{third}')") == str(snapshot)
    assert (mode(third), held()) == ("send", "-")

    # At 0.4 the prepare-only diagnostic reports the adoption a dispatch would
    # make, and records nothing.
    before_diagnostic = len(reads)
    diagnostic = subprocess.run(PSQL + ["-d", db], text=True, capture_output=True, timeout=35,
                                input=f"SET ROLE {role}; SELECT {prepare.PREPARE}('{third}', 2);")
    assert diagnostic.returncode == 0, diagnostic.stderr
    assert json.loads(diagnostic.stdout) == {"status": "adopted", "carried_snapshot": str(snapshot),
                                             "members": 1}, diagnostic.stdout
    assert pending() == untouched, pending()
    assert (mode(third), held()) == ("send", "-")
    assert len(reads) - before_diagnostic == 1, reads[before_diagnostic:]

    # The adoption requires an unexpired grant, as the recorder does. It
    # verifies nothing, so that check is its only fence. Control first, in a
    # transaction that is rolled back: with its grant standing the role's
    # call adopts. With the grant expired the same call adopts nothing.
    adopt = (f"SELECT lakehouse.adopt_carried_members('{third}', 2, {snapshot}, "
             f"ARRAY[{first}]::bigint[]);")
    control = subprocess.run(PSQL + ["-d", db, "-U", role], text=True, capture_output=True,
                             timeout=35, env=dict(os.environ, PGCONNECT_TIMEOUT="5"),
                             input=f"BEGIN;\n{adopt}\nROLLBACK;")
    assert control.returncode == 0 and "t" in control.stdout.split(), control.stderr + control.stdout
    assert pending() == untouched, pending()
    sql(db, f"UPDATE {prepare.GRANTS} SET expires_at = clock_timestamp() - interval '1 minute' "
            f"WHERE binding_id = '{binding}'")
    try:
        expired = subprocess.run(PSQL + ["-d", db, "-U", role], text=True, capture_output=True,
                                 timeout=35, env=dict(os.environ, PGCONNECT_TIMEOUT="5"),
                                 input=adopt)
        assert expired.returncode == 0 and "f" in expired.stdout.split(), expired.stderr + expired.stdout
        assert pending() == untouched, pending()
    finally:
        sql(db, f"UPDATE {prepare.GRANTS} SET expires_at = clock_timestamp() + interval '5 minutes' "
                f"WHERE binding_id = '{binding}'")

    # A genuine decline: the generation advances while the judge's catalog
    # read is paused, so the ledger adopts nothing, and the dispatch reports
    # the decline instead of an adoption.
    gate, release = Event(), Event()
    before_decline = len(reads)
    restart.catalog_request = paused
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            launch = pool.submit(subprocess.run, PSQL + ["-d", db], text=True, capture_output=True,
                                 timeout=35, input=dispatch(third, 2),
                                 env=dict(os.environ, PGAPPNAME="lost_tail_adoption_decline"))
            assert gate.wait(10), "the adoption dispatch did not reach the catalog"
            assert sql(db, f"SELECT lakehouse.advance_publication_generation('{third}', 2)") == "3"
            release.set()
            declined = launch.result(timeout=20)
    finally:
        restart.catalog_request = forward
    hold.wait_for(db, f"NOT {WORKER})")
    assert declined.returncode, declined.stdout
    assert "ERROR:  55000: managed publication adoption was declined: nothing was adopted" \
        in declined.stderr, declined.stderr
    assert "The publication stays unsent; the next dispatch judges main again" in declined.stderr, declined.stderr
    assert pending() == untouched, pending()
    assert sql(db, f"SELECT owner_generation FROM {HDR} WHERE operation_id = '{third}'") == "3"
    assert len(reads) - before_decline == 1, reads[before_decline:]

    before_adopt = (len(posts), len(reads))
    recency = "SELECT count(*) FROM lakehouse.publication_verified_recency"
    recency_before = sql(db, recency)
    # The decline left the claim at its third generation.
    receipt = json.loads(sql(db, dispatch(third, 3)))
    assert receipt == {"status": "adopted", "snapshot_id": str(snapshot), "members": 1}, receipt
    # The adopted member is published at the carrier; the other is still
    # staged. The claim is gone, and no attempt was written: the carrier also
    # holds rows this restore undid, so it is never certified.
    assert sql(db, f"SELECT published::text || ':' || coalesce(published_snapshot_id::text, '-') FROM {SEG} "
                   f"WHERE seg_id = {first}") == f"true:{snapshot}"
    assert sql(db, f"SELECT published::text || ':' || coalesce(published_snapshot_id::text, '-') "
                   f"FROM {SEG} WHERE seg_id = {late}") == "false:-"
    assert sql(db, f"SELECT count(*) FROM {HDR} WHERE operation_id = '{third}'") == "0"
    assert sql(db, f"SELECT count(*) FROM {MEM} WHERE operation_id = '{third}'") == "0"
    assert sql(db, f"SELECT count(*) FROM {ATTEMPTS} WHERE operation_id = '{third}'") == "0"
    # The adoption certifies nothing: the recency table is exactly as the
    # earlier carried verification left it.
    assert sql(db, recency) == recency_before
    # One metadata load to judge, and no catalog write.
    assert len(posts) == before_adopt[0], posts
    assert len(reads) - before_adopt[1] == 1, reads[before_adopt[1]:]

    # The remainder is unclaimed, so discovery offers it and a new claim
    # sends it. Its walk passes the carrier over: it holds none of it.
    assert sql(db, "SELECT eligible::text FROM lakehouse.discover_managed_publication_segments"
                   f"(NULL, 1024) WHERE segment_id = {late}") == "true"
    fourth = admission.identifier()
    sql(db, admission.managed_claim(fourth, late))
    admission.acquire(db, fourth)
    sent = json.loads(sql(db, dispatch(fourth, 1)))
    assert sent["status"] == "acknowledged", sent
    child = int(sent["snapshot_id"])
    owner = int(sql(db, f"SELECT owner_generation FROM {HDR} WHERE operation_id = '{fourth}'"))
    verified = json.loads(sql(db, f"SET ROLE {lookup}; SELECT {restart.NATIVE_LOOKUP}('{fourth}', {owner})"))
    assert verified == {"status": "verified", "owner_generation": str(owner + 1),
                        "snapshot_id": str(child), "members": 1}, verified
    assert sql(db, f"SELECT published_snapshot_id FROM {SEG} WHERE seg_id = {late}") == str(child)
    sends = [bearer for _, bearer in reads[loaded:] if bearer == "Bearer fixture-send"]
    lookups = [bearer for _, bearer in reads[loaded:] if bearer == "Bearer fixture-lookup"]
    # Per carried claim: one metadata load to prepare only, one to dispatch,
    # one lookup. One load for each refused send and for the prepare-only
    # diagnostic, none for the held one and none for the expired-grant probes,
    # one for the refusal's decline, one each for the diagnostic and the
    # dispatch that found the extension short of 0.4, one for the diagnostic's
    # report at 0.4 and none for the dispatch refused as held after the
    # update, one for the adoption's decline, one for the adoption, and one
    # for the remainder's send, which loads once and posts once.
    assert (len(sends), len(lookups), len(reads) - loaded) == (14, 3, 17), (
        len(sends), len(lookups), len(reads) - loaded)
    assert len(posts) == shipped + 1, posts
    # Each row is in the table once: the adopted member came from the carrier
    # the ledger confirmed, and only the remainder was appended beside it.
    table = table_of(db)
    head = restart.trino(f"SELECT id FROM {table} ORDER BY id")
    assert head == "10\n20\n20\n30", head
    assert restart.trino(f"SELECT id FROM {table} FOR VERSION AS OF {snapshot} ORDER BY id") == "10\n20\n20"
    assert restart.trino(f"SELECT id FROM {table} FOR VERSION AS OF {child} ORDER BY id") == head
    print(json.dumps({"case": "lost_tail", "catalog_posts": len(posts), "catalog_gets_send": len(sends),
                      "catalog_gets_lookup": len(lookups), "carried_receipts": 2, "prepare_only_carried": 2,
                      "refusal_names_snapshot": True, "refusal_held": True,
                      "standalone_authorization_refused": True, "outsider_locks_nothing": True,
                      "expired_grant_records_nothing": True, "decline_names_race": True,
                      "carrier_stamped": True, "extension_short_not_adopted": True,
                      "extension_short_holds": True, "diagnostic_reports_adoption": True,
                      "expired_grant_adopts_nothing": True, "adoption_decline_reported": True,
                      "cut_adopted_members": 1, "remainder_sent_once": True,
                      "sample_count": 1}, sort_keys=True), flush=True)


def table_of(db):
    return f"iceberg.{db}.events"


def exercise(db, directory, role, lookup, *, lose_authorization, temporary):
    table = f"iceberg.{db}.events"
    restart.trino(f"CREATE TABLE {table} (id bigint) WITH (format_version=2)")
    restart.trino(f"INSERT INTO {table} VALUES (10)")
    route, _, metadata = restart.enrolled_metadata(db)
    prefix = route.split("/namespaces/", 1)[0].removeprefix("/catalog/v1").lstrip("/")
    parent = metadata["current-snapshot-id"]
    remote = metadata["table-uuid"]
    root = metadata["location"].rstrip("/")
    op, authority, binding, incarnation = (admission.identifier() for _ in range(4))
    checkpoint = sql(db, "SELECT pg_current_wal_insert_lsn()")
    original_request = restart.catalog_request

    def read_retained():
        return restart.retained_intent(db, op, first, checkpoint)

    def audited(method, path, body=b"", headers=None):
        if method == "POST":
            # The audit pins the exact retained bytes of the operation this
            # case lost the reply for. A later operation's send (the remainder
            # a cut carrier left) passes through unaudited.
            document = json.loads(body)
            stamped = document["updates"][0]["snapshot"]["summary"].get("pgdatalake.operation-id")
            if stamped == str(op):
                observed = read_retained()
                assert observed["expected_parent"] == parent
                assert observed["binding"] == binding
                assert bytes.fromhex(observed["body"]) == body
        return original_request(method, path, body, headers)

    restart.catalog_request = audited
    store = scoped_session_store(root) if temporary else nullcontext(("http://127.0.0.1:9000", []))
    try:
        with cut.dropped_catalog_reply(route, allowed_posts=2) as (endpoint, posts, reads), store as (object_endpoint, objects):
            target = prepare.approved_target(db, endpoint, prefix, authority, remote, root, binding, incarnation)
            target["object_endpoint"] = object_endpoint
            send_server = "session_send" if temporary else "prepare_credentials"
            sql(db, f"""
                CREATE SERVER source_catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                  (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{object_endpoint}');
                CREATE TABLE events (id bigint) USING lakehouse WITH (write_mode='staged');
                SELECT lakehouse.enroll_managed_capture('events'::regclass, '{db}.events',
                    'source_catalog', '{incarnation}', '{binding}', 1, '{authority}', '{remote}', '{root}', 0, 0);
                SELECT lakehouse.grant_publication_send('{binding}', '{prefix}', 'us-east-1');
                INSERT INTO {prepare.GRANTS}
                SELECT '{binding}', umuser, umid, clock_timestamp() + interval '5 minutes',
                    '{json.dumps(target)}'::jsonb
                FROM pg_user_mappings WHERE usename='{role}' AND srvname='{send_server}';
            """)
            first = admission.capture(db, "events", 20, 20)
            sql(db, admission.managed_claim(op, first))
            admission.acquire(db, op)
            generation = 1
            call = f"SET ROLE {role}; SELECT {DISPATCH}('{op}', {generation})"
            sql(db, call, error="42501")
            assert not posts and not reads
            sql(db, f"GRANT EXECUTE ON FUNCTION {DISPATCH}(uuid,bigint) TO {role}")

            if temporary:
                sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send OPTIONS (SET purpose 'lookup')")
                sql(db, call, error="42501")
                assert not reads and not posts and not objects
                sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send OPTIONS (SET purpose 'send')")
                sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send OPTIONS (DROP s3_session_token)")
                sql(db, call, error="55000")
                assert len(reads) == 1 and not posts and not (
                    sql(db, f"SELECT * FROM {ATTEMPTS} WHERE operation_id='{op}'"))
                assert objects == [("GET", "lakehouse-test", 403)]
                sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send "
                        f"OPTIONS (ADD s3_session_token '{SEND_SESSION}')")

                def rotate_session_after_preparation(_launch):
                    sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send "
                            f"OPTIONS (SET s3_session_token '{SEND_SESSION}-next')")

                pause_provider(db, call, op, audited, rotate_session_after_preparation, "40001")
                assert len(reads) == 2 and not posts
                assert objects[1:] == [
                    ("GET", "lakehouse-test", 206),
                    ("PUT", "lakehouse-test", 200),
                    ("PUT", "lakehouse-test", 200),
                    ("PUT", "lakehouse-test", 200),
                ]
                sql(db, f"ALTER USER MAPPING FOR {role} SERVER session_send "
                        f"OPTIONS (SET s3_session_token '{SEND_SESSION}')")

            if lose_authorization:
                def cancel_before_authorization(launch):
                    cancel(db, "native_send_fault")
                    launch.result(timeout=10)

                pause_provider(db, call, op, audited, cancel_before_authorization, "57014")
                assert not posts and len(reads) == 1

                def expire_after_preparation(_launch):
                    sql(db, f"UPDATE {prepare.GRANTS} SET expires_at=clock_timestamp() - interval '1 second'")

                pause_provider(db, call, op, audited, expire_after_preparation, "42501")
                assert not posts and len(reads) == 2
                sql(db, f"UPDATE {prepare.GRANTS} SET expires_at=clock_timestamp() + interval '5 minutes'")

                def advance_after_preparation(_launch):
                    assert sql(db, f"SELECT lakehouse.advance_publication_generation('{op}', 1)") == "2"

                pause_provider(db, call, op, audited, advance_after_preparation, "40001")
                assert not posts and len(reads) == 3
                generation = 2
                call = f"SET ROLE {role}; SELECT {DISPATCH}('{op}', {generation})"

            late = admission.capture(db, "events", 30)
            if lose_authorization:
                retained = lost_authorization(db, role, call, read_retained)
                assert not posts
            else:
                receipt = json.loads(sql(db, call))
                retained = read_retained()
                assert receipt == {"status": "dispatch_unknown", "lookup_only": True,
                                   "snapshot_id": str(retained["proposed"]), "intent_xid": retained["intent_xid"]}
                assert [status for status, _ in posts] == [200], posts

            if temporary:
                sql(db, f"""
                    INSERT INTO lakehouse.publication_lookup_grants
                    SELECT '{binding}', umuser, umid, clock_timestamp() + interval '5 minutes'
                    FROM pg_user_mappings WHERE usename='{lookup}' AND srvname='session_lookup';
                """)
            else:
                restart.approve_native_lookup(db, lookup, binding)
            recovery_start = time.monotonic()
            subprocess.run([os.getenv("PG_CTL", "pg_ctl"), "restart", "-D", str(directory),
                            "-m", "immediate", "-w", "-l", str(directory.parent / "server.log")],
                           check=True, timeout=30, capture_output=True)
            assert read_retained() == retained
            recovery_ms = 1000 * (time.monotonic() - recovery_start)
            assert retained["owner_generation"] == generation
            before = len(reads)
            sql(db, call, error="55000")
            # Retire Send approval independently. Only the scoped Lookup
            # credential may now reconcile the original durable intent.
            sql(db, f"DELETE FROM {prepare.GRANTS} WHERE binding_id='{binding}'")
            sql(db, call, error="42501")
            assert len(reads) == before
            if temporary:
                sql(db, f"ALTER USER MAPPING FOR {lookup} SERVER session_lookup OPTIONS (SET purpose 'send')")
                look = f"SET ROLE {lookup}; SELECT {restart.NATIVE_LOOKUP}('{op}', {generation})"
                before_lookup = (len(reads), len(objects))
                sql(db, look, error="42501")
                assert (len(reads), len(objects)) == before_lookup
                sql(db, f"ALTER USER MAPPING FOR {lookup} SERVER session_lookup OPTIONS (SET purpose 'lookup')")
            lookup_start = time.monotonic()
            verified = json.loads(sql(db, f"SET ROLE {lookup}; SELECT {restart.NATIVE_LOOKUP}('{op}', {generation})"))
            lookup_ms = 1000 * (time.monotonic() - lookup_start)
            snapshot = str(retained["proposed"])
            assert sql(db, f"SELECT seg_id FROM {MEM} WHERE operation_id='{op}'") == str(first)
            assert sql(db, f"SELECT published,convert_from(payload,'UTF8') FROM {SEG} WHERE seg_id={late}") == "f|[[30]]"
            if lose_authorization:
                assert verified == {"status": "unresolved", "owner_generation": str(generation + 1)}, verified
                assert sql(db, f"SELECT published FROM {SEG} WHERE seg_id={first}") == "f"
                assert restart.trino(f"SELECT id FROM {table} ORDER BY id") == "10"
                assert len(posts) == 0
            else:
                assert verified == {"status": "verified", "owner_generation": str(generation + 1), "snapshot_id": snapshot,
                                    "members": 1}, verified
                assert sql(db, f"SELECT published FROM {SEG} WHERE seg_id={first}") == "t"
                assert restart.trino(f"SELECT id FROM {table} FOR VERSION AS OF {snapshot} ORDER BY id") == "10\n20\n20"
                assert len(posts) == 1
            assert restart.trino(f"SELECT id FROM {table} FOR VERSION AS OF {parent} ORDER BY id") == "10"
            assert reads[-1] == (route, "Bearer fixture-lookup")
            if temporary:
                assert objects[0] == ("GET", "lakehouse-test", 403)
                assert objects[5:] == [
                    ("GET", "lakehouse-test", 206),
                    ("PUT", "lakehouse-test", 200),
                    ("PUT", "lakehouse-test", 200),
                    ("PUT", "lakehouse-test", 200),
                    ("GET", "lakehouse-reader", 206),
                ]
            evidence = {key: value for key, value in retained.items() if key != "body"}
            print(json.dumps({"case": "lost_authorization" if lose_authorization else "lost_catalog_reply",
                              "catalog_posts": len(posts), "catalog_gets": len(reads), "parent": str(parent),
                              "proposed": snapshot, "retained": evidence, "later_pending": late,
                              "sample_count": 1, "recovery_ms": round(recovery_ms, 3),
                              "lookup_ms": round(lookup_ms, 3), "lookup_result": verified,
                              "credential_profile": "temporary_session" if temporary else "static",
                              "storage_calls": objects},
                             sort_keys=True), flush=True)
            if not lose_authorization:
                lost_tail(db, role, lookup, op, first, late, binding, generation + 1, int(snapshot),
                          parent, posts, reads, send_server, target)
    finally:
        restart.catalog_request = original_request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restart-fixture", required=True, type=Path)
    parser.add_argument("--temporary-only", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("fixture requires assertions")
    directory = args.restart_fixture.resolve()
    admin = os.getenv("PGDATABASE", "postgres")
    assert Path(sql(admin, "SHOW data_directory")).resolve() == directory
    assert sql(admin, "SHOW fsync") == "on" and sql(admin, "SHOW listen_addresses") == ""
    cases = [(False, True)] if args.temporary_only else [
        (True, False), (False, False), (False, True)
    ]
    for lose_authorization, temporary in cases:
        db = "native_dispatch_" + admission.identifier()[:8]
        role, lookup = f"{db}_send", f"{db}_lookup"
        sql(admin, f"CREATE DATABASE {db}")
        try:
            # At 0.3: the lost-tail scenario updates the extension to 0.4 where
            # a cut carrier is adopted, as a deployment does.
            sql(db, "CREATE EXTENSION lakehouse VERSION '0.3'; CREATE EXTENSION pg_walinspect;")
            install(db, role, lookup)
            if temporary:
                install_session_mappings(db, role, lookup)
            restart.trino(f"CREATE SCHEMA iceberg.{db}")
            try:
                with retain_dispatch_wal(db):
                    exercise(db, directory, role, lookup, lose_authorization=lose_authorization, temporary=temporary)
            finally:
                restart.trino(f"DROP TABLE IF EXISTS iceberg.{db}.events; DROP SCHEMA iceberg.{db}")
        finally:
            sql(admin, f"DROP DATABASE {db} WITH (FORCE); DROP ROLE IF EXISTS {role}, {role}_other, {lookup}")


if __name__ == "__main__":
    main()
