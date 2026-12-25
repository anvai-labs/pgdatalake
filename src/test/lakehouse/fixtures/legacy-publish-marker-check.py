"""Legacy publish protocol (spec 15 §4.3.1, #150): no segment is committed twice.

Drives `lakehouse.publish_staged` through a gateway in front of Lakekeeper
and checks the catalog, the ledger and the rows read back through the managed
table after each recovery:

  A. UNKNOWN OUTCOME      the catalog accepts the commit, the reply is lost
                          (client sees 40003, ledger stays unpublished); the
                          next publish reconciles by marker and commits nothing.
  B. SET GREW             after A, a new segment arrives; the next publish
                          flips the old segment to its carrier and commits ONLY
                          the new one, under its own marker.
  C. NO-CONFLICT WINDOW   attempt 1's commit POST is held (not forwarded), the
                          client is told 504; attempt 2's reconcile lookup sees
                          the old head, THEN the held POST lands, THEN attempt
                          2's commit-time load sees attempt 1's snapshot as the
                          head — the base check finds the marker and nothing is
                          committed twice. (The interleaving the design review
                          found: no Conflict ever fires.)
  D. TWO LEDGERS           two databases of one cluster attach different local
                          tables to the SAME remote table. Segment ids are
                          ledger-local (both identity sequences start at 1),
                          so B's segment 1 collides with A's. B's publish
                          must NOT reconcile against A's carrier (that
                          would flip B's segment as published without ever
                          emitting its rows): each ledger emits its own
                          snapshot, stamped with its own ledger id (the UUID
                          stored once per database in
                          lakehouse.ledger_identity_seq, read through
                          lakehouse.ledger_identity()); rotating it makes the
                          next publish a new ledger. E. DUMP/RESTORE a pg_dump
                          of the identity sequence, restored into a fresh
                          database, re-sets the source's identity over the one
                          the install script minted (a configuration sequence
                          is dumped as setval). C2. the no-Conflict window with
                          a grown set -> Overlap -> restart, only the new
                          segment emitted. G. 3600 segments -> one snapshot
                          with one file, and the recoveries of A, B and K
                          against its compact note. H. a publish failing with its marker armed
                          (caught in a subtransaction) leaves no marker behind
                          for the transaction's own commit.
                          J. a table carrying a snapshot
                          stamped by the bound transport -> the legacy
                          publish is refused (0A000) before emitting. K. a
                          ledger rewound under its identity (archive restore,
                          a promotion losing the WAL tail): segment ids
                          issued again to other rows publish as new rows,
                          never reconciled to the lost stretch's carrier;
                          K4 the same against carriers stamped before
                          per-segment digests (judged by their whole list).
                          L. a segment committed while the publisher waits
                          for the table's lock is read with its rows. M. a
                          segment staged under synchronous_commit = off is
                          flushed to disk before the publisher sends it, so a
                          crash cannot lose rows the catalog already holds.
                          N. a set that needs more data files than a batch
                          takes (256, lowered here) goes out as several
                          snapshots, split between segments; the reply to the
                          second is lost, and the next publish reconciles both
                          by their notes.

Environment: PGHOST/PGPORT/PGUSER/PGDATABASE/PSQL for a postgres with the
lakehouse extension (created here); the docker fixture stack (Lakekeeper on
8181, SeaweedFS on 9000). Dependency-free (stdlib only).
"""
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CATALOG = ("127.0.0.1", 8181)


def rest(path):
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request("GET", path)
        reply = conn.getresponse()
        return reply.status, json.loads(reply.read() or b"null")
    finally:
        conn.close()


def move_main(route, snapshot_id):
    """What another client does that sets main to an older snapshot."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request("POST", route, json.dumps({"requirements": [], "updates": [
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch",
             "snapshot-id": snapshot_id}]}), {"Content-Type": "application/json"})
        reply = conn.getresponse()
        assert reply.status == 200, (reply.status, reply.read())
        reply.read()
    finally:
        conn.close()


def publish_table_receipt(target, db=None):
    """publish_table's composite prints in record notation `(count,snapshot,state)`."""
    receipt = psql(f"SELECT lakehouse.publish_table('{target}'::regclass);",
                   db=db).stdout.strip()
    assert receipt.startswith("(") and receipt.endswith(")"), receipt
    return receipt[1:-1].split(",")


def publish_expecting_unknown(target):
    """Run publish_staged with ON_ERROR_STOP off and return its SQLSTATE."""
    sql = ("\\set ON_ERROR_STOP off\n"
           f"SELECT lakehouse.publish_staged('{target}');\n"
           "\\set state :SQLSTATE\n"
           "\\set ON_ERROR_STOP on\n"
           "SELECT :'state';\n")
    return subprocess.run(
        [os.getenv("PSQL", "psql"), "-X", "-qAt"],
        input=sql, text=True, capture_output=True, timeout=120, check=True, env=os.environ,
    ).stdout.strip().splitlines()[-1]


def psql(sql, check=True, db=None):
    """Run `sql` in PGDATABASE, or in database `db` (scenario D's second ledger)."""
    env = os.environ if db is None else dict(os.environ, PGDATABASE=db)
    return subprocess.run(
        [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"],
        input=sql, text=True, capture_output=True, timeout=120,
        check=check, env=env,
    )


class Gateway(BaseHTTPRequestHandler):
    """Forwards to Lakekeeper; rewrites, holds or refuses a commit POST per the
    scenario. `state` is a dict shared with the test thread."""
    state = {}

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.forward(b"")

    def do_POST(self):
        self.forward(self.rfile.read(int(self.headers["Content-Length"])))

    def _reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _upstream(self, method, payload, headers):
        upstream = http.client.HTTPConnection(*CATALOG, timeout=20)
        try:
            upstream.request(method, self.path, payload, headers)
            reply = upstream.getresponse()
            return reply.status, reply.read()
        finally:
            upstream.close()

    def forward(self, payload):
        if not self.path.startswith("/catalog/v1/"):
            self.send_error(404)
            return
        headers = {k: self.headers[k] for k in ("Authorization", "Content-Type")
                   if k in self.headers}
        st = self.state
        is_table_get = self.command == "GET" and st["table_path"] in self.path
        if (self.command == "POST" and self.path.endswith(st["table_path"])
                and st["scenario"] == "strip_digests"):
            # a carrier as this protocol stamped it before per-segment
            # digests existed: the same commit without the key
            body = json.loads(payload)
            for update in body.get("updates", []):
                if update.get("action") == "add-snapshot":
                    summary = update["snapshot"].get("summary", {})
                    if summary.pop("pgdatalake.segment-digests", None) is not None:
                        st["stripped"] += 1
            payload = json.dumps(body).encode()
        if self.command == "POST" and self.path.endswith(st["table_path"]):
            st["posts"] += 1
            if st["scenario"] == "flush_at_send":
                # what the server had flushed when the commit reached the
                # catalog: the publisher is blocked on this reply
                st["flushed_at_send"].append(
                    psql("SELECT pg_current_wal_flush_lsn();").stdout.strip())
            if st["posts"] == {"lose_first": 1, "lose_second": 2}.get(st["scenario"]):
                status, body = self._upstream(self.command, payload, headers)
                st["landed"].append(status)
                if 200 <= status < 300:
                    status, body = 504, b""     # landed; the client never learns
                self._reply(status, body)
                return
            if st["posts"] == 2 and st["scenario"] == "back_before_second":
                move_main(self.path, st["back_to"])
                self._reply(409, b'{"error": {"type": "CommitFailedException", "message": "main moved", "code": 409}}')
                return
            if st["posts"] == 2 and st["scenario"] == "refuse_second":
                self._reply(400, b"{}")
                return
            if st["posts"] == 2 and st["scenario"] == "land_before_second":
                # attempt 1 lands under the first commit of attempt 2, which
                # is told of the conflict and builds on it
                st["landed"].append(self._upstream("POST", st["held"][1], st["held"][2])[0])
                self._reply(409, b'{"error": {"type": "CommitFailedException", "message": "main moved", "code": 409}}')
                return
            if st["posts"] == 1 and st["scenario"] in ("hold_first", "land_before_second"):
                st["held"] = (self.path, payload, dict(headers))
                self._reply(504, b"")           # client aborts; POST not forwarded
                return
        if (is_table_get and st["scenario"] == "hold_first" and st["held"]
                and not st["held_forwarded"]):
            st["table_gets_after_hold"] += 1
            if st["table_gets_after_hold"] >= 2:
                # attempt 2's reconcile lookup: answer with the OLD head, THEN
                # let attempt 1 land — before attempt 2's commit-time load
                status, body = self._upstream(self.command, payload, headers)
                path, held_payload, held_headers = st["held"]
                self._upstream("POST", held_payload, held_headers)
                st["held_forwarded"] = True
                self._reply(status, body)
                return
        if is_table_get and st["scenario"] == "land_before_third_load":
            st["table_gets"] += 1
            if st["table_gets"] == 3:
                st["land"]()
        status, body = self._upstream(self.command, payload, headers)
        if is_table_get and st["scenario"] == "rolled_back":
            st["table_gets"] += 1
            if st["table_gets"] >= st["roll_back_at"]:
                # as if another client had moved main back to its first snapshot
                table = json.loads(body)
                first = min(table["metadata"]["snapshots"], key=lambda s: s["sequence-number"])["snapshot-id"]
                table["metadata"]["current-snapshot-id"] = first
                table["metadata"]["refs"]["main"]["snapshot-id"] = first
                body = json.dumps(table).encode()
        self._reply(status, body)


def run_gateway(scenario, table_path):
    Gateway.state = {
        "scenario": scenario, "table_path": table_path, "posts": 0,
        "landed": [], "held": None, "held_forwarded": False,
        "table_gets_after_hold": 0, "stripped": 0, "flushed_at_send": [],
        "table_gets": 0, "roll_back_at": 0,
    }
    server = ThreadingHTTPServer(("127.0.0.1", 0), Gateway)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, Gateway.state


def setup(namespace, port, table, db=None, staged=True, extra=(), options=""):
    """FDW + server + one local table `{namespace}_t` attached to `table`."""
    with_clause = f" WITH (write_mode = 'staged'{options})" if staged else ""
    columns = "".join(f", {c} int" for c in extra)
    psql(f"""
CREATE EXTENSION IF NOT EXISTS lakehouse;
\\i '{pathlib.Path(__file__).with_name("published-segments.sql")}'
CREATE FOREIGN DATA WRAPPER {namespace} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {namespace}_srv FOREIGN DATA WRAPPER {namespace} OPTIONS
    (endpoint 'http://127.0.0.1:{port}/catalog', warehouse 'smoke',
     s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER {namespace}_srv OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE TABLE {namespace}_t (id bigint, val text{columns}) USING lakehouse{with_clause};
SELECT lakehouse.attach_table('{namespace}_t'::regclass, '{table}', '{namespace}_srv');
""", db=db)


def stage(namespace, rows, db=None):
    values = ", ".join(f"({i}, '{v}')" for i, v in rows)
    psql(f"SET lakehouse.write_mode = 'staged'; INSERT INTO {namespace}_t VALUES {values};", db=db)


def ledger(namespace, db=None):
    """`seg_id:published:snapshot` by seg_id, the rows that a publish deleted
    from the ledger included."""
    out = psql(f"SELECT seg_id || ':' || published || ':' || coalesce(published_snapshot_id::text, '-') "
               f"FROM lh_test.segments WHERE relid = '{namespace}_t'::regclass "
               f"ORDER BY seg_id;", db=db).stdout.split()
    return out


def create_remote_table(prefix, ns, name="events", extra=()):
    """Namespace `ns` (created if absent) with table `name` (id bigint, val
    text, and the integer columns `extra`)."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    status, _body = rest(f"/catalog/v1/{prefix}/namespaces/{ns}")
    if status == 404:
        conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                     json.dumps({"namespace": [ns], "properties": {}}),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        status = reply.status
        reply.read()
        assert 200 <= status < 300, status
    schema = {"type": "struct", "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "val", "type": "string", "required": False},
        *({"id": 3 + i, "name": c, "type": "int", "required": False} for i, c in enumerate(extra))]}
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables",
                 json.dumps({"name": name, "schema": schema,
                             "properties": {"format-version": "2"},
                             "write": {"order": {"order-id": 0, "fields": []}}}),
                 {"Content-Type": "application/json"})
    reply = conn.getresponse()
    status = reply.status
    reply.read()
    conn.close()
    assert 200 <= status < 300, status


def drop_remote_table(prefix, ns, name="events"):
    """Exact names only: the table, then the namespace, of one scenario."""
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/{name}?purge=true")
    conn.getresponse().read()
    conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}")
    conn.getresponse().read()
    conn.close()


def drop_local(ns):
    """Exact names only: one scenario's local table, ledger rows and FDW."""
    psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass;"
         f"DROP TABLE {ns}_t CASCADE; DROP FOREIGN DATA WRAPPER {ns} CASCADE;", check=False)


def remote_table(prefix, namespace, table):
    status, body = rest(f"/catalog/v1/{prefix}/namespaces/{namespace}/tables/{table}")
    assert status == 200, (status, body)
    return body


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    results = []

    # ------------------------------------------------------------ A + B
    ns = "lpm_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    table_path = f"/namespaces/{ns}/tables/events"
    status, body = rest(f"/catalog/v1/{prefix}/namespaces/{ns}")
    if status == 404:
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                     json.dumps({"namespace": [ns], "properties": {}}),
                     {"Content-Type": "application/json"})
        assert 200 <= conn.getresponse().status < 300
        conn.close()
    schema = {"type": "struct", "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "val", "type": "string", "required": False}]}
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables",
                 json.dumps({"name": "events", "schema": schema,
                            "properties": {"format-version": "2"},
                            "write": {"order": {"order-id": 0, "fields": []}}}),
                 {"Content-Type": "application/json"})
    assert 200 <= conn.getresponse().status < 300
    conn.close()

    gateway, state = run_gateway("lose_first", table_path)
    try:
        setup(ns, gateway.server_port, table)
        stage(ns, [(1, "one"), (2, "two")])
        before = ledger(ns)
        # A: the commit lands, the reply is lost -> 40003, ledger untouched
        assert publish_expecting_unknown(f"{ns}_t") == "40003"
        assert state["posts"] == 1 and state["landed"] and 200 <= state["landed"][0] < 300, state
        assert ledger(ns) == before, "an unknown outcome must leave the ledger untouched"
        md = remote_table(prefix, ns, "events")["metadata"]
        assert len(md["snapshots"]) == 1, "exactly one snapshot after the lost reply"
        carrier = md["snapshots"][0]
        assert carrier["summary"]["pgdatalake.segment-ids"] == before[0].split(":")[0]
        snap_a = carrier["snapshot-id"]
        def change_codec(codec):
            conn = http.client.HTTPConnection(*CATALOG, timeout=20)
            conn.request("POST", f"/catalog/v1/{prefix}{table_path}",
                         json.dumps({"requirements": [], "updates": [
                             {"action": "set-properties", "updates": {
                                 "write.parquet.compression-codec": codec}}]}),
                         {"Content-Type": "application/json"})
            assert 200 <= conn.getresponse().status < 300
            conn.close()

        # A metadata-only change can prevent encoding, never reconciliation.
        change_codec("gzip")
        # the next publish reconciles by marker: flips, commits nothing
        published, snap, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, snap, outcome) == ("1", str(snap_a), "published"), (published, snap, outcome)
        assert state["posts"] == 1, "the reconciling publish must NOT commit"
        assert ledger(ns) == [f"{before[0].split(':')[0]}:true:{snap_a}"], ledger(ns)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2", rows
        results.append("A: lost reply -> 40003, next publish reconciled by marker, no second commit")

        change_codec("zstd")
        # B: a new segment arrives; only it is committed
        stage(ns, [(3, "three")])
        published, snap_b, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("1", "published") and snap_b != str(snap_a), (published, snap_b, outcome)
        assert state["posts"] == 2, "exactly one new commit for the new segment"
        seg3 = [l for l in ledger(ns) if l.split(":")[1] == "true" and l.split(":")[2] == snap_b]
        assert len(seg3) == 1, ledger(ns)
        md = remote_table(prefix, ns, "events")["metadata"]
        snaps = {s["snapshot-id"]: s for s in md["snapshots"]}
        assert len(snaps) == 2
        snap_b_id = int(snap_b)
        assert snaps[snap_b_id]["parent-snapshot-id"] == snap_a
        assert snaps[snap_b_id]["summary"]["pgdatalake.segment-ids"] == seg3[0].split(":")[0]
        assert snaps[snap_b_id]["summary"]["pgdatalake.operation-id"] != \
            snaps[snap_a]["summary"]["pgdatalake.operation-id"]
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2,3", rows
        results.append("B: set grew -> old segment flipped to its carrier, only the new one committed")
    finally:
        gateway.shutdown()
        psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass;"
             f"DROP TABLE {ns}_t CASCADE; DROP FOREIGN DATA WRAPPER {ns} CASCADE;", check=False)
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true")
        conn.getresponse().read()
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}")
        conn.getresponse().read()
        conn.close()

    # ------------------------------------------------------------ C
    ns = "lpmw_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    table_path = f"/namespaces/{ns}/tables/events"
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                 json.dumps({"namespace": [ns], "properties": {}}),
                 {"Content-Type": "application/json"})
    conn.getresponse().read()
    conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables",
                 json.dumps({"name": "events", "schema": schema,
                            "properties": {"format-version": "2"},
                            "write": {"order": {"order-id": 0, "fields": []}}}),
                 {"Content-Type": "application/json"})
    assert 200 <= conn.getresponse().status < 300
    conn.close()
    gateway, state = run_gateway("hold_first", table_path)
    try:
        setup(ns, gateway.server_port, table)
        stage(ns, [(1, "one"), (2, "two")])
        seg = ledger(ns)[0].split(":")[0]
        # attempt 1: POST held, client told 504 -> 40003
        assert publish_expecting_unknown(f"{ns}_t") == "40003"
        assert state["posts"] == 1 and state["held"] is not None, state
        # attempt 2: lookup sees the old head, THEN attempt 1 lands, THEN the
        # commit-time load sees it -> AlreadyCommitted, nothing committed
        published, snap_c, outcome = publish_table_receipt(f"{ns}_t")
        assert published == "1", (published, snap_c, outcome)
        assert state["posts"] == 1, "attempt 2 must not commit: its base carries the marker"
        assert state["held_forwarded"], "the held POST must have landed inside attempt 2's window"
        md = remote_table(prefix, ns, "events")["metadata"]
        assert len(md["snapshots"]) == 1, "exactly one snapshot: attempt 2 committed nothing"
        assert md["snapshots"][0]["snapshot-id"] == int(snap_c)
        assert md["snapshots"][0]["summary"]["pgdatalake.segment-ids"] == seg
        assert ledger(ns) == [f"{seg}:true:{snap_c}"], ledger(ns)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2", rows
        results.append("C: no-Conflict window -> held attempt landed mid-attempt, base check found it, one snapshot")
    finally:
        gateway.shutdown()
        psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass;"
             f"DROP TABLE {ns}_t CASCADE; DROP FOREIGN DATA WRAPPER {ns} CASCADE;", check=False)
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true")
        conn.getresponse().read()
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}")
        conn.getresponse().read()
        conn.close()

    # ------------------------------------------------------------ D
    # two ledgers, one remote table, colliding segment ids (the review of
    # #196 found rule 1 treating ledger-local ids as globally unique)
    ns = "lpmd_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    db_a, db_b, db_c = f"{ns}_a", f"{ns}_b", f"{ns}_c"
    dump_dir = None
    psql(f"CREATE DATABASE {db_a}; CREATE DATABASE {db_b};")
    try:
        # each database's extension attaches its own local table to the
        # SAME remote table: two ledgers, one catalog history
        for db in (db_a, db_b):
            setup(ns, CATALOG[1], table, db=db)
        stage(ns, [(1, "one"), (2, "two")], db=db_a)
        stage(ns, [(10, "ten"), (20, "twenty")], db=db_b)
        seg_a = ledger(ns, db_a)[0].split(":")[0]
        seg_b = ledger(ns, db_b)[0].split(":")[0]
        assert seg_a == seg_b == "1", (seg_a, seg_b)    # the collision is real
        published, snap_1, outcome = publish_table_receipt(f"{ns}_t", db=db_a)
        assert (published, outcome) == ("1", "published"), (published, snap_1, outcome)
        assert ledger(ns, db_a) == [f"1:true:{snap_1}"], ledger(ns, db_a)
        # B's publish must not reconcile B's segment 1 against A's carrier
        published, snap_2, outcome = publish_table_receipt(f"{ns}_t", db=db_b)
        assert (published, outcome) == ("1", "published") and snap_2 != snap_1, (published, snap_2, outcome)
        assert ledger(ns, db_b) == [f"1:true:{snap_2}"], "B's segment must flip to B's own snapshot"
        assert ledger(ns, db_a) == [f"1:true:{snap_1}"], "A's ledger is untouched"
        md = remote_table(prefix, ns, "events")["metadata"]
        snaps = {s["snapshot-id"]: s for s in md["snapshots"]}
        assert len(snaps) == 2, "one snapshot per ledger"
        s1, s2 = snaps[int(snap_1)], snaps[int(snap_2)]
        assert s2["parent-snapshot-id"] == int(snap_1)
        assert s1["summary"]["pgdatalake.segment-ids"] == "1"
        assert s2["summary"]["pgdatalake.segment-ids"] == "1"
        # the identity is a UUID stored once per database (extension 1.32):
        # a carrier carries exactly its ledger's stored row
        id_a = s1["summary"]["pgdatalake.ledger-id"]
        id_b = s2["summary"]["pgdatalake.ledger-id"]
        for db, carrier_id in ((db_a, id_a), (db_b, id_b)):
            stored = psql("SELECT lakehouse.ledger_identity()::text;", db=db).stdout.strip()
            assert stored == carrier_id, (db, stored, carrier_id)
        assert id_a.isdigit() and id_b.isdigit() and id_a != id_b, (id_a, id_b)
        # each ledger reads its own published base plus its own unpublished
        # delta (spec 15 §3.4): B's base is now S2, whose ancestry holds both
        # ledgers' rows — B's rows landed and A's survived; A's base stays S1
        # (A does not see B's rows until A publishes again)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;", db=db_b).stdout.strip()
        assert rows == "1,2,10,20", rows
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;", db=db_a).stdout.strip()
        assert rows == "1,2", rows
        # rotating the stored row makes the next publish a NEW ledger: its
        # carrier carries the new id, and the old carriers are no longer ours
        psql("SELECT lakehouse.ledger_identity_rotate();", db=db_a)
        stage(ns, [(30, "thirty")], db=db_a)
        published, snap_3, outcome = publish_table_receipt(f"{ns}_t", db=db_a)
        assert (published, outcome) == ("1", "published") and snap_3 not in (snap_1, snap_2), (published, snap_3, outcome)
        snaps = {s["snapshot-id"]: s for s in remote_table(prefix, ns, "events")["metadata"]["snapshots"]}
        id_a2 = snaps[int(snap_3)]["summary"]["pgdatalake.ledger-id"]
        assert id_a2.isdigit() and id_a2 not in (id_a, id_b), (id_a, id_b, id_a2)
        assert snaps[int(snap_3)]["parent-snapshot-id"] == int(snap_2)
        assert ledger(ns, db_a) == [f"1:true:{snap_1}", f"2:true:{snap_3}"], ledger(ns, db_a)
        results.append("D: two ledgers, colliding segment ids -> each emitted its own snapshot, no cross-ledger reconcile; a rotated identity publishes as a new ledger")

        # E: a dump/restore migration carries the identity. The sequence is
        # an extension configuration sequence, so pg_dump emits its setval
        # and the restore re-sets the ledger's own value over the fresh one
        # the install script minted
        dump_dir = tempfile.mkdtemp(prefix="lh-lpm-")
        dump_file = os.path.join(dump_dir, "identity.sql")
        subprocess.run([os.getenv("PG_DUMP", "pg_dump"), "-a", "-t", "lakehouse.ledger_identity_seq",
                        "-f", dump_file, db_a], check=True, capture_output=True, timeout=120,
                       env=dict(os.environ, PGDATABASE=db_a))
        with open(dump_file) as f:
            body = f.read()
        assert "setval" in body and id_a2 in body, body     # the dump carries A's identity
        psql(f"CREATE DATABASE {db_c} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C';")
        psql("CREATE EXTENSION lakehouse;", db=db_c)      # mints a fresh identity ...
        with open(dump_file) as f:
            psql(f.read(), db=db_c)
        restored = psql("SELECT lakehouse.ledger_identity()::text;", db=db_c).stdout.strip()
        assert restored == id_a2, (restored, id_a2)        # ... which the restore overrides
        results.append("E: pg_dump of the identity row restored into a fresh database -> the source's identity, nothing minted")
    finally:
        for db in (db_a, db_b, db_c):
            psql(f"DROP DATABASE IF EXISTS {db};", check=False)
        if dump_dir:
            shutil.rmtree(dump_dir, ignore_errors=True)
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true")
        conn.getresponse().read()
        conn.request("DELETE", f"/catalog/v1/{prefix}/namespaces/{ns}")
        conn.getresponse().read()
        conn.close()

    # ------------------------------------------------------------ C2
    # the no-Conflict window with a GROWN set: attempt 1 (segment 1) is held,
    # segment 2 arrives, attempt 2's lookup sees the old head, attempt 1 lands,
    # and attempt 2's commit-time base carries segment 1 under ANOTHER
    # operation -> Overlap -> restart -> rule 1 flips segment 1 to attempt
    # 1's snapshot and only segment 2 is emitted (rule 3's restart path)
    ns = "lpmx_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    table_path = f"/namespaces/{ns}/tables/events"
    create_remote_table(prefix, ns)
    gateway, state = run_gateway("hold_first", table_path)
    try:
        setup(ns, gateway.server_port, table)
        stage(ns, [(1, "one")])
        assert publish_expecting_unknown(f"{ns}_t") == "40003"
        assert state["posts"] == 1 and state["held"] is not None, state
        stage(ns, [(2, "two")])
        published, snap_c2, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("2", "published"), (published, snap_c2, outcome)
        assert state["posts"] == 2 and state["held_forwarded"], state
        snaps = {s["snapshot-id"]: s for s in remote_table(prefix, ns, "events")["metadata"]["snapshots"]}
        assert len(snaps) == 2, sorted(snaps)
        s2 = snaps[int(snap_c2)]
        s1 = snaps[s2["parent-snapshot-id"]]
        led = ledger(ns)
        assert [l.split(":")[2] for l in led] == [str(s1["snapshot-id"]), str(s2["snapshot-id"])], led
        assert s1["summary"]["pgdatalake.segment-ids"] == led[0].split(":")[0]
        assert s2["summary"]["pgdatalake.segment-ids"] == led[1].split(":")[0]
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2", rows
        results.append("C2: no-Conflict window with a grown set -> Overlap -> restart, old segment flipped, only the new one committed")
    finally:
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ G
    # Many small commits become one snapshot with one file: a batch takes as
    # many segments as its note has room for (segment_note.rs). Above 256
    # segments the note stores the ids as steps and one digest per 16.
    def commit_rows(namespace, first, last):
        """One transaction, and so one segment, per row."""
        psql("SET lakehouse.write_mode = 'staged'; SET synchronous_commit = off;\n"
             + "\n".join(f"INSERT INTO {namespace}_t VALUES ({i}, 'v{i}');" for i in range(first, last + 1)))

    def rows_seen(namespace):
        """Rows, and distinct rows: a segment sent twice makes them differ."""
        return psql(f"SELECT count(*) || '/' || count(DISTINCT id) FROM {namespace}_t;").stdout.strip()

    def snapshots_of(namespace):
        found = remote_table(prefix, namespace, "events")["metadata"].get("snapshots", [])
        return sorted(found, key=lambda s: s["sequence-number"])

    def lose_flips(namespace, base, where="true"):
        """The ledger as a crash after the catalog commit leaves it."""
        psql(f"UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
             f" WHERE relid = '{namespace}_t'::regclass AND {where};"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base}"
             f" WHERE relid = '{namespace}_t'::regclass;")

    ns = "lpmg_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns)
    try:
        setup(ns, CATALOG[1], f"{ns}.events")
        commit_rows(ns, 1, 3600)
        assert len(ledger(ns)) == 3600
        published, snap_g, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("3600", "published"), (published, snap_g, outcome)
        (only,) = snapshots_of(ns)
        assert str(only["snapshot-id"]) == snap_g and int(only["summary"]["added-data-files"]) == 1, only["summary"]
        assert "pgdatalake.segment-ids" not in only["summary"], sorted(only["summary"])
        note = sum(len(only["summary"][k]) for k in ("pgdatalake.segment-steps", "pgdatalake.segment-group-digests"))
        assert note < 8192, note
        assert {l.split(":", 1)[1] for l in ledger(ns)} == {f"true:{snap_g}"}
        assert rows_seen(ns) == "3600/3600", rows_seen(ns)
        # G2: every flip lost, and the set grown since: the note says what
        # landed, and only the new rows are sent
        lose_flips(ns, "NULL")
        commit_rows(ns, 3601, 3602)
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert "do not match" not in run.stderr, run.stderr
        snaps = snapshots_of(ns)
        assert [s["summary"]["added-records"] for s in snaps] == ["3600", "2"], [s["summary"] for s in snaps]
        assert rows_seen(ns) == "3602/3602", rows_seen(ns)
        # G3: a plain and a compact note in one table, the flips of both lost
        lose_flips(ns, "NULL")
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert "do not match" not in run.stderr and len(snapshots_of(ns)) == 2, run.stderr
        assert rows_seen(ns) == "3602/3602", rows_seen(ns)
        # G4: the catalog's tail lost with some segments of the last group:
        # segments 3585 to 3600 are the 225th group of 16. The seven kept of
        # it are sent again, the documented bound; every other group is ours
        ids = [l.split(":")[0] for l in ledger(ns)]
        base = snapshots_of(ns)[0]["snapshot-id"]
        psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass"
             f" AND seg_id > {ids[3590]};")
        lose_flips(ns, "NULL")
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert f"snapshot {base} of this database's ledger lists segments" in run.stderr, run.stderr
        assert snapshots_of(ns)[-1]["summary"]["added-records"] == "7", snapshots_of(ns)[-1]["summary"]
        assert rows_seen(ns) == "3609/3602", rows_seen(ns)
        results.append(f"G: 3600 commits -> one snapshot, one file, a note of {note} bytes; lost flips reconcile by it "
                       "(grown set, both kinds of note), and a group that lost a segment is sent again")
    finally:
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # G5: the unknown outcome of A for a large batch: the reply is lost, the
    # next publish finds the note and commits nothing
    ns = "lpmg_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns)
    gateway, state = run_gateway("lose_first", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, f"{ns}.events")
        commit_rows(ns, 1, 300)
        publish_expecting_unknown(f"{ns}_t")
        assert len(snapshots_of(ns)) == 1 and all(":false:" in l for l in ledger(ns))
        published, snap_g, outcome = publish_table_receipt(f"{ns}_t")
        assert published == "300" and state["posts"] == 1, (published, outcome, state["posts"])
        assert len(snapshots_of(ns)) == 1 and rows_seen(ns) == "300/300", rows_seen(ns)
        results.append("G5: a large batch whose reply is lost -> reconciled by its note, nothing committed twice")
    finally:
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ N
    # A snapshot's files fill before its note does: the batch ends after the
    # segment that brings it to 256 files, here to 6. A file closes at 32,768
    # column chunks, so 1,502 columns in row groups of one row make a file of 21
    # rows, and each segment here is two files: three segments, then two.
    ns = "lpmn_" + uuid.uuid4().hex[:10]
    wide = [f"c{i}" for i in range(1500)]
    create_remote_table(prefix, ns, extra=wide)
    gateway, state = run_gateway("lose_second", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, f"{ns}.events", extra=wide,
              options=", parquet_row_group_rows = 1, parquet_compression = 'uncompressed'")
        psql("SET lakehouse.write_mode = 'staged';\n" + "\n".join(
            f"INSERT INTO {ns}_t (id) SELECT generate_series({42 * i + 1}, {42 * i + 42});" for i in range(5)))
        psql(f"ALTER DATABASE {os.environ['PGDATABASE']} SET lakehouse.debug_publish_batch_files = 6;")
        ids = [l.split(":")[0] for l in ledger(ns)]
        assert len(ids) == 5, ids
        sqlstate = publish_expecting_unknown(f"{ns}_t")
        assert sqlstate == "40003" and state["posts"] == 2, (sqlstate, state["posts"])
        snaps = snapshots_of(ns)
        assert [(s["summary"]["pgdatalake.segment-ids"], s["summary"]["added-data-files"], s["summary"]["added-records"])
                for s in snaps] == [(",".join(ids[:3]), "6", "126"), (",".join(ids[3:]), "4", "84")], \
            [s["summary"] for s in snaps]
        assert all(":false:" in l for l in ledger(ns)), ledger(ns)
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert "do not match" not in run.stderr and state["posts"] == 2, (run.stderr, state["posts"])
        assert ledger(ns) == [f"{seg}:true:{snaps[i >= 3]['snapshot-id']}" for i, seg in enumerate(ids)], ledger(ns)
        rows = rows_seen(ns)
        assert rows == "210/210", rows
        results.append("N: five segments of two files, six files to a batch -> two snapshots split between segments; the second's reply lost, "
                       "both reconciled by their notes, nothing committed twice")
    finally:
        psql(f"ALTER DATABASE {os.environ['PGDATABASE']} RESET lakehouse.debug_publish_batch_files;")
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # N2: a split publish commits a snapshot and then finds the rest already
    # landed by an earlier attempt, in an older snapshot: the table reads the
    # newer. The rest is one batch, adopted as it is, or it would be cut in two,
    # which overlaps the older snapshot and restarts the publish. Segment ids
    # need not commit in order, so the first attempt can miss segment 1; here it
    # is marked published for that time.
    for how, spans in (("adopts", [(1, 42), (43, 43)]), ("restarts and finds", [(1, 42), (43, 84), (85, 85)])):
        ns = "lpmn_" + uuid.uuid4().hex[:10]
        create_remote_table(prefix, ns, extra=wide)
        gateway, state = run_gateway("land_before_second", f"/namespaces/{ns}/tables/events")
        try:
            setup(ns, gateway.server_port, f"{ns}.events", extra=wide,
                  options=", parquet_row_group_rows = 1, parquet_compression = 'uncompressed'")
            psql("SET lakehouse.write_mode = 'staged';\n" + "\n".join(
                f"INSERT INTO {ns}_t (id) SELECT generate_series({a}, {b});" for a, b in spans))
            first, *others = (l.split(":")[0] for l in ledger(ns))
            hidden = "UPDATE lh_test.segments SET published = {} WHERE seg_id = " + first + ";"
            psql(hidden.format("true"))
            assert publish_expecting_unknown(f"{ns}_t") == "40003"
            psql(hidden.format("false"))
            receipt = psql("SET lakehouse.debug_publish_batch_files = 1;"
                           f"SELECT snapshot_id FROM lakehouse.publish_table('{ns}_t'::regclass);").stdout.strip()
            snaps = snapshots_of(ns)
            assert state["landed"] == [200], state["landed"]
            assert [s["summary"]["pgdatalake.segment-ids"] for s in snaps] == [",".join(others), first], snaps
            older, newer = (s["snapshot-id"] for s in snaps)
            assert ledger(ns) == [f"{first}:true:{newer}"] + [f"{o}:true:{older}" for o in others], ledger(ns)
            base = psql("SELECT base_snapshot_id FROM lakehouse.managed_tables"
                        f" WHERE relid = '{ns}_t'::regclass;").stdout.strip()
            assert base == receipt == str(newer), (base, receipt, older, newer)
            results.append(f"N2: a split publish commits, then {how} an older snapshot -> the table reads the newer, and publish_table returns it")
        finally:
            gateway.shutdown()
            drop_local(ns)
            drop_remote_table(prefix, ns)

    # N4: the base never goes back. The table has a published base; the flip of
    # its first segment is lost, and an attempt for the second lands late.
    ns = "lpmn_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns)
    gateway, state = run_gateway("pass", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, f"{ns}.events")

        def base_of():
            return psql("SELECT base_snapshot_id FROM lakehouse.managed_tables"
                        f" WHERE relid = '{ns}_t'::regclass;").stdout.strip()

        def lose_first_flip():
            psql("UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
                 f" WHERE seg_id = {ledger(ns)[0].split(':')[0]};")

        stage(ns, [(1, "one")])
        first = publish_table_receipt(f"{ns}_t")[1]
        stage(ns, [(2, "two")])
        state.update(scenario="land_before_second", posts=0)
        assert publish_expecting_unknown(f"{ns}_t") == "40003"
        lose_first_flip()
        receipt = publish_table_receipt(f"{ns}_t")
        second = str(snapshots_of(ns)[-1]["snapshot-id"])
        assert state["landed"] == [200] and len(snapshots_of(ns)) == 2 and second != first, snapshots_of(ns)
        assert receipt == ["2", second, "published"] and base_of() == second, (receipt, base_of(), first, second)
        lose_first_flip()
        receipt = publish_table_receipt(f"{ns}_t")
        assert receipt == ["1", second, "published"] and base_of() == second, (receipt, base_of(), first, second)
        assert rows_seen(ns) == "2/2", rows_seen(ns)
        # main moves back to the first snapshot while the publish runs, and the
        # second is gone from it when the base is named, in the last read of the
        # table: nothing is published, whatever the base was
        first_id, second_id = (l.split(":")[0] for l in ledger(ns))
        for base, pending in (("NULL", [second_id]), (first, [second_id]), ("NULL", [first_id, second_id])):
            lost = ("UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
                    f" WHERE seg_id IN ({','.join(pending)});"
                    f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base} WHERE relid = '{ns}_t'::regclass;")
            receipt = [str(len(pending)), second, "published"]
            psql(lost)
            state.update(scenario="rolled_back", table_gets=0, roll_back_at=1000)
            assert publish_table_receipt(f"{ns}_t") == receipt
            psql(lost)
            before = ledger(ns)
            state.update(table_gets=0, roll_back_at=state["table_gets"])
            assert publish_expecting_unknown(f"{ns}_t") == "40001", (base, pending)
            assert ledger(ns) == before and base_of() == base.replace("NULL", ""), (ledger(ns), before, base_of())
            state.update(scenario="pass")
            assert publish_table_receipt(f"{ns}_t") == receipt and base_of() == second
            assert rows_seen(ns) == "2/2", rows_seen(ns)
        # a base that another client took off main (with row 2) stops no publish
        # whose own snapshot is on it
        move_main(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events", int(first))
        stage(ns, [(3, "three")])
        state.update(scenario="lose_first", posts=0)
        assert publish_expecting_unknown(f"{ns}_t") == "40003" and base_of() == second
        state.update(scenario="pass")
        third = str(snapshots_of(ns)[-1]["snapshot-id"])
        assert publish_table_receipt(f"{ns}_t") == ["1", third, "published"] and base_of() == third
        assert third != second and rows_seen(ns) == "2/2", (second, third, rows_seen(ns))
        results.append("N4: an old segment reconciled again, alone or beside a late landing -> the base stays at the newest; main moved back meanwhile -> an error, the segment stays pending; "
                       "a base off main -> a lost reply is found all the same")
    finally:
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # N5: main moved back while a split publish runs, which commits all of its
    # snapshots itself: seen by its last read of the table, with both snapshots
    # off main; then before the second commit, which lands on the older head.
    ns = "lpmn_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns, extra=wide)
    gateway, state = run_gateway("rolled_back", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, f"{ns}.events", extra=wide,
              options=", parquet_row_group_rows = 1, parquet_compression = 'uncompressed'")

        def split_publish(start):
            psql("SET lakehouse.write_mode = 'staged';\n" + "\n".join(
                f"INSERT INTO {ns}_t (id) SELECT generate_series({a}, {a + 41});" for a in (start, start + 42)))
            state.update(table_gets=0)
            return psql("\\set VERBOSITY sqlstate\nSET lakehouse.debug_publish_batch_files = 1;\n"
                        f"SELECT snapshot_id FROM lakehouse.publish_table('{ns}_t'::regclass);", check=False)

        state.update(roll_back_at=1000)
        done = split_publish(1)
        assert done.returncode == 0 and len(snapshots_of(ns)) == 2, (done.stderr, len(snapshots_of(ns)))
        state.update(roll_back_at=state["table_gets"])
        failed = split_publish(100)
        assert failed.returncode and "40001" in failed.stderr, failed.stderr
        assert [l.split(":")[1] for l in ledger(ns)] == ["true", "true", "false", "false"], ledger(ns)
        state.update(scenario="pass")
        assert publish_table_receipt(f"{ns}_t")[::2] == ["2", "published"] and len(snapshots_of(ns)) == 4
        rows = rows_seen(ns)
        assert rows == "168/168", rows
        state.update(scenario="back_before_second", posts=0, back_to=snapshots_of(ns)[-1]["snapshot-id"])
        failed = split_publish(200)
        assert failed.returncode and "40001" in failed.stderr, failed.stderr
        assert len(snapshots_of(ns)) == 6, len(snapshots_of(ns))
        assert [l.split(":")[1] for l in ledger(ns)] == ["true"] * 4 + ["false"] * 2, ledger(ns)
        state.update(scenario="pass")
        assert publish_table_receipt(f"{ns}_t")[::2] == ["2", "published"]
        rows = rows_seen(ns)
        assert rows == "252/252", rows
        results.append("N5: main moved back while a split publish runs -> an error, and the next publish finds what is on main and sends the rest")
    finally:
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # N3: a set whose note would be compact, cut by its files to batches whose
    # notes are plain: each gets one digest a segment.
    ns = "lpmn_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns, extra=wide)
    try:
        setup(ns, CATALOG[1], f"{ns}.events", extra=wide,
              options=", parquet_row_group_rows = 1, parquet_compression = 'uncompressed'")
        psql("SET lakehouse.write_mode = 'staged'; SET synchronous_commit = off;\n"
             + "\n".join(f"INSERT INTO {ns}_t (id) VALUES ({i});" for i in range(1, 281)))
        psql("SET lakehouse.debug_publish_batch_files = 8;"
             f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        notes = [s["summary"] for s in snapshots_of(ns)]
        assert [(n["added-records"], n["pgdatalake.segment-digests"].count(",") + 1) for n in notes] \
            == [("168", 168), ("112", 112)], notes
        results.append("N3: 280 segments cut by their files -> two plain notes with one digest a segment")
        # Twice as many files as end a batch are the most of a snapshot: a
        # segment of three does not fit where one ends a batch.
        psql(f"SET lakehouse.write_mode = 'staged'; INSERT INTO {ns}_t (id) SELECT generate_series(1001, 1063);")
        run = psql("SET lakehouse.debug_publish_batch_files = 1;"
                   f"SELECT lakehouse.publish_table('{ns}_t'::regclass);", check=False)
        assert run.returncode and "the snapshot needs more than 2 data files" in run.stderr, run.stderr
        assert len(snapshots_of(ns)) == 2 and ledger(ns)[-1].endswith(":false:-"), ledger(ns)[-1]
        psql("SET lakehouse.debug_publish_batch_files = 2;"
             f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert snapshots_of(ns)[-1]["summary"]["added-records"] == "63", snapshots_of(ns)[-1]["summary"]
        results.append("N3b: a segment that needs more files than a snapshot may have is refused, and stays pending")
    finally:
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ H
    # a publish that fails with its marker armed must leave no marker behind.
    # Caught in a subtransaction, a partial publication must leave the
    # transaction's own direct-mode commit isolated. Stamped with the
    # dead marker, that snapshot would make the next publish reconcile the
    # still-unpublished segment as published and never emit its rows (found
    # by the review of #196)
    ns = "lpml_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    gateway, state = run_gateway("refuse_second", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, table, staged=False)
        stage(ns, [(1, "one")])
        published, s_h1, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("1", "published"), (published, s_h1, outcome)
        seg1 = ledger(ns)[0].split(":")[0]
        stage(ns, [(2, "two")])
        stage(ns, [(3, "three")])
        led = ledger(ns)
        assert len(led) == 3 and led[1].endswith(":false:-"), led
        seg2 = led[1].split(":")[0]
        seg3 = led[2].split(":")[0]
        # one transaction: a direct-mode row, and a publish whose commit the
        # catalog refuses, so it fails with its marker armed; the failure caught
        run = psql(f"""BEGIN;
SET LOCAL lakehouse.write_mode = 'cow';
INSERT INTO {ns}_t VALUES (99, 'ninety-nine');
DO $do$ BEGIN PERFORM lakehouse.publish_table('{ns}_t'::regclass);
              EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'caught: %', SQLERRM; END $do$;
COMMIT;""")
        assert "caught: lakehouse: publisher commit failed" in run.stderr and state["posts"] == 3, (run.stderr, state["posts"])
        snaps = {s["snapshot-id"]: s for s in remote_table(prefix, ns, "events")["metadata"]["snapshots"]}
        assert len(snaps) == 2, sorted(snaps)          # the direct-mode row landed
        cow = snaps[max(snaps)]
        assert int(cow["summary"]["added-records"]) == 1, cow["summary"]
        assert "pgdatalake.segment-ids" not in cow["summary"], cow["summary"]
        assert ledger(ns) == [f"{seg1}:true:{s_h1}", f"{seg2}:false:-", f"{seg3}:false:-"], ledger(ns)
        # the segment still publishes, under its own marker
        published, s_h3, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("2", "published"), (published, s_h3, outcome)
        snaps = {s["snapshot-id"]: s for s in remote_table(prefix, ns, "events")["metadata"]["snapshots"]}
        assert len(snaps) == 3 and snaps[int(s_h3)]["summary"]["pgdatalake.segment-ids"] == f"{seg2},{seg3}", sorted(snaps)
        assert ledger(ns) == [f"{seg1}:true:{s_h1}", f"{seg2}:true:{s_h3}", f"{seg3}:true:{s_h3}"], ledger(ns)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2,3,99", rows
        results.append("H: a publish failing with its marker armed (caught in a subtransaction) -> the transaction's own commit carries no marker, the segment still publishes")
    finally:
        gateway.shutdown()
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ J
    # spec 15 §4.3.2 (#201): a table a certified transport writes to is not a
    # legacy target. One legacy publish lands (a legacy carrier is no
    # certified stamp); then a snapshot stamped the way the bound transport
    # stamps one (both digest keys, no ledger id, no new manifests) lands on
    # main -- and the next legacy publish is refused (0A000) before anything
    # is emitted, the ledger untouched. A legacy carrier beside certified ones
    # would stop every certified read of the table at the last certified pin.
    ns = "lpmj_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    try:
        setup(ns, CATALOG[1], table)
        stage(ns, [(1, "one")])
        published, snap_j1, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("1", "published"), (published, snap_j1, outcome)
        md = remote_table(prefix, ns, "events")["metadata"]
        head = md["snapshots"][0]
        assert head["snapshot-id"] == int(snap_j1)
        assert "pgdatalake.ledger-id" in head["summary"], head["summary"]
        certified = int(snap_j1) + 1000000
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events",
                     json.dumps({"requirements": [
                         {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": int(snap_j1)}],
                         "updates": [
                             {"action": "add-snapshot", "snapshot": {
                                 "snapshot-id": certified,
                                 "parent-snapshot-id": int(snap_j1),
                                 "timestamp-ms": head["timestamp-ms"] + 1000,
                                 "sequence-number": md["last-sequence-number"] + 1,
                                 "manifest-list": head["manifest-list"],
                                 "summary": {"operation": "append",
                                             "pgdatalake.operation-id": str(uuid.uuid4()),
                                             "pgdatalake.input-sha256": "ab" * 32}}},
                             {"action": "set-snapshot-ref", "ref-name": "main",
                              "snapshot-id": certified, "type": "branch"}]}),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        status, body = reply.status, reply.read()
        conn.close()
        assert 200 <= status < 300, (status, body)
        md = remote_table(prefix, ns, "events")["metadata"]
        assert md["refs"]["main"]["snapshot-id"] == certified, md.get("refs")
        stage(ns, [(2, "two")])
        led = ledger(ns)
        assert len(led) == 2 and led[1].endswith(":false:-"), led
        assert publish_expecting_unknown(f"{ns}_t") == "0A000"
        assert ledger(ns) == led, "a refused publish must leave the ledger untouched"
        snaps = remote_table(prefix, ns, "events")["metadata"]["snapshots"]
        assert sorted(s["snapshot-id"] for s in snaps) == sorted([int(snap_j1), certified]), snaps
        # read-your-writes: row 2 is still an unpublished staged row, visible
        # locally and nowhere else
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2", rows
        results.append("J: a certified publication target -> the legacy publish is refused (0A000) before emitting, ledger untouched")
    finally:
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ K
    # module 03, "A ledger rewound under its identity": an archive restore,
    # or a promotion that loses the tail of the WAL rewinds the segment
    # identity (a crash under asynchronous commit no longer can: M), while what the lost
    # stretch published stays in the catalog. The ledger then issues those
    # segment ids again, to other rows. Simulated here exactly as recovery
    # leaves it: the lost stretch's ledger rows and base pointer are gone and
    # the identity sequence is back where it stood before them. A segment is
    # ours by a carrier only when this ledger's row reproduces the carrier's
    # digest of that segment: K1 a reissued id whose carrier lists two
    # segments, K2 the carrier's whole list present again with other content.
    # Each publishes the new rows under a new carrier (rule 3 does not read
    # the stale carrier's reissued ids as an overlap); matching by id alone
    # flipped them published without ever sending them. K3: recovery keeps
    # one segment of a carrier and loses the other and the flip; the kept
    # segment reconciles to that carrier (its rows are there) and the id
    # reissued after it publishes as new rows.
    ns = "lpmk_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    try:
        setup(ns, CATALOG[1], table)
        seq = psql("SELECT pg_get_serial_sequence('lakehouse.lakehouse_delta_segments', 'seg_id');").stdout.strip()
        horizon = psql(f"SELECT last_value || ',' || is_called FROM {seq};").stdout.strip().split(",")
        base_before = psql(f"SELECT coalesce(base_snapshot_id::text, 'NULL') FROM lakehouse.managed_tables "
                           f"WHERE relid = '{ns}_t'::regclass;").stdout.strip()
        stage(ns, [(1, "one")])
        stage(ns, [(2, "two")])
        lost = [l.split(":")[0] for l in ledger(ns)]
        assert len(lost) == 2, lost
        published, snap_lost, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("2", "published"), (published, snap_lost, outcome)
        carrier = remote_table(prefix, ns, "events")["metadata"]["snapshots"][0]
        assert carrier["summary"]["pgdatalake.segment-ids"] == ",".join(lost), carrier["summary"]

        # recovery to a point before the stretch that published snap_lost
        psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass;"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base_before} "
             f"WHERE relid = '{ns}_t'::regclass;"
             f"SELECT setval('{seq}', {horizon[0]}, {horizon[1]});")

        def publish_with_warning():
            run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
            receipt = run.stdout.strip()
            assert receipt.startswith("(") and receipt.endswith(")"), receipt
            return receipt[1:-1].split(","), run.stderr

        # K1: the first reissued id; the stale carrier lists two segments
        stage(ns, [(3, "three")])
        led = ledger(ns)
        assert [l.split(":")[0] for l in led] == lost[:1], (led, lost)
        (published, snap_k1, outcome), err = publish_with_warning()
        assert (published, outcome) == ("1", "published"), (published, snap_k1, outcome, err)
        assert snap_k1 != snap_lost, "the reissued segment must be sent, not reconciled to the lost stretch's carrier"
        assert f"snapshot {snap_lost} of this database's ledger lists segments" in err, err
        md = remote_table(prefix, ns, "events")["metadata"]
        new = [s for s in md["snapshots"] if str(s["snapshot-id"]) == snap_k1]
        assert len(new) == 1 and new[0]["summary"]["pgdatalake.segment-ids"] == lost[0], new
        assert ledger(ns) == [f"{lost[0]}:true:{snap_k1}"], ledger(ns)

        # K2: the stale carrier's whole list is present again, other content
        stage(ns, [(4, "four")])
        assert [l.split(":")[0] for l in ledger(ns)] == lost, ledger(ns)
        (published, snap_k2, outcome), err = publish_with_warning()
        assert (published, outcome) == ("1", "published"), (published, snap_k2, outcome, err)
        assert snap_k2 not in (snap_lost, snap_k1), (snap_lost, snap_k1, snap_k2)
        assert f"snapshot {snap_lost} of this database's ledger lists segments" in err, err
        assert ledger(ns) == [f"{lost[0]}:true:{snap_k1}", f"{lost[1]}:true:{snap_k2}"], ledger(ns)
        assert len(remote_table(prefix, ns, "events")["metadata"]["snapshots"]) == 3

        # the lost stretch's published rows stay; every new row is there once
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2,3,4", rows
        # every carrier stamps one content digest per listed segment
        for snap in md["snapshots"]:
            summary = snap["summary"]
            digests = summary["pgdatalake.segment-digests"].split(",")
            assert len(digests) == len(summary["pgdatalake.segment-ids"].split(",")), summary
            assert all(len(d) == 16 for d in digests), summary
    finally:
        drop_local(ns)
        drop_remote_table(prefix, ns)

    ns = "lpmk_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    try:
        setup(ns, CATALOG[1], table)
        seq = psql("SELECT pg_get_serial_sequence('lakehouse.lakehouse_delta_segments', 'seg_id');").stdout.strip()
        base_before = psql(f"SELECT coalesce(base_snapshot_id::text, 'NULL') FROM lakehouse.managed_tables "
                           f"WHERE relid = '{ns}_t'::regclass;").stdout.strip()
        stage(ns, [(1, "one")])
        kept = ledger(ns)[0].split(":")[0]
        stage(ns, [(2, "two")])
        lost = ledger(ns)[1].split(":")[0]
        published, snap_both, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("2", "published"), (published, snap_both, outcome)

        # recovery to a point after the kept segment's insert, before the
        # lost one's insert and the flip
        psql(f"DELETE FROM lh_test.segments WHERE seg_id = {lost};"
             f"UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
             f" WHERE seg_id = {kept};"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base_before} "
             f"WHERE relid = '{ns}_t'::regclass;"
             f"SELECT setval('{seq}', {kept}, true);")
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert "do not match" not in run.stderr, run.stderr
        assert ledger(ns) == [f"{kept}:true:{snap_both}"], ledger(ns)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2", f"the kept segment must reconcile to its carrier, not publish twice: {rows}"

        stage(ns, [(3, "three")])
        assert [l.split(":")[0] for l in ledger(ns)] == [kept, lost], ledger(ns)
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        published, snap_k3, outcome = run.stdout.strip()[1:-1].split(",")
        assert (published, outcome) == ("1", "published"), run
        assert snap_k3 != snap_both
        assert f"snapshot {snap_both} of this database's ledger lists segments" in run.stderr, run.stderr
        assert ledger(ns) == [f"{kept}:true:{snap_both}", f"{lost}:true:{snap_k3}"], ledger(ns)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1,2,3", rows
        results.append("K: a ledger rewound under its identity -> reissued segment ids publish as new rows "
                       "(K1, K2); a segment recovery kept reconciles to its carrier beside one it lost (K3)")
    finally:
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ K4
    # Carriers stamped before pgdatalake.segment-digests existed (every
    # carrier in a catalog published by an earlier build) are judged by
    # their input digest over their whole list. The gateway strips the key
    # from every commit: K4a a lost flip of a whole carrier with a grown set
    # reconciles the carrier and sends only the new segment; K4b a reissued
    # id is sent; K4c a segment recovery kept beside a lost one of the same
    # carrier is sent again -- the bound module 03 documents for such
    # carriers.
    def rows_of(namespace):
        return psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {namespace}_t;").stdout.strip()

    def stripped_table():
        namespace = "lpmk4_" + uuid.uuid4().hex[:8]
        create_remote_table(prefix, namespace)
        gateway, state = run_gateway("strip_digests", f"/namespaces/{namespace}/tables/events")
        setup(namespace, gateway.server_port, f"{namespace}.events")
        return namespace, gateway, state

    k4 = []
    try:
        seq = psql("SELECT pg_get_serial_sequence('lakehouse.lakehouse_delta_segments', 'seg_id');").stdout.strip()

        # K4a: a lost flip, the set grown since
        ns, gateway, state = stripped_table()
        k4.append((ns, gateway))
        base_before = psql(f"SELECT coalesce(base_snapshot_id::text, 'NULL') FROM lakehouse.managed_tables "
                           f"WHERE relid = '{ns}_t'::regclass;").stdout.strip()
        stage(ns, [(1, "one")])
        stage(ns, [(2, "two")])
        published, snap_c, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("2", "published"), (published, snap_c, outcome)
        carrier = remote_table(prefix, ns, "events")["metadata"]["snapshots"][0]
        assert "pgdatalake.segment-digests" not in carrier["summary"], carrier["summary"]
        assert state["stripped"] == 1, state
        psql(f"UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
             f" WHERE relid = '{ns}_t'::regclass;"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base_before}"
             f" WHERE relid = '{ns}_t'::regclass;")
        stage(ns, [(3, "three")])
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert "do not match" not in run.stderr, run.stderr
        assert rows_of(ns) == "1,2,3", rows_of(ns)
        assert len(remote_table(prefix, ns, "events")["metadata"]["snapshots"]) == 2
        led = ledger(ns)
        assert [l.split(":")[2] for l in led[:2]] == [snap_c, snap_c], (led, snap_c)

        # K4b: a reissued id against such a carrier
        ns, gateway, state = stripped_table()
        k4.append((ns, gateway))
        base_before = psql(f"SELECT coalesce(base_snapshot_id::text, 'NULL') FROM lakehouse.managed_tables "
                           f"WHERE relid = '{ns}_t'::regclass;").stdout.strip()
        horizon = psql(f"SELECT last_value || ',' || is_called FROM {seq};").stdout.strip().split(",")
        stage(ns, [(1, "one")])
        stage(ns, [(2, "two")])
        published, snap_c, outcome = publish_table_receipt(f"{ns}_t")
        psql(f"DELETE FROM lh_test.segments WHERE relid = '{ns}_t'::regclass;"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base_before}"
             f" WHERE relid = '{ns}_t'::regclass;"
             f"SELECT setval('{seq}', {horizon[0]}, {horizon[1]});")
        stage(ns, [(3, "three")])
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert f"snapshot {snap_c} of this database's ledger lists segments" in run.stderr, run.stderr
        assert rows_of(ns) == "1,2,3", f"the reissued id must be sent: {rows_of(ns)}"

        # K4c: kept beside lost -- the documented duplicate
        ns, gateway, state = stripped_table()
        k4.append((ns, gateway))
        base_before = psql(f"SELECT coalesce(base_snapshot_id::text, 'NULL') FROM lakehouse.managed_tables "
                           f"WHERE relid = '{ns}_t'::regclass;").stdout.strip()
        stage(ns, [(1, "one")])
        kept = ledger(ns)[0].split(":")[0]
        stage(ns, [(2, "two")])
        lost = ledger(ns)[1].split(":")[0]
        published, snap_c, outcome = publish_table_receipt(f"{ns}_t")
        psql(f"DELETE FROM lh_test.segments WHERE seg_id = {lost};"
             f"UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL"
             f" WHERE seg_id = {kept};"
             f"UPDATE lakehouse.managed_tables SET base_snapshot_id = {base_before}"
             f" WHERE relid = '{ns}_t'::regclass;"
             f"SELECT setval('{seq}', {kept}, true);")
        run = psql(f"SELECT lakehouse.publish_table('{ns}_t'::regclass);")
        assert f"snapshot {snap_c} of this database's ledger lists segments" in run.stderr, run.stderr
        assert rows_of(ns) == "1,1,2", rows_of(ns)
        results.append("K4: carriers stamped without per-segment digests -> a lost flip reconciles by the "
                       "whole list (grown set: only the new segment sent), a reissued id is sent, a kept "
                       "segment beside a lost one is sent again (the documented bound)")
    finally:
        for ns, gateway in k4:
            gateway.shutdown()
            drop_local(ns)
            drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ L
    # A segment that commits while the publisher waits for the table's
    # advisory lock is claimed by FOR UPDATE's later snapshot; every read of
    # the pass then runs on a snapshot taken after the claim. L1: another
    # publisher holding the lock emits that segment and loses its flip, so
    # the waiting publisher reconciles it to that carrier. L2: the lock
    # holder publishes nothing, so the waiting publisher emits it.
    class Session:
        def __init__(self):
            self.proc = subprocess.Popen([os.getenv("PSQL", "psql"), "-X", "-qAt"],
                                         stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=subprocess.STDOUT, text=True, bufsize=1)
            self.lines = []
            threading.Thread(target=self._read, daemon=True).start()

        def _read(self):
            for line in self.proc.stdout:
                self.lines.append(line.rstrip("\n"))

        def send(self, sql, mark):
            self.proc.stdin.write(sql + f"\n\\echo {mark}\n")
            self.proc.stdin.flush()

        def wait(self, mark, timeout=120):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if mark in self.lines:
                    return True
                time.sleep(0.1)
            return False

        def close(self):
            self.proc.stdin.close()
            self.proc.wait(timeout=60)

    for carried in (True, False):
        ns = "lpml_" + uuid.uuid4().hex[:10]
        create_remote_table(prefix, ns)
        try:
            setup(ns, CATALOG[1], f"{ns}.events")
            relid = psql(f"SELECT '{ns}_t'::regclass::oid;").stdout.strip()
            holder = Session()
            holder.send(f"BEGIN; SELECT pg_advisory_xact_lock({relid});", "held")
            assert holder.wait("held"), holder.lines
            waiter = Session()
            waiter.send(f"SELECT lakehouse.publish_table('{ns}_t'::regclass) /*{ns}_waiter*/;", "done")
            for _ in range(200):
                if psql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                        f" AND query LIKE '%{ns}_waiter%' AND pid <> pg_backend_pid();").stdout.strip() == "1":
                    break
                time.sleep(0.1)
            else:
                raise AssertionError("the publisher never waited for the table's lock")
            stage(ns, [(1, "one")])
            if carried:
                holder.send(f"SELECT lakehouse.publish_table('{ns}_t'::regclass); ROLLBACK;", "released")
            else:
                holder.send("COMMIT;", "released")
            assert holder.wait("released"), holder.lines
            holder.close()
            assert waiter.wait("done"), waiter.lines
            waiter.close()
            said = "\n".join(waiter.lines)
            assert "ERROR" not in said and "do not match" not in said, said
            got = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
            assert got == "1", got
            assert len(remote_table(prefix, ns, "events")["metadata"]["snapshots"]) == 1
            assert [l.split(":")[1] for l in ledger(ns)] == ["true"], ledger(ns)
        finally:
            drop_local(ns)
            drop_remote_table(prefix, ns)
    results.append("L: a segment committed during the publisher's lock wait -> reconciled to a lost-flip "
                   "carrier (L1) or emitted (L2), read with its rows either way")

    # ------------------------------------------------------------ M
    # A segment staged under synchronous_commit = off can be visible, and
    # selected, before its commit record is flushed. The publisher sends its
    # rows to the catalog before its own transaction commits, so a crash in
    # that window would lose the staging commit while the catalog keeps the
    # rows: the ledger rewound under its identity (module 03). The publisher
    # therefore flushes the WAL before it sends. The WAL writer is slowed for
    # the scenario so that only the publisher's flush can cover the commit.
    ns = "lpmm_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    create_remote_table(prefix, ns)
    gateway = None
    try:
        psql("ALTER SYSTEM SET wal_writer_delay = '10s'; SELECT pg_reload_conf();")
        gateway, state = run_gateway("flush_at_send", f"/namespaces/{ns}/tables/events")
        setup(ns, gateway.server_port, table)
        time.sleep(0.5)     # let the reload reach the WAL writer
        # A WAL writer that has been idle for a delay flushes the next
        # asynchronous commit as soon as it wakes, which would leave nothing
        # for the publisher's flush to cover. Give it one to flush now and
        # wait until that flush is on disk: for a delay after it, the writer
        # writes an asynchronous commit but does not flush it, so only the
        # publisher's flush can cover the staged commit below. Scenarios A
        # to L happen to keep the writer busy; M alone can be inconclusive
        # without this (the review of #428 saw it after 40 and 70 s idle).
        before = psql("SELECT pg_current_wal_flush_lsn();").stdout.strip()
        psql("SET synchronous_commit = off; SELECT pg_current_xact_id();")
        # The warm-up record is never empty, so its flush always moves past
        # the position read before it. Its insert position could lie past a
        # page header, where no flush reaches until more WAL is written.
        deadline = time.monotonic() + 30
        while psql(f"SELECT pg_current_wal_flush_lsn() <= '{before}'::pg_lsn;").stdout.strip() == "t":
            assert time.monotonic() < deadline, "the WAL writer did not flush the warm-up commit"
            time.sleep(0.05)
        committed = psql(f"SET synchronous_commit = off; SET lakehouse.write_mode = 'staged'; "
                         f"INSERT INTO {ns}_t VALUES (1, 'async'); "
                         f"SELECT pg_current_wal_insert_lsn();").stdout.split()[-1]
        # Without this the scenario proves nothing: an earlier flush (WAL
        # writer, checkpoint, autovacuum) would make it pass silently.
        unflushed = psql(f"SELECT pg_current_wal_flush_lsn() < '{committed}'::pg_lsn;").stdout.strip()
        assert unflushed == "t", ("inconclusive: the staging commit was flushed before the publish",
                                  psql("SELECT pg_current_wal_flush_lsn();").stdout.strip(), committed)
        published, snap, outcome = publish_table_receipt(f"{ns}_t")
        assert (published, outcome) == ("1", "published"), (published, snap, outcome)
        assert len(state["flushed_at_send"]) == 1, state["flushed_at_send"]
        covered = psql(f"SELECT '{state['flushed_at_send'][0]}'::pg_lsn >= '{committed}'::pg_lsn;").stdout.strip()
        assert covered == "t", ("the staging commit was not flushed when the publisher sent its rows",
                                state["flushed_at_send"][0], committed)
        rows = psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip()
        assert rows == "1", rows
        results.append("M: a segment staged under synchronous_commit = off is flushed before the publisher sends it")
    finally:
        if gateway is not None:
            gateway.shutdown()
        psql("ALTER SYSTEM RESET wal_writer_delay; SELECT pg_reload_conf();", check=False)
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ R
    # the ledger keeps no published row. A statement with an older snapshot
    # still reads it, rows that an earlier version left stay, and so do those
    # of a publish whose base could not be recorded: they are its only record
    ns = "lpmr_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns)
    kept = f"SELECT count(*) FROM lakehouse.lakehouse_delta_segments WHERE relid = '{ns}_t'::regclass;"
    # count(*) may be answered from the ledger, the ids come from a scan
    read = f"SELECT count(*) FROM {ns}_t; SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;"
    try:
        setup(ns, CATALOG[1], f"{ns}.events")
        stage(ns, [(1, "one")])
        publish = f"\\! {os.getenv('PSQL', 'psql')} -XqAt -c \"SELECT (lakehouse.publish_table('{ns}_t')).state\"\n"
        for before, after in (("1", "1"), ("1,2", "2")):
            out = psql(f"BEGIN ISOLATION LEVEL REPEATABLE READ;\n{read}\n{publish}{read}\nCOMMIT;\n{read}").stdout.split()
            assert out == [after, before, "published"] + [after, before] * 2, out
            assert psql(kept).stdout.strip() == "0"
            stage(ns, [(2, "two")]) if after == "1" else None
        # the empty ledger does not pass for a table that never published
        out = psql(f"BEGIN; CREATE SERVER {ns}_anchor FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS"
                   " (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');"
                   f"SELECT lakehouse.enroll_managed_capture_with_anchor('{ns}_t', '{ns}.events', '{ns}_anchor',"
                   " gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(),"
                   " 's3://smoke/r', 0, 0, 1);", check=False)
        assert out.returncode and "requires a table without a published base" in out.stderr, out.stderr
        # rows of two snapshots, both only found
        psql(f"UPDATE lh_test.segments SET published = false, published_snapshot_id = NULL WHERE relid = '{ns}_t'::regclass;")
        assert psql(kept).stdout.strip() == "2"
        assert publish_table_receipt(f"{ns}_t")[2] == "published"
        assert psql(kept).stdout.strip() == "0" and psql(read).stdout.split() == ["2", "1,2"]
        psql("INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count, published, published_snapshot_id)"
             f" VALUES ('{ns}_t'::regclass, convert_to('[]', 'UTF8'), 0, true, 1);")
        # a row of the certified path is not this publisher's to delete
        psql("INSERT INTO lakehouse.lakehouse_delta_segments (relid, payload, row_count, published,"
             " published_snapshot_id, authority_id, table_uuid, payload_digest)"
             f" SELECT '{ns}_t'::regclass, p, 1, true, 1, gen_random_uuid(), gen_random_uuid(), sha256(p)"
             " FROM convert_to('[]', 'UTF8') p;")
        stage(ns, [(3, "three")])
        psql("""CREATE FUNCTION lh_test.no_base() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
                CREATE TRIGGER lh_test_no_base BEFORE UPDATE ON lakehouse.managed_tables
                    FOR EACH ROW EXECUTE FUNCTION lh_test.no_base();""")
        assert publish_table_receipt(f"{ns}_t")[::2] == ["1", "published"]
        assert psql(kept).stdout.strip() == "3"
        psql("DROP FUNCTION lh_test.no_base CASCADE;")
        psql(f"UPDATE lakehouse.managed_tables SET base_snapshot_id = NULL WHERE relid = '{ns}_t'::regclass;")
        assert psql(read).stdout.split() == ["3", "1,2,3"]
        stage(ns, [(4, "four")])
        assert publish_table_receipt(f"{ns}_t")[::2] == ["1", "published"]
        assert psql(kept).stdout.strip() == "3" and psql(read).stdout.split() == ["4", "1,2,3,4"]
        # A row that another session commits after the publish chose its rows stays.
        psql("""CREATE FUNCTION lh_test.no_base() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
                    FOR i IN 1..400 LOOP
                        EXIT WHEN EXISTS (SELECT FROM pg_class WHERE relname = 'staged' AND relnamespace = 'lh_test'::regnamespace);
                        PERFORM pg_sleep(0.05);
                    END LOOP;
                    RETURN NEW;
                END$$;
                CREATE TRIGGER lh_test_no_base BEFORE UPDATE ON lakehouse.managed_tables
                    FOR EACH ROW EXECUTE FUNCTION lh_test.no_base();""")
        stage(ns, [(5, "five")])
        with ThreadPoolExecutor(1) as pool:
            running = pool.submit(publish_table_receipt, f"{ns}_t")
            deadline = time.monotonic() + 30
            while psql("SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep'"
                       " AND query LIKE '%publish_table%' AND pid <> pg_backend_pid()").stdout.strip() == "0":
                assert time.monotonic() < deadline and not running.done()
                time.sleep(0.05)
            stage(ns, [(6, "six")])
            psql("CREATE TABLE lh_test.staged();")
            assert running.result()[::2] == ["1", "published"]
        assert psql(kept).stdout.strip() == "4" and psql(read).stdout.split() == ["6", "1,2,3,4,5,6"]
        results.append("R: a publish deletes the ledger rows it flipped; an older snapshot still reads them; without a"
                       " recorded base they stay, as certified, older published and newly staged rows always do")
    finally:
        psql("DROP FUNCTION IF EXISTS lh_test.no_base CASCADE; DROP TABLE IF EXISTS lh_test.staged;", check=False)
        drop_local(ns)
        drop_remote_table(prefix, ns)

    # ------------------------------------------------------------ S
    # a table that nobody has written to: TRUNCATE takes away what is staged
    # and commits nothing. A first snapshot that another client commits between
    # the loads of the write session (the second) and of the scan is refused
    ns = "lpms_" + uuid.uuid4().hex[:10]
    create_remote_table(prefix, ns)
    gateway, state = run_gateway("pass", f"/namespaces/{ns}/tables/events")
    try:
        setup(ns, gateway.server_port, f"{ns}.events")
        for mode in ("staged", "cow"):
            psql(f"ALTER TABLE {ns}_t SET (write_mode = '{mode}');")
            stage(ns, [(1, "one")]) if mode == "staged" else None
            psql(f"BEGIN; TRUNCATE {ns}_t; COMMIT;")
            assert psql(f"SELECT count(*) FROM {ns}_t;").stdout.strip() == "0"
        assert not remote_table(prefix, ns, "events")["metadata"].get("snapshots")
        psql(f"ALTER TABLE {ns}_t SET (write_mode = 'staged');")
        stage(ns, [(2, "two")])
        setup(f"{ns}o", CATALOG[1], f"{ns}.events")
        stage(f"{ns}o", [(3, "three")])
        state.update(scenario="land_before_third_load", table_gets=0,
                     land=lambda: publish_table_receipt(f"{ns}o_t"))
        out = psql(f"TRUNCATE {ns}_t;", check=False)
        assert out.returncode and "TRUNCATE source snapshot changed concurrently" in out.stderr, out.stderr
        state.update(scenario="pass")
        assert publish_table_receipt(f"{ns}_t")[::2] == ["1", "published"]
        assert psql(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {ns}_t;").stdout.strip() == "2,3"
        results.append("S: TRUNCATE of a table without a snapshot empties it and commits nothing; one that gets its first meanwhile is refused")
    finally:
        gateway.shutdown()
        drop_local(f"{ns}o")
        drop_local(ns)
        drop_remote_table(prefix, ns)

    psql("DROP SCHEMA lh_test CASCADE;")
    for line in results:
        print(line)
    print("legacy-publish-marker acceptance: ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
