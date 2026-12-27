"""What a logical dump carries for a managed table, and what a restore makes of it.

Spec 22 §2.2, "Managed identity & dump/restore ergonomics": a managed
table's identity is an extension-table row keyed by the table's OID
(`lakehouse.managed_tables`), its unpublished staged rows are rows of another
(`lakehouse.lakehouse_delta_segments`), and `pg_dump` carries neither. The
table itself dumps as `CREATE TABLE … USING lakehouse WITH (…)` and a COPY of
what a scan returns — the published base beside the unpublished delta. This
pins what that means today, step by step, so a change to any of it is
deliberate:

  1. `mgr_dump_src`: a staged managed table attached to a remote table
     publishes rows 1, 2 and stages row 3 unpublished; before that first
     publish `adopt_base` is refused (`0A000`: the remote table has no
     snapshot to adopt) and records nothing.
  2. `pg_dump mgr_dump_src` holds: the table's definition (its access method
     set around the statement, its reloptions, nothing of its identity), one
     COPY block for it with
     THREE rows — the two published and the one staged — no COPY block for
     an extension table, no attach; the user mapping verbatim, as
     PostgreSQL dumps user mappings (secret included).
  3. restored into `mgr_dump_dst`: each managed table's COPY fails
     (`no lakehouse identity`), the tables land without attach rows and
     without rows, a scan or an INSERT on them is refused, and a dump of the
     restored database fails at the table's COPY.
  4. `attach_table` again in `mgr_dump_dst`: the table reads NOTHING — a
     staged table reads the published base as of its own last publish, and
     the restored ledger has none — and with nothing staged `publish_table`
     is `(0,,"no change")` and moves nothing; the staged row 3 is gone.
  5. the dump carried the source's ledger identity (a configuration
     sequence), so the restored database publishes under the source's
     identity with segment ids from 1 again: load the dump's COPY block
     after re-attaching (the "restore the data in a second pass" route) and
     publish. The source's carrier lists segment 1, but the restored
     segment 1 holds other rows, so its digest does not match and the
     carrier is foreign (module 03, "A ledger rewound under its
     identity"): a WARNING names it and the load publishes as the restored
     database's own snapshot — the base rows the block carried are
     DUPLICATED beside the published ones. (Until 2026-12-17 rule 1 matched
     by segment id alone and flipped the segment against the source's
     carrier: the loaded rows were LOST.)
  6. rotate the identity (`lakehouse.ledger_identity_rotate()`, the fork
     rule of spec 15 §4.3.1): the same load published again is again a
     snapshot of its own, under the new identity — duplicated once more.
  7. `lakehouse.adopt_base` (extension 1.38) is the readable-table step: it
     adopts the remote head as the table's base (managed_tables
     .base_snapshot_id, beside a zero-row published marker) — refused while
     the table's history carries the carried identity (before the
     rotation: `55000`, its hint naming the rotation), returning the head
     once rotated, so the table reads its published rows without a publish
     of its own; a fresh staged table attached to the existing remote table
     reads nothing until the same call. The publish itself records that
     pointer (step 1 pins it).
  8. The identity records travel by name (extension 1.39): the dump carries
     `lakehouse.managed_table_attachments`, and a second restore gets its
     attach rows back with one call, `lakehouse.reattach_dumped_tables()`,
     which rotates the carried identity itself (a fresh ledger); the renamed
     table's record follows its new name; `adopt_base` then reads the
     published rows with no refusal.
  9. A lost flip, made by hand: the ledger calls the segment the last
     publish emitted unpublished again, and the base pointer is one snapshot
     behind, while the table's history holds its carrier. The next publish
     reconciles it — `(1,<the carrier>,published)`, no snapshot added — and
     moves the pointer to the carrier by ancestry.
  10. The server's publish option is for the managed tables attached to it
     (module 04c). A foreign table on the same server does not read it: a
     read, a write and an import through that server are not refused on use.
     (Until 2026-12-23 each of the three failed with HV00D there.)
  11. The settings in a table's row (`lakehouse.set_table_option`) travel in
     the by-name record (extension 0.15): `reattach_dumped_tables()` and an
     `attach_table` by hand put every one of them back, and a write goes the
     way the row says, not the session. (Before 0.15 they were gone without a
     word, and the rows of a table staged by its row went to the lake.)
     The source sets them under 0.13 and 0.14 and is then upgraded. A publish does not
     write the record. Restored into an older extension the records are
     refused with an error, as its table lacks the column. A table that comes
     back staged reads nothing until its base is adopted, and the call warns.
     A table of the same name in another schema keeps its own settings, one
     whose row and option turn both publish rules off comes back so, and a
     setting made while the schema is being renamed is in the record.

Module 03 "Logical dump and restore" records the consequences and the
procedure; the hazards it names are this fixture's assertions.

Environment: PGHOST/PGPORT/PGUSER/PGDATABASE/PSQL for a postgres with the
lakehouse extension available (the dump carries `CREATE EXTENSION`); the
docker fixture stack (Lakekeeper on 8181, SeaweedFS on 9000), the publisher
OFF. Dependency-free (stdlib only).
"""
import http.client
import json
import os
import pathlib
import re
import subprocess
import time
import uuid

CATALOG = ("127.0.0.1", 8181)
SRC, DST, DST2 = "mgr_dump_src", "mgr_dump_dst", "mgr_dump_dst2"
SET_SRC, SET_DST, SET_HAND, SET_OLD = "mgr_dump_set_src", "mgr_dump_set_dst", "mgr_dump_set_hand", "mgr_dump_set_old"
DATABASES = (SRC, DST, DST2, SET_SRC, SET_DST, SET_HAND, SET_OLD)

# every setting a table's row holds, each with a value that is not the default
ROW_SETTINGS = {"write_mode": "staged", "auto_publish": "on", "publish_max_delay": "3h",
                "publish_target_bytes": "off", "target_file_size": "64MB",
                "parquet_compression": "snappy", "parquet_row_group_size": "16MB",
                "parquet_row_group_rows": "50000"}
# and those that 0.14 added
BLOOM_SETTINGS = {"parquet_bloom_columns": "val", "parquet_bloom_fpp": "0.02"}


def rest(path, method="GET", body=None):
    conn = http.client.HTTPConnection(*CATALOG, timeout=20)
    try:
        conn.request(method, path, None if body is None else json.dumps(body),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        raw = reply.read()
        try:
            parsed = json.loads(raw or b"null")
        except ValueError:
            parsed = None
        return reply.status, parsed
    finally:
        conn.close()


def run(args, db=None, sql=None, check=True):
    cmd = list(args) + ([] if db is None else ["-d", db])
    return subprocess.run(cmd, input=sql, text=True, capture_output=True,
                          env=os.environ, check=check)


def psql(db, sql, check=True):
    return run([os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1"], db, sql, check)


def q(db, sql):
    return psql(db, sql).stdout.strip()


def refused(result, text):
    """A psql run that must fail with `text` in its error output."""
    assert result.returncode != 0, result.stdout
    assert text in result.stderr, result.stderr


def refusal(db, call):
    """(SQLSTATE, message, hint) of a refused call, read the way the regress
    helper reads them; ("no error", "", "") when the call goes through.
    The fields are joined with ASCII SOH: a message or a hint may contain
    any printable character, and the separator must not be whitespace,
    which q() strips from the ends (an empty hint ends the text)."""
    text = q(db, f"""
CREATE OR REPLACE FUNCTION pg_temp.refusal() RETURNS text LANGUAGE plpgsql AS $$
DECLARE s text; m text; h text;
BEGIN
    PERFORM {call};
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS s = RETURNED_SQLSTATE, m = MESSAGE_TEXT, h = PG_EXCEPTION_HINT;
    RETURN s || chr(1) || m || chr(1) || coalesce(h, '');
END $$;
SELECT pg_temp.refusal();""")
    if text == "no error":
        return ("no error", "", "")
    return tuple(text.split(chr(1), 2))


def row_settings(db, table):
    """The settings the row of a table holds, as set_table_option takes them."""
    return json.loads(q(db, f"""
SELECT jsonb_strip_nulls(to_jsonb(m) - ARRAY['relid', 'identity', 'serverid', 'snapshot_id', 'base_snapshot_id']
                         || jsonb_build_object('auto_publish', CASE WHEN m.auto_publish THEN 'on'
                                                                    WHEN NOT m.auto_publish THEN 'off' END))
  FROM lakehouse.managed_tables m WHERE m.relid = '{table}'::regclass;"""))


def check_setting_during_rename():
    """A setting made while a rename of the table's schema is open is in the record."""
    args = [os.getenv("PSQL", "psql"), "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-d", SET_SRC]
    rename = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=os.environ)
    setter = None
    try:
        rename.stdin.write("BEGIN; ALTER SCHEMA other RENAME TO moved; SELECT 'renamed';\n")
        rename.stdin.flush()
        assert rename.stdout.readline().strip() == "renamed"
        setter = subprocess.Popen(args + ["-c", "SELECT lakehouse.set_table_option('other.t_row', 'write_mode', 'staged')"],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=os.environ)
        for _ in range(300):
            if q(SET_SRC, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                          " AND wait_event_type = 'Lock' AND query LIKE '%set_table_option%'"
                          " AND pid <> pg_backend_pid();") == "1":
                break
            assert setter.poll() is None, setter.communicate()
            time.sleep(0.1)
        else:
            raise AssertionError("the setting did not wait for the rename")
        rename.communicate("COMMIT;\n", timeout=60)
        out, err = setter.communicate(timeout=60)
        assert setter.returncode == 0, err
    finally:
        for proc in (rename, setter):
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.communicate()
    assert q(SET_SRC, "SELECT a.settings = lakehouse.table_row_settings(m) AND a.settings->>'write_mode' = 'staged'"
                      "  FROM lakehouse.managed_table_attachments a, lakehouse.managed_tables m"
                      " WHERE a.schema_name = 'moved' AND a.table_name = 't_row' AND m.relid = 'moved.t_row'::regclass;") == "t"


def check_row_settings(ns):
    """Step 11: the settings a table's row holds travel with its identity."""
    remote, server = f"{ns}.row_events", f"{ns}_srv"
    run(["createdb", "-T", "template0", SET_SRC])
    # set under 0.13, whose record has no settings: the upgrade takes them over
    psql(SET_SRC, f"""
CREATE EXTENSION lakehouse VERSION '0.13';
CREATE FOREIGN DATA WRAPPER {ns} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {server} FOREIGN DATA WRAPPER {ns} OPTIONS
    (endpoint 'http://127.0.0.1:{CATALOG[1]}/catalog', warehouse 'smoke',
     s3_endpoint 'http://localhost:9000');
CREATE USER MAPPING FOR CURRENT_USER SERVER {server} OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE TABLE t_row (id bigint, val text) USING lakehouse;
CREATE TABLE t_reset (id bigint, val text) USING lakehouse;
CREATE TABLE t_off (id bigint, val text) USING lakehouse;
-- the same name in another schema, for the same remote table
CREATE SCHEMA other;
CREATE TABLE other.t_row (id bigint, val text) USING lakehouse;
SELECT lakehouse.attach_table('other.t_row'::regclass, '{remote}', '{server}'),
       lakehouse.set_table_option('other.t_row', 'parquet_row_group_rows', '70000');
SELECT lakehouse.attach_table('t_off'::regclass, '{remote}', '{server}');
SELECT lakehouse.attach_table('t_row'::regclass, '{remote}', '{server}'),
       lakehouse.attach_table('t_reset'::regclass, '{remote}', '{server}');
""" + "".join(f"SELECT lakehouse.set_table_option('t_row', '{name}', '{value}');\n"
              for name, value in ROW_SETTINGS.items()) + """
SELECT lakehouse.set_table_option('t_reset', 'write_mode', 'staged');
SELECT lakehouse.set_table_option('t_reset', 'write_mode', NULL);
ALTER EXTENSION lakehouse UPDATE TO '0.14';
""" + "".join(f"SELECT lakehouse.set_table_option('t_row', '{name}', '{value}');\n"
              for name, value in BLOOM_SETTINGS.items()) + """
ALTER EXTENSION lakehouse UPDATE;
SELECT lakehouse.set_table_option('other.t_row', 'target_file_size', '96MB');
-- the row and the option together turn both rules off, which ALTER TABLE admits
SELECT lakehouse.set_table_option('t_off', 'publish_max_delay', 'off');
ALTER TABLE t_off SET (publish_target_bytes = 'off');
INSERT INTO t_row VALUES (1, 'published'), (2, 'published');
SELECT lakehouse.publish_table('t_row'::regclass);
""")
    other = {"parquet_row_group_rows": "70000", "target_file_size": "96MB"}
    policy = "SELECT p::text FROM lakehouse.publish_policy('t_off'::regclass) p;"
    off = q(SET_SRC, policy)
    rows = 2
    held = {**ROW_SETTINGS, **BLOOM_SETTINGS}
    assert row_settings(SET_SRC, "t_row") == held, row_settings(SET_SRC, "t_row")
    assert q(SET_SRC, "SELECT count(*) FROM t_row;") == str(rows)
    dump = run(["pg_dump", SET_SRC]).stdout
    for db, attach in ((SET_DST, "SELECT lakehouse.reattach_dumped_tables();"),
                       (SET_HAND, f"SELECT lakehouse.attach_table('t_row'::regclass, '{remote}', '{server}'),"
                                  f" lakehouse.attach_table('t_off'::regclass, '{remote}', '{server}'),"
                                  f" lakehouse.attach_table('other.t_row'::regclass, '{remote}', '{server}'),"
                                  f" lakehouse.attach_table('t_reset'::regclass, '{remote}', '{server}');"
                                  " SELECT lakehouse.ledger_identity_rotate();")):
        run(["createdb", "-T", "template0", db])
        restored = run([os.getenv("PSQL", "psql"), "-X", "-q", "-d", db], sql=dump, check=False)
        errors = [line for line in restored.stderr.splitlines() if line.startswith("ERROR")]
        assert all("has no lakehouse identity" in line for line in errors), restored.stderr[-600:]
        said = psql(db, attach).stderr
        assert row_settings(db, "t_row") == held, (db, row_settings(db, "t_row"))
        assert row_settings(db, "t_reset") == {}, (db, "a setting that was reset came back")
        assert row_settings(db, "other.t_row") == other, (db, row_settings(db, "other.t_row"))
        assert row_settings(db, "t_off") == {"publish_max_delay": "off"}, (db, row_settings(db, "t_off"))
        assert q(db, policy) == off, (db, q(db, policy), off)
        # a table that comes back staged has no base: it reads nothing, and the call says so
        assert said.count("is staged and reads none of the lake's rows until its base is recorded") == 1, said
        assert "SELECT lakehouse.adopt_base('public.t_row');" in said, said
        assert q(db, "SELECT count(*) FROM t_row;") == "0"
        psql(db, "SELECT lakehouse.adopt_base('t_row');")
        assert q(db, "SELECT count(*) FROM t_row;") == str(rows), db
        # and they are in force: this session's own mode is cow
        psql(db, "SET lakehouse.write_mode = 'cow'; INSERT INTO t_row VALUES (3, 'waits');")
        assert q(db, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                     " WHERE relid = 't_row'::regclass AND NOT published;") == "1", (db, "the row went to the lake")
        # a publish moves the base in the table's row and leaves the record alone
        version = "SELECT xmin, ctid FROM lakehouse.managed_table_attachments WHERE schema_name = 'public' AND table_name = 't_row';"
        before = q(db, version)
        psql(db, "SELECT lakehouse.publish_table('t_row'::regclass);")
        assert q(db, "SELECT base_snapshot_id IS NOT NULL FROM lakehouse.managed_tables"
                     " WHERE relid = 't_row'::regclass;") == "t", db
        assert q(db, version) == before, (db, "a publish wrote the table's record")
        rows += 1
    check_setting_during_rename()
    # Without the data of the extension's tables there is nothing to restore from
    assert "COPY lakehouse.managed_table_attachments" not in run(["pg_dump", "--schema-only", SET_SRC]).stdout
    assert "COPY lakehouse.managed_table_attachments" not in run(["pg_dump", "-n", "public", SET_SRC]).stdout
    assert "COPY lakehouse.managed_table_attachments" in run(["pg_dump", "-n", "public", "-e", "lakehouse", SET_SRC]).stdout
    assert "COPY lakehouse.managed_table_attachments" in run(["pg_dump", "--exclude-table-data=public.t_row", SET_SRC]).stdout
    # Restored where the extension is older, the records are refused as a whole,
    # with an error; and there the library still re-attaches a record.
    run(["createdb", "-T", "template0", SET_OLD])
    psql(SET_OLD, "CREATE EXTENSION lakehouse VERSION '0.13';")
    restored = run([os.getenv("PSQL", "psql"), "-X", "-q", "-d", SET_OLD], sql=dump, check=False)
    assert 'column "settings" of relation "managed_table_attachments" does not exist' in restored.stderr, restored.stderr[-600:]
    assert q(SET_OLD, "SELECT count(*) FROM lakehouse.managed_table_attachments;") == "0"
    psql(SET_OLD, f"INSERT INTO lakehouse.managed_table_attachments VALUES ('public', 't_row', '{remote}', '{server}');")
    assert q(SET_OLD, "SELECT lakehouse.reattach_dumped_tables();") == "1"


def main():
    prefix = rest("/catalog/v1/config?warehouse=smoke")[1]["defaults"]["prefix"]
    ns = "dump_" + uuid.uuid4().hex[:10]
    table = f"{ns}.events"
    schema = {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "val", "type": "string", "required": False}]}
    try:
        conn = http.client.HTTPConnection(*CATALOG, timeout=20)
        conn.request("POST", f"/catalog/v1/{prefix}/namespaces",
                     json.dumps({"namespace": [ns], "properties": {}}),
                     {"Content-Type": "application/json"})
        reply = conn.getresponse()
        status = reply.status
        reply.read()
        assert 200 <= status < 300, status
        # events for the managed tables, fdw_events for the foreign face (step 10)
        for name in ("events", "fdw_events", "row_events"):
            conn.request("POST", f"/catalog/v1/{prefix}/namespaces/{ns}/tables",
                         json.dumps({"name": name, "schema": schema,
                                     "properties": {"format-version": "2"},
                                     "write": {"order": {"order-id": 0, "fields": []}}}),
                         {"Content-Type": "application/json"})
            reply = conn.getresponse()
            status = reply.status
            reply.read()
            assert 200 <= status < 300, (name, status)
        conn.close()
        # 1. a staged managed table: two rows published, one staged
        for db in DATABASES:
            run(["dropdb", "--if-exists", db])
        run(["createdb", "-T", "template0", SRC])
        psql(SRC, f"""
CREATE EXTENSION IF NOT EXISTS lakehouse;
CREATE FOREIGN DATA WRAPPER {ns} HANDLER lakehouse.lakehouse_fdw_handler;
CREATE SERVER {ns}_srv FOREIGN DATA WRAPPER {ns} OPTIONS
    (endpoint 'http://127.0.0.1:{CATALOG[1]}/catalog', warehouse 'smoke',
     s3_endpoint 'http://localhost:9000', publish_max_delay '2h');
CREATE USER MAPPING FOR CURRENT_USER SERVER {ns}_srv OPTIONS
    (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
CREATE TABLE t_att (id bigint, val text) USING lakehouse
    WITH (write_mode = 'staged', publish_max_delay = 'off', publish_target_bytes = '64MB');
SELECT lakehouse.attach_table('t_att'::regclass, '{table}', '{ns}_srv');
-- a second table whose record follows a rename before the dump
CREATE TABLE t_before (id bigint, val text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('t_before'::regclass, '{table}', '{ns}_srv');
ALTER TABLE t_before RENAME TO t_ren;
SET lakehouse.write_mode = 'staged';
""")
        # the remote table has no snapshot before the first publish, and
        # adopt_base (extension 1.38) refuses it by SQLSTATE: nothing to adopt,
        # nothing recorded
        state, message, hint = refusal(SRC, "lakehouse.adopt_base('t_att'::regclass)")
        assert state == "0A000" and message == "the remote table has no snapshot to adopt", (state, message)
        assert hint == "lakehouse.publish_table creates it.", hint
        assert q(SRC, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments;") == "0"
        psql(SRC, """
INSERT INTO t_att VALUES (1, 'one'), (2, 'two');
SELECT lakehouse.publish_table('t_att'::regclass);
INSERT INTO t_att VALUES (3, 'three');
""")
        assert q(SRC, "SELECT count(*) FROM t_att;") == "3"
        # the publish recorded the base a staged read pins (extension 1.38):
        # managed_tables.base_snapshot_id names the head it published to
        head = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["refs"]["main"]["snapshot-id"]
        assert q(SRC, "SELECT base_snapshot_id FROM lakehouse.managed_tables"
                      " WHERE relid = 't_att'::regclass;") == str(head)
        # 2. the dump: the table, its rows as a scan returns them, nothing of its identity
        dump = run(["pg_dump", SRC]).stdout
        # the dump carries the tables' identity records by name (a configuration
        # table), the renamed table's under its new name
        records = [line for line in dump.splitlines()
                   if line in (f"public\tt_att\t{table}\t{ns}_srv\t\\N", f"public\tt_ren\t{table}\t{ns}_srv\t\\N")]
        assert len(records) == 2 and "COPY lakehouse.managed_table_attachments " in dump, records
        create = re.search(r"CREATE TABLE public\.t_att \(.*?;\n", dump, re.S)
        assert create, "the managed table's definition is not in the dump"
        create = " ".join(create.group(0).split())
        assert "write_mode=staged" in create, create
        # the access method travels as a setting around the statement, as
        # pg_dump does it: SET default_table_access_method = 'lakehouse';
        methods = re.findall(r"^SET default_table_access_method = (\w+);", dump, re.M)
        assert methods == ["lakehouse"], methods
        copy_blocks = re.findall(r"^COPY (.+?) \(.+?\) FROM stdin;$", dump, re.M)
        # the tables' rows, and the identity records pg_dump carries for them
        assert copy_blocks == ["lakehouse.managed_table_attachments", "public.t_att", "public.t_ren"], copy_blocks
        block = re.search(r"^COPY public\.t_att \(.+?\) FROM stdin;\n(.*?)^\\\.$", dump, re.S | re.M)
        rows = [line for line in block.group(1).splitlines() if line]
        assert rows == ["1\tone", "2\ttwo", "3\tthree"], rows
        assert "attach_table" not in dump and "managed_tables" not in dump
        assert "CREATE SERVER" in dump and "CREATE USER MAPPING" in dump
        assert "s3_secret_key 'lakehouse-test-password'" in dump, \
            "pg_dump carries user-mapping options verbatim; if that changed, module 03 should say so"
        # 3. the restore: the table lands without identity or rows
        run(["createdb", "-T", "template0", DST])
        restored = run([os.getenv("PSQL", "psql"), "-X", "-q", "-d", DST], sql=dump, check=False)
        errors = [line for line in restored.stderr.splitlines() if line.startswith("ERROR")]
        assert len(errors) == 1 and "no lakehouse identity" in errors[0], restored.stderr[-600:]
        assert q(DST, "SELECT count(*) FROM lakehouse.managed_tables;") == "0"
        assert q(DST, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments;") == "0"
        refused(psql(DST, "SELECT count(*) FROM t_att;", check=False), "no lakehouse identity")
        refused(psql(DST, "SET lakehouse.write_mode = 'staged'; INSERT INTO t_att VALUES (9, 'nine');",
                     check=False), "no lakehouse identity")
        # a dump of the restored database fails at the table's COPY too
        unattached = run(["pg_dump", DST], check=False)
        assert unattached.returncode != 0 and "no lakehouse identity" in unattached.stderr, unattached.stderr[-400:]
        # 4. re-attached: nothing to read — and nothing staged, so a publish is a no-op
        psql(DST, f"SELECT lakehouse.attach_table('t_att'::regclass, '{table}', '{ns}_srv');")
        # when it publishes travels with it: the table's option and its server's
        policy = "SELECT * FROM lakehouse.publish_policy('t_att');"
        assert q(DST, policy) == q(SRC, policy) == "|table|67108864|table", q(DST, policy)
        policy = policy.replace("t_att", "t_ren")
        psql(DST, f"SELECT lakehouse.attach_table('t_ren'::regclass, '{table}', '{ns}_srv');")
        assert q(DST, policy) == q(SRC, policy) == "02:00:00|server|134217728|instance", q(DST, policy)
        assert q(DST, "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '<none>') FROM t_att;") == "<none>"
        noop = q(DST, "SELECT lakehouse.publish_table('t_att'::regclass);")
        assert noop == '(0,,"no change")', noop
        assert q(DST, "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '<none>') FROM t_att;") == "<none>"
        # 7. adopting the base needs the rotation first: the carried identity's
        # carrier sits in the table's history
        state, message, hint = refusal(DST, "lakehouse.adopt_base('t_att'::regclass)")
        assert state == "55000" and "ahead of its highest segment id" in message, (state, message)
        assert "ledger_identity_rotate" in hint, hint
        assert q(DST, "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '<none>') FROM t_att;") == "<none>"
        # the dump's data, loaded in a second pass: the COPY block as text
        load = ("SET lakehouse.write_mode = 'staged';\nCOPY public.t_att (id, val) FROM stdin;\n"
                + "\n".join(rows) + "\n\\.\n")
        # 5. under the carried identity the load is staged, then published as
        # the restored database's own snapshot: the source's carrier lists the
        # same segment id for other rows, so it is foreign by content --
        # duplicated, never lost
        psql(DST, load)
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_att;") == "1,2,3"
        source_snapshot = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["refs"]["main"]["snapshot-id"]
        published = psql(DST, "SELECT lakehouse.publish_table('t_att'::regclass);")
        assert f"snapshot {source_snapshot} of this database's ledger lists segments" in published.stderr, \
            published.stderr
        receipt = published.stdout.strip()
        assert receipt.startswith("(1,") and receipt.endswith(",published)"), receipt
        restored_snapshot = int(receipt[len("(1,"):-len(",published)")])
        assert restored_snapshot != source_snapshot, "the load was reconciled against the source's carrier"
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_att;") == "1,1,2,2,3"
        assert q(DST, "SELECT base_snapshot_id FROM lakehouse.managed_tables"
                      " WHERE relid = 't_att'::regclass;") == str(restored_snapshot)
        assert len(rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["snapshots"]) == 2
        # 6. rotated, the same load is a snapshot of its own again: duplicated once more
        psql(DST, "SELECT lakehouse.ledger_identity_rotate();")
        # 7. ... and rotated, the head is adoptable: the published rows read at once
        assert q(DST, "SELECT lakehouse.adopt_base('t_att'::regclass);") == str(restored_snapshot)
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_att;") == "1,1,2,2,3"
        psql(DST, pathlib.Path(__file__).with_name("published-segments.sql").read_text())
        psql(DST, load)
        assert q(DST, "SELECT lakehouse.publish_table('t_att'::regclass);").endswith(",published)")
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_att;") == "1,1,1,2,2,2,3,3"
        head = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["refs"]["main"]["snapshot-id"]
        # 8. a lost flip, made by hand: the ledger calls the segment the last
        # publish emitted unpublished again, and the base pointer is one
        # snapshot behind, while the table's history holds its carrier. The
        # next publish reconciles it, emits nothing, and moves the pointer to
        # the carrier by ancestry: the base is an explicit pointer (extension
        # 1.38), not whatever the ledger's largest published id happens to be
        psql(DST, f"""
UPDATE lh_test.segments SET published = false
 WHERE relid = 't_att'::regclass AND published_snapshot_id = {head};
UPDATE lakehouse.managed_tables SET base_snapshot_id = {restored_snapshot}
 WHERE relid = 't_att'::regclass;
""")
        assert q(DST, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                      " WHERE relid = 't_att'::regclass AND NOT published;") == "1"
        assert q(DST, "SELECT lakehouse.publish_table('t_att'::regclass);") == f"(1,{head},published)", \
            "a reconciling publish names the carrier, adds no snapshot, and says published"
        assert q(DST, "SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                      " WHERE relid = 't_att'::regclass AND NOT published;") == "0"
        assert q(DST, "SELECT base_snapshot_id FROM lakehouse.managed_tables"
                      " WHERE relid = 't_att'::regclass;") == str(head), \
            "the reconcile-only exit left the base pointer behind its carriers"
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_att;") == "1,1,1,2,2,2,3,3"
        assert len(rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["snapshots"]) == 3
        # a fresh staged table attached to the existing remote table: nothing, then
        # its published rows once it adopts the head
        psql(DST, f"""
CREATE TABLE t_fresh (id bigint, val text) USING lakehouse WITH (write_mode = 'staged');
SELECT lakehouse.attach_table('t_fresh'::regclass, '{table}', '{ns}_srv');
""")
        assert q(DST, "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '<none>') FROM t_fresh;") == "<none>"
        head = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["refs"]["main"]["snapshot-id"]
        # its queries do not use the session's search_path, where text is another type
        psql(DST, "CREATE SCHEMA other_types; CREATE DOMAIN other_types.text AS pg_catalog.text CHECK (false);")
        assert q(DST, "SET search_path = other_types, pg_catalog, public; "
                      "SELECT lakehouse.adopt_base('t_fresh'::regclass);") == str(head)
        assert q(DST, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_fresh;") == "1,1,1,2,2,2,3,3"
        assert q(DST, "SELECT published, row_count, payload::text FROM lakehouse.lakehouse_delta_segments"
                      " WHERE relid = 't_fresh'::regclass;") == "t|0|\\x5b5d"
        # The one-call restore (extension 1.39): a second restore, the records
        # carried, no hand-made identity. reattach_dumped_tables rebuilds the
        # attach rows by name -- the renamed table's under its new name -- and
        # rotates the carried identity itself (the ledger produced nothing);
        # adopt_base then reads the published rows, with no refusal.
        run(["createdb", "-T", "template0", DST2])
        restored2 = run([os.getenv("PSQL", "psql"), "-X", "-q", "-d", DST2], sql=dump, check=False)
        errors2 = [line for line in restored2.stderr.splitlines() if line.startswith("ERROR")]
        assert len(errors2) == 1, restored2.stderr[-600:]
        carried = q(SRC, "SELECT lakehouse.ledger_identity();")
        assert q(DST2, "SELECT lakehouse.ledger_identity();") == carried
        r = psql(DST2, "SELECT lakehouse.reattach_dumped_tables();")
        assert r.stdout.strip() == "2", (r.stdout, r.stderr)
        assert "re-attached 2 table(s) and rotated the ledger identity" in r.stderr, r.stderr
        assert q(DST2, "SELECT count(*) FROM lakehouse.managed_tables;") == "2"
        assert q(DST2, "SELECT string_agg(table_name, ',' ORDER BY table_name) FROM lakehouse.managed_table_attachments;") == "t_att,t_ren"
        assert q(DST2, "SELECT lakehouse.ledger_identity();") != carried
        assert q(DST2, "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '<none>') FROM t_ren;") == "<none>"
        head = rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events")[1]["metadata"]["refs"]["main"]["snapshot-id"]
        assert q(DST2, "SELECT lakehouse.adopt_base('t_ren'::regclass);") == str(head)
        assert q(DST2, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_ren;") == "1,1,1,2,2,2,3,3"
        # 10. a foreign table on the server that carries the publish option: its
        # read, its write and an import through the server are not refused on use
        psql(SRC, f"""
CREATE FOREIGN TABLE t_fdw (id bigint, val text) SERVER {ns}_srv
    OPTIONS (table '{ns}.fdw_events', writable 'true');
INSERT INTO t_fdw VALUES (10, 'by-the-foreign-face');
IMPORT FOREIGN SCHEMA {ns} LIMIT TO (fdw_events) FROM SERVER {ns}_srv INTO public;
""")
        assert q(SRC, "SELECT string_agg(id::text, ',' ORDER BY id) FROM t_fdw;") == "10", "the foreign table does not read its row"
        assert q(SRC, "SELECT count(*) FROM fdw_events;") == "1", "the imported foreign table does not read"
        print("managed-dump-restore: a foreign table on a server that carries the publish option reads, "
              "writes and imports")
        check_row_settings(ns)
        print("managed-dump-restore: the settings in a table's row travel with its identity, and are in force "
              "after one call or an attach by hand; a setting that was reset does not come back")
        print("managed-dump-restore: the identity and the unpublished rows do not travel; the restored table "
              "reads nothing until a write of its own; data loaded after a restore duplicates the published "
              "rows, under the carried ledger identity as once it is rotated, and is never lost; adopt_base, after the rotation, makes the "
              "published rows read at once; the identity records travel by name, and one call re-attaches "
              "and rotates")
        print("managed-dump-restore acceptance: ALL CHECKS PASSED")
    finally:
        for db in DATABASES:
            run(["dropdb", "--if-exists", db], check=False)
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/fdw_events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}/tables/row_events?purge=true", "DELETE")
        rest(f"/catalog/v1/{prefix}/namespaces/{ns}", "DELETE")


if __name__ == "__main__":
    main()
