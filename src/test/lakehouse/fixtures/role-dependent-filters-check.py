#!/usr/bin/env python3
"""The reader's filters in plans that PostgreSQL makes again for another role.

The planner marks a plan as dependent on the role when it used a grant, and
when it inlined a function that reads a table under row security. Only the
second one may keep the filters off.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py. Python forms every expected answer.

Pins:
  1. A plan marked for grants alone has the filters of the same plan without
     the mark: join keys, top N and distinct values, over foreign and managed
     tables, serial and parallel, with Python's answers.
  2. A marked plan has none if any table in its list has row security enabled:
     read directly or in a function that is inlined, and also for an owner or
     a superuser whom no policy holds. No worker filters on its own then. A
     table is missing from the list only if the plan never reads it.
  3. A cached plan follows: row security enabled, forced and dropped, the owner
     changed, another role, a grant taken and given back.
  4. A view that checks another role keeps the filters off its scans. A
     function in the target list or the filter of the statement, with row
     security of its own, is a statement of its own.
  5. A leaky function above a security barrier never sees a hidden row.
"""
from importlib import import_module
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, sql  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402

write = import_module("date-pushdown-check").write
FIELDS = [pruning.fid(c, pa.int32(), n) for n, c in enumerate("kvw", 1)]
ICE = [{"id": n, "name": c, "required": False, "type": "int"} for n, c in enumerate("kvw", 1)]
# No query reads the column w: a managed table then has a narrower scan to offer.
FILES, ROWS = 4, 5000
TABLES = {
    # Each file has a range of keys of its own, and the best key is in the last one.
    "big": [[(n, n % 7) for n in range(part * ROWS, (part + 1) * ROWS)] for part in reversed(range(FILES))],
    # Three files, so that a worker can read a part of the build.
    "few": [[(n, n)] for n in (3, 5, 4000)],
    # Every fifth key has two values.
    "pairs": [[(n // 8, n % 8 if n // 8 % 5 == 0 else 1) for n in range(2000)]],
}
TWICE = 50
WORKER_TRIES = 16
SERIAL = "SET max_parallel_workers_per_gather = 0; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
            "SET max_parallel_workers_per_gather = 2; SET enable_mergejoin = off; SET enable_nestloop = off; ")
ON = ("SET enable_mergejoin = off; SET enable_nestloop = off; SET lakehouse.top_n_pruning = on; "
      "SET lakehouse.membership_reduction = on; ")
OFF = "SET lakehouse.join_key_pruning = off; "
JOIN, TOP, REDUCED = "Iceberg files skipped by join", "Iceberg top N cutoff", "Iceberg membership rows kept"
MARK = ":dependsOnRole true"
# The planner estimates these groups from statistics that need a grant.
ESTIMATE = "SET lakehouse.group_estimates = on; "
GRANTED = "(SELECT count(*) FROM (SELECT k FROM pairs WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1) p)"


def main(db, root, reader):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, files in TABLES.items():
        bounds = [tuple({1: pruning.enc_i32(pick(k for k, _ in rows))} for pick in (min, max)) for rows in files]
        write(root, db, objects, name, FIELDS, ICE, [
            (f"part-{part}.parquet", [pa.array(column, pa.int32()) for column in (*zip(*rows), [0] * len(rows))], bounds[part])
            for part, rows in enumerate(files)])

    def psql(script):
        done = subprocess.run(PSQL + ["-d", db], input=script, capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr
        return done

    def marked(settings, query):
        done = psql(settings + "SET client_min_messages = log; SET debug_print_plan = on; EXPLAIN " + query)
        return MARK in done.stderr

    def scans(text):
        """The filters that each lakehouse scan of the last plan reports."""
        plan = json.loads(text[text.rindex("[\n  {\n    \"Plan\""):].split("\nEND")[0])[0]["Plan"]
        return [{key for key in (JOIN, TOP, REDUCED) if key in node}
                for node in pruning.iter_plans(plan) if "Iceberg files examined" in node]

    def whole(settings, query, table):
        """Did the scan of this table, with all its workers, give every row?"""
        text = psql(settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query).stdout
        node, = (n for n in pruning.iter_plans(json.loads(text)[0]["Plan"]) if n.get("Relation Name") == table)
        return abs(node["Actual Rows"] * node["Actual Loops"] - FILES * ROWS) <= node["Actual Loops"]

    def filters(settings, query):
        return scans(psql(settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query).stdout)

    with pruning.delayed_origins(objects, {}) as (endpoint, _):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR PUBLIC SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} (k int, v int, w int) SERVER catalog OPTIONS (table '{db}.{name}', snapshot_id '1');" for name in TABLES)}
            CREATE TABLE guarded AS SELECT n AS k FROM generate_series(1, 3) n;
            CREATE FUNCTION inlined() RETURNS SETOF int LANGUAGE sql STABLE PARALLEL SAFE AS 'SELECT k FROM guarded'""")
        stock = sql(db, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1"
        if stock:
            sql(db, "CREATE EXTENSION lakehouse_managed")
        faces = [""]
        if sql(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1":
            faces.append("m_")
            options = "" if stock else "WITH (write_mode='cow')"
            for name in TABLES:
                sql(db, f"CREATE TABLE m_{name} (k int, v int, w int) USING lakehouse {options}; "
                        f"SELECT lakehouse.attach_table('m_{name}', '{db}.{name}', 'catalog')")
        # PostgreSQL 17 has no estimate and no rewrite that needs a grant.
        marks = int(sql(db, "SHOW server_version_num")) >= 180000
        assert marked(ESTIMATE, f"SELECT {GRANTED}") == marks

        def shapes(face):
            big, few, pairs = (face + name for name in TABLES)
            best = ", ".join(str(n) for n in range(5))
            return [
                ({JOIN}, f"SELECT count(*), sum(b.v) FROM {big} b JOIN {few} f ON b.k = f.k", f"3|{3 % 7 + 5 % 7 + 4000 % 7}"),
                ({TOP}, f"SELECT string_agg(k::text, ', '), 0 FROM (SELECT k FROM {big} ORDER BY k LIMIT 5) t", f"{best}|0"),
                ({REDUCED}, f"SELECT count(*), sum(k) FROM (SELECT k FROM {pairs} WHERE k IS NOT NULL GROUP BY k HAVING count(DISTINCT v) > 1) t",
                 f"{TWICE}|{sum(range(0, 250, 5))}"),
            ]

        # Pin 1.
        plain = 0
        for face in faces:
            for want, query, answer in shapes(face):
                for mode, settings in (("serial", SERIAL), ("parallel", PARALLEL)):
                    wanted = set() if want == {REDUCED} and mode == "parallel" else want
                    also = f"SELECT {GRANTED}, q.* FROM ({query}) q"
                    settings += ON
                    assert marked(settings + ESTIMATE, also) == marks and not marked(settings, also), query
                    assert sql(db, settings + ESTIMATE + also) == f"{TWICE}|{answer}", (mode, query)
                    unmarked = filters(settings, also)
                    assert not wanted or wanted in unmarked, (mode, query, unmarked)
                    got = filters(settings + ESTIMATE, also)
                    assert got == unmarked, (mode, query, "with the mark:", got, "without:", unmarked)
                    plain += 1

        # The CTE pivot marks a plan if it merges the branches of a UNION ALL, for the grant on any_value.
        if marks:
            for face in faces:
                branch = f"SELECT f.w AS g, '{{}}' AS kind, {{}}(b.k) AS amount FROM {face}big b JOIN {face}few f ON b.k = f.k GROUP BY f.w"
                query = (f"WITH totals AS ({branch.format('most', 'max')} UNION ALL {branch.format('least', 'min')}) "
                         "SELECT x.g, x.amount, y.amount FROM totals x, totals y "
                         "WHERE x.g = y.g AND x.kind = 'most' AND y.kind = 'least' AND x.amount > 0 AND y.amount < x.amount")
                for mode, settings in (("serial", SERIAL), ("parallel", PARALLEL)):
                    for pivot in ("off", "on"):
                        # A session that has not loaded the library plans its first statement without the rewrites.
                        fold = f"DO $$ BEGIN PERFORM lakehouse.version(); END $$; SET lakehouse.cte_pivot = {pivot}; "
                        plan = psql(settings + ON + fold + "EXPLAIN (VERBOSE, COSTS OFF) " + query).stdout
                        assert ("any_value" in plan) == (pivot == "on"), (face, mode, pivot, plan)
                        assert marked(settings + ON + fold, query) == (pivot == "on"), (face, mode, pivot)
                        for switch in (ON, OFF):
                            assert sql(db, settings + switch + fold + query) == "0|4000|3", (face, mode, pivot, switch)
                        got = filters(settings + ON + fold, query)
                        assert got.count({JOIN}) == 2, (face, mode, pivot, got, plan)
                        plain += 1

        # Pin 2. Row security that the plan would name, whoever asks.
        sql(db, """CREATE TABLE secret AS SELECT n AS k FROM generate_series(1, 3) n; ALTER TABLE secret ENABLE ROW LEVEL SECURITY;
            CREATE POLICY p ON secret USING (k > 1);
            CREATE FUNCTION secured() RETURNS SETOF int LANGUAGE sql STABLE PARALLEL SAFE AS 'SELECT k FROM secret';
            CREATE VIEW secured_view AS SELECT k FROM secret;
            CREATE ROLE {0}; GRANT SELECT ON ALL TABLES IN SCHEMA public TO {0}""".format(reader))
        for face in faces:
            for want, query, answer in shapes(face):
                for user, seen in (("", 3), (f"SET ROLE {reader}; ", 2)):
                    if user and face:
                        continue        # Only its owner's server connection reads a managed table.
                    for part in ("FROM secured()", "FROM secret", "FROM secured_view", "FROM secured() WHERE false", "FROM secret WHERE false"):
                        also = f"SELECT {GRANTED}, (SELECT count(*) {part}), q.* FROM ({query}) q"
                        # A view reads with the rights of its owner.
                        count = 0 if "false" in part else 3 if "view" in part else seen
                        for mode in (SERIAL, PARALLEL):
                            settings = mode + ON + ESTIMATE + user
                            assert sql(db, settings + also) == f"{TWICE}|{count}|{answer}", (user, part, query)
                            got = filters(settings, also)
                            # PostgreSQL 17 marks only the plan of the inlined function.
                            assert got and not ((marks or "secured()" in part) and any(got)), (user, part, query, got)
                            # The report shows what the leader attached. A worker that filters shows in the rows.
                            if want == {JOIN} and mode == PARALLEL and part == "FROM secured()":
                                assert all(whole(settings, also, face + "big") for _ in range(WORKER_TRIES)), (user, query)
                            plain += 1

        # Planning removes every read of a protected table. Some of these plans still list it, and then they are refused.
        # The functions are inlined, so nothing else marks these plans.
        sql(db, f"""CREATE TABLE keyed (k int PRIMARY KEY); ALTER TABLE keyed ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON keyed USING (k > 1);
            CREATE TABLE parts (k int) PARTITION BY RANGE (k); CREATE TABLE part PARTITION OF parts FOR VALUES FROM (1) TO (9);
            ALTER TABLE parts ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON parts USING (k > 1);
            CREATE FUNCTION joined() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT g.k FROM guarded g LEFT JOIN keyed USING (k)';
            CREATE FUNCTION pruned() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT k FROM parts WHERE k > 100';
            CREATE FUNCTION never() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT k FROM secret WHERE false';
            CREATE FUNCTION unused() RETURNS SETOF int LANGUAGE sql STABLE AS 'WITH s AS (SELECT k FROM secret) SELECT k FROM guarded';
            CREATE VIEW barred WITH (security_barrier) AS SELECT k FROM secret;
            CREATE FUNCTION barred_never() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT g.k FROM guarded g, barred b WHERE false';
            CREATE FUNCTION grouped() RETURNS SETOF int LANGUAGE sql STABLE AS
                'SELECT g.k FROM guarded g LEFT JOIN (SELECT DISTINCT k FROM secret) s ON s.k = g.k';
            CREATE FUNCTION unread() RETURNS SETOF int LANGUAGE sql STABLE AS
                'SELECT k FROM (SELECT k, (SELECT max(k) FROM secret) m FROM guarded) t';
            GRANT SELECT ON keyed, parts, barred TO {reader}""")
        want, query, _ = shapes("")[0]
        for user in ("", f"SET ROLE {reader}; "):
            settings = SERIAL + ON + user
            for function, gone, refused in (("joined", "keyed", True), ("pruned", "part", True), ("never", "secret", True), ("unused", "secret", False),
                                            ("barred_never", "secret", False), ("grouped", "secret", False), ("unread", "secret", False)):
                also = f"SELECT (SELECT count(*) FROM {function}()), q.* FROM ({query}) q"
                text = psql(settings + "EXPLAIN (COSTS OFF) " + also).stdout
                assert "Function Scan" not in text and not re.search(rf"-> .*Scan.* on {gone}\b", text), (function, text)
                assert marked(settings, also), function
                assert (want in filters(settings, also)) != refused, (user, function)
                plain += 1

        # Pin 3. One cached plan, and what changes under it.
        sql(db, f"CREATE TABLE watched AS SELECT n AS k FROM generate_series(1, 3) n; GRANT SELECT ON watched TO {reader}")
        want, query, answer = shapes("")[0]
        steps = [("", True, 3), ("ALTER TABLE watched ENABLE ROW LEVEL SECURITY", False, 3), (f"SET ROLE {reader}", False, 0),
                 ("RESET ROLE; ALTER TABLE watched DISABLE ROW LEVEL SECURITY", True, 3), (f"SET ROLE {reader}", True, 3),
                 ("RESET ROLE; ALTER TABLE watched FORCE ROW LEVEL SECURITY", True, 3),
                 (f"ALTER TABLE watched OWNER TO {reader}; SET ROLE {reader}", True, 3),
                 ("ALTER TABLE watched ENABLE ROW LEVEL SECURITY", False, 0), ("ALTER TABLE watched NO FORCE ROW LEVEL SECURITY", False, 3),
                 ("ALTER TABLE watched DISABLE ROW LEVEL SECURITY", True, 3), ("RESET ROLE", True, 3)]
        script = (SERIAL + ON + ESTIMATE + "SET plan_cache_mode = force_generic_plan; "
                  f"PREPARE one AS SELECT {GRANTED}, (SELECT count(*) FROM watched), q.* FROM ({query}) q;\n")
        for change, _, _ in steps:
            script += f"{change};\n\\echo STEP\nEXECUTE one;\nEXPLAIN (ANALYZE, FORMAT JSON) EXECUTE one;\n"
        shown = psql(script).stdout.split("STEP\n")[1:]
        assert len(shown) == len(steps)
        for (change, allowed, count), text in zip(steps, shown):
            assert text.splitlines()[0] == f"{TWICE}|{count}|{answer}", (change, text.splitlines()[0])
            assert (want in scans(text)) == (allowed or not marks), (change, scans(text))
        sql(db, script + f"REVOKE SELECT ON watched FROM {reader}; ALTER TABLE watched OWNER TO CURRENT_USER; "
                         f"REVOKE ALL ON watched FROM {reader}; SET ROLE {reader}; EXECUTE one", error="42501")
        # No row security can change under an open cursor.
        sql(db, f"SET lakehouse.stats_source = 'recorded'; BEGIN; DECLARE c CURSOR FOR SELECT b.k, w.k FROM big b, watched w; FETCH 1 FROM c; "
                "ALTER TABLE watched ENABLE ROW LEVEL SECURITY", error="55006")

        # Pin 4.
        sql(db, f"""CREATE VIEW checked AS SELECT k, v FROM big; ALTER VIEW checked OWNER TO {reader};
            CREATE FUNCTION hidden(n int) RETURNS bigint LANGUAGE plpgsql STABLE AS 'BEGIN RETURN (SELECT count(*) FROM secret WHERE k = n); END'""")
        settings = SERIAL + ON + ESTIMATE
        got = filters(settings, f"SELECT {GRANTED}, count(*) FROM checked b JOIN few f ON b.k = f.k")
        assert not any(JOIN in one for one in got), got
        for face in faces:
            inner = f"SELECT {GRANTED}, sum(hidden(b.k)), count(*) FILTER (WHERE hidden(b.k) = 0) FROM {face}big b JOIN {face}few f ON b.k = f.k"
            for user, seen in (("", "1|2"), (f"SET ROLE {reader}; ", "1|2")):
                if user and face:
                    continue
                for switch in ("", OFF):
                    assert sql(db, settings + switch + user + inner) == f"{TWICE}|{seen}", (face, user, switch)
                assert {JOIN} in filters(settings + user, inner), (face, user)

        # Pin 5. Every seventh value is hidden, and two of the three keys have it.
        for face in faces:
            sql(db, f"CREATE VIEW {face}barrier WITH (security_barrier) AS SELECT k, v FROM {face}big WHERE v <> 3")
        sql(db, "CREATE FUNCTION leak(n int) RETURNS bool LANGUAGE plpgsql COST 0.0001 AS 'BEGIN RAISE NOTICE ''saw %'', n; RETURN true; END'")
        for face in faces:
            leaky = f"SELECT {GRANTED}, count(*) FROM {face}barrier b JOIN {face}few f ON b.k = f.k WHERE leak(b.v)"
            for switch in ("", OFF):
                done = psql(settings + switch + leaky)
                seen = {line.rsplit(" ", 1)[1] for line in done.stderr.splitlines() if "saw " in line}
                assert done.stdout.strip() == f"{TWICE}|1" and "5" in seen and "3" not in seen, (face, switch, done.stdout, seen)
        print(json.dumps({"role_dependent_filters": "ok", "faces": len(faces), "marked": marks, "plans": plain}))


if __name__ == "__main__":
    name = f"role_filters_{os.getpid()}"
    reader = name + "_reader"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        with TemporaryDirectory() as tmp:
            main(name, Path(tmp), reader)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
        sql("postgres", f"DROP ROLE IF EXISTS {reader}")
