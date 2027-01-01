#!/usr/bin/env python3
"""Managed tables take the grouped membership rewrite, and no answer changes.

Self-contained, on the fork and on the managed extension of the PostgreSQL 19
package: Iceberg v2 tables behind the fake origin of membership-reduction-check.py.
Python forms the expected count from the rows, never from a second plan.

Pins:
  1. Off, auto and force agree with Python. Dense keys group, unique keys do not.
  2. Rows that this transaction added, deleted, updated or truncated count on
     both sides of the pair, also after ROLLBACK TO.
  3. A cached generic plan sees such changes, another role, and row security
     that is enabled later. It follows grants on the comparison functions.
  4. Row security keeps the rewrite out, for the owner too.
  5. A query that is left alone because of its cost keeps its plan for every
     role, and its scans keep the filter of a join, on both kinds of table.
  6. Parallel plans, and the reader's own reduction below the grouped producer.
  7. A rewritten plan, and one that only lacks a function grant, depend on the
     role and keep the filter of a join all the same. A statement that reads a
     protected table is never rewritten. It has no filter if it does so through
     an inlined function. If it names that table, its other scans keep theirs.
"""
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, sql_recorded as sql  # noqa: E402

reduction = import_module("membership-reduction-check")
write, FIELDS, ICE = reduction.write, reduction.FIELDS, reduction.ICE

ROWS = {
    # 40 keys of 100 rows. Every second key has one value.
    "dense": [(n % 40, n // 40 % 5 if n % 2 else 7, 0.5) for n in range(4000)],
    # Ten of 3990 keys have two rows, with two values. Each file has its own keys.
    "uniq": sorted((n % 3990, n // 3990 + n % 3, 0.5) for n in range(4000)),
    "few": [(3, 0, 0.5), (1500, 0, 0.5)],
}
NEXT = "SELECT '---NEXT---'; "
SERIAL = "SET max_parallel_workers_per_gather = 0; "
# A join takes its filter from a plain scan alone. So "few" is joined first, and the keys of the pairs after it.
JOINED = SERIAL + "SET enable_nestloop = off; SET enable_mergejoin = off; SET join_collapse_limit = 1; "
GROUPED, PRUNED = "count(DISTINCT", "Iceberg row groups pruned: 1"


def ask(t):
    pair = "k IN (SELECT k FROM pairs)"
    return (f"WITH pairs AS (SELECT a.k FROM {t} a, {t} b WHERE a.k = b.k AND a.v <> b.v) "
            f"SELECT count(*) FROM {t} WHERE {pair} AND {pair}")


def count(rows):
    values = {}
    for k, v, _ in rows:
        if k is not None:
            values.setdefault(k, set()).update([] if v is None else [v])
    return str(sum(k is not None and len(values[k]) > 1 for k, _, _ in rows))


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for name, rows in ROWS.items():
        write(root, db, objects, name, FIELDS, ICE, [
            (f"part-{part}.parquet", [pa.array([row[n] for row in own], field.type)
                                      for n, field in enumerate(FIELDS)], None)
            for part, own in enumerate([rows[:2000], rows[2000:]] if name == "uniq" else [rows[::2], rows[1::2]])])
    with reduction.pruning.delayed_origins(objects, {}) as (endpoint, _):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret')""")
        stock = sql(db, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1"
        if stock:
            sql(db, "CREATE EXTENSION lakehouse_managed")
        elif sql(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "0":
            print(json.dumps({"managed_membership": "no managed tables here"}))
            return
        for name in ROWS:
            sql(db, f"CREATE TABLE {name} (k integer, v bigint, f double precision) USING lakehouse "
                    f"{'' if stock else chr(87) + 'ITH (write_mode=' + repr('cow') + ')'}; "
                    f"SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'catalog'); ANALYZE {name}")
        checked = 0

        def same(t, rows, before="", auto=None, force=True, prefix=SERIAL):
            nonlocal checked
            for mode, grouped in (("off", False), ("auto", auto), ("force", force)):
                text = sql(db, prefix + f"SET lakehouse.grouped_membership = {mode}; {before}{NEXT}"
                               f"EXPLAIN (COSTS OFF, VERBOSE) {ask(t)}; {NEXT}{ask(t)}")
                _, plan, got = text.split("---NEXT---")
                assert got.strip().splitlines()[0] == count(rows), (mode, before, got, count(rows), plan)
                assert grouped is None or (GROUPED in plan) == grouped, (mode, before, plan)
                checked += 1

        dense, uniq = ROWS["dense"], ROWS["uniq"]
        for source in ("dynamic", "recorded"):
            same("dense", dense, auto=True, prefix=SERIAL + f"SET lakehouse.stats_source = {source}; ")
            same("uniq", uniq, auto=False, prefix=SERIAL + f"SET lakehouse.stats_source = {source}; ")

        # Key 0 has one value and key 900 no row. Key 1 loses its other values.
        add, more = "INSERT INTO dense VALUES (0, 8, 0), (900, 1, 0), (900, 2, 0), (901, 1, 0); ", [
            (0, 8, 0), (900, 1, 0), (900, 2, 0), (901, 1, 0)]
        cut, left = "DELETE FROM dense WHERE k = 1 AND v <> 0; ", [r for r in dense if r[0] != 1 or r[1] == 0]
        level = "UPDATE dense SET v = 3 WHERE k = 3; "
        flat = [(k, 3 if k == 3 else v, f) for k, v, f in dense]
        begin = "BEGIN; "
        for change, rows in [(add, dense + more), (cut, left), (add + cut, left + more), (level, flat),
                             ("TRUNCATE dense; ", []),
                             (f"SAVEPOINT s; {add}ROLLBACK TO s; ", dense),
                             (f"{add}SAVEPOINT s; {cut}ROLLBACK TO s; ", dense + more)]:
            same("dense", rows, begin + change)

        def marked(settings, query):
            """Did PostgreSQL mark the plan as dependent on the role?"""
            done = subprocess.run(PSQL + ["-d", db], capture_output=True, text=True, timeout=60,
                                  input=settings + "SET client_min_messages = log; SET debug_print_plan = on; EXPLAIN " + query)
            assert done.returncode == 0, done.stderr
            return ":dependsOnRole true" in done.stderr

        # The keys of this join lie in the first file, and the other one is left out.
        sql(db, f"CREATE FOREIGN TABLE uniq_f (k integer, v bigint, f double precision) SERVER catalog "
                f"OPTIONS (table '{db}.uniq'); ANALYZE uniq_f")
        joins = {}
        for t in ("uniq", "uniq_f"):
            head, tests = ask(t).split(f"FROM {t} WHERE ")
            joined = f"{head}FROM {t} o, few WHERE o.k = few.k AND {tests.replace('k IN', 'o.k IN')}"
            joins[t] = joined
            for mode, grouped in (("off", False), ("auto", False), ("force", True)):
                text = sql(db, JOINED + f"SET lakehouse.grouped_membership = {mode}; "
                               f"EXPLAIN (ANALYZE, COSTS OFF, VERBOSE, TIMING OFF, SUMMARY OFF) {joined}; {NEXT}{joined}")
                plan, got = text.split("---NEXT---")
                assert (GROUPED in plan) == grouped and got.strip() == "2", (t, mode, got, plan)
                assert PRUNED in plan, (t, mode, plan)
                assert marked(JOINED + f"SET lakehouse.grouped_membership = {mode}; ", joined) == grouped, (t, mode)
                checked += 1

        role = f"member_{os.getpid()}"
        acl = "EXECUTE ON FUNCTION pg_catalog.int8gt(bigint, bigint)"
        sql(db, f"CREATE ROLE {role}; GRANT SELECT ON dense, uniq TO {role}; GRANT USAGE ON FOREIGN SERVER catalog TO {role}; "
                f"CREATE USER MAPPING FOR {role} SERVER catalog OPTIONS "
                f"(s3_access_key 'fixture', s3_secret_key 'fixture-secret')")

        def cached(steps, t="dense", mode="force"):
            """Run one prepared generic plan after each step."""
            nonlocal checked
            explain = f"{NEXT}EXPLAIN (COSTS OFF, VERBOSE) EXECUTE cached; {NEXT}EXECUTE cached; "
            text = sql(db, SERIAL + f"SET lakehouse.grouped_membership = {mode}; SET plan_cache_mode = force_generic_plan; "
                           f"PREPARE cached AS {ask(t)}; " + "".join(step + explain for step, _, _ in steps))
            parts = text.split("---NEXT---")[1:]
            for (step, rows, grouped), plan, got in zip(steps, parts[::2], parts[1::2], strict=True):
                assert got.strip().splitlines()[0] == count(rows), (step, got, count(rows), plan)
                assert (GROUPED in plan) == grouped, (step, plan)
                checked += 1

        try:
            cached([("", dense, True), (begin + add, dense + more, True), (cut, left + more, True),
                    ("ROLLBACK; BEGIN; TRUNCATE dense; ", [], True), ("ROLLBACK; ", dense, True),
                    (f"SET ROLE {role}; ", dense, True),
                    (f"RESET ROLE; REVOKE {acl} FROM PUBLIC; SET ROLE {role}; ", dense, False),
                    (f"RESET ROLE; GRANT {acl} TO PUBLIC; SET ROLE {role}; ", dense, True)])
            # Planned with every grant and run without one, and the other way round.
            # The first plan has no function that this role may not call.
            revoked = f"RESET ROLE; REVOKE {acl} FROM PUBLIC; SET ROLE {role}; "
            cached([(f"SET ROLE {role}; ", uniq, False), (revoked, uniq, False), ("RESET ROLE; ", uniq, False),
                    (f"GRANT {acl} TO PUBLIC; SET ROLE {role}; ", uniq, False)], "uniq", "auto")
            cached([(revoked, uniq, False), ("RESET ROLE; ", uniq, False),
                    (f"GRANT {acl} TO PUBLIC; SET ROLE {role}; ", uniq, False)], "uniq", "auto")
            # Pin 7. The role sees two of the three rows of the protected table.
            sql(db, f"""CREATE TABLE secret AS SELECT n FROM generate_series(1, 3) n; ALTER TABLE secret ENABLE ROW LEVEL SECURITY;
                CREATE POLICY p ON secret USING (n > 1);
                CREATE FUNCTION secured() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT n FROM secret';
                GRANT SELECT ON secret, uniq_f, few TO {role}""")
            for t, joined in joins.items():
                for user, seen in (("", 3), (f"SET ROLE {role}; ", 2)):
                    for source, answer, mark, kept in (
                            ("", "2", True, True), ("secured()", f"2|{seen}", True, False), ("secret", f"2|{seen}", False, True)):
                        also = f", (SELECT count(*) FROM {source})" if source else ""
                        query = joined.replace(f" FROM {t} o, ", f"{also} FROM {t} o, ")
                        for mode in ("off", "auto", "force"):
                            # Without a protected table, the role lacks a function grant. A superuser never does.
                            if not source and (not user or mode == "off"):
                                continue
                            before = f"SET lakehouse.grouped_membership = {mode}; {'' if source else f'REVOKE {acl} FROM PUBLIC; '}{user}"
                            plan, got = sql(db, JOINED + before + "EXPLAIN (ANALYZE, COSTS OFF, VERBOSE, TIMING OFF, SUMMARY OFF) "
                                                f"{query}; {NEXT}{query}").split("---NEXT---")
                            case = (t, user, source, mode, got, plan)
                            assert GROUPED not in plan and "Function Scan" not in plan and got.strip() == answer, case
                            assert marked(JOINED + before, query) == mark and (PRUNED in plan) == kept, case
                            checked += 1
                        sql(db, f"GRANT {acl} TO PUBLIC")
            # Key 1 keeps the value 0 alone for this role, and the owner sees all.
            policy = f"ALTER TABLE dense ENABLE ROW LEVEL SECURITY; CREATE POLICY p ON dense USING (k <> 1 OR v = 0); "
            held = f"{begin}{policy}SET ROLE {role}; "
            cached([(f"SET ROLE {role}; ", dense, True), ("RESET ROLE; " + held, left, False),
                    ("RESET ROLE; ", dense, False), ("ROLLBACK; ", dense, True)])
            same("dense", left, held, auto=False, force=False)
            same("dense", dense, begin + policy, auto=False, force=False)
        finally:
            sql(db, f"GRANT {acl} TO PUBLIC; DROP OWNED BY {role}; DROP ROLE {role}")

        parallel = ("SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; "
                    "SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; ")
        same("dense", dense, prefix=parallel)
        same("dense", dense + more, begin + add, prefix=parallel)
        # The producer has the shape that the reader cuts down by default.
        both = SERIAL + "SET lakehouse.membership_reduction = off; "
        same("dense", dense, prefix=both)
        assert sql(db, "SELECT count(*) FROM uniq; SHOW lakehouse.grouped_membership").splitlines()[-1] == "auto"
    print(json.dumps({"managed_membership": "ok", "answers": checked}), flush=True)


if __name__ == "__main__":
    name = f"managed_membership_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        with TemporaryDirectory() as directory:
            main(name, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
