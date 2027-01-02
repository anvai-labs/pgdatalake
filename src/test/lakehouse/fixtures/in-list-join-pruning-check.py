#!/usr/bin/env python3
"""Join key pruning of a scan that also has an IN list.

A file is skipped with its rows unseen, so no condition of the scan may raise
an error or call something volatile. "column IN (constants)" over the types
whose plain comparison may stay does neither.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py. Python forms every expected answer.

Pins, over foreign and managed tables, serial and parallel:
  1. With a list over integers, text, dates or decimals the join skips the
     three files without a key: also a list with NULL, one long enough to be
     hashed, one of another integer width, one under OR, a nondeterministic
     collation (where the server has ICU) and a parameter whose value the plan
     holds.
  2. NOT IN, a parameter that the plan leaves open, an element or a column
     that is computed per row, a float and an operator that is not built in
     keep the ordinary scan. The error of that operator still reaches the user.
  3. The condition of a join in between follows the same rule.
  4. A count that is compared with zero becomes a semi join only if its own
     conditions are plain comparisons: a list keeps the count.
"""
from datetime import date, timedelta
from decimal import Decimal
from functools import partial
from importlib import import_module
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402
from scan_helper_checks import answer  # noqa: E402

write = import_module("date-pushdown-check").write
FILES, ROWS, KEYS = 4, 2000, (3, 5, 1400)
DAY = date(2020, 1, 1)
COLUMNS = [("k", pa.int32(), "int", "int"), ("i", pa.int32(), "int", "int"), ("b", pa.int64(), "long", "bigint"),
           ("t", pa.string(), "string", "text"), ("c", pa.string(), "string", "varchar"), ("d", pa.date32(), "date", "date"),
           ("n", pa.decimal128(9, 2), "decimal(9, 2)", "numeric(9,2)"), ("f", pa.float64(), "double", "double precision"),
           ("z", pa.int32(), "int", "int")]
FIELDS = [pruning.fid(name, kind, at) for at, (name, kind, _, _) in enumerate(COLUMNS, 1)]
ICE = [{"id": at, "name": name, "required": False, "type": ice} for at, (name, _, ice, _) in enumerate(COLUMNS, 1)]
COMMON = "SET enable_mergejoin = off; SET enable_nestloop = off; "
MODES = {"serial": COMMON + "SET max_parallel_workers_per_gather = 0; ",
         "parallel": COMMON + "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
                              "SET max_parallel_workers_per_gather = 2; "}
OFF = "SET lakehouse.join_key_pruning = off; "
SKIPPED = "Iceberg files skipped by join"


def row(key):
    """Each value repeats in every file, and one in seven is NULL. Only z tells the files without a key."""
    v, far = key % 7, int(key >= ROWS)
    if v == 6:
        return (key, *[None] * 7, far)
    return (key, v, v, f"V{v}", f"V{v}", DAY + timedelta(v), Decimal(v) + Decimal("0.25"), float(v), far)


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    for table, files in (("big", [range(part * ROWS, (part + 1) * ROWS) for part in range(FILES)]), ("few", [KEYS])):
        write(root, db, objects, table, FIELDS, ICE, [
            (f"part-{part}.parquet", [pa.array(values, kind) for values, (_, kind, _, _) in zip(zip(*map(row, keys)), COLUMNS)],
             tuple({1: pruning.enc_i32(pick(keys))} for pick in (min, max)))
            for part, keys in enumerate(files)])
    with pruning.delayed_origins(objects, {}) as (endpoint, _):
        declared = ", ".join(f"{name} {pg}" for name, _, _, pg in COLUMNS)
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE big ({declared}) SERVER catalog OPTIONS (table '{db}.big');
            CREATE FOREIGN TABLE few ({declared}) SERVER catalog OPTIONS (table '{db}.few');
            CREATE FUNCTION touchy(a int, b int) RETURNS bool LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS
                'BEGIN IF a = 1 THEN RAISE EXCEPTION ''touchy saw 1''; END IF; RETURN a = b; END';
            CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = touchy)""")
        # Only a server built with ICU imports its locales. The collation "unicode" is in every catalog.
        icu = sql(db, "SELECT count(*) > 0 FROM pg_collation WHERE collname LIKE '%-x-icu'") == "t"
        if icu:
            sql(db, "CREATE COLLATION anycase (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
        stock = sql(db, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1"
        if stock:
            sql(db, "CREATE EXTENSION lakehouse_managed")
        faces = [""]
        if sql(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1":
            faces.append("m_")
            for table in ("big", "few"):
                sql(db, f"CREATE TABLE m_{table} ({declared}) USING lakehouse {'' if stock else 'WITH (write_mode=$$cow$$)'}; ".replace("$$", "'")
                        + f"SELECT lakehouse.attach_table('m_{table}', '{db}.{table}', 'catalog')")

        def counted(settings, statement):
            """A count, which the parallel mode also takes from workers that read alone."""
            return answer(partial(sql, db), settings, statement, empty=lambda got: got == "0")

        def skipped(settings, statement):
            text = sql(db, settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + statement)
            nodes = [node for node in pruning.iter_plans(json.loads(text[text.index("["):])[0]["Plan"]) if "Hash Cond" in node]
            assert nodes, text
            return max((node.get(SKIPPED, 0) for node in pruning.iter_plans(json.loads(text[text.index("["):])[0]["Plan"])))

        def check(face, condition, keeps, pruned, prepare=None):
            values = [row(key) for key in KEYS]
            want = sum(bool(keeps(r)) for r in values)
            query = f"SELECT count(*) FROM {face}big b JOIN {face}few f ON b.k = f.k WHERE {condition}"
            for mode, settings in MODES.items():
                if prepare:
                    plan, kind, value = prepare
                    settings += f"SET plan_cache_mode = {plan}; PREPARE q({kind}) AS {query}; "
                    run = f"EXECUTE q({value})"
                else:
                    run = query
                for switch in ("", OFF):
                    assert counted(settings + switch, run) == str(want), (face, mode, condition, switch, want)
                count = skipped(settings, run)
                assert count == (FILES - 1 if pruned else 0), (face, mode, condition, prepare, count)
                assert skipped(settings + OFF, run) == 0, (face, mode, condition)
            return len(MODES)

        long = ", ".join(str(n) for n in (3, 5, *range(100, 120)))
        plans = 0
        for face in faces:
            for condition, keeps in (
                    ("b.i IN (3, 0)", lambda r: r[1] in (3, 0)),
                    (f"b.i IN ({long})", lambda r: r[1] in (3, 5)),
                    ("b.i IN (3, NULL)", lambda r: r[1] == 3),
                    ("b.i = ANY ('{3, 5}'::bigint[])", lambda r: r[1] in (3, 5)),
                    ("b.i = ANY ('{{3, 5}, {1, 0}}'::int[])", lambda r: r[1] in (0, 1, 3, 5)),
                    ("b.b IN (3, 5)", lambda r: r[2] in (3, 5)),
                    ("b.t IN ('V3', 'x')", lambda r: r[3] == "V3"),
                    ("b.t IN ('V3', NULL, 'V0')", lambda r: r[3] in ("V3", "V0")),
                    *([("b.t COLLATE anycase IN ('v3', 'v5')", lambda r: r[3] in ("V3", "V5"))] if icu else []),
                    ("b.c IN ('V3', 'V5')", lambda r: r[4] in ("V3", "V5")),
                    ("b.d IN ('2020-01-04', '2020-01-01')", lambda r: r[5] in (DAY, DAY + timedelta(3))),
                    ("b.n IN (3.25, 5.250, 7)", lambda r: r[1] in (3, 5)),
                    ("(b.i IN (3, 4) OR b.t IN ('V5', 'V6'))", lambda r: r[1] in (3, 4, 5))):
                plans += check(face, condition, keeps, True)
            plans += check(face, "b.i = ANY ($1)", lambda r: r[1] in (3, 5), True, ("force_custom_plan", "int[]", "'{3, 5}'"))
            # Pin 2.
            for condition, keeps in (
                    ("b.i NOT IN (3, 4)", lambda r: r[1] not in (None, 3, 4)),
                    ("b.i IN (3, 5 + (random() * 0)::int)", lambda r: r[1] in (3, 5)),
                    ("b.i = ANY (ARRAY[b.i / (b.z + 1), 9])", lambda r: r[1] is not None),
                    ("b.i / (b.z + 1) IN (3, 5)", lambda r: r[1] in (3, 5)),
                    ("b.d = ANY ('{2020-01-04, 2020-01-06}'::timestamptz[])", lambda r: r[1] in (3, 5)),
                    ("b.f IN (3, 5)", lambda r: r[1] in (3, 5))):
                plans += check(face, condition, keeps, False)
            plans += check(face, "b.i = ANY ($1)", lambda r: r[1] in (3, 5), False, ("force_generic_plan", "int[]", "'{3, 5}'"))
            for mode, settings in MODES.items():
                # Only rows of the files without a key raise it.
                query = f"SELECT count(*) FROM {face}big b JOIN {face}few f ON b.k = f.k WHERE b.z OPERATOR(public.===) ANY ('{{0, 2}}')"
                for switch in ("", OFF):
                    sql(db, settings + switch + query, error="P0001")
            # Pin 3. The join of b and m sees the condition, and the keys of f pass through it.
            # Row counts of the files make f the smaller side, which is the one to hash.
            for condition, keeps, pruned in (("b.i IN (3, 5)", (3, 5), True), ("b.i NOT IN (3, 4)", (5, 0), False)):
                query = (f"SELECT count(*) FROM ({face}big b JOIN {face}few m ON b.i = m.i AND ({condition} OR m.b = 99)) "
                         f"JOIN {face}few f ON b.k = f.k")
                want = sum(row(key)[1] in keeps for key in KEYS)
                for mode, settings in MODES.items():
                    settings += "SET join_collapse_limit = 1; SET lakehouse.plan_rows_mode = metadata; "
                    for switch in ("", OFF):
                        assert counted(settings + switch, query) == str(want), (face, mode, condition, switch)
                    count = skipped(settings, query)
                    assert count == (FILES - 1 if pruned else 0), (face, mode, condition, count)
                    plans += 1
            # Pin 4.
            for condition, stays in (("s.i = 3", False), ("s.i = ANY ('{3, 5}'::int[])", True)):
                query = f"SELECT count(*) FROM {face}few f WHERE (SELECT count(*) FROM {face}few s WHERE s.k = f.k AND {condition}) > 0"
                # A session that has not loaded the library plans its first statement without the rewrite.
                load = "DO $$ BEGIN PERFORM lakehouse.version(); END $$; "
                assert ("SubPlan" in sql(db, load + "EXPLAIN (COSTS OFF) " + query)) == stays, (face, condition)
                assert sql(db, load + query) == ("2" if stays else "1"), (face, condition)
        print(json.dumps({"in_list_join_pruning": "ok", "faces": len(faces), "icu": icu, "plans": plans}))


if __name__ == "__main__":
    name = f"in_list_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as tmp:
            main(name, Path(tmp))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
