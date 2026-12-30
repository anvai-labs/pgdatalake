#!/usr/bin/env python3
"""The managed face takes the runtime join filter (managed ⇄ foreign parity, PR 3b).

The tables, the fake origin and its delay knob are those of
fdw-join-pruning-check.py, which this file loads as a module: none of that
fixture's builders or helpers is written a second time. Each table is read
through a managed twin (USING lakehouse), and eight of them through a foreign
table too: for the two faces mixed (case 6), and where one case runs on both
faces (the DATE edges of case 2, 8f and 11). The filter is written once
(join_filter.c); this pins that the managed face's plug and the access method's
task loop give it what the foreign executor gives it, and decline where the
managed lifecycle asks.

Pins (the numbers are those of the comments in exercise()):
  1.  A parallel hash join over INT4: nine of the probe's twelve bounded
      files lie outside the merged range and are not read in any process;
      the leader's EXPLAIN shows the totals.
  1b. With the leader out of the build and the probe, the workers alone
      prune, and the leader's EXPLAIN shows their totals.
  1c. Three participants each read one delayed build file: only the merged
      range keeps all nine files of the probe.
  2.  Serial integer sets skip gaps through 256 observations when the
      projected columns convert exactly. At 257 observations, with a
      text projection or for DATE keys, range coverage keeps the gap.
      Two hash clauses prune by both ranges, and turning static row-group
      pruning off opts out.
  2b. A managed twin whose column order differs from its file's: the read
      and the bounds both go by column name, so it is pruned as the twin in
      the file's order is.
  3.  A two-level star join: two ranges AND on one probe.  JOIN_SEMI prunes;
      JOIN_LEFT and JOIN_ANTI keep the ordinary scan.
  4.  An InitPlan parameter on the build, in a serial plan and in a
      parallel one, whose workers launch.  Empty
      and all-NULL builds match nothing.
  5.  A rescan: a serial one retires pruning; a Gather rescan re-arms it and
      each pass skips its own files.
  6.  The faces mixed: a managed probe over a foreign build, and the reverse.
  7.  A cursor over a pruned plan.
  8.  What the managed face declines, each scan read in full and answering
      the same.  Through a managed CustomScan, each on a plan that is pruned
      once the decline is gone: a row this transaction staged in either
      table, a row it deleted (8a), row security (8c), a column of a
      user-defined type (8d).  The same with or without the decline, since
      its scan installs no base: a truncate intent (8a).  The staged write
      mode, on either side, published or not (8b).
  8e. Owner-rights views decline on either input.
  8f. A value its column cannot receive: on both faces, reading it raises an
      error, inside the join's range too, and a file or a row group the
      range hides is skipped with the bad values it holds.
  9.  A full-width serial scan without a pushed predicate stays a plain
      SeqScan. With a pushed predicate a full-width CustomScan can prune.
  10. A bound that hides every row of a probe which owes its first row: the
      scan reads again without the bound, and the sibling build executes.
      A DELETE after DECLARE and before FETCH can remove the files' last
      visible rows. The cursor still evaluates an erroring sibling build.
  11. More tasks than one window of the task step (128), on both faces: a
      serial scan that finds no kept task in a window asks again, and opens
      nothing the bounds drop.
"""

import importlib.util
import json
import os
import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "fdw_join_pruning", Path(__file__).with_name("fdw-join-pruning-check.py"))
pruning = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pruning)

MANAGED = "Custom Scan"
FOREIGN = "Foreign Scan"
COLUMNS = {
    "fact": "d_date_sk int, item_sk bigint, sale_date date, amt int, pad text",
    "dim_date": "d_date_sk int, d_date_sk_i8 bigint, d_date date, d_month int",
    "dim_item": "i_item_sk bigint, i_item_sk_i4 int, i_cat int",
    "fact2": "k int, v int",
    "dim2": "k int",
    "fact3": "k int, v int, w int",
    "dim_throw": "k int, pad text",
    "dim_keep": "k int, pad text",
    "fact_wide": "k int, v int, w int",
    "dim_window": "k int, pad text",
    "fact_day": "day date, v int, w int",
    "dim_day": "day date, v int, w int",
}
# fact3's files: the keys of fact2's, each file bounded on k alone
KEY_OF_FILE = {0: 250, 5: 250, 11: 250, 1: 450, 6: 450, 7: 450,
               2: 950, 3: 950, 8: 950, 4: 1300, 9: 1300, 10: 1300}


def extra_tables(root, db, objects):
    """Add the probe and single-key builds used by the first-row guards."""
    import pyarrow as pa
    from uuid import uuid4

    files = []
    for f in range(12):
        key = KEY_OF_FILE[f]
        files.append((f"part-{f:02d}.parquet", [
            pa.array([key] * 10 + [None] * 10, type=pa.int32()),
            pa.array([f * 1000 + r for r in range(10)] + [f * 1000 + 10 + r for r in range(10)],
                     type=pa.int32()),
            pa.array([r % 7 for r in range(20)], type=pa.int32()),
        ], ({1: pruning.enc_i32(key)}, {1: pruning.enc_i32(key)})))
    tables = {
        "fact3": ([pruning.fid("k", pa.int32(), 1), pruning.fid("v", pa.int32(), 2),
                   pruning.fid("w", pa.int32(), 3)],
                  [{"id": 1, "name": "k", "required": False, "type": "int"},
                   {"id": 2, "name": "v", "required": False, "type": "int"},
                   {"id": 3, "name": "w", "required": False, "type": "int"}], files),
        "dim_throw": ([pruning.fid("k", pa.int32(), 1), pruning.fid("pad", pa.string(), 2)],
                      [{"id": 1, "name": "k", "required": False, "type": "int"},
                       {"id": 2, "name": "pad", "required": False, "type": "string"}],
                      [("dt-0.parquet", [pa.array([6001], type=pa.int32()),
                                         pa.array(["x"], type=pa.string())], None)]),
    }
    fields, schema, _ = tables["dim_throw"]
    tables["dim_keep"] = (fields, schema, [
        ("dk-0.parquet", [pa.array([250], type=pa.int32()),
                         pa.array(["x"], type=pa.string())], None),
    ])
    # fact_wide: three hundred files of one key each (file f holds key f), so a
    # serial scan meets a second window of the task step; dim_window holds two keys.
    wide_files = [(f"part-{f:03d}.parquet",
                   [pa.array([f, f], type=pa.int32()),
                    pa.array([f * 10, f * 10 + 1], type=pa.int32()),
                    pa.array([0, 1], type=pa.int32())],
                   ({1: pruning.enc_i32(f)}, {1: pruning.enc_i32(f)})) for f in range(300)]
    tables["fact_wide"] = ([pruning.fid("k", pa.int32(), 1), pruning.fid("v", pa.int32(), 2),
                            pruning.fid("w", pa.int32(), 3)],
                           [{"id": 1, "name": "k", "required": False, "type": "int"},
                            {"id": 2, "name": "v", "required": False, "type": "int"},
                            {"id": 3, "name": "w", "required": False, "type": "int"}], wide_files)
    tables["dim_window"] = ([pruning.fid("k", pa.int32(), 1), pruning.fid("pad", pa.string(), 2)],
                          [{"id": 1, "name": "k", "required": False, "type": "int"},
                           {"id": 2, "name": "pad", "required": False, "type": "string"}],
                          [("dw-0.parquet", [pa.array([200, 250], type=pa.int32()),
                                             pa.array(["a", "b"], type=pa.string())], None)])
    # fact_day: ten files of one day each (file f holds Unix day 100 + f);
    # dim_day's lowest and highest keys are the only days of files 3 and 6.
    day_fields = [pruning.fid("day", pa.date32(), 1), pruning.fid("v", pa.int32(), 2),
                  pruning.fid("w", pa.int32(), 3)]
    day_schema = [{"id": 1, "name": "day", "required": False, "type": "date"},
                  {"id": 2, "name": "v", "required": False, "type": "int"},
                  {"id": 3, "name": "w", "required": False, "type": "int"}]
    tables["fact_day"] = (day_fields, day_schema, [
        (f"part-{f}.parquet", [pa.array([100 + f] * 2, type=pa.int32()).cast(pa.date32()),
                               pa.array([f, 10 * f], type=pa.int32()),
                               pa.array([0, 0], type=pa.int32())],
         ({1: pruning.enc_i32(100 + f)}, {1: pruning.enc_i32(100 + f)})) for f in range(10)])
    tables["dim_day"] = (day_fields, day_schema, [
        ("dy-0.parquet", [pa.array([103, 106], type=pa.int32()).cast(pa.date32()),
                          pa.array([1, 1], type=pa.int32()),
                          pa.array([0, 0], type=pa.int32())], None)])
    for name, (fields, ice, files) in tables.items():
        directory = root / name
        directory.mkdir()
        location = f"s3://warehouse/{db}/{name}"
        pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files)
        for path in directory.iterdir():
            objects[f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
        objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = json.dumps({
            "metadata-location": f"{location}/metadata.json",
            "metadata": json.loads((directory / "metadata.json").read_bytes()),
        }).encode()


def scans(plan, node_type, relation):
    return [n for n in pruning.iter_plans(plan)
            if n.get("Node Type") == node_type and n.get("Relation Name") == relation]


def one(plan, node_type, relation):
    found = scans(plan, node_type, relation)
    assert len(found) == 1, (relation, node_type, found)
    return found[0]


def pruned(plan):
    """The scans a completed build bounds, as 'face:relation'."""
    return sorted(f"{'managed' if n['Node Type'] == MANAGED else 'foreign'}:{n['Relation Name']}"
                  for n in pruning.iter_plans(plan)
                  if n.get("Node Type") in (MANAGED, FOREIGN)
                  and n.get("Iceberg completed join bound") is True)


def parallel_shapes(plan, label):
    nodes = list(pruning.iter_plans(plan))
    assert any(n["Node Type"] == "Hash Join" and n.get("Parallel Aware") for n in nodes), (label, plan)
    gather = [n for n in nodes if n["Node Type"] == "Gather"]
    assert gather and gather[0].get("Workers Launched", 0) >= 1, (label, plan)


def exercise(db, directory, *, stock=False):
    def attach(name, columns, source, *, staged=False):
        # Fixture identifiers only. Stock PG19 configures staged writes after attachment.
        mode = "staged" if staged else "cow"
        options = "" if stock else f" WITH (write_mode='{mode}')"
        ddl = (f"CREATE TABLE {name} ({columns}) USING lakehouse{options}; "
               f"SELECT lakehouse.attach_table('{name}', '{db}.{source}', 'catalog'); ")
        if stock and staged:
            ddl += f"SELECT lakehouse.set_table_option('{name}', 'write_mode', 'staged'); "
        return ddl


    objects, fact2_sum = pruning.build_tables(directory, db)
    extra_tables(directory, db, objects)
    delays = {}
    with pruning.delayed_origins(objects, delays) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            {"CREATE EXTENSION lakehouse_managed;" if stock else ""}
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        """)
        for name, columns in COLUMNS.items():
            sql(db, attach(name, columns, name))
        for name in ("fact", "dim_date", "fact_wide", "dim_window", "fact_day", "dim_day"):
            sql(db, f"CREATE FOREIGN TABLE f_{name} ({COLUMNS[name]}) SERVER catalog "
                    f"OPTIONS (table '{db}.{name}');")
        sql(db, "ANALYZE")


        ex = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
        # The foreign fixture's settings: estimates only, so small dimensions
        # drive a real parallel hash build.
        preload = "DO $$ BEGIN PERFORM lakehouse.version(); END $$; "
        estimate = preload + "SET lakehouse.stats_source=dynamic; SET lakehouse.plan_rows_scale=128; "
        parallel = estimate + (
            "SET enable_nestloop = off; SET enable_mergejoin = off; "
            "SET enable_parallel_hash = on; SET max_parallel_workers_per_gather = 2; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
            "SET min_parallel_table_scan_size = 0; "
        )
        serial = estimate + (
            "SET enable_nestloop = off; SET enable_mergejoin = off; "
            "SET max_parallel_workers_per_gather = 0; "
        )
        assert sql(db, preload + "SHOW lakehouse.join_key_pruning") == "on"
        off, on = "SET lakehouse.join_key_pruning = off; ", ""
        serial_skipped = rescan_skipped = None
        q_par = ("SELECT count(*), sum(f.amt), min(f.d_date_sk), max(f.d_date_sk) "

                 "FROM fact f JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
                 "WHERE d.d_month IN (1, 2)")
        want_par = "6|1566403|250|450"
        dd = {f"/warehouse/{db}/dim_date/dd-0.parquet": 0.25,
              f"/warehouse/{db}/dim_date/dd-1.parquet": 0.60}

        # The managed probe must skip a gap even beyond 64 observations.
        # Both matching keys precede the negative, nonmatching keys.
        sql(db, attach("dim_wide", "k int, v bigint, pos int", "dim_wide"))
        gap = ("GET", f"/warehouse/{db}/fact/part-03.parquet")
        for size in (65, 256, 257):
            sparse = ("SELECT count(*), sum(f.amt) FROM fact f JOIN dim_wide d "
                      f"ON f.d_date_sk = d.k WHERE d.pos BETWEEN 1 AND {size}")
            calls.clear()
            assert sql(db, serial + off + sparse) == "6|1566403"
            assert gap in calls, size
            calls.clear()
            assert sql(db, serial + sparse) == "6|1566403"
            node = one(json.loads(sql(db, serial + ex + sparse))[0]["Plan"], MANAGED, "fact")
            assert node.get("Iceberg observed join keys") == size, node
            assert node.get("Iceberg sparse projection checks") == int(size <= 256), node
            assert (gap in calls) == (size > 256), (size, node)

        # 1. Parallel Hash Join over INT4.  Each dim_date file is read by one
        #    participant and the 450 file is the late producer: files 0, 1 and
        #    5..11 lie outside the union [250, 450]; file 3 lies inside it.
        calls.clear()
        assert sql(db, parallel + off + q_par) == want_par
        gets_off = pruning.count_data_gets(calls, db, "fact")
        delays.update(dd)
        try:
            assert sql(db, parallel + on + q_par) == want_par, "parallel union lost rows"
            par_plan = json.loads(sql(db, parallel + on + ex + q_par))[0]["Plan"]
        finally:
            delays.clear()
        parallel_shapes(par_plan, "parallel")
        node = one(par_plan, MANAGED, "fact")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join") == 9, node
        assert node.get("Iceberg sparse projection checks") == 0, node
        calls.clear()
        assert sql(db, parallel + on + q_par) == want_par
        gets_on = pruning.count_data_gets(calls, db, "fact")
        assert gets_on * 2 < gets_off, (gets_on, gets_off)

        # 1b. The leader stays out of the build and the probe: the workers
        #     alone prune, and the leader's EXPLAIN shows their totals.
        delays.update(dd)
        try:
            no_leader = parallel + "SET parallel_leader_participation = off; "
            assert sql(db, no_leader + on + q_par) == want_par
            no_lead = json.loads(sql(db, no_leader + on + ex + q_par))[0]["Plan"]
        finally:
            delays.clear()
        parallel_shapes(no_lead, "workers only")
        node = one(no_lead, MANAGED, "fact")
        assert node.get("Iceberg observed join keys") == 2, node
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join") == 9, node

        # 1c. Three participants read one delayed build file each: only the
        #     merged range keeps all nine files of fact2.
        q_union = "SELECT count(*), sum(f.v) FROM fact2 f JOIN dim2 d ON f.k = d.k WHERE d.k >= 250"
        want_union = f"90|{fact2_sum}"
        assert sql(db, parallel + off + q_union) == want_union
        for path, delay in ((f"/warehouse/{db}/dim2/d2-0.parquet", 0.05),
                            (f"/warehouse/{db}/dim2/d2-1.parquet", 0.20),
                            (f"/warehouse/{db}/dim2/d2-2.parquet", 0.40)):
            delays[path] = delay
        try:
            for _ in range(3):
                assert sql(db, parallel + on + q_union) == want_union, ("three-way union lost rows",)
            union_plan = json.loads(sql(db, parallel + on + ex + q_union))[0]["Plan"]
            assert sql(db, parallel + "SET parallel_leader_participation = off; "
                      + on + q_union) == want_union
        finally:
            delays.clear()
        parallel_shapes(union_plan, "union")
        node = one(union_plan, MANAGED, "fact2")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join") == 3, node

        # 2. The integer set skips file 3 inside [250, 450]. Projecting
        # text keeps the range. A serial probe can open file 0 before EOF.
        for label, q, want in [
            ("serial_int4", q_par, "6|1566403|250|450"),
            ("serial_int4_eq_int8",
             "SELECT count(*), sum(f.amt) FROM fact f JOIN dim_date d "
             "ON f.d_date_sk = d.d_date_sk_i8 WHERE d.d_month IN (1, 2)",
             "6|1566403"),
            ("serial_int8_eq_int4",
             "SELECT count(*), sum(f.amt) FROM fact f JOIN dim_item i "
             "ON f.item_sk = i.i_item_sk_i4 WHERE i.i_cat = 10",
             "14|1626783"),
            ("serial_date",
             "SELECT count(*), sum(f.amt), min(f.sale_date)::text, max(f.sale_date)::text "
             "FROM fact f JOIN dim_date d ON f.sale_date = d.d_date "
             "WHERE d.d_month IN (1, 2)",
             "10|1578803|1969-07-10|1969-10-18"),
            ("serial_text",
             "SELECT count(*), sum(f.amt), sum(length(f.pad)) > 0 FROM fact f JOIN dim_date d "
             "ON f.d_date_sk = d.d_date_sk WHERE d.d_month IN (1, 2)",
             "6|1566403|t"),
        ]:

            assert sql(db, serial + off + q) == want, label
            calls.clear()
            assert sql(db, serial + on + q) == want, label
            sparse_date_key = label in ("serial_int4", "serial_int4_eq_int8")
            if sparse_date_key or label == "serial_text":
                assert (gap in calls) == (label == "serial_text"), label
            node = one(json.loads(sql(db, serial + on + ex + q))[0]["Plan"], MANAGED, "fact")
            assert node.get("Iceberg completed join bound") is True, (label, node)
            expected = (9, 10) if sparse_date_key else (8, 9)
            assert node.get("Iceberg files skipped by join") in expected, (label, node)
            if label == "serial_int4":
                serial_skipped = node["Iceberg files skipped by join"]

        # The edges of a DATE range, on both faces: the build's lowest and
        # highest days are each the only day of a probe file, and are read.
        for face, prefix, node_type in (("managed", "", MANAGED), ("foreign", "f_", FOREIGN)):
            q = (f"SELECT count(*), sum(f.v) FROM {prefix}fact_day f "
                 f"JOIN {prefix}dim_day d ON f.day = d.day")
            for mode, gucs in (("serial", serial), ("parallel", parallel)):
                assert sql(db, gucs + off + q) == sql(db, gucs + on + q) == "4|99", (face, mode)
                node = one(json.loads(sql(db, gucs + on + ex + q))[0]["Plan"], node_type, prefix + "fact_day")
                assert node.get("Iceberg completed join bound") is True, (face, mode, node)
                assert node.get("Iceberg files skipped by join") in ((5, 6) if mode == "serial" else (6,)), \
                    (face, mode, node)

        # A two-key join prunes by both ranges.
        multi = ("SELECT count(*), sum(f.amt) FROM fact f JOIN dim_date d "
                 "ON f.d_date_sk = d.d_date_sk AND f.sale_date = d.d_date "
                 "WHERE d.d_month IN (1,2)")
        for label, gucs in (("serial", serial), ("parallel", parallel)):
            assert sql(db, gucs + off + multi) == sql(db, gucs + multi) == "2|1554003", label
            node = one(json.loads(sql(db, gucs + ex + multi))[0]["Plan"], MANAGED, "fact")
            assert node.get("Iceberg completed join bound") is True, (label, node)
            assert node.get("Iceberg files skipped by join") >= 8, (label, node)
        # Turning off static row-group pruning opts out of runtime narrowing.
        node = one(json.loads(sql(db, parallel + "SET lakehouse.rowgroup_pruning = off; "
                              + ex + q_par))[0]["Plan"], MANAGED, "fact")
        assert "Iceberg completed join bound" not in node, node

        # 2b. A managed twin whose column order differs from its file's: the
        #     read and the bounds both go by column name, so it is pruned as
        #     the twin in the file's order is, and answers the same.
        sql(db, attach("fact_ord", "item_sk bigint, d_date_sk int, amt int, pad text, sale_date date", "fact"))
        q_ord = q_par.replace("fact f", "fact_ord f")
        assert sql(db, serial + off + q_ord) == sql(db, serial + q_ord) == want_par
        node = one(json.loads(sql(db, serial + ex + q_ord))[0]["Plan"], MANAGED, "fact_ord")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join") in (9, 10), node

        # 3. A two-level star join: the upper key reaches fact through one
        #    intermediate hash join, and the two ranges AND on one probe.
        q_star = (
            "SELECT count(*), sum(s.amt) "
            "FROM (SELECT f.item_sk, f.amt FROM fact f "
            "      JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "      WHERE d.d_month IN (1, 2)) s "
            "JOIN dim_item i ON s.item_sk = i.i_item_sk "
            "WHERE i.i_cat = 10"
        )
        for label, gucs, skipped in (("star_parallel", parallel, 11), ("star_serial", serial, 10)):
            fixed = gucs + "SET join_collapse_limit = 1; "
            assert sql(db, fixed + off + q_star) == sql(db, fixed + q_star) == "2|1554003", label
            plan = json.loads(sql(db, fixed + ex + q_star))[0]["Plan"]
            node = one(plan, MANAGED, "fact")
            assert node.get("Iceberg completed join bound") is True, (label, node)
            assert node.get("Iceberg files skipped by join") >= skipped, (label, node)

        # JOIN_SEMI prunes; LEFT and ANTI keep the ordinary scan.
        q_semi = ("SELECT count(*), sum(f.amt) FROM fact f "
                  "WHERE EXISTS (SELECT 1 FROM dim_date d "
                  "              WHERE d.d_date_sk = f.d_date_sk AND d.d_month = 1)")
        assert sql(db, parallel + off + q_semi) == sql(db, parallel + q_semi) == "3|781201"
        semi = json.loads(sql(db, parallel + ex + q_semi))[0]["Plan"]
        assert any(n.get("Join Type") == "Semi" for n in pruning.iter_plans(semi)), semi
        assert pruned(semi) == ["managed:fact"], semi
        for label, q in [
            ("left", "SELECT count(*), count(d.d_date_sk) FROM fact f "
                     "LEFT JOIN dim_date d ON f.d_date_sk = d.d_date_sk AND d.d_month = 1"),
            ("anti", "SELECT count(*) FROM fact f "
                     "WHERE NOT EXISTS (SELECT 1 FROM dim_date d "
                     "                  WHERE d.d_date_sk = f.d_date_sk AND d.d_month = 1)"),
        ]:
            want = sql(db, parallel + off + q)
            assert sql(db, parallel + q) == want, (label, want)
            assert pruned(json.loads(sql(db, parallel + ex + q))[0]["Plan"]) == [], label

        # 4. An InitPlan parameter on the build scan, in a serial plan.
        q_init = ("SELECT count(*), sum(f.amt) FROM fact f "
                  "JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
                  "WHERE d.d_month = (SELECT min(d_month) FROM dim_date WHERE d_month > 0)")
        assert sql(db, serial + off + q_init) == sql(db, serial + q_init) == "3|781201"
        init_plan = json.loads(sql(db, serial + ex + q_init))[0]["Plan"]
        assert pruned(init_plan) == ["managed:fact"], init_plan
        # The init plan's managed read leaves the statement its workers, and
        # the parallel probe is pruned.
        assert sql(db, parallel + q_init) == "3|781201"
        with_workers = json.loads(sql(db, parallel + ex + q_init))[0]["Plan"]
        assert all(n["Workers Launched"] > 0 for n in pruning.iter_plans(with_workers)
                   if n["Node Type"] == "Gather"), with_workers
        assert pruned(with_workers) == ["managed:fact"], with_workers

        # Empty and all-NULL builds match nothing.
        for pred in ("d.d_month = -1", "d.d_month = 3"):
            empty = ("SELECT count(*) FROM fact f JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
                     f"WHERE {pred}")
            for gucs in (parallel, serial):
                assert sql(db, gucs + off + empty) == sql(db, gucs + empty) == "0", pred

        # 5. Each pass of a rescan must use its own parameter's keys.
        q_rescan = (
            "SELECT m.mo, r.tot FROM (VALUES (1), (2)) m(mo) CROSS JOIN LATERAL ("
            "  SELECT coalesce(sum(f.amt), 0) AS tot FROM fact f "
            "  JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
            "  WHERE d.d_month = (SELECT m.mo OFFSET 0) LIMIT 1) r ORDER BY m.mo"
        )
        want_rescan = "1|781201\n2|785202"
        for label, gucs in (("serial", serial), ("parallel", parallel)):
            gucs += "SET enable_material=off; "
            assert sql(db, gucs + off + q_rescan) == want_rescan, label
            assert sql(db, gucs + q_rescan) == want_rescan, label
            plan = json.loads(sql(db, gucs + ex + q_rescan))[0]["Plan"]
            node = one(plan, MANAGED, "fact")
            if label == "parallel":
                parallel_shapes(plan, "rescan")
                assert node.get("Iceberg completed join bound") is True, node
                assert node.get("Iceberg files skipped by join") == 22, node
                assert node.get("Iceberg observed join keys") == 2, node
                rescan_skipped = node["Iceberg files skipped by join"]

                assert any(n["Node Type"] == "Gather" and n["Actual Loops"] == 2
                           for n in pruning.iter_plans(plan)), plan
            else:
                # A serial rescan retires pruning for the rest of the scan.
                assert node.get("Iceberg completed join bound") is False, ("rescan must retire", node)

        # 6. The faces mixed: the filter is written once, so a build of one
        #    face bounds a probe of the other.
        for label, q, expected in (
                ("managed probe, foreign build", q_par.replace("dim_date d", "f_dim_date d"),
                 ["managed:fact"]),
                ("foreign probe, managed build", q_par.replace("fact f", "f_fact f"),
                 ["foreign:f_fact"])):
            assert sql(db, serial + off + q) == sql(db, serial + q) == want_par, label
            plan = json.loads(sql(db, serial + ex + q))[0]["Plan"]
            assert pruned(plan) == expected, (label, plan)

        # A managed build supplies ordinary scalar coverage to a foreign probe.
        # It does not participate in paired FDW pruning.
        sql(db, attach("dim_pair", "k int, v bigint, pos int", "dim_pair"))
        mixed = ("SET lakehouse.plan_rows_scale=1; SELECT count(*) FROM f_fact f WHERE EXISTS "
                 "(SELECT 1 FROM dim_pair d WHERE f.d_date_sk=d.k AND f.item_sk=d.v AND d.pos<=64)")
        calls.clear()
        assert sql(db, serial + mixed) == "0"
        assert ("GET", f"/warehouse/{db}/fact/part-02.parquet") in calls

        # 7. A cursor over a pruned plan answers the same.
        cursor = "BEGIN; DECLARE c CURSOR FOR " + q_par + "; FETCH ALL c; CLOSE c; COMMIT;"
        assert sql(db, serial + cursor) == sql(db, serial + off + cursor) == want_par

        # 8. What the managed face declines.  The query is one whose managed
        #    probe is pruned (case 2); each decline is read in full.  A
        #    statement that opens a transaction leaves it for ROLLBACK.
        def declined(label, q, before="", probe=("fact",)):
            end = "; ROLLBACK;" if before else ""
            want = sql(db, serial + off + before + q + end)
            assert sql(db, serial + before + q + end) == want, (label, want)
            plan = json.loads(sql(db, serial + before + ex + q + end))[0]["Plan"]
            # the plan reads the probe through the CustomScan that carries the filter
            assert any(scans(plan, MANAGED, name) for name in probe), (label, plan)
            assert pruned(plan) == [], (label, plan)


        # 8a. A row this transaction staged or deleted, in either table, or a
        #     truncate this transaction: state only the leader can see.
        declined("a staged row in the probe", q_par,
                 "BEGIN; INSERT INTO fact VALUES (950, 2010, '1970-01-01', 1, 'x'); ")
        declined("a staged row in the build", q_par,
                 "BEGIN; INSERT INTO dim_date VALUES (950, 950, '1970-01-01', 1); ")
        declined("a deleted row in the probe", q_par,
                 "BEGIN; DELETE FROM fact WHERE d_date_sk = 250; ")
        declined("a truncate of the probe's table", q_par, "BEGIN; TRUNCATE fact; ")

        # 8b. The staged write mode, on either side: such a scan takes no part
        #     (managed_may_take_part), as it can have rows beside its files.
        #     First with files that the filter would skip, then with rows alone.
        for name in ("fact", "dim_date"):
            sql(db, attach(f"{name}_pub", f"LIKE {name}", name, staged=True) +
                    f"SELECT lakehouse.adopt_base('{name}_pub');")
        declined("staged write mode with files, the probe", q_par.replace("fact f", "fact_pub f"), probe=("fact_pub",))
        declined("staged write mode with files, the build", q_par.replace("dim_date d", "dim_date_pub d"))
        sql(db, attach("dim_staged", "d_date_sk int, d_date_sk_i8 bigint, d_date date, d_month int",
                       "dim_staged", staged=True) +
                "INSERT INTO dim_staged VALUES (250, 250, '1969-07-10', 1), (450, 450, '1969-10-18', 2);")
        declined("staged write mode, the build", q_par.replace("dim_date d", "dim_staged d"))
        assert sql(db, serial + off + q_par.replace("dim_date d", "dim_staged d")) == want_par
        sql(db, attach("fact_staged", "d_date_sk int, item_sk bigint, sale_date date, amt int, pad text",
                       "fact_staged", staged=True) +
                "INSERT INTO fact_staged VALUES (250, 2010, '1970-01-01', 5, 'x'), "
                "(450, 2011, '1970-01-02', 7, 'y'), (999, 2012, '1970-01-03', 11, 'z');")
        q_staged = q_par.replace("fact f", "fact_staged f")
        assert sql(db, serial + off + q_staged) == "2|12|250|450"
        assert sql(db, serial + q_staged) == "2|12|250|450"
        staged_plan = json.loads(sql(db, serial + ex + q_staged))[0]["Plan"]
        assert len(scans(staged_plan, "Custom Scan", "fact_staged")) == 1, staged_plan
        assert pruned(staged_plan) == [], staged_plan


        # 8c. Row security: a policy is not evaluated on a hidden row.
        sql(db, "ALTER TABLE fact ENABLE ROW LEVEL SECURITY; CREATE POLICY jp_all ON fact USING (true)")
        declined("row security", q_par)
        sql(db, "DROP POLICY jp_all ON fact; ALTER TABLE fact DISABLE ROW LEVEL SECURITY;")


        # 8d. A column of a type that is not built in can run its declared
        #     input function while a row is converted.
        sql(db, "CREATE DOMAIN jp_dom AS int; " +
            attach("fact_dom", "d_date_sk int, item_sk bigint, sale_date date, amt jp_dom, pad text", "fact"))
        declined("user-defined column type",
                 q_par.replace("fact f", "fact_dom f").replace("sum(f.amt)", "sum(f.amt::int)"),
                 probe=("fact_dom",))

        # 8e. An ordinary view supplies a checkAsUser on its base RTE.
        sql(db, "CREATE VIEW fact_view AS SELECT * FROM fact; "
                "CREATE VIEW dim_date_view AS SELECT * FROM dim_date;")
        for label, query in (
            ("owner-rights view as probe", q_par.replace("FROM fact f", "FROM fact_view f")),
            ("owner-rights view as build", q_par.replace("JOIN dim_date d", "JOIN dim_date_view d")),
        ):
            declined(label, query)
            assert sql(db, parallel + on + query) == want_par, label
            plan = json.loads(sql(db, parallel + on + ex + query))[0]["Plan"]
            parallel_shapes(plan, label)
            assert pruned(plan) == [], (label, plan)

        # 8f. A valid Iceberg int overflows the smallint projection. The bad
        # file holds keys between 250 and 450. A build of both keys reads it
        # and fails; a build of 450 alone leaves it outside the range, so it
        # is skipped, as a WHERE clause on the key would skip it. The second
        # table omits the bad file's bounds: only row groups can be skipped.
        for source in ("conversions", "conversions_rg"):
            managed = f"managed_{source}"
            sql(db, attach(managed, "d_date_sk int, amt smallint, pad text", source))
            foreign = f"f_{source}"
            sql(db, f"CREATE FOREIGN TABLE {foreign} (d_date_sk int, amt smallint, pad text) "
                    f"SERVER catalog OPTIONS (table '{db}.{source}');")
            for probe in (managed, foreign):
                join = (f" FROM {probe} f JOIN dim_date d ON f.d_date_sk = d.d_date_sk "
                        "WHERE d.d_month ")
                amounts = "SELECT sum(f.amt)" + join
                for mode in (off, on):
                    sql(db, serial + mode + amounts + "IN (1, 2)", error="22003")
                sql(db, serial + off + amounts + "= 2", error="22003")
                assert sql(db, serial + on + amounts + "= 2") == "3", probe
                assert sql(db, serial + on + f"SELECT sum(amt) FROM {probe} WHERE d_date_sk = 450") == "3", probe
            # A column nothing reads is not converted.
            count = f"SELECT count(*) FROM {managed} f JOIN dim_date d ON f.d_date_sk = d.d_date_sk WHERE d.d_month = 2"
            assert sql(db, serial + off + count) == sql(db, serial + on + count) == "3"
            node = one(json.loads(sql(db, serial + on + ex + count))[0]["Plan"],
                       MANAGED, managed)
            assert node.get("Iceberg completed join bound") is True, node

        # Each decline is gone and the same plan is pruned again.
        assert pruned(json.loads(sql(db, serial + ex + q_par))[0]["Plan"]) == ["managed:fact"]

        # 9. A full-width serial scan without a pushed predicate keeps
        #    the ordinary SeqScan. Predicate pushdown can enable a
        #    full-width CustomScan that takes the same join filter.
        full = json.loads(sql(db, serial + ex + q_union))[0]["Plan"]
        assert len(scans(full, "Seq Scan", "fact2")) == 1, full
        assert pruned(full) == [], full
        assert sql(db, serial + q_union) == want_union

        full_predicate = (
            "SELECT count(*), sum(f.v) FROM fact2 f JOIN dim2 d ON f.k = d.k "
            "WHERE f.v >= 0 AND d.k BETWEEN 250 AND 450"
        )
        assert sql(db, serial + on + full_predicate) == sql(db, serial + off + full_predicate)
        plan = json.loads(sql(db, serial + on + ex + full_predicate))[0]["Plan"]
        node = one(plan, MANAGED, "fact2")
        assert node.get("Iceberg completed join bound") is True, node
        assert node.get("Iceberg files skipped by join", 0) > 0, node

        # 10. A sibling build must still execute when a bound hides every
        #     probe row.  The upper join builds dim_throw, whose one key lies
        #     outside every file of fact3; the lower join, peeking at its
        #     outer before it builds the grouped sibling, would take the
        #     pruned scan for an empty table.  The probe owes its first row
        #     and reads again without the bound.
        guarded = ("SELECT f.v, g.m FROM (fact3 f JOIN (SELECT k, max(k) AS m FROM dim2 GROUP BY k) g "
                   "ON f.k = g.k) JOIN dim_throw d ON f.k = d.k")
        fixed = serial + "SET join_collapse_limit = 1; SET enable_hashagg = off; "
        assert sql(db, fixed + off + guarded) == sql(db, fixed + guarded) == ""
        guarded_plan = json.loads(sql(db, fixed + ex + guarded))[0]["Plan"]
        node = one(guarded_plan, MANAGED, "fact3")
        assert node.get("Iceberg files skipped by join") == 12, node
        assert node.get("Iceberg retried empty bound probe") is True, node
        assert node.get("Iceberg completed join bound") is False, node
        assert any(n["Node Type"] == "Aggregate" and n["Actual Loops"] == 1

                   for n in pruning.iter_plans(guarded_plan)), guarded_plan


        # A cursor's CustomScan opens after DECLARE. DELETE tombstones all
        # rows of the files kept by the upper hash bound. The lower build
        # still has to run and raise its division-by-zero error.
        cursor_guarded = guarded.replace("max(k)", "max(1/(k-k))").replace(
            "JOIN dim_throw", "JOIN dim_keep")
        for mode in (off, on):
            sql(db, fixed + mode + "BEGIN; "
                f"DECLARE c CURSOR FOR {cursor_guarded}; "
                "DELETE FROM fact3 WHERE k = 250 OR k IS NULL; "
                "FETCH ALL FROM c; ROLLBACK;", error="22012")

        # 11. More tasks than one window of the task step (128): a serial
        #     scan that finds no kept task in a window asks again, and opens
        #     nothing that the bounds drop, on either face.  The build holds
        #     keys 200 and 250 of three hundred single-key files: the first
        #     window is passed completely, and the task after it is dropped
        #     too.  At the tables' own size the planner makes the wide table
        #     the probe; the row scale the other cases use would make it the
        #     build instead (a hash of a few scaled rows fits in work_mem).
        #     A serial hash join may pull the probe's first
        #     row before its build ends.  That pull cannot use the join's
        #     own bound, so the file it opens (part-000) is read unpruned.
        #     Both faces skip every other file except the two matching keys.
        wide_opened = {}
        wide_settings = (preload + "SET lakehouse.stats_source=dynamic; "
                         "SET enable_nestloop = off; SET enable_mergejoin = off; "
                         "SET max_parallel_workers_per_gather = 0; ")
        for label, node_type, relation, wide in (
                ("managed", MANAGED, "fact_wide",
                 "SELECT count(*), sum(f.v) FROM fact_wide f JOIN dim_window d ON f.k = d.k"),
                ("foreign", FOREIGN, "f_fact_wide",
                 "SELECT count(*), sum(f.v) FROM f_fact_wide f JOIN f_dim_window d ON f.k = d.k")):
            want_wide = sql(db, wide_settings + off + wide)
            assert want_wide == "4|9002", (label, want_wide)
            calls.clear()
            assert sql(db, wide_settings + wide) == want_wide, label
            opened = sorted(set(int(m.group(1)) for (mth, path) in calls if mth == "GET"
                                for m in [re.search(r"/fact_wide/part-(\d+)\.parquet$", path)] if m))
            assert opened == [f for f in opened if f in (0, 200, 250)], (
                label, "a task the bounds drop was opened", opened[:6])
            assert 128 not in opened, (label, "the task after an empty window was opened without a decision",
                                       opened[:6])
            wide_node = one(json.loads(sql(db, wide_settings + ex + wide))[0]["Plan"], node_type, relation)
            assert wide_node.get("Iceberg completed join bound") is True, (label, wide_node)
            assert wide_node.get("Iceberg files skipped by join") in (297, 298), (label, wide_node)
            wide_opened[label] = len(opened)

        print(json.dumps({
            "case": "managed-join-pruning",
            "parallel_fact_gets_off": gets_off,
            "parallel_fact_gets_on": gets_on,
            "parallel_files_skipped": one(par_plan, MANAGED, "fact").get("Iceberg files skipped by join"),
            "union_files_skipped": one(union_plan, MANAGED, "fact2").get("Iceberg files skipped by join"),
            "serial_files_skipped": serial_skipped,
            "rescan_files_skipped": rescan_skipped,
            "empty_probe_retried": True,
            "wide_files_opened": wide_opened,

            "all_checks_passed": True,
        }), flush=True)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--stock", action="store_true", help="use the stock PostgreSQL 19 extension pair")
    args = parser.parse_args()
    db = f"mjp_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory), stock=args.stock)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
