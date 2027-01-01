#!/usr/bin/env python3
"""One EXPLAIN report for both table faces of a lakehouse scan.

A lakehouse table has two faces: the foreign table and the managed table
(`USING lakehouse`).  Both report a scan through one module (scan_report.c),
under one set of names.  This pins, on one query run
on each face, that:

  1. the shared facts carry the same names and the same values on both
     faces: the files examined, the task count, where the table's catalog
     answer came from, and the join filter's lines
     (the files skipped by the join are 9 or 10 on each face: a serial hash
     join may pull one probe tuple before its build);
  2. the plan-side line is one line, `Lakehouse Projection`, with the same
     text on both faces, and the foreign face's `Projection` and `Pushdown`
     are gone;
  3. the managed face's own three names and its column count are gone;
  4. only probes report the sparse projection check count. Both faces
     omit the pruned line when static pruning excludes no files;
  5. telemetry records each scan of either face under the same keys, and the
     values of the two faces agree but for the probe tuple named in 1;
  6. a record says what applied to its scan: each setting, the columns' widths
     and nullability, no static pruning when the switch is off,
     and the join settings captured at executor start in a cursor.
     A scan that opened no published files has none, a heap table beside the
     scans is none, and the list ends at 32 scans of either face.

Further statements pin the text of the projection line: a name that holds a
quote is escaped on each face, and on the foreign face every column, no
column, and a dropped column, which is neither named nor counted.

The tables and the fake origin are those of fdw-join-pruning-check.py, which
this file loads as a module.
"""
import importlib.util
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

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
}
SHARED = ("Iceberg files examined", "Iceberg scan tasks", "Iceberg rescan calls",
          "Iceberg table answer")
JOIN = ("Iceberg observed join keys", "Iceberg completed join bound",
        "Iceberg retried empty bound probe", "Iceberg files skipped by join",
        "Iceberg sparse projection checks")
MANAGED_OLD = ("Lakehouse Scan Tasks", "Lakehouse Files Examined", "Lakehouse Files Pruned",
               "Lakehouse Projected Columns")
FOREIGN_OLD = ("Projection", "Pushdown")
JOINED = ("SELECT count(*), sum(f.amt) FROM {} f JOIN {} d "
          "ON f.d_date_sk = d.d_date_sk WHERE d.d_month IN (1, 2)")
PARALLEL = ("SET max_parallel_workers_per_gather = 2; SET min_parallel_table_scan_size = 0; "
            "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET enable_parallel_hash = on; ")


def walk(node):
    yield node
    for child in node.get("Plans", []) or []:
        yield from walk(child)


def scan(plan, node_type, relation):
    found = [n for n in walk(plan)
             if n.get("Node Type") == node_type and n.get("Relation Name") == relation]
    assert len(found) == 1, (relation, len(found))
    return found[0]


def plan_of(db, prefix, statement):
    return json.loads(sql(db, prefix + "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON) "
                                    + statement))[0]["Plan"]


def named_table(root, db, objects, name, columns):
    """Publish a one-row table of int columns under the given names."""
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{db}/{name}"
    pruning.write_iceberg_table(
        directory, location, uuid4(),
        [pruning.fid(column, pa.int32(), i) for i, column in enumerate(columns, 1)],
        [{"id": i, "name": column, "required": False, "type": "int"} for i, column in enumerate(columns, 1)],
        [("one.parquet", [pa.array([i], type=pa.int32()) for i in range(1, len(columns) + 1)], None)])
    for path in directory.iterdir():
        objects[f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes()),
    }).encode()


def recorded(db, statement, expected=None):
    """The scan records telemetry keeps for one statement."""
    sql(db, "TRUNCATE lakehouse.query_stats")
    result = sql(db, "SET lakehouse.telemetry = on; " + statement)
    if expected is not None:
        assert result == expected, (statement, result)
    events = sql(db, "SELECT reader_event FROM lakehouse.query_stats").splitlines()
    assert len(events) == 1, events
    return json.loads(events[0])


def check_record_facts(db, serial):
    """6.: facts both faces take from one place, so comparing them hides a loss."""
    # Every setting away from its default, one by one and then all.
    policy = {"read_window": "off", "parallel_small_ranges": True, "cache": False,
              "join_key_pruning": False, "top_n_pruning": True, "membership_reduction": False, "rowgroup_pruning": False, "read_coalescing": False}
    settings = {"read_window": "read_window_growth", "cache": "cache_max_bytes_kb"}
    for face, table in (("managed", "fact"), ("foreign", "f_fact")):
        total = f"SELECT sum(amt) FROM {table}"
        default = recorded(db, serial + total)["scans"][0]["policy"]
        assert set(default) == set(policy) and not any(default[k] == v for k, v in policy.items()), default
        assert default["cache"] is True, (face, default)
        every = ""
        for key, value in policy.items():
            # The scan reports a boolean cache policy on both faces.
            setting = "on" if value is True else "off"
            if key == "cache":
                setting = "0"
            change = f"SET lakehouse.{settings.get(key, key)} = {setting}; "
            every += change
            assert recorded(db, serial + change + total)["scans"][0]["policy"] == {**default, key: value}, (face, key)
        changed = recorded(db, serial + every + total)["scans"][0]["policy"]
        assert changed == policy and changed["cache"] is False, (face, changed)
        for mode in ("off", "on", "auto", "bulk", "budgeted"):
            one = recorded(db, serial + f"SET lakehouse.read_window_growth = {mode}; " + total)["scans"][0]
            assert one["policy"]["read_window"] == mode, (face, mode, one)
        # The width, the storage and the nullability of the columns read.
        whole = recorded(db, serial + f"SELECT * FROM {table}")["scans"][0]
        assert whole["projection"] == {"fixed_width_fields": 4, "variable_width_fields": 1,
                                       "nullable_fields": 5}, (face, whole)
        planned = json.loads(sql(db, serial + f"EXPLAIN (FORMAT JSON) SELECT * FROM {table}"))[0]["Plan"]
        assert whole["estimated_width_bytes"] == planned["Plan Width"] > 0, (face, whole, planned)
        assert whole["estimated_rows_per_scan"] == planned["Plan Rows"] > 0, (face, whole, planned)
        # A projection names the columns the plan asks for and no other.  Both
        # faces count here, so comparing them cannot see a lost column.
        part = recorded(db, serial + f"SELECT d_date_sk, amt FROM {table}")["scans"][0]
        assert (part["projected_fields"], part["projection"]) == (2, {
            "fixed_width_fields": 2, "variable_width_fields": 0, "nullable_fields": 2}), (face, part)
    sql(db, "CREATE FOREIGN TABLE f_strict (d_date_sk int, item_sk bigint, sale_date date, amt int NOT NULL, pad text) "
            f"SERVER catalog OPTIONS (table '{db}.fact')")
    strict = recorded(db, serial + "SELECT * FROM f_strict")["scans"][0]
    assert strict["projection"]["nullable_fields"] == 4, strict

    # Reuse the same plan across a switch, and change the setting between
    # DECLARE and FETCH. Both faces take it at executor start.
    for table in ("fact", "f_fact"):
        query = f"SELECT sum(amt) FROM {table} WHERE d_date_sk BETWEEN 210 AND 220"
        for first, then, tasks in (("off", "on", 13), ("on", "off", 2)):
            start = f"SET lakehouse.rowgroup_pruning = {first}; "
            other = f"SET lakehouse.rowgroup_pruning = {then}; "
            cursor = start + f"BEGIN; DECLARE c CURSOR FOR {query}; " + other + "FETCH ALL FROM c; CLOSE c; COMMIT"
            prepared = (other + f"PREPARE p AS {query}; SET lakehouse.telemetry = off; EXECUTE p; "
                        + start + "SET lakehouse.telemetry = on; EXECUTE p")
            for statement, expected in ((start + query, "45430"), (cursor, "45430"), (prepared, "45430\n45430")):
                record = recorded(db, serial + statement, expected)["scans"][0]
                assert (record["policy"]["rowgroup_pruning"], record["files"]["tasks"]) == (first == "on", tasks), record

    # The foreign totals hold what was pruned, and the generated columns too.
    pruned = recorded(db, serial + "SELECT sum(amt) FROM f_fact WHERE d_date_sk BETWEEN 210 AND 220")
    groups = pruned["scans"][0]["groups"]
    assert groups["pruned"] > 0 and pruned["coverage"]["row_groups_pruned"] == groups["pruned"], pruned
    assert sql(db, "SELECT row_groups_pruned FROM lakehouse.query_stats") == str(groups["pruned"]), pruned

    # A cursor: the join settings recorded are those the filter was attached
    # under, at executor start, though a managed scan opens at its first read.
    for name in ("join_key_pruning", "rowgroup_pruning"):
        for first, then in (("on", "off"), ("off", "on")):
            seen = {}
            for face, probe, build in (("managed", "fact", "dim_date"), ("foreign", "f_fact", "f_dim_date")):
                event = recorded(db, serial + f"SET lakehouse.{name} = {first}; BEGIN; DECLARE c CURSOR FOR "
                                 + JOINED.format(probe, build) + f"; SET lakehouse.{name} = {then}; "
                                 "FETCH ALL FROM c; CLOSE c; COMMIT")
                record = max(event["scans"], key=lambda s: s["files"]["tasks"])
                assert record["policy"][name] == (first == "on") == (record["join_bound"] is not None), (face, record)
                seen[face] = record["policy"]
            assert seen["managed"] == seen["foreign"], (name, first, seen)

    # The cutoff of a top N as well.
    for first, then in (("on", "off"), ("off", "on")):
        for face in ("fact", "f_fact"):
            event = recorded(db, serial + f"SET lakehouse.top_n_pruning = {first}; BEGIN; DECLARE c CURSOR FOR "
                             f"SELECT d_date_sk FROM {face} ORDER BY d_date_sk LIMIT 1; SET lakehouse.top_n_pruning = {then}; "
                             "FETCH ALL FROM c; CLOSE c; COMMIT")
            record = event["scans"][0]
            assert record["policy"]["top_n_pruning"] == (first == "on") == (record["files"]["top_n_skipped"] > 0), (face, record)

    # And the reduction for an aggregate that needs few rows.
    for first, then in (("on", "off"), ("off", "on")):
        for face in ("fact", "f_fact"):
            event = recorded(db, serial + f"SET lakehouse.membership_reduction = {first}; BEGIN; DECLARE c CURSOR FOR "
                             f"SELECT d_date_sk FROM {face}; SET lakehouse.membership_reduction = {then}; "
                             "FETCH ALL FROM c; CLOSE c; COMMIT")
            assert event["scans"][0]["policy"]["membership_reduction"] == (first == "on"), (face, event)

    # A scan that opened no published files has no record: a staged table with
    # nothing published yet, and a managed scan that was never read. A foreign
    # one opens at executor start.
    sql(db, "CREATE TABLE staged (a int) USING lakehouse WITH (write_mode='staged'); "
            f"SELECT lakehouse.attach_table('staged', '{db}.staged', 'catalog'); "
            "INSERT INTO staged VALUES (1), (2)")
    assert sql(db, serial + "SELECT sum(a) FROM staged") == "3"
    event = recorded(db, serial + "SELECT sum(a) FROM staged")
    assert event["scans"] == [], event
    # `SELECT *` of the managed table is core's Seq Scan, which has no scan
    # descriptor until its first read.
    for column, table, entries in (("amt", "fact", []), ("*", "fact", []), ("amt", "f_fact", ["foreign"])):
        event = recorded(db, serial + f"SELECT {column} FROM {table} LIMIT 0")
        assert [s["face"] for s in event["scans"]] == entries, event

    # The list holds 32 scans of either face; a heap scan beside them is none.
    # The foreign totals count the scans past the limit too.
    sql(db, "CREATE TABLE plain USING heap AS SELECT g AS amt, repeat('x', 100) AS pad FROM generate_series(1, 200) g")
    event = recorded(db, serial + "SELECT count(*) FROM plain, dim_date")
    assert [s["face"] for s in event["scans"]] == ["managed"], event
    arm = "SELECT sum(amt) AS s FROM {}"
    for managed, foreign, truncated in ((16, 16, False), (31, 2, True), (33, 0, True)):
        arms = [arm.format("plain")] + [arm.format("dim_scan")] * managed + [arm.format("f_dim_scan")] * foreign
        event = recorded(db, serial + "SELECT sum(s) FROM (" + " UNION ALL ".join(arms) + ") u")
        assert len(event["scans"]) == 32 and event["scans_truncated"] is truncated, event
        assert event["coverage"]["fdw_scans"] == foreign, event
        assert [s["face"] for s in event["scans"]].count("managed") == managed - (managed == 33), event


def check_telemetry(db, serial, faces):
    """5.: one record per scan, alike on both faces."""
    records = {}
    for face, (_, probe, build) in faces.items():
        event = recorded(db, serial + JOINED.format(probe, build))
        assert len(event["scans"]) == 2 and not event["scans_truncated"], event
        # The totals beside the records are the foreign face's alone.
        assert event["coverage"]["fdw_scans"] == (2 if face == "foreign" else 0), event
        assert event["coverage"]["row_groups_examined"] == \
            (sum(s["groups"]["examined"] for s in event["scans"]) if face == "foreign" else 0), event
        by_role = {"probe" if s["join_bound"] else "build": s for s in event["scans"]}
        assert set(by_role) == {"probe", "build"}, event
        for role, record in by_role.items():
            assert record.pop("face") == face, record
            files = record["files"]
            assert files["opened"] + files["join_skipped"] == files["tasks"], (face, role, files)
            assert files["opened"] > 0 and files["opened_manifest_bytes"] > 0, (face, role, files)
            assert record["groups"]["examined"] > 0, (face, role, record)
            # Which files the probe opened, and how it queued for them,
            # follow from the one tuple it may pull before the build.
            if role == "probe":
                assert files.pop("join_skipped") in (9, 10), (face, record)
                for key in ("opened", "opened_manifest_bytes"):
                    files.pop(key)
                for key in ("groups", "file_open_queue", "file_open"):
                    record.pop(key)
                record["join_bound"].pop("before_first_pull")
            # The planner's own, checked by value elsewhere: not a count of the scan.
            for key in ("node", "estimated_rows_per_scan"):
                record.pop(key)
        records[face] = by_role
        # A record names its scan's plan node: the join reads the probe, and
        # the hash below it reads the build.
        event = recorded(db, serial + "SET lakehouse.telemetry_plan_rows = on; " + JOINED.format(probe, build))
        nodes = {"probe" if s["join_bound"] else "build": s["node"] for s in event["scans"]}
        parents = {row["kind"]: row for row in event["plan_rows"]}
        assert nodes == {"probe": parents["hash_join"]["outer_node"],
                         "build": parents["hash_build"]["outer_node"]}, (face, event)
        # Every value of the join's record. The bound hides every row of a
        # probe that still owes its first one, so it is read again without it.
        event = recorded(db, serial + "SET join_collapse_limit = 1; SET enable_hashagg = off; "
                         f"SELECT f.amt, g.m FROM ({probe} f JOIN (SELECT d_date_sk, max(d_month) AS m FROM {build} "
                         f"GROUP BY d_date_sk) g ON f.d_date_sk = g.d_date_sk) JOIN {build} d "
                         "ON f.item_sk = d.d_date_sk_i8 WHERE d.d_month = 1")
        assert [s["join_bound"] for s in event["scans"] if s["join_bound"]] == [{
            "complete": True, "active": False, "before_first_pull": True,
            "empty_probe_retried": True, "observed_nonnull_keys": 1}], (face, event)
        # A parallel hash join builds before any probe reads.
        event = recorded(db, serial + PARALLEL + JOINED.format(probe, build))
        assert event["coverage"]["parallel_plan"], event
        bound = [s for s in event["scans"] if s["join_bound"]]
        assert len(bound) == 1 and bound[0]["join_bound"]["before_first_pull"] is True, event
        assert bound[0]["files"]["join_skipped"] == 9, event
        # A parallel foreign participant opens its files outside the grants.
        assert all((s["file_open"]["peak_grant"] == 0) == (face == "foreign")
                   for s in event["scans"] if s["files"]["opened"]), event
        # Three runs of a subplan, each reading every file, are three rescans:
        # the first comes before the scan has read anything.
        event = recorded(db, serial + f"SELECT k, (SELECT sum(amt) FROM {probe} f WHERE f.item_sk > v.k) "
                                      "FROM (VALUES (1), (2), (3)) v(k)")
        assert [(s["rescan_calls"], s["files"]["opened"]) for s in event["scans"]] == [(3, 39)], (face, event)
    assert records["managed"] == records["foreign"], records
    # A build that never ran has no time to compare with the probe's first pull.
    event = recorded(db, serial + "SELECT f.amt FROM f_fact f JOIN f_dim_date d "
                                  "ON f.d_date_sk = d.d_date_sk LIMIT 0")
    assert [s["join_bound"] for s in event["scans"] if s["join_bound"]] == [{
        "complete": False, "active": False, "before_first_pull": None,
        "empty_probe_retried": False, "observed_nonnull_keys": 0}], event
    # A managed read core serves with a plain Seq Scan is recorded too. Core
    # opens it at the first read and passes on only the rescans after that.
    event = recorded(db, serial + "SELECT k, (SELECT f FROM fact f WHERE f.item_sk > v.k LIMIT 1) IS NULL "
                                  "FROM (VALUES (1), (2), (3)) v(k)")
    assert [(s["face"], s["rescan_calls"]) for s in event["scans"]] == [("managed", 2)], event
    whole = recorded(db, serial + "SELECT * FROM fact")
    assert [(s["face"], s["files"]["opened"], s["projected_fields"]) for s in whole["scans"]] == \
        [("managed", 13, 5)], whole


def exercise(db, directory):
    objects, _ = pruning.build_tables(directory, db)
    named_table(directory, db, objects, "names", ("plain", "gone", 'q"uote'))
    named_table(directory, db, objects, "staged", ("a",))
    with pruning.delayed_origins(objects, {}) as (endpoint, calls):
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
        """)
        for name, columns in COLUMNS.items():
            sql(db, f"CREATE TABLE {name} ({columns}) USING lakehouse WITH (write_mode='cow'); "
                    f"SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'catalog');")
            sql(db, f"CREATE FOREIGN TABLE f_{name} ({columns}) SERVER catalog "
                    f"OPTIONS (table '{db}.{name}');")
        # A one-column view of the small table under the name `amt`, per face.
        sql(db, "CREATE VIEW dim_scan AS SELECT d_month AS amt FROM dim_date; "
                "CREATE VIEW f_dim_scan AS SELECT d_month AS amt FROM f_dim_date; ANALYZE")

        preload = "DO $$ BEGIN PERFORM lakehouse.version(); END $$; "
        serial = preload + ("SET lakehouse.stats_source=dynamic; SET lakehouse.plan_rows_scale=128; "
                            "SET enable_nestloop = off; SET enable_mergejoin = off; "
                            "SET max_parallel_workers_per_gather = 0; ")
        faces = {
            "managed": (MANAGED, "fact", "dim_date"),
            "foreign": (FOREIGN, "f_fact", "f_dim_date"),
        }
        report = {}
        for face, (node_type, probe, build) in faces.items():
            query = (f"SELECT count(*), sum(f.amt) FROM {probe} f JOIN {build} d "
                     "ON f.d_date_sk = d.d_date_sk WHERE d.d_month IN (1, 2)")
            assert sql(db, serial + query) == "6|1566403", face
            plan = plan_of(db, serial, query)
            nodes = list(walk(plan))
            # 3. and 2.: the superseded names are gone from each face
            old = [key for n in nodes for key in n if key in (MANAGED_OLD if face == "managed" else FOREIGN_OLD)]
            assert not old, (face, old)
            scans = {"probe": scan(plan, node_type, probe), "build": scan(plan, node_type, build)}
            face_report = {}
            for role, node in scans.items():
                # 1.: the shared facts are named and valued alike
                for key in SHARED:
                    assert key in node, (face, role, key, node)
                    face_report[role, key] = node[key]
                # 4.: nothing was pruned here, so no face prints the line
                assert "Iceberg files pruned" not in node, (face, role, node)
                assert "Lakehouse Projection" in node, (face, role, node)
                face_report[role, "projection"] = node["Lakehouse Projection"]
                for key in JOIN:
                    assert (key in node) == (role == "probe"), (face, role, key)
                if role == "probe":
                    for key in JOIN:
                        face_report[role, key] = node[key]
                # the two row-group counts are not mixed up
                assert node["Iceberg row groups examined"] > node["Iceberg row groups pruned"], (face, node)
            report[face] = face_report

        managed, foreign = report["managed"], report["foreign"]
        for key in SHARED:
            for role in ("probe", "build"):
                assert managed[role, key] == foreign[role, key], (key, role)
        assert managed["probe", "Iceberg files examined"] == 13, managed
        assert managed["probe", "Iceberg scan tasks"] == 13, managed
        assert managed["build", "Iceberg files examined"] == 2, managed
        for role, text in (("probe", '["d_date_sk","amt"] (2 columns)'),
                           ("build", '["d_date_sk","d_month"] (2 columns)')):
            assert managed[role, "projection"] == foreign[role, "projection"] == text, (role, managed, foreign)
        for key in JOIN:
            if key != "Iceberg files skipped by join":
                assert managed["probe", key] == foreign["probe", key], (key, managed, foreign)
        assert managed["probe", "Iceberg observed join keys"] == 2, managed
        assert managed["probe", "Iceberg sparse projection checks"] == 1, managed
        assert managed["probe", "Iceberg completed join bound"] is True, managed
        assert managed["probe", "Iceberg retried empty bound probe"] is False, managed
        # A serial hash join may pull one probe tuple before its build, and
        # the file that pull opens is read: 9 or 10, per face.
        assert managed["probe", "Iceberg files skipped by join"] in (9, 10), managed
        assert foreign["probe", "Iceberg files skipped by join"] in (9, 10), foreign

        check_telemetry(db, serial, faces)
        check_record_facts(db, serial)

        # The foreign face's own plan-side lines, renamed.
        whole = plan_of(db, serial, "SELECT * FROM f_fact")
        node = scan(whole, FOREIGN, "f_fact")
        assert node["Lakehouse Projection"] == '["d_date_sk","item_sk","sale_date","amt","pad"] (5 columns)', node
        assert node["Lakehouse Pushdown"] == "no static predicate; PostgreSQL recheck", node
        assert node["Iceberg files examined"] == 13 and node["Iceberg scan tasks"] == 13, node
        assert "Projection" not in node and "Pushdown" not in node, node
        # A plan that names no column of the table.
        none = scan(plan_of(db, serial, "SELECT 1 FROM f_fact LIMIT 1"), FOREIGN, "f_fact")
        assert none["Lakehouse Projection"] == "(all columns) (5 columns)", none

        # A name that needs escaping, on each face, and a dropped column.
        sql(db, 'CREATE FOREIGN TABLE f_names (plain int, gone int, "q""uote" int) SERVER catalog '
                f"OPTIONS (table '{db}.names'); ALTER FOREIGN TABLE f_names DROP COLUMN gone;")
        named = scan(plan_of(db, serial, "SELECT * FROM f_names"), FOREIGN, "f_names")
        # The file holds the dropped column; the scan does not read it as one.
        kept = recorded(db, serial + "SELECT * FROM f_names")["scans"][0]
        assert (kept["projected_fields"], kept["projection"]) == (2, {
            "fixed_width_fields": 2, "variable_width_fields": 0, "nullable_fields": 2}), kept
        text, count = named["Lakehouse Projection"].rsplit(" (", 1)
        assert json.loads(text) == ["plain", 'q"uote'] and count == "2 columns)", named
        sql(db, 'CREATE TABLE names (plain int, gone int, "q""uote" int) USING lakehouse '
                f"WITH (write_mode='cow'); SELECT lakehouse.attach_table('names', '{db}.names', 'catalog');")
        quoted = scan(plan_of(db, serial, 'SELECT "q""uote" FROM names'), MANAGED, "names")
        assert quoted["Lakehouse Projection"] == json.dumps(['q"uote']) + " (1 column)", quoted
        dropped = scan(plan_of(db, serial, "SELECT 1 FROM f_names LIMIT 1"), FOREIGN, "f_names")
        assert dropped["Lakehouse Projection"] == "(all columns) (2 columns)", dropped

        print(json.dumps({
            "case": "scan-vocabulary",
            "probe": {key: managed["probe", key] for key in ("Iceberg files examined", "Iceberg scan tasks",
                                                             "Iceberg observed join keys", "Iceberg files skipped by join")},
            "projection": {"probe": managed["probe", "projection"], "build": managed["build", "projection"]},
            "every_column": node["Lakehouse Projection"],
            "no_column_named": none["Lakehouse Projection"],
            "escaped_name": named["Lakehouse Projection"],
            "dropped_column": dropped["Lakehouse Projection"],
            "all_checks_passed": True,
        }), flush=True)


def check_other_access_method(db):
    """An access method that is only named lakehouse: its scans are not managed
    scans, and reading their descriptors as ours would end the server."""
    sql(db, "CREATE ACCESS METHOD lakehouse TYPE TABLE HANDLER heap_tableam_handler; "
            "CREATE TABLE decoy (a int, b text) USING lakehouse; "
            "INSERT INTO decoy SELECT g, 'x' FROM generate_series(1, 10) g;")
    reads = sql(db, "SET lakehouse.telemetry = on; DELETE FROM decoy WHERE a = 5; "
                    "UPDATE decoy SET b = 'y' WHERE a = 6; SELECT count(ctid) FROM decoy; "
                    "SELECT ctid FROM decoy LIMIT 1;")
    assert reads.split() == ["9", "(0,1)"], reads
    # Nor may the hook that decides about workers take one for ours: this
    # database has no lakehouse schema to look anything up in.
    joined = sql(db, "CREATE TABLE big AS SELECT g AS a FROM generate_series(1, 100000) g; ANALYZE big; "
                     + PARALLEL + "SET enable_hashjoin = off; SET enable_mergejoin = off; "
                     "SELECT count(d.ctid) FROM big b, decoy d WHERE b.a % 10000 = 0")
    assert joined == "90", joined


if __name__ == "__main__":
    db = f"svc_{os.getpid()}"
    other = f"{db}_other"
    sql("postgres", f"CREATE DATABASE {other} TEMPLATE template0")
    try:
        check_other_access_method(other)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {other} WITH (FORCE)")
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
