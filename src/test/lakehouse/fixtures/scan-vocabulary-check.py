#!/usr/bin/env python3
"""One EXPLAIN report for both table faces of a lakehouse scan.

A lakehouse table has two faces: the foreign table and the managed table
(`USING lakehouse`).  Both report a scan through one module (scan_report.c),
under one set of names.  This pins, on one query run
on each face, that:

  1. the shared facts carry the same names and the same values on both
     faces: the files examined, the task count, and the join filter's lines
     (the files skipped by the join are 8 or 9 on each face: a serial hash
     join may pull one probe tuple before its build);
  2. the plan-side line is one line, `Lakehouse Projection`, with the same
     text on both faces, and the foreign face's `Projection` and `Pushdown`
     are gone;
  3. the managed face's own three names and its column count are gone;
  4. a fact a face does not count prints no line: the managed face prints
     no row-group line and no set-admission count, and a scan nothing was
     pruned from prints no pruned line on either face.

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
SHARED = ("Iceberg files examined", "Iceberg scan tasks")
JOIN = ("Iceberg observed join keys", "Iceberg completed join bound",
        "Iceberg retried empty bound probe", "Iceberg files skipped by join")
MANAGED_OLD = ("Lakehouse Scan Tasks", "Lakehouse Files Examined", "Lakehouse Files Pruned",
               "Lakehouse Projected Columns")
FOREIGN_OLD = ("Projection", "Pushdown")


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


def exercise(db, directory):
    objects, _ = pruning.build_tables(directory, db)
    named_table(directory, db, objects, "names", ("plain", "gone", 'q"uote'))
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
        sql(db, "ANALYZE")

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
                # 4.: the managed face counts neither row groups nor the set's
                # proof; the proof's line needs a join filter, so only the
                # foreign probe carries it
                for key in ("Iceberg row groups examined", "Iceberg row groups pruned",
                            "Iceberg rescan calls"):
                    assert (key in node) == (face == "foreign"), (face, role, key)
                # the two row-group counts are not mixed up
                if face == "foreign":
                    assert node["Iceberg row groups examined"] > node["Iceberg row groups pruned"], node
                assert ("Iceberg sparse projection checks" in node) == (face == "foreign" and role == "probe"), \
                    (face, role)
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
        assert managed["probe", "Iceberg completed join bound"] is True, managed
        assert managed["probe", "Iceberg retried empty bound probe"] is False, managed
        # A serial hash join may pull one probe tuple before its build, and
        # the file that pull opens is read: 8 or 9, per face.
        assert managed["probe", "Iceberg files skipped by join"] in (8, 9), managed
        assert foreign["probe", "Iceberg files skipped by join"] in (8, 9), foreign

        # The foreign face's own plan-side lines, renamed.
        whole = plan_of(db, serial, "SELECT * FROM f_fact")
        node = scan(whole, FOREIGN, "f_fact")
        assert node["Lakehouse Projection"] == '["d_date_sk","item_sk","sale_date","amt","pad"] (5 columns)', node
        assert node["Lakehouse Pushdown"] == "projection only; quals evaluated locally (M1)", node
        assert node["Iceberg files examined"] == 13 and node["Iceberg scan tasks"] == 13, node
        assert "Projection" not in node and "Pushdown" not in node, node
        # A plan that names no column of the table.
        none = scan(plan_of(db, serial, "SELECT 1 FROM f_fact LIMIT 1"), FOREIGN, "f_fact")
        assert none["Lakehouse Projection"] == "(all columns) (5 columns)", none

        # A name that needs escaping, on each face, and a dropped column.
        sql(db, 'CREATE FOREIGN TABLE f_names (plain int, gone int, "q""uote" int) SERVER catalog '
                f"OPTIONS (table '{db}.names'); ALTER FOREIGN TABLE f_names DROP COLUMN gone;")
        named = scan(plan_of(db, serial, "SELECT * FROM f_names"), FOREIGN, "f_names")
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


if __name__ == "__main__":
    db = f"svc_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            exercise(db, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
