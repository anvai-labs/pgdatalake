#!/usr/bin/env python3
"""min, max and count(column) of a whole foreign table come from the file
statistics where every file proves them, and from a scan everywhere else.

Self-contained: Iceberg v2 tables behind the fake catalog and object origin of
fdw-join-pruning-check.py. The rows written give each answer, and the origin's
own log says whether a data file was read for it.

Pins:
  1. A proved answer is right, reads no data file and says so in EXPLAIN:
     NULLs, a file of NULLs alone, both ends of each type, an integer field
     read as bigint, a table without files.
  2. One file that leaves a count or a bound out, inverts its bounds or
     contradicts its row count, a position delete, and a column narrower than
     its field each read the files instead. The answer, or the error, is the
     plain scan's, in a serial and in a parallel plan.
  3. Only plain aggregates over the whole table are offered the statistics.
  4. The privileges of the aggregates and of the columns are still asked.
  5. Rescans, cursors and cached plans keep their answers, and a cached plan
     follows the setting, which is off unless asked for.
  6. A column younger than some files is read from the files, and an older
     snapshot answers from its own.
  7. A column renamed after its files were written, or named like a dropped
     one, is left to the scan: its error or its answer stands.
  8. The path never runs in a worker.
"""
import json
import os
import sys
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402

pages = import_module("page-skipping-check")
write = import_module("date-pushdown-check").write

BIG, SMALL = 2**63 - 1, 2**31 - 1
COLUMNS = {"i": (pa.int32(), "int", "integer"), "l": (pa.int64(), "long", "bigint"),
           "w": (pa.int32(), "int", "bigint"), "f": (pa.float64(), "double", "double precision"),
           "d": (pa.date32(), "date", "date"), "t": (pa.string(), "string", "text"),
           "n": (pa.int64(), "long", "bigint")}
NAMES = list(COLUMNS)
FIELDS = [pruning.fid(c, COLUMNS[c][0], n) for n, c in enumerate(NAMES, 1)]
ICE = [{"id": n, "name": c, "required": False, "type": COLUMNS[c][1]} for n, c in enumerate(NAMES, 1)]
# One list of rows per file. `n` is NULL throughout and `i` in the third file.
FILES = [
    [(5, 100, -3, 1.5, 0, "a", None), (None, -BIG - 1, 8, None, 1, None, None), (-SMALL - 1, 7, 8, 2.0, None, "b", None)],
    [(SMALL, BIG, None, float("nan"), 9, "c", None), (0, None, 1, 0.0, 9, "d", None)],
    [(None, 1, -SMALL - 1, 1.0, 3, "e", None), (None, 2, SMALL, 1.0, 3, "f", None)],
]
ASKED = {
    "min": "SELECT min(i), min(l), min(w) FROM {}",
    "max": "SELECT max(i), max(l), max(w), max(n) FROM {}",
    "count": "SELECT count(i), count(l), count(f), count(n), count(*) FROM {}",
    "over": "SELECT max(i)::bigint - min(i), count(*) + count(n) FROM {} ORDER BY 1 LIMIT 5",
}
OFF = "SET lakehouse.metadata_aggregates = off; "
COLD = "SET lakehouse.instance_cache = off; "
MODES = {
    "serial": COLD + "SET max_parallel_workers_per_gather = 0; ",
    "parallel": COLD + "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; "
                "SET min_parallel_table_scan_size = 0; SET max_parallel_workers_per_gather = 2; ",
}
# `w` was added to the table after the second file.
LATE = [[tuple(None if n == NAMES.index("w") and part == 1 else v for n, v in enumerate(row)) for row in rows]
        for part, rows in enumerate(FILES)]
SAYS = "Lakehouse aggregate from"
PROVED, SCANNED = "file statistics (no data files read)", "the plan below (file statistics prove no answer)"


def statistics(rows):
    """The metrics a writer keeps: counts for all, bounds for what has values."""
    lower, upper, values, nulls = {}, {}, {}, {}
    for n, name in enumerate(NAMES, 1):
        known = [row[n - 1] for row in rows if row[n - 1] is not None]
        values[n], nulls[n] = len(rows), len(rows) - len(known)
        if known and COLUMNS[name][1] in ("int", "long"):
            width = 4 if COLUMNS[name][1] == "int" else 8
            lower[n] = min(known).to_bytes(width, "little", signed=True)
            upper[n] = max(known).to_bytes(width, "little", signed=True)
    return lower, upper, values, nulls


def build(root, db, objects):
    def table(name, damage=lambda bounds: None, files=FILES):
        written = []
        for part, rows in enumerate(files):
            bounds = statistics(rows)
            if part == 1:
                damage(bounds)
            written.append((f"part-{part}.parquet", [pa.array([row[n] for row in rows], field.type)
                                                     for n, field in enumerate(FIELDS)], bounds))
        write(root, db, objects, name, FIELDS, ICE, written)

    def each(index, change):
        def damage(bounds):
            for key in list(bounds[index]):
                change(bounds, key)
        return damage

    table("proved")
    table("no_files", files=[])
    table("no_lower", each(0, lambda b, k: b[0].pop(k)))
    table("no_upper", each(1, lambda b, k: b[1].pop(k)))
    table("short_bound", each(1, lambda b, k: b[1].update({k: b"\x01"})))
    # The second file's smallest and largest differ in `i` and `l` only.
    table("inverted", lambda b: [b[n].update({k: v}) for k in list(b[0])
                                 for n, v in ((0, b"\x05\0\0\0" + b"\0" * (len(b[0][k]) - 4)),
                                              (1, b"\x04\0\0\0" + b"\0" * (len(b[0][k]) - 4)))])
    table("no_values", each(2, lambda b, k: b[2].pop(k)))
    table("no_nulls", each(3, lambda b, k: b[3].pop(k)))
    table("other_rows", each(2, lambda b, k: b[2].update({k: 3})))
    def without_w(table, path, **options):
        kept = table.drop_columns(["w"]) if Path(path).name == "part-1.parquet" else table
        pq_write(kept, path, **options)

    pq_write, w = pq.write_table, NAMES.index("w") + 1
    with patch.object(pruning.pq, "write_table", without_w):
        table("late_column", lambda b: [kept.pop(w, None) for kept in b], files=LATE)
    def reschema(name, change):
        """Add a current schema. The reader takes the stored metadata file."""
        key = f"/warehouse/{db}/{name}/metadata.json"
        metadata = json.loads(objects[key])
        fields = change([dict(field) for field in metadata["schemas"][0]["fields"]])
        metadata["schemas"].append({"type": "struct", "schema-id": 1, "fields": fields})
        metadata["current-schema-id"] = 1
        objects[key] = json.dumps(metadata).encode()
        objects[f"/v1/enrolled/namespaces/{db}/tables/{name}"] = json.dumps({
            "metadata-location": f"s3://warehouse/{db}/{name}/metadata.json", "metadata": metadata}).encode()

    def respell(old, new):
        return lambda fields: [dict(f, name=new) if f["name"] == old else f for f in fields]

    table("renamed")
    reschema("renamed", respell("l", "l2"))

    # Files without field IDs, `i` dropped and `w` renamed to `i`.
    def without_ids(table, path, **options):
        pq_write(table.cast(pa.schema([pa.field(f.name, f.type) for f in table.schema])), path, **options)

    with patch.object(pruning.pq, "write_table", without_ids):
        table("reused")
    reschema("reused", lambda fields: respell("w", "i")([f for f in fields if f["name"] != "i"]))
    # Snapshot 7 of `moved` is the table of the first file alone.
    table("moved")
    table("moved/early", files=FILES[:1])
    key = f"/v1/enrolled/namespaces/{db}/tables/moved"
    answer = json.loads(objects[key])
    answer["metadata"]["snapshots"].insert(0, {
        "snapshot-id": 7, "sequence-number": 1, "timestamp-ms": 1600000000000, "schema-id": 0,
        "manifest-list": f"s3://warehouse/{db}/moved/early/snap.avro", "summary": {"operation": "append"}})
    objects[key] = json.dumps(answer).encode()
    objects[f"/warehouse/{db}/moved/metadata.json"] = json.dumps(answer["metadata"]).encode()
    # A position delete of the largest values: the bounds still hold them.
    table("deleted", files=[FILES[0] + FILES[1]])
    location = f"s3://warehouse/{db}/deleted"
    pages.delete_rows(root / "deleted", location, [1, 3], 5)
    for path in (root / "deleted").iterdir():
        objects[f"/warehouse/{db}/deleted/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{db}/tables/deleted"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((root / "deleted" / "metadata.json").read_bytes())}).encode()


def expected(asked, rows):
    def column(name):
        return [row[NAMES.index(name)] for row in rows if row[NAMES.index(name)] is not None]
    if asked in ("min", "max"):
        of = min if asked == "min" else max
        return [of(column(c), default=None) for c in ("i", "l", "w", "n")[:3 if asked == "min" else 4]]
    if asked == "count":
        return [len(column(c)) for c in ("i", "l", "f", "n")] + [len(rows)]
    known = column("i")
    return [max(known) - min(known) if known else None, len(rows)]


def text(row):
    return "|".join("" if value is None else str(value) for value in row)


def plan_of(db, query, settings=""):
    return json.loads(sql(db, settings + "EXPLAIN (FORMAT JSON) " + query))[0]["Plan"]


def offered(db, query, settings=""):
    return any(SAYS in node for node in pruning.iter_plans(plan_of(db, query, settings)))


def refused(db, statements, state):
    sql(db, f"DO $do$ BEGIN EXECUTE $q${statements}$q$; RAISE EXCEPTION 'accepted'; "
            f"EXCEPTION WHEN SQLSTATE '{state}' THEN NULL; END $do$")


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    build(root, db, objects)
    every = [row for rows in FILES for row in rows]
    left = {"no_files": [], "late_column": [row for rows in LATE for row in rows], "deleted": [row for n, row in enumerate(FILES[0] + FILES[1]) if n not in (1, 3)]}
    # The queries each table proves; the others read its files.
    proves = {"proved": set(ASKED), "no_files": set(ASKED), "inverted": {"count"}, "deleted": set(),
              "no_lower": {"count"}, "no_upper": {"count"}, "short_bound": {"count"},
              "late_column": {"count", "over"}, "moved": set(ASKED),
              "no_values": set(), "no_nulls": set(), "other_rows": set()}
    with pruning.delayed_origins(objects, {}) as (endpoint, calls):
        declared = ", ".join(f"{c} {COLUMNS[c][2]}" for c in NAMES)
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            {"".join(f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{name}');" for name in proves)}
            CREATE FOREIGN TABLE narrow (l integer, w integer, d date, t text) SERVER catalog OPTIONS (table '{db}.proved');
            CREATE FOREIGN TABLE pinned ({declared}) SERVER catalog OPTIONS (table '{db}.moved', snapshot_id '7');
            CREATE FOREIGN TABLE renamed (i integer, l2 bigint) SERVER catalog OPTIONS (table '{db}.renamed');
            CREATE FOREIGN TABLE renamed_pin (i integer, l2 bigint) SERVER catalog OPTIONS (table '{db}.renamed', snapshot_id '1');
            CREATE FOREIGN TABLE reused (i integer, l bigint) SERVER catalog OPTIONS (table '{db}.reused');
            CREATE VIEW seen AS SELECT l AS top, i FROM proved;""")

        # Off unless asked for; the rest of this fixture asks.
        assert not offered(db, "SELECT min(l) FROM proved")
        assert sql(db, "LOAD '$libdir/" + sql(db, "SELECT CASE WHEN count(*) > 0 THEN 'lakehouse' ELSE 'anvai_lake_fdw' END "
                                              "FROM pg_am WHERE amname = 'lakehouse'") + "'; "
                       "SELECT boot_val FROM pg_settings WHERE name = 'lakehouse.metadata_aggregates'") == "off"
        sql(db, f"ALTER DATABASE {db} SET lakehouse.metadata_aggregates = on")

        checked = 0
        for table, proved in proves.items():
            rows = left.get(table, every)
            for asked, query in ASKED.items():
                query = query.format(table)
                want = text(expected(asked, rows))
                for mode, settings in MODES.items():
                    for switch in ("", OFF):
                        calls.clear()
                        got = sql(db, settings + switch + query)
                        reads = pruning.count_data_gets(calls, db, table)
                        assert got == want, (table, asked, mode, switch, got, want)
                        spared = asked in proved and not switch or not rows
                        assert (reads == 0) == spared, (table, asked, mode, switch, reads)
                        checked += 1
                    plan = json.loads(sql(db, settings + "EXPLAIN (ANALYZE, FORMAT JSON) " + query))[0]["Plan"]
                    nodes = list(pruning.iter_plans(plan))
                    said = [node[SAYS] for node in nodes if SAYS in node]
                    assert said == [PROVED if asked in proved else SCANNED], (table, asked, mode, said)
                    below = [node for node in nodes if node.get("Relation Name") == table]
                    assert len(below) == 1 and (below[0]["Actual Loops"] == 0) == (asked in proved), below
                    gathered = [node for node in nodes if node["Node Type"] == "Gather"]
                    if mode == "serial":
                        assert not gathered, nodes
                    elif table == "no_nulls":
                        assert gathered and gathered[0]["Workers Launched"] > 0, nodes

        # A plan alone resolves nothing.
        calls.clear()
        assert offered(db, "SELECT min(l) FROM proved")
        assert pruning.count_data_gets(calls, db, "proved") == 0
        assert not offered(db, "SELECT min(l) FROM proved", OFF)

        # Pin 3.
        for query in ("SELECT min(l) FROM proved WHERE i > 0", "SELECT min(l) FROM proved GROUP BY i",
                      # No group, no row: a constant one over a table without files.
                      "SELECT count(l) FROM no_files GROUP BY 'a' || 'b'", "SELECT min(l) FROM proved GROUP BY ()",
                      "SELECT min(l) FROM proved HAVING count(l) > 0", "SELECT count(DISTINCT l) FROM proved",
                      "SELECT min(l) FILTER (WHERE i > 0) FROM proved", "SELECT min(l), sum(l) FROM proved",
                      "SELECT min(l / 2) FROM proved", "SELECT min(d) FROM proved", "SELECT max(t) FROM proved",
                      "SELECT min(f) FROM proved", "SELECT min(a.l) FROM proved a JOIN proved b USING (i)",
                      "SELECT count(p) FROM proved p", "SELECT min(l) FROM proved WHERE false",
                      "SELECT min(l) FROM (SELECT l FROM proved LIMIT 2) q",
                      "SELECT min(l) FROM (SELECT l FROM proved UNION ALL SELECT l FROM no_nulls) q"):
            assert not offered(db, query), query
            assert sql(db, query) == sql(db, OFF + query), query
        assert offered(db, "SELECT max(top), min(i) FROM seen")
        assert sql(db, "SELECT max(top), min(i) FROM seen") == f"{BIG}|{-SMALL - 1}"

        # A column that cannot take every value of its field: the scan decides,
        # and its error stays an error.
        for query, state in (("SELECT max(l) FROM narrow", "22003"), ("SELECT count(l) FROM narrow", "22003")):
            assert offered(db, query)
            refused(db, OFF + query, state)
            refused(db, query, state)
        assert sql(db, "SELECT min(w), max(w), count(w) FROM narrow") == f"{-SMALL - 1}|{SMALL}|6"
        for column in ("t", "d"):
            calls.clear()
            assert sql(db, COLD + f"SELECT count({column}) FROM narrow") == "6"
            assert pruning.count_data_gets(calls, db, "proved") > 0, column

        # Pin 6.
        for settings in MODES.values():
            calls.clear()
            assert sql(db, settings + "SELECT count(w), max(w) FROM late_column") == f"5|{SMALL}"
            assert pruning.count_data_gets(calls, db, "late_column") > 0
            pinned = ["pinned"]
            if sql(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1":
                sql(db, "CREATE OR REPLACE VIEW asked_for AS SELECT * FROM moved FOR VERSION AS OF 7")
                pinned.append("asked_for")
            for table in pinned:
                calls.clear()
                for asked, query in ASKED.items():
                    got = sql(db, settings + query.format(table))
                    assert got == text(expected(asked, FILES[0])), (table, asked, got)
                assert not any(".parquet" in path for _, path in calls), (table, calls)

        # Pin 7.
        for settings in MODES.values():
            for table in ("renamed", "renamed_pin"):
                for asked in ("max(l2)", "min(l2)", "count(l2)", "count(l2), max(i)"):
                    query = f"SELECT {asked} FROM {table}"
                    assert offered(db, query, settings)
                    refused(db, settings + OFF + query, "58030")
                    refused(db, settings + query, "58030")
                calls.clear()
                assert sql(db, settings + f"SELECT max(i), count(i) FROM {table}") == f"{SMALL}|4"
                assert not any(".parquet" in path for _, path in calls), calls
            # The scan reads the old i by name. Bounds for its replacement
            # describe w and would discard the file containing the maximum.
            for switch in ("off", "on"):
                query = f"SET lakehouse.top_n_pruning = {switch}; SELECT i FROM reused ORDER BY i DESC NULLS LAST LIMIT 1"
                got = sql(db, settings + query)
                assert got == str(SMALL), (settings, switch, got, SMALL)
            query = settings + "{}SELECT min(i), max(i), count(i), count(*) FROM reused"
            assert sql(db, query.format("")) == sql(db, query.format(OFF)) == f"{-SMALL - 1}|{SMALL}|4|7"
            calls.clear()
            assert sql(db, settings + "SELECT max(l) FROM reused") == str(BIG)
            assert not any(".parquet" in path for _, path in calls), calls

        # Pin 8. The first setting puts a Gather over any plan that allows it.
        def gathers(node, inside=False):
            inside = inside or node["Node Type"].startswith("Gather")
            return SAYS in node and inside or any(gathers(child, inside) for child in node.get("Plans", ()))

        sql(db, "CREATE TABLE loc AS SELECT id FROM generate_series(1, 5) id; ANALYZE loc")
        for settings in ("SET debug_parallel_query = on; ", MODES["parallel"]):
            for query, want in (
                    ("SELECT max(l) FROM proved", [str(BIG)]),
                    ("SELECT max(l) FROM proved UNION ALL SELECT min(l) FROM proved ORDER BY 1", [str(-BIG - 1), str(BIG)]),
                    ("SELECT id, q.* FROM loc, LATERAL (SELECT max(i)::bigint - loc.id, min(i), count(*) FROM proved) q "
                     "ORDER BY id", [f"{n}|{SMALL - n}|{-SMALL - 1}|7" for n in range(1, 6)])):
                plan = plan_of(db, query, settings)
                assert any(SAYS in node for node in pruning.iter_plans(plan)), plan
                assert not gathers(plan), plan
                assert sql(db, settings + query).splitlines() == want, query

        # Pin 4.
        reader = f"{db}_reader"
        try:
            sql(db, f"""
                CREATE ROLE {reader};
                GRANT USAGE ON FOREIGN SERVER catalog TO {reader};
                CREATE USER MAPPING FOR {reader} SERVER catalog OPTIONS
                    (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
                GRANT SELECT (l) ON proved TO {reader};""")
            as_reader = f"SET ROLE {reader}; "
            assert sql(db, as_reader + "SELECT max(l) FROM proved") == str(BIG)
            refused(db, as_reader + "SELECT max(i) FROM proved", "42501")
            refused(db, as_reader + "SELECT max(l), count(i) FROM proved", "42501")
            sql(db, "REVOKE EXECUTE ON FUNCTION max(bigint) FROM PUBLIC")
            refused(db, as_reader + "SELECT max(l) FROM proved", "42501")
            assert sql(db, as_reader + "SELECT min(l) FROM proved") == str(-BIG - 1)
        finally:
            sql(db, "GRANT EXECUTE ON FUNCTION max(bigint) TO PUBLIC")
            sql(db, f"DROP OWNED BY {reader}; DROP ROLE {reader}")

        # Pin 5.
        for table in ("proved", "no_nulls"):
            for settings in MODES.values():
                assert sql(db, settings + f"SELECT string_agg((SELECT max(i) - g FROM {table})::text, ',' ORDER BY g) "
                                          "FROM generate_series(0, 3) g") == ",".join(str(SMALL - g) for g in range(4))
                got = sql(db, settings + f"""
                    BEGIN; DECLARE c SCROLL CURSOR FOR SELECT max(l), count(n) FROM {table};
                    FETCH c; FETCH c; FETCH BACKWARD c; MOVE ABSOLUTE 0 IN c; FETCH c; COMMIT;""")
                assert got.splitlines() == [f"{BIG}|0"] * 3, got
        cached = COLD + "SET plan_cache_mode = force_generic_plan; PREPARE q AS SELECT max(l) FROM proved; "
        calls.clear()
        assert sql(db, cached + "EXECUTE q; EXECUTE q;").splitlines() == [str(BIG)] * 2
        assert pruning.count_data_gets(calls, db, "proved") == 0
        assert sql(db, cached + "EXECUTE q; " + OFF + "EXECUTE q;").splitlines() == [str(BIG)] * 2
        assert pruning.count_data_gets(calls, db, "proved") > 0
    print(json.dumps({"metadata_aggregates": "ok", "answers": checked}), flush=True)


if __name__ == "__main__":
    name = f"metadata_aggregates_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0")
    try:
        with TemporaryDirectory() as directory:
            main(name, Path(directory))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
