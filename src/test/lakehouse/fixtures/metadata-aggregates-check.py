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
     one, is left to the scan: its error or its answer stands. Filters, joins
     and a top N read such a column right, also where the metadata no longer
     holds the older schema.
  8. The path never runs in a worker.
"""
import json
import os
import sys
from datetime import datetime
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402
from pushdown_fixture import pruning  # noqa: E402
from scan_helper_checks import is_fork  # noqa: E402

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
ONE_UNPROVED = {"mapped": "name mapping", "one_marked": "in parquet schema"}
LATER = ("late_expired", "late_unmarked", "widened_unmarked")
STAMPS = [datetime(2020, 5, day, 5) for day in (1, 9, 17)]
EVOLVED = "i integer, l2 bigint, w bigint"
REUSED = ("reused", "names_twice", "ids_twice")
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
        for name in ("late_column", "late_expired"):
            table(name, lambda b: [kept.pop(w, None) for kept in b], files=LATE)
    def reschema(name, change, only=None, pin_current=False, properties=None):
        """Add a current schema 1, or keep only the new one, with this ID. The reader takes the stored metadata file."""
        key = f"/warehouse/{db}/{name}/metadata.json"
        metadata = json.loads(objects[key])
        fields = change([dict(field) for field in metadata["schemas"][0]["fields"]])
        current = 1 if only is None else only
        metadata["schemas"][1 if only is None else 0:] = [{"type": "struct", "schema-id": current, "fields": fields}]
        metadata["current-schema-id"] = current
        metadata.setdefault("properties", {}).update(properties or {})
        if only is not None or pin_current:
            metadata["snapshots"][0]["schema-id"] = current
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
        for name in (*REUSED, "expired"):
            table(name)
    # One schema that names two fields `i`, and one that gives `i` the ID of `w`.
    reschema("names_twice", lambda fields: sorted(respell("w", "i")(fields), key=lambda f: -f["id"]), only=0)
    reschema("ids_twice", lambda fields: [f if f["name"] != "i" else dict(f, id=3) for f in fields], only=0)
    def reuse(fields):
        return respell("w", "i")([f for f in fields if f["name"] != "i"])

    reschema("reused", reuse)
    # ID 3 describes nest.w = 1. In one schema it also names i = 77 in an
    # untagged file. In the other table i takes that ID only after the
    # tagged file was written, so the file lacks i and the scan reads NULL.
    nest = {"id": 4, "name": "nest", "required": False, "type": {"type": "struct", "fields": [ICE[2]]}}
    new_i = dict(ICE[0], id=3)
    bound = pruning.enc_i32(1)
    metrics = ({3: bound}, {3: bound}, {3: 1}, {3: 0})
    for name, tagged in (("nested_same", False), ("nested_past", True)):
        fields = ([FIELDS[1], pruning.fid("nest", pa.struct([FIELDS[2]]), 4)] if tagged else
                  [pa.field("i", pa.int32()), pa.field("nest", pa.struct([pa.field("w", pa.int32())]))])
        arrays = [pa.array([77], fields[0].type), pa.array([{"w": 1}], fields[1].type)]
        write(root, db, objects, name, fields, [ICE[1] if tagged else new_i, nest],
              [("part-0.parquet", arrays, metrics)])
    # Select the schema that reused the ID at the bound snapshot.
    reschema("nested_past", lambda fields: [fields[0], new_i], pin_current=True)

    # Every field has its own ID, also below the list. `l` was renamed after
    # the first file, and the schema before that was removed.
    items = {"id": 8, "name": "items", "required": False,
             "type": {"type": "list", "element-id": 9, "element": "int", "element-required": False}}
    listed = pruning.fid("items", pa.list_(pruning.fid("element", pa.int32(), 9)), 8)
    written = []
    for part, key in enumerate((1, 5)):
        arrays = [pa.array([key], pa.int32()), pa.array([part], pa.int64()), pa.array([[key]], listed.type)]
        known = pruning.enc_i32(key)
        written.append((f"part-{part}.parquet", arrays, ({1: known}, {1: known}, {1: 1}, {1: 0})))
    with patch.object(pruning.pq, "write_table", lambda t, path, **o: pq_write(t.rename_columns(
            ["old" if c == "l" and Path(path).name == "part-0.parquet" else c for c in t.column_names]), path, **o)):
        write(root, db, objects, "listed", [FIELDS[0], FIELDS[1], listed], [ICE[0], ICE[1], items], written)
    reschema("listed", lambda fields: fields, only=1)

    # The same, and the schema that would show it was removed.
    reschema("expired", reuse, only=1)
    # Files with field IDs, the last one from after the change.
    def by_part(table, path, **options):
        if Path(path).name == "part-2.parquet":
            table = table.drop_columns(["i"])
            fields = [f.with_name("i") if f.name == "w" else f for f in table.schema]
            table = pa.Table.from_arrays(table.columns, schema=pa.schema(fields))
        pq_write(table, path, **options)

    with patch.object(pruning.pq, "write_table", by_part):
        for name in ("changed", "changed_expired"):
            table(name)
    reschema("changed", reuse)
    reschema("changed_expired", reuse, only=1)
    # Two fields `i` again, in files with IDs and with the first schema gone.
    table("twice_marked")
    reschema("twice_marked", lambda fields: sorted(respell("w", "i")(fields), key=lambda f: -f["id"]), only=1)
    # The ID of `w` twice, in the files and in the one schema left.
    with patch.object(pruning.pq, "write_table", lambda t, path, **o: pq_write(t.cast(pa.schema(
            [f if f.name != "i" else f.with_metadata({"PARQUET:field_id": "3"}) for f in t.schema])), path, **o)):
        table("ids_marked")
        table("past_duplicate")
    # The current schema is unique, but the old file still has two roots
    # with ID 3. Neither root proves which column owns that metric.
    reschema("past_duplicate", lambda fields: [f if f["name"] != "i" else dict(f, id=3) for f in fields], only=0)
    reschema("past_duplicate", lambda fields: [f for f in fields if f["name"] != "w"])
    reschema("ids_marked", lambda fields: [f if f["name"] != "i" else dict(f, id=3) for f in fields], only=1)
    # The second file is from before `l` was renamed and `w` widened to long.
    def evolved(table, path, **options):
        if Path(path).name == "part-0.parquet":
            table = table.set_column(w - 1, table.schema.field("w").with_type(pa.int64()), table["w"].cast(pa.int64()))
            table = table.rename_columns(["l2" if c == "l" else c for c in table.column_names])
        pq_write(table, path, **options)

    with patch.object(pruning.pq, "write_table", evolved):
        table("evolved", files=[FILES[1][:1], FILES[0][:1]])
    reschema("evolved", lambda fields: [f if f["name"] != "w" else dict(f, type="long") for f in respell("l", "l2")(fields)], only=1)
    # Each key of the older file is among those of `pair_keys`, the pair is not.
    def renamed_l(table, path, **options):
        names = ["l2" if c == "l" and Path(path).name == "part-0.parquet" else c for c in table.column_names]
        pq_write(table.rename_columns(names), path, **options)

    def row(i=None, w=None, d=None):
        return (i, 0, w, None, d, None, None)

    with patch.object(pruning.pq, "write_table", renamed_l):
        table("pairs", files=[[row(5, -3)], [row(0, 1)]])
    reschema("pairs", respell("l", "l2"), only=1)
    table("pair_keys", files=[[row(5, -3), row(0, 50), row(7, 1)]])

    # Files without IDs hold timestamps under the name of the date column `d`.
    def stamped(table, path, **options):
        without_ids(table.set_column(NAMES.index("d"), "d", pa.array(STAMPS, pa.timestamp("us"))), path, **options)

    with patch.object(pruning.pq, "write_table", stamped):
        for name in ("stamped", "stamped_expired"):
            table(name, files=[[row(d=n) for n in range(len(STAMPS))]])
    for name, only in (("stamped", None), ("stamped_expired", 1)):
        reschema(name, lambda fields: [dict(f, id=9) if f["name"] == "d" else f for f in fields], only=only)
    table("stamped_keys", files=[[row(d=18391)]])
    # Only the older file cannot prove its columns. Its names and types are right.
    def unproved(table, path, **options):
        if Path(path).name == "part-0.parquet":
            table = table.cast(pa.schema([f if f.name == "l" and "one_marked" in str(path) else pa.field(f.name, f.type)
                                          for f in table.schema]))
        pq_write(table, path, **options)

    mapping = json.dumps([{"field-id": n, "names": [name]} for n, name in enumerate(NAMES, 1)])
    for name in ONE_UNPROVED:
        properties = {"schema.name-mapping.default": mapping} if name == "mapped" else {}
        for known in ("", "_known"):
            with patch.object(pruning.pq, "write_table", unproved):
                table(name + known, files=[[row(1)], [row(5)]])
            reschema(name + known, lambda fields: fields, only=0 if known else 1, properties=properties)
    # The older file is declared ORC, which no open can read.
    def declared_orc(path, schema, metadata, entries):
        if Path(path).name == "data.avro":
            entries[0]["data_file"]["file_format"] = "ORC"
        return write_avro(path, schema, metadata, entries)

    write_avro = pruning.write_avro
    for name, only in (("orc_known", 0), ("orc", 1)):
        with patch.object(pruning, "write_avro", declared_orc):
            table(name, files=[[row(1)], [row(5)]])
        reschema(name, lambda fields: fields, only=only)
    table("renamed_expired")
    reschema("renamed_expired", respell("l", "l2"), only=1)
    # Only `l` has an ID. Then `i` and `w` still go by name.
    with patch.object(pruning.pq, "write_table", lambda t, path, **o: pq_write(t.cast(pa.schema(
            [f if f.name == "l" else pa.field(f.name, f.type) for f in t.schema])), path, **o)):
        table("partly")
    reschema("partly", reuse, only=1)
    # `w` was added after the second file, and the schema before it was removed.
    reschema("late_expired", lambda fields: fields, only=1)
    with patch.object(pruning.pq, "write_table", lambda t, path, **o: without_ids(
            t.drop_columns(["w"]) if Path(path).name == "part-1.parquet" else t, path, **o)):
        table("late_unmarked", lambda b: [kept.pop(w, None) for kept in b], files=LATE)
    reschema("late_unmarked", lambda fields: fields, only=1)
    # `w` was widened to long after the second file, without field IDs.
    with patch.object(pruning.pq, "write_table", lambda t, path, **o: without_ids(
            t if Path(path).name == "part-1.parquet" else t.set_column(w - 1, "w", t["w"].cast(pa.int64())), path, **o)):
        table("widened_unmarked")
    reschema("widened_unmarked", lambda fields: [f if f["name"] != "w" else dict(f, type="long") for f in fields], only=1)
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


def refused(db, statements, state, message=""):
    sql(db, f"DO $do$ BEGIN EXECUTE $q${statements}$q$; RAISE EXCEPTION 'accepted'; "
            f"EXCEPTION WHEN SQLSTATE '{state}' THEN "
            f"IF strpos(SQLERRM, '{message}') = 0 THEN RAISE; END IF; END $do$")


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

        def bound_table(name):
            metadata = json.loads(objects[f"/warehouse/{db}/{name}/metadata.json"])
            columns = EVOLVED if name == "evolved" else "i integer, l bigint" + (", w bigint" if name in LATER else "")
            return f"""
            CREATE SERVER {name}_root FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', catalog_prefix 'enrolled', warehouse 'smoke', s3_endpoint '{endpoint}', s3_region 'us-east-1',
                 storage_root '{metadata["location"]}', expected_table_uuid '{metadata["table-uuid"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER {name}_root OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE FOREIGN TABLE {name}_bound ({columns}) SERVER {name}_root OPTIONS (table '{db}.{name}', snapshot_id '1');"""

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
            {"".join(f"CREATE FOREIGN TABLE {t} (i integer, l bigint) SERVER catalog OPTIONS (table '{db}.{t}');" for t in (*REUSED, "expired", "changed", "changed_expired", "partly", "twice_marked", "ids_marked", "past_duplicate", "listed", "orc", "orc_known", *ONE_UNPROVED))}
            CREATE FOREIGN TABLE nested_same (i integer) SERVER catalog OPTIONS (table '{db}.nested_same');
            CREATE FOREIGN TABLE nested_past (l bigint, i integer) SERVER catalog OPTIONS (table '{db}.nested_past');
            CREATE FOREIGN TABLE evolved ({EVOLVED}) SERVER catalog OPTIONS (table '{db}.evolved');
            CREATE FOREIGN TABLE pairs (i integer, l2 bigint, w bigint) SERVER catalog OPTIONS (table '{db}.pairs');
            CREATE FOREIGN TABLE pair_keys (i integer, w bigint) SERVER catalog OPTIONS (table '{db}.pair_keys');
            {"".join(f"CREATE FOREIGN TABLE {t} (d date) SERVER catalog OPTIONS (table '{db}.{t}');" for t in ("stamped", "stamped_expired", "stamped_keys"))}
            CREATE FOREIGN TABLE renamed_expired (i integer, l2 bigint) SERVER catalog OPTIONS (table '{db}.renamed_expired');
            {"".join(f"CREATE FOREIGN TABLE {t} (i integer, l bigint, w bigint) SERVER catalog OPTIONS (table '{db}.{t}');" for t in LATER)}
            {"".join(bound_table(t) for t in ("expired", "changed_expired", "evolved", "nested_past", "listed", *LATER, *ONE_UNPROVED,
                                                    *(t + "_known" for t in ONE_UNPROVED)))}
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
            # Only the modified server has this clause.
            if is_fork(lambda query: sql(db, query)):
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
            for query, want in ((f"SELECT i FROM past_duplicate WHERE i = {SMALL}", str(SMALL)),
                                ("SELECT i FROM nested_same WHERE i = 77", "77"),
                                ("SELECT max(i) FROM nested_same", "77"),
                                ("SELECT l FROM nested_past WHERE i IS NULL", "77"),
                                ("SELECT count(i) FROM nested_past", "0")):
                for switch in ("off", "on"):
                    calls.clear()
                    got = sql(db, settings + f"SET lakehouse.rowgroup_pruning = {switch}; "
                              f"SET lakehouse.metadata_aggregates = {switch}; " + query)
                    assert got == want, (settings, query, switch, got, want)
                    assert any(".parquet" in path for _, path in calls), (query, calls)

        # The physical root lacks i but the nested field contributes a zero
        # null count under its ID. Admission must fail even without pruning.
        for switch in ("off", "on"):
            calls.clear()
            refused(db, COLD + OFF + f"SET lakehouse.rowgroup_pruning = {switch}; "
                    "SELECT l FROM nested_past_bound WHERE i IS NULL", "08000",
                    "enrolled top-level field ID also belongs to a nested field")
            assert not any(path.endswith((".avro", ".parquet")) for _, path in calls), calls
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
            # No other column was named l2, so its bounds still leave out files
            # from before the rename, which this read could not open.
            for table in ("renamed", "renamed_pin"):
                assert sql(db, settings + f"SELECT i, l2 FROM {table} WHERE l2 = 500") == ""
                refused(db, settings + f"SELECT i, l2 FROM {table} WHERE l2 = 7", "58030")
            # Files with field IDs show that the bounds describe their column.
            # They leave out those from before the change, which this read
            # refuses, once planning cannot.
            for table in ("changed", "changed_expired", "changed_expired_bound"):
                for where, want in ((f"i = {SMALL}", f"{SMALL}|2"), ("i > 100", f"{SMALL}|2"), ("i = 500", ""),
                                    (f"i = {SMALL} AND l = 1", ""), (f"i = {SMALL} OR i < -100", f"{-SMALL - 1}|1\n{SMALL}|2")):
                    got = sql(db, settings + f"SELECT i, l FROM {table} WHERE {where} ORDER BY 1")
                    assert got == want, (settings, table, where, got)
                query = f"SELECT i, l FROM {table} WHERE i = 8"
                if table.endswith("_bound"):  # It finds the column by its ID.
                    assert sql(db, settings + query + " ORDER BY 2") == f"8|{-BIG - 1}\n8|7"
                else:
                    refused(db, settings + query, "58030")
            # A file that is ruled out can lack a column. Without IDs nothing
            # proves that, so the read opens the file and refuses it.
            for name in ("", "_bound"):
                query = "SELECT i, l, w FROM {} WHERE i < 0"
                assert sql(db, settings + query.format("late_expired" + name)) == f"{-SMALL - 1}|7|8"
                refused(db, settings + query.format("late_unmarked" + name), "58030")
            # A bound read checks the type too. An unbound one widens the value.
            query = "SELECT i, l, w FROM widened_unmarked{} WHERE i < 0"
            assert sql(db, settings + query.format("")) == f"{-SMALL - 1}|7|8"
            refused(db, settings + query.format("_bound"), "58030")
            # A join, and a top N in one Sort, leave out the older file as well,
            # which either read refuses.
            for t, column in (("evolved", "l2"), ("evolved_bound", "w")):
                refused(db, settings + f"SELECT i, {column} FROM {t}", "58030")
                row = f"{SMALL}|{BIG if column == 'l2' else ''}"
                join = f"SELECT r.i, r.{column} FROM {t} r JOIN proved p ON r.i = p.i WHERE p.i > 1000"
                assert sql(db, settings + "SET enable_mergejoin = off; SET enable_nestloop = off; " + join) == row, (settings, t)
                query = f"SET lakehouse.top_n_pruning = on; SELECT i, {column} FROM {t} ORDER BY i DESC NULLS LAST LIMIT 1"
                assert sql(db, MODES["serial"] + query) == row, t
            # Two keys at once, where neither range leaves out the older file.
            refused(db, settings + "SELECT i, l2 FROM pairs", "58030")
            hashed = "SET enable_mergejoin = off; SET enable_nestloop = off; "
            query = "SELECT i, l2 FROM pairs t WHERE EXISTS (SELECT 1 FROM pair_keys k WHERE k.i = t.i AND k.w = t.w)"
            # Only a serial semi join offers pairs of keys.
            semi = MODES["serial"] + hashed + "SET enable_hashagg = off; SET enable_sort = off; "
            assert any(node.get("Join Type") == "Semi" for node in pruning.iter_plans(plan_of(db, query, semi)))
            assert sql(db, semi + query) == "5|0"
            # A date range decides nothing about timestamps under that name.
            for t in ("stamped", "stamped_expired"):
                join = f"SELECT r.d FROM {t} r JOIN stamped_keys k ON k.d = r.d"
                assert sql(db, settings + hashed + join) == "2020-05-09", (settings, t)
                query = f"SET lakehouse.top_n_pruning = on; SELECT d FROM {t} ORDER BY d DESC NULLS LAST LIMIT 1"
                assert sql(db, settings + query) == "2020-05-17", (settings, t)
            # With the older schema gone, statistics answer no aggregate, and
            # the scan refuses the renamed column.
            assert sql(db, settings + "SELECT i FROM orc_known WHERE i = 5") == "5", settings
            refused(db, settings + "SELECT i FROM orc WHERE i = 5", "0A000", "ORC")
            # A bound read finds the older name by its ID.
            refused(db, settings + "SELECT i, l FROM listed", "58030")
            for t in ("listed", "listed_bound"):
                assert sql(db, settings + f"SELECT i, l FROM {t} WHERE i = 5") == "5|1", (settings, t)
            # A bound read cannot use names here, so the kept file is refused.
            for t, message in ONE_UNPROVED.items():
                query = settings + "SELECT i FROM {} WHERE i = 5"
                assert sql(db, query.format(t)) == sql(db, query.format(t + "_known_bound")) == "5", (settings, t)
                refused(db, query.format(t + "_bound"), "58030", message)
            refused(db, settings + "SELECT max(l2) FROM renamed_expired", "58030")
            assert sql(db, settings + "SELECT max(i) FROM renamed_expired") == str(SMALL)
            # The scan reads the old i by name. Bounds for its replacement
            # describe w and would discard the file containing the maximum.
            for t in (*REUSED, "expired", "expired_bound", "partly", "twice_marked", "ids_marked"):
                for switch in ("off", "on"):
                    query = f"SET lakehouse.top_n_pruning = {switch}; SELECT i FROM {t} ORDER BY i DESC NULLS LAST LIMIT 1"
                    got = sql(db, settings + query)
                    assert got == str(SMALL), (settings, t, switch, got, SMALL)
                    # With a filter, planning compares the schemas for the cutoff.
                    query = query.replace(" ORDER", " WHERE i >= 0 ORDER")
                    got = sql(db, settings + query)
                    assert got == str(SMALL), (settings, t, switch, "filtered", got)
                # With NULL first, null counts decide too.
                for way in ("ASC", "DESC"):
                    query = f"SELECT i, l FROM {t} ORDER BY i {way} NULLS FIRST, l LIMIT "
                    for limit in (1, 3, 5):
                        off, on = (sql(db, settings + f"SET lakehouse.top_n_pruning = {switch}; {query}{limit}") for switch in ("off", "on"))
                        assert off == on, (settings, t, way, limit, off, on)
                # A schema that uses the name or ID twice takes no cutoff, and
                # EXPLAIN says so.
                for nulls in ("FIRST", "LAST"):
                    query = f"SELECT i FROM {t} ORDER BY i NULLS {nulls} LIMIT 1"
                    plan = json.loads(sql(db, MODES["serial"] + "SET lakehouse.top_n_pruning = on; "
                                              "EXPLAIN (ANALYZE, FORMAT JSON) " + query))[0]["Plan"]
                    cutoff, = (node["Iceberg top N cutoff"] for node in pruning.iter_plans(plan) if "Iceberg top N cutoff" in node)
                    assert cutoff is (t not in ("names_twice", "ids_twice", "twice_marked", "ids_marked")), (t, nulls, plan)
                # The same for a filter, by bounds and by counts, and for a join.
                for where in (f"i = {SMALL}", "i > 1000", f"i IN ({SMALL}, {SMALL - 1})", "i < -1000", "i IS NULL",
                              "i IS NOT NULL", f"i = {SMALL} OR l = 0", f"i > 1000 AND l = {BIG}"):
                    query = f"SELECT i, l FROM {t} WHERE {where} ORDER BY 1, 2"
                    got = sql(db, settings + query)
                    assert got == sql(db, settings + "SET lakehouse.rowgroup_pruning = off; " + query), (settings, t, where, got)
                    assert got, (settings, t, where)
                join = f"SELECT r.i FROM {t} r JOIN proved p ON r.i = p.i WHERE p.i > 1000"
                assert sql(db, settings + "SET enable_mergejoin = off; SET enable_nestloop = off; " + join) == str(SMALL), settings
                # A column that kept its name still leaves files out, if the
                # schemas are there to show it.
                proved = t in REUSED
                calls.clear()
                assert sql(db, settings + f"SELECT l FROM {t} WHERE l = {BIG}") == str(BIG)
                read = {part for part in range(3) if any(f"part-{part}" in path for _, path in calls)}
                assert read == ({1} if proved else {0, 1, 2}), (settings, t, calls)
                query = settings + "{}" + f"SELECT min(i), max(i), count(i), count(*) FROM {t}"
                assert sql(db, query.format("")) == sql(db, query.format(OFF)) == f"{-SMALL - 1}|{SMALL}|4|7"
                calls.clear()
                assert sql(db, settings + f"SELECT max(l) FROM {t}") == str(BIG)
                assert any(".parquet" in path for _, path in calls) != proved, (settings, t, calls)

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
