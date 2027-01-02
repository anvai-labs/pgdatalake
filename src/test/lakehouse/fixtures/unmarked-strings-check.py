#!/usr/bin/env python3
"""A string column stored without the annotation of a string reads as text.

Some writers store a string as a plain byte array. The Iceberg schema still
says that it is a string. PyArrow writes the same rows into four files of
three row groups, each file with another encoding, as a table whose strings
have the annotation (`marked`), one whose strings lack it (`bare`) and one that
has files of both kinds (`mixed`). A heap table holds the truth. A fake catalog
and object origin serve them, no storage stack.

Pins:
  1. Every query returns what it returns on the heap table: each operator, join,
     grouping, order and aggregate, serial and parallel, with each way to skip
     rows on and off, before and after ANALYZE; as a foreign table and, on a
     fork build, as a managed one.
  2. varchar(n), char(n), name, uuid and an enum over such a column as well.
  3. A bytea column gets the bytes of the file, and no condition on it is wrong.
  4. Bytes that are no text fail as they do in an annotated column, also if
     two values make a text together.
  5. The Bloom filters and the bounds of such a column leave files and row
     groups out.
"""

import inspect
import json
import os
import re
import subprocess
import sys
import time
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from publication_fixture import sql  # noqa: E402

spec = spec_from_file_location("pruning", HERE / "fdw-join-pruning-check.py")
pruning = module_from_spec(spec)
spec.loader.exec_module(pruning)

FILES, GROUP = 4, 2000
ROWS = 3 * GROUP
COLUMNS = {"id": (pa.int64(), "long", "bigint"), "s": (pa.string(), "string", "text"),
           "k": (pa.string(), "string", "text"), "u": (pa.string(), "string", "uuid")}
DECLARED = ", ".join(f"{name} {column[2]}" for name, column in COLUMNS.items())
ENCODINGS = [{"use_dictionary": True}, {"use_dictionary": False},
             {"use_dictionary": False, "column_encoding": {"s": "DELTA_BYTE_ARRAY", "k": "DELTA_LENGTH_BYTE_ARRAY"}},
             {"use_dictionary": ["k"]}]
SERIAL = "SET max_parallel_workers_per_gather = 0; "
PARALLEL = ("SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0; "
            "SET max_parallel_workers_per_gather = 2; ")
# Each way to skip rows or to read them differently. A setting that this
# build does not have is left out.
SETTINGS = {
    "as shipped": {},
    "no row group pruning": {"lakehouse.rowgroup_pruning": "off"},
    "no join or top N pruning": {"lakehouse.join_key_pruning": "off", "lakehouse.top_n_pruning": "off"},
    "every reduction": {"lakehouse.membership_reduction": "on", "lakehouse.agg_pullup": "on",
                        "lakehouse.metadata_aggregates": "on", "lakehouse.cte_predicate_pushdown": "on"},
    "none": {"lakehouse.rowgroup_pruning": "off", "lakehouse.join_key_pruning": "off",
             "lakehouse.top_n_pruning": "off", "lakehouse.membership_reduction": "off",
             "lakehouse.agg_pullup": "off", "lakehouse.metadata_aggregates": "off",
             "lakehouse.cte_predicate_pushdown": "off", "lakehouse.grouped_membership": "off"},
    "small batches": {"lakehouse.decode_batch_rows": "1024", "lakehouse.instance_cache": "off"},
    "helpers": {"lakehouse.scan_helpers": "2", "lakehouse.instance_cache": "off"},
}
QUERIES = """
    SELECT id, s FROM {t} WHERE s = 'Zoë 7' ORDER BY id
    SELECT count(*), min(id), max(id) FROM {t} WHERE s = 'Zoë 7'
    SELECT count(*), sum(id) FROM {t} WHERE s = '\\x62'
    SELECT count(*), sum(id) FROM {t} WHERE s = ''
    SELECT count(*), sum(id) FROM {t} WHERE s <> 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s LIKE 'Zo%'
    SELECT count(*), sum(id) FROM {t} WHERE s LIKE '%7'
    SELECT count(*), sum(id) FROM {t} WHERE s LIKE 'Zoë _'
    SELECT count(*), sum(id) FROM {t} WHERE s ~ '^[a-c]$'
    SELECT count(*), sum(id) FROM {t} WHERE s < 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s >= 'file 2' AND s < 'file 3'
    SELECT count(*), sum(id) FROM {t} WHERE s > 'Zoë' COLLATE "C"
    SELECT count(*), sum(id) FROM {t} WHERE s IN ('b', 'file 1 row 7', 'nowhere')
    SELECT count(*), sum(id) FROM {t} WHERE s NOT IN ('b', 'c')
    SELECT count(*), sum(id) FROM {t} WHERE s = 'nowhere'
    SELECT count(*), sum(id) FROM {t} WHERE s IS NULL
    SELECT count(*), count(s), sum(id) FROM {t} WHERE s IS NOT NULL
    SELECT count(*), sum(id) FROM {t} WHERE s = 'b' OR id < 10
    SELECT count(*), sum(id) FROM {t} WHERE s = 'b' AND id > 9000 AND k = 'k3'
    SELECT count(*), sum(length(s)), sum(octet_length(s)) FROM {t}
    SELECT min(s COLLATE "C"), max(s COLLATE "C"), count(DISTINCT s) FROM {t}
    SELECT min(s), max(s) FROM {t} WHERE id BETWEEN 100 AND 9000
    SELECT k, count(*), count(s), min(s), max(s) FROM {t} GROUP BY k ORDER BY k
    SELECT k FROM {t} GROUP BY k HAVING count(DISTINCT s) > 1 ORDER BY k
    SELECT DISTINCT k FROM {t} ORDER BY k DESC
    SELECT s, id FROM {t} ORDER BY s COLLATE "C", id LIMIT 7
    SELECT s, id FROM {t} ORDER BY s COLLATE "C" DESC NULLS LAST, id DESC LIMIT 7
    SELECT id, s FROM {t} WHERE s LIKE 'Zo%' ORDER BY id LIMIT 3
    SELECT count(*), sum(a.id), sum(b.id) FROM {t} a JOIN {t} b ON a.s = b.s WHERE b.id < 50
    SELECT count(*), sum(a.id) FROM {t} a JOIN keys ON a.s = keys.s
    SELECT count(*), sum(a.id) FROM {t} a WHERE EXISTS (SELECT FROM keys WHERE keys.s = a.s)
    SELECT count(*), sum(a.id) FROM {t} a WHERE s NOT IN (SELECT s FROM keys)
    SELECT count(*), sum(keys.id) FROM keys LEFT JOIN {t} a ON a.s = keys.s AND a.k = 'k1' WHERE a.id IS NULL
    SELECT count(*) FROM {t} WHERE u = '00000000-0000-0000-0000-000000000007'
    SELECT count(DISTINCT u), min(u::text), max(u::text) FROM {t}
    WITH w AS (SELECT k, s, count(*) AS n FROM {t} GROUP BY k, s) SELECT k, max(n), sum(n) FROM w GROUP BY k ORDER BY k
"""
TYPED = """
    SELECT id, s FROM {t} WHERE s = 'Zoë 7' ORDER BY id LIMIT 60
    SELECT count(*), sum(id) FROM {t} WHERE s = 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s = 'b   '
    SELECT count(*), sum(id) FROM {t} WHERE s = ''
    SELECT count(*), sum(id) FROM {t} WHERE s < 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s LIKE 'Zo%'
    SELECT count(*), sum(id) FROM {t} WHERE s IN ('b', 'file 1 row 7')
    SELECT count(*), count(s), count(DISTINCT s) FROM {t}
    SELECT count(*), sum(octet_length(s::text)) FROM {t} WHERE s IS NOT NULL
    SELECT s, id FROM {t} ORDER BY s, id LIMIT 7
    SELECT k, count(*) FROM {t} GROUP BY k ORDER BY k
    SELECT count(*), sum(id) FROM {t} WHERE k = 'k3'
    SELECT count(*), sum(id) FROM {t} WHERE u = '00000000-0000-0000-0000-000000000007'
"""
BYTES = """
    SELECT id, s FROM {t} ORDER BY id
    SELECT count(*), sum(id) FROM {t} WHERE s = 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s = '\\x62'
    SELECT count(*), sum(id) FROM {t} WHERE s = '\\x5c783632'
    SELECT count(*), sum(id) FROM {t} WHERE s < 'b'
    SELECT count(*), sum(id) FROM {t} WHERE s >= 'file 2' AND s < 'file 3'
    SELECT count(*), sum(id) FROM {t} WHERE s IN ('b', 'file 1 row 7')
    SELECT count(*), sum(id) FROM {t} WHERE s IS NULL
    SELECT count(*), count(DISTINCT s), sum(length(s)) FROM {t}
    SELECT s, id FROM {t} ORDER BY s, id LIMIT 7
"""
BROKEN = """
    SELECT count(*), sum(length(s)) FROM {t}
    SELECT count(*), sum(id) FROM {t}
    SELECT count(*), sum(length(s)) FROM {t} WHERE id < 3000
    SELECT id, s FROM {t} WHERE id = 9333
    SELECT id FROM {t} WHERE id = 9333
    SELECT count(*), sum(id) FROM {t} WHERE s = 'file 1 row 5'
    SELECT id, s FROM {t} ORDER BY id LIMIT 3
"""
QUERIES, TYPED, BYTES, BROKEN = ([line.strip() for line in lines.strip().splitlines()]
                                 for lines in (QUERIES, TYPED, BYTES, BROKEN))
# What a foreign table can declare for the strings `s` and `k`.
TYPES = {"varchar": {"id": "bigint", "s": "varchar(20)", "k": "varchar", "u": "text"},
         "char": {"id": "bigint", "s": "char(20)", "k": "char(2)", "u": "varchar"},
         "name": {"id": "bigint", "s": "name", "k": "word", "u": "uuid"}}
# The value of row 9333, and the bytes that take its place.
SPOILS = {"invalid": (b"file 1 row 3333", b"file 1 row \xff\xfe33"),
          "cut": (b"file 1 row 3333", b"file 1 row 333\xc3"),
          "nul": (b"file 1 row 3333", b"file 1 row 3\x0033"),
          # Two neighbours share a character, in the encoding that joins them.
          "split": (b"file 1 row 3333file 1", b"file 1 row 333\xc3\xa9ile 1")}
KNOWN = set()


def rows():
    """Runs of equal strings, strings of one row, empty ones and NULLs."""
    words = ["a", "b", "c", "", "\\x62", None]
    found = []
    for n in range(FILES * ROWS):
        file, run = n // ROWS, n // 50
        s = {0: words[run // 4 % 6], 1: f"Zoë {run % 10}", 2: f"file {file} row {n % ROWS}", 3: f"file {file}"}[run % 4]
        found.append((n, s, f"k{run % 7}" if run % 11 else None, str(UUID(int=n % 300))))
    return found


def bounds(values):
    """Lower and upper bounds by field ID, and the counts of values and NULLs."""
    def raw(value):
        return value.to_bytes(8, "little", signed=True) if isinstance(value, int) else value.encode()

    columns = list(zip(*values))
    found = [[v for v in column if v is not None] for column in columns]
    return ({n: min(map(raw, c)) if n > 1 else raw(min(c)) for n, c in enumerate(found, 1)},
            {n: max(map(raw, c)) if n > 1 else raw(max(c)) for n, c in enumerate(found, 1)},
            {n: len(c) for n, c in enumerate(columns, 1)},
            {n: len(c) - len(f) for n, (c, f) in enumerate(zip(columns, found), 1)})


def write(root, namespace, objects, name, data, bare, spoil=None):
    """One file for each 6000 rows. `bare` says which of them lack the annotation."""
    directory = root / name
    directory.mkdir()
    location = f"s3://warehouse/{namespace}/{name}"
    fields = [pruning.fid(c, COLUMNS[c][0], n) for n, c in enumerate(COLUMNS, 1)]
    ice = [{"id": n, "name": c, "required": False, "type": COLUMNS[c][1]} for n, c in enumerate(COLUMNS, 1)]
    files = []
    for n in range(0, len(data) // ROWS):
        part = data[n * ROWS:(n + 1) * ROWS]
        arrays = [pa.array([row[c] for row in part], field.type) for c, field in enumerate(fields)]
        files.append((f"part-{name}-{n}.parquet", arrays, bounds(part) if spoil is None else None))
    plain = pq.write_table

    def store(table, path, **options):
        number = int(Path(path).stem.rsplit("-", 1)[1])
        if number in bare:
            schema = pa.schema([f.with_type(pa.binary()) if pa.types.is_string(f.type) else f for f in table.schema])
            table = pa.Table.from_arrays([c.cast(f.type) for c, f in zip(table.columns, schema)], schema=schema)
        joined = spoil == SPOILS["split"]
        plain(table, path, **options, **ENCODINGS[2 if joined else number % 4] | ({"column_encoding": {
            "s": "DELTA_LENGTH_BYTE_ARRAY"}} if joined else {}), store_schema=False, write_page_index=True,
              data_page_size=4096, write_batch_size=256, compression="none",
              bloom_filter_options={"s": {"ndv": GROUP, "fpp": 0.001}})
        column = pq.ParquetFile(path).schema.column(1)
        assert (column.physical_type, str(column.logical_type)) == ("BYTE_ARRAY", "None" if number in bare else "String")
        if spoil is not None and number == 1:
            data = Path(path).read_bytes()
            assert data.count(spoil[0]) == 1 and len(spoil[0]) == len(spoil[1])
            Path(path).write_bytes(data.replace(*spoil))

    pq.write_table = store
    try:
        pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, files, row_group_size=GROUP)
    finally:
        pq.write_table = plain
    for path in directory.iterdir():
        objects[f"/warehouse/{namespace}/{name}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{name}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((directory / "metadata.json").read_bytes())}).encode()


def scanned(db, query):
    """How many row groups and files the scan of a query left out."""
    text = ask(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) {query}")
    for node in pruning.iter_plans(json.loads(text)[0]["Plan"]):
        if "Iceberg files examined" in node:
            return {key: node[key] for key in node if key.startswith("Iceberg") and "pruned" in key}
    raise AssertionError((query, text))


def ask(db, text):
    return sql(db, "SET lakehouse.stats_source = 'recorded';\n" + text, timeout=300)


def each(db, prefix, queries, table):
    """The answers of these queries, from one session."""
    text = "".join(f"\\echo --{n}\n{query.format(t=table)};\n" for n, query in enumerate(queries))
    found = re.split(r"^--\d+$", ask(db, prefix + "\n" + text), flags=re.M)[1:]
    assert len(found) == len(queries), (table, found)
    return [answer.strip() for answer in found]


def compare(db, queries, truth, tables, settings=SETTINGS):
    asked = 0
    want = each(db, "", queries, truth)
    for name in settings:
        values = {key: value for key, value in SETTINGS[name].items() if key in KNOWN}
        for plan in (SERIAL, PARALLEL):
            prefix = plan + "".join(f"SET {key} = '{value}'; " for key, value in values.items())
            for table in tables:
                started = time.monotonic()
                for query, right, got in zip(queries, want, each(db, prefix, queries, table)):
                    assert got == right, (name, plan, table, query, got[:300], right[:300])
                    asked += 1
                if os.getenv("TIMES"):
                    print(name, plan == PARALLEL, table, round(time.monotonic() - started, 2), flush=True)
    return asked


def outcome(db, query):
    """The answer of a query, or its error without the name of the file."""
    done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-d", db, "-c", SERIAL, "-c", query], text=True,
                          capture_output=True, timeout=180)
    return ("error", done.stderr.strip()) if done.returncode else ("answer", done.stdout.strip())


def broken(db, tables):
    """A value that is no text fails the same queries in both tables."""
    failed = 0
    for query in BROKEN:
        for marked, bare in tables:
            want, got = (outcome(db, query.format(t=table)) for table in (marked, bare))
            assert got[0] == want[0], (query, marked, got, want)
            assert got[0] == "error" or query != BROKEN[0], (query, marked, got)
            if got[0] == "answer":
                assert got == want, (query, got, want)
                continue
            failed += 1
            if "nul" in marked:
                assert got[1].replace(bare, marked) == want[1], (query, got, want)
            else:
                assert "UTF-8" in got[1] and '"s"' in got[1], (query, got)
                assert "UTF-8" in want[1].upper().replace("UTF8", "UTF-8"), (query, want)
    return failed


def main(db, directory):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    data, root = rows(), Path(directory)
    kinds = {"marked": (), "bare": range(FILES), "mixed": (1, 2)}
    for name, bare in kinds.items():
        write(root, db, objects, name, data, bare)
    spoiled = [(f"{kind}_marked", f"{kind}_bare") for kind in SPOILS]
    for pair in spoiled:
        for name, bare in zip(pair, ((), range(FILES))):
            write(root, db, objects, name, data[:2 * ROWS], bare, SPOILS[name.split("_")[0]])

    def foreign(name, table, declared=DECLARED):
        return f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS (table '{db}.{table}');"

    with pruning.delayed_origins(objects, {}) as (endpoint, _):
        ask(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE TYPE word AS ENUM ('k0', 'k1', 'k2', 'k3', 'k4', 'k5', 'k6');
            CREATE TABLE heap AS SELECT n::bigint AS id, NULL::text AS s, NULL::text AS k, NULL::uuid AS u
                FROM generate_series(0, {len(data) - 1}) AS n LIMIT 0;
            CREATE TABLE keys AS SELECT * FROM (VALUES (1, 'b'), (2, 'Zoë 3'), (3, 'nowhere'), (4, '')) AS v(id, s);
            {"".join(foreign(name, name) for name in (*kinds, *(name for pair in spoiled for name in pair)))}""")
        copied = "".join("\t".join("\\N" if v is None else str(v).replace("\\", "\\\\") for v in row) + "\n" for row in data)
        ask(db, "COPY heap FROM STDIN;\n" + copied + "\\.\nANALYZE heap; ANALYZE keys;")
        KNOWN.update(ask(db, "SELECT count(*) FROM marked WHERE id < 0;"
                             " SELECT name FROM pg_settings WHERE name LIKE 'lakehouse.%'").split())
        tables = list(kinds)
        managed = ask(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1"
        if managed:
            for name in kinds:
                ask(db, f"CREATE TABLE managed_{name} ({DECLARED}) USING lakehouse;"
                        f"SELECT lakehouse.attach_table('managed_{name}', '{db}.{name}', 'catalog');")
                tables.append(f"managed_{name}")
        asked = compare(db, QUERIES, "heap", tables)
        for table in tables:
            ask(db, f"ANALYZE {table}")
        asked += compare(db, QUERIES, "heap", tables, ["as shipped", "every reduction"])
        seen = [ask(db, "SELECT attname, null_frac, n_distinct, most_common_vals, histogram_bounds FROM pg_stats"
                        f" WHERE tablename = '{table}' ORDER BY attname") for table in tables[:3]]
        assert seen[0] and seen[1:] == seen[:1] * 2, seen

        for kind, columns in TYPES.items():
            names = ", ".join(f"{column} {ty}" for column, ty in columns.items())
            casts = ", ".join(f"{column}::{ty} AS {column}" for column, ty in columns.items())
            ask(db, f"CREATE TABLE heap_{kind} AS SELECT {casts} FROM heap;"
                    + "".join(foreign(f"{name}_{kind}", name, names) for name in kinds))
            asked += compare(db, TYPED, f"heap_{kind}", [f"{name}_{kind}" for name in kinds], ["as shipped", "none"])

        # Each file gives the bytes it holds. An annotated string is read by
        # the input function of bytea, which knows two notations.
        for name, bare in kinds.items():
            files = ", ".join(map(str, bare)) or "-1"
            ask(db, foreign(f"{name}_bytes", name, "id bigint, s bytea")
                    + f"CREATE TABLE heap_{name}_bytes AS SELECT id, CASE WHEN id / {ROWS} IN ({files})"
                      " THEN convert_to(s, 'UTF8') ELSE s::bytea END AS s FROM heap;")
            asked += compare(db, BYTES, f"heap_{name}_bytes", [f"{name}_bytes"], ["as shipped", "none", "helpers"])

        failed = broken(db, spoiled)
        assert failed >= 2 * len(SPOILS), failed
        left_out = {condition: [scanned(db, f"SELECT id FROM {table} WHERE {condition}") for table in tables[:2]]
                    for condition in ("s = 'file 2 row 1107'", "s = 'zz'", "s = 'file 2 row 1107x'")}
        for condition, (marked, bare) in left_out.items():
            assert bare.get("Iceberg row groups pruned", 0) + bare.get("Iceberg files pruned", 0) > 0, left_out
    return {"answers_checked": asked, "managed": managed, "queries_failed_alike": failed, "left_out": left_out}


if __name__ == "__main__":
    assert "bloom_filter_options" in inspect.signature(pq.write_table).parameters, f"PyArrow {pa.__version__} writes no Bloom filters"
    database = f"unmarked_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {database} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as scratch:
            result = main(database, scratch)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
    print(json.dumps({"case": "unmarked-strings", **result, "all_checks_passed": True}), flush=True)
