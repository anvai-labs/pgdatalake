#!/usr/bin/env python3
"""A table's options and properties decide which Bloom filters our own files carry.

The same rows go into tables with the properties and into one without, as a
foreign table and, on PostgreSQL 19, as managed ones, against a catalog and
object store in this process. A heap table holds the truth.

Pins:
  1. PyArrow reads from each file the rows that were written, and only a file
     with filters names their writer.
  2. An equality and an IN skip the row groups without the value, in the files
     with filters only, and return the rows of the heap table. A char(n) column
     may have filters, and no query uses them.
  3. The user is told once per write session what is not done as the properties
     say: a column of another type, no such column, a rate out of range, a filter
     too large for its column. Nobody is told about a table without the
     properties, a filter missing from a small file, or a file that a savepoint
     discarded. A name that the client's encoding cannot hold does not fail the
     write.
  4. A rewrite of the files keeps the filters.
  5. A cancel or termination during the catalog's commit does not surface in the
     notice after it: the local transaction commits too.
  6. The local options do the same without properties, from a table's option and
     from its row, and go before the properties where a table has both. What
     cannot be done as they say is an error before anything is uploaded. A name
     that needs double quotes reaches its column, and a rate from the row counts
     as one from the option.
  7. Every file of every path, a rewrite included, carries what a reader skips
     pages by: the bounds and the count of NULLs of each column, and both page
     indexes (module 05e, W1).
"""

from importlib import import_module
import io
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
pruning = import_module("fdw-join-pruning-check")
writes = import_module("fdw-direct-write-check")
from publication_fixture import sql  # noqa: E402
from scan_helper_checks import managed_tables  # noqa: E402

# Each group holds more than 1 MiB of a column with filters: below that the
# reader does not ask for one column's filters from among those of others.
GROUPS, GROUP = 3, 150_000
COLUMNS = (("k", pa.int64(), "long", "bigint"), ("t", pa.string(), "string", "text"),
           ("c", pa.string(), "string", "char(40)"), ("n", pa.int32(), "int", "integer"),
           ("d", pa.float64(), "double", "double precision"))
KEY = "write.parquet.bloom-filter-"
PROPERTIES = {f"{KEY}enabled.column.{c}": "true" for c in ("k", "t", "c", "n", "d", "gone", "日本")} | {
    f"{KEY}fpp.column.n": "0.0001", f"{KEY}fpp.column.t": "0.5"}
OPENED = [
    f'NOTICE:  lakehouse: table property "{KEY}fpp.column.t" is outside 0.0001 through 0.1, using 0.1',
    f'NOTICE:  lakehouse: table property "{KEY}enabled.column.d" names a column of another type, writing no Bloom filter',
    f'NOTICE:  lakehouse: table property "{KEY}enabled.column.gone" names no column declared here, writing no Bloom filter',
    f'NOTICE:  lakehouse: table property "{KEY}enabled.column.日本" names no column declared here, writing no Bloom filter']
TOO_LARGE = ('NOTICE:  lakehouse: Bloom filter of column "n" left out of a data file, it is too large for '
             'what the column holds')
NO_FILTER = "parquet-rs version "
FILTERS = "anvai-io-writer version "
# Spread over the whole range, so that no bound of a group excludes a value.
VALUES = ("('x' || substr(md5(g::text), 1, 15))::bit(60)::bigint, 't' || md5(g::text), "
          "left(md5(g::text), 36), hashint4(g), g::float8")


def told(db, statement, ends=False):
    """The lines a statement sends to the user. `ends`: its session may end."""
    result = subprocess.run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db], input=statement, encoding="utf-8",
                            capture_output=True, timeout=180)
    assert result.returncode == 0 or ends, result.stderr
    return [line for line in result.stderr.splitlines() if line.startswith(("NOTICE", "WARNING"))]


def pruned(db, table, condition):
    plan = sql(db, "SET max_parallel_workers_per_gather = 0; "
                   f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT * FROM {table} WHERE {condition}")
    for node in pruning.iter_plans(json.loads(plan)[0]["Plan"]):
        if "Iceberg files examined" in node:
            return int(node.get("Iceberg row groups pruned", 0))
    return 0  # a managed table without a condition for the reader


def committed(origin, name):
    return [origin["objects"][path] for path in sorted(writes.referenced_data_files(origin, name))
            if not path.endswith("/base.parquet")]


def check_files(db, origin, name, writer, rows):
    found = []
    for body in committed(origin, name):
        file = pq.ParquetFile(io.BytesIO(body))
        assert file.metadata.created_by.startswith(writer), (name, file.metadata.created_by)
        table = file.read()
        found += zip(*(table.column(c[0]).to_pylist() for c in COLUMNS))
    want = [tuple(json.loads(line)) for line in sql(
        db, "SELECT json_build_array(k, t, c, n, d) FROM heap WHERE d > 0 ORDER BY d").splitlines()]
    assert len(want) == rows
    trimmed = [(k, t, c.rstrip(" "), n, d) for k, t, c, n, d in found]
    assert sorted(trimmed, key=lambda r: r[4]) == [(k, t, c.rstrip(" "), n, d) for k, t, c, n, d in want], name


def check_sections(origin, name):
    """The count of NULLs of each column of each file is that of its rows, and
    both page indexes are there. The bounds are those of the rows where PyArrow
    shows them: of a float column it shows none, because our writer declares
    the IEEE 754 total order for it, which Arrow 27 does not know."""
    checked = bounded = 0
    for body in committed(origin, name):
        file = pq.ParquetFile(io.BytesIO(body))
        table = file.read()
        first = 0
        for g in range(file.metadata.num_row_groups):
            group = file.metadata.row_group(g)
            for c, column in enumerate(COLUMNS):
                chunk = group.column(c)
                assert chunk.has_column_index and chunk.has_offset_index, (name, g, column[0], "page indexes")
                stats, data = chunk.statistics, table.column(c)[first:first + group.num_rows]
                assert stats is not None and stats.has_null_count, (name, g, column[0], "statistics")
                assert stats.null_count == data.null_count, (name, g, column[0], "NULLs", stats.null_count, data.null_count)
                if data.null_count < len(data) and not pa.types.is_floating(column[1]):
                    assert stats.has_min_max, (name, g, column[0], "missing bounds")
                if stats.has_min_max:
                    bounds = pc.min_max(data).as_py()
                    assert (stats.min, stats.max) == (bounds["min"], bounds["max"]), (name, g, column[0], stats, bounds)
                bounded += stats.has_min_max
                checked += 1
            first += group.num_rows
        assert first == file.metadata.num_rows
    assert checked, (name, "no column chunks")
    return checked, bounded


def check_answers(db, name, plain, groups):
    one = sql(db, f"SELECT k, t, c FROM heap WHERE d = {GROUP + 9}").split("|")
    for column, value, other in (("k", one[0], str(int(one[0]) + 1)), ("t", f"'{one[1]}'", "'t8'"),
                                 ("c", f"'{one[2]}'", "'8'")):
        for condition, matching in ((f"{column} = {value}", 1), (f"{column} = {other}", 0),
                                    (f"{column} IN ({value}, {other})", 1)):
            asked = f"SELECT count(*), sum(k), min(t), max(c) FROM {{}} WHERE {condition}"
            assert sql(db, asked.format(name)) == sql(db, asked.format("heap")), (name, condition)
            if name != plain:
                # PostgreSQL compares char(n) without its padding, so no filter
                # is asked. A rate of 0.1 for `t` lets some groups pass.
                most = 0 if column == "c" else groups - matching
                least = min(most, 1) if column == "t" else most
                more = pruned(db, name, condition) - pruned(db, plain, condition)
                assert least <= more <= most, (name, condition, more, groups)


def check_discarded(db, name):
    # The file of the savepoint has too large a filter, and is not committed.
    # The savepoint inside it closes that file.
    lines = told(db, f"""SET lakehouse.direct_stage_max_size = 64;
        BEGIN; INSERT INTO {name} (d) VALUES (-1); SAVEPOINT s;
        INSERT INTO {name} SELECT {VALUES} FROM generate_series(1, {GROUPS * GROUP}) g;
        SAVEPOINT inner_; INSERT INTO {name} (d) VALUES (-2); ROLLBACK TO s; COMMIT""")
    assert sorted(lines) == sorted(OPENED), lines


def check_interrupted(db, origin, name):
    for number, signal in enumerate(("cancel", "terminate"), 1):
        app = f"{signal}_{name}"

        def send(_):
            assert sql(db, f"SELECT pg_{signal}_backend(pid) FROM pg_stat_activity "
                           f"WHERE application_name = '{app}' AND datname = '{db}'") == "t"

        before = len(committed(origin, name))
        origin["hooks"]["before_success"] = send
        lines = told(db, f"""SET application_name = '{app}';
            BEGIN; INSERT INTO done VALUES ('{app}');
            INSERT INTO {name} SELECT {VALUES} FROM generate_series(1, {GROUPS * GROUP}) g; COMMIT""", ends=True)
        assert "before_success" not in origin["hooks"] and TOO_LARGE in lines, (app, lines)
        assert len(committed(origin, name)) > before, app
        assert sql(db, f"SELECT count(*) FROM done WHERE app = '{app}'") == "1", (app, "local part lost")


def quiet(name):
    """Asks for no filter, or by local options, which are followed or refused."""
    return name == "plain" or name.startswith("local_")


def check_rate(origin, made):
    """The rate of 0.1 halves the default's filters, 128 KiB for each, from every store."""
    sizes = [sum(map(len, committed(origin, name))) for name in made if name.startswith("local_")]
    assert max(sizes) - min(sizes) < 64 << 10, sizes


def check_names(db, origin, name):
    """Names that SQL has to quote, one with a double quote inside."""
    sql(db, f"""CREATE FOREIGN TABLE {name} ("MiXed" bigint, "a""b" text) SERVER catalog OPTIONS
                    (table '{db}.{name}', writable 'true', parquet_bloom_columns '"MiXed", "a""b"');
                INSERT INTO {name} SELECT g, 't' || g FROM generate_series(1, 1000) g""")
    [body] = committed(origin, name)
    assert pq.ParquetFile(io.BytesIO(body)).metadata.created_by.startswith(FILTERS)
    assert sql(db, f"""SELECT count(*), max("a""b") FROM {name} WHERE "MiXed" = 7""") == "1|t7"


def check_refused(db, origin, cow):
    """What the options cannot mean fails the write and leaves no object behind."""
    before = set(origin["objects"])

    def given(table, columns):
        # Past the check of set_table_option: by ALTER TABLE, which an unmodified server refuses, or in the row.
        if cow:
            return f"ALTER TABLE {table} SET (parquet_bloom_columns = '{columns}')"
        return f"UPDATE lakehouse.managed_tables SET parquet_bloom_columns = '{columns}' WHERE relid = '{table}'::regclass"

    row = "SELECT lakehouse.set_table_option('local_cow', 'parquet_bloom_columns', 'k, t')"
    for table, change, back, error in (
            ("local_foreign", "ALTER FOREIGN TABLE local_foreign OPTIONS (SET parquet_bloom_columns 'k, c')",
             "ALTER FOREIGN TABLE local_foreign OPTIONS (SET parquet_bloom_columns 'k, t')", "of type character"),
            ("local_foreign", "ALTER FOREIGN TABLE local_foreign RENAME t TO u",
             "ALTER FOREIGN TABLE local_foreign RENAME u TO t", "does not have"),
            ("local_cow", given("local_cow", "k, gone"),
             "ALTER TABLE local_cow RESET (parquet_bloom_columns)" if cow else row, "does not have"),
            ("local_cow", "UPDATE lakehouse.managed_tables SET parquet_bloom_columns = 'k, c' WHERE relid = 'local_cow'::regclass",
             row, "of type character")):
        if sql(db, f"SELECT to_regclass('{table}') IS NULL") == "t":
            continue
        sql(db, change)
        result = subprocess.run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db], encoding="utf-8", timeout=180,
                                input=f"INSERT INTO {table} (k) VALUES (1)", capture_output=True)
        assert result.returncode and "parquet_bloom_columns" in result.stderr and error in result.stderr, result.stderr
        assert set(origin["objects"]) == before, change
        sql(db, back)
        sql(db, f"BEGIN; INSERT INTO {table} (k) VALUES (1); ROLLBACK")
    if sql(db, "SELECT to_regclass('local_staged') IS NULL") == "t":
        return
    # Staged rows wait until the option is corrected.
    sql(db, given("local_staged", "k, c") + "; INSERT INTO local_staged (d) VALUES (-3)")
    publish = "SELECT lakehouse.publish_staged('local_staged')"
    result = subprocess.run(["psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", db], encoding="utf-8", timeout=180,
                            input=publish, capture_output=True)
    assert result.returncode and "of type character" in result.stderr, result.stderr
    assert set(origin["objects"]) == before
    sql(db, given("local_staged", "k, t"))
    sql(db, publish)
    assert set(origin["objects"]) != before
    assert sql(db, "SELECT count(*) FROM local_staged WHERE d = -3") == "1"


def main(db, root):
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    names = ("plain", "foreign_", "cow", "staged", "local_foreign", "local_cow", "local_staged")
    tables = {}
    quoted = (("MiXed", pa.int64(), "long"), ('a"b', pa.string(), "string"))
    for name in (*names, "quoted"):
        columns = quoted if name == "quoted" else COLUMNS
        location = f"s3://warehouse/{db}/{name}"
        directory = root / name
        directory.mkdir()
        fields = [pruning.fid(c[0], c[1], n) for n, c in enumerate(columns, 1)]
        ice = [{"id": n, "name": c[0], "required": False, "type": c[2]} for n, c in enumerate(columns, 1)]
        pruning.write_iceberg_table(directory, location, uuid4(), fields, ice, [
            ("base.parquet", [pa.array([None], f.type) for f in fields], None)])
        metadata = json.loads((directory / "metadata.json").read_bytes())
        metadata["properties"] = PROPERTIES if name == "local_foreign" or not (quiet(name) or name == "quoted") else {}
        (directory / "metadata.json").write_text(json.dumps(metadata))
        for path in directory.iterdir():
            objects[f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
        tables[name] = {"route": f"/v1/enrolled/namespaces/{db}/tables/{name}", "pointer": f"{location}/metadata.json"}
    declared = ", ".join(f"{c[0]} {c[3]}" for c in COLUMNS)
    rows = GROUPS * GROUP
    with writes.write_origin(objects, tables, {}) as origin:
        sql(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{origin["url"]}', warehouse 'smoke', s3_endpoint '{origin["url"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE TABLE heap ({declared});
            CREATE TABLE done (app text);
            INSERT INTO heap VALUES (NULL, NULL, NULL, NULL, NULL);
            INSERT INTO heap SELECT {VALUES} FROM generate_series(1, {rows}) g""")
        sections = bounded = 0
        made = ["plain", "foreign_", "local_foreign"]
        for name in made:
            local = ", parquet_bloom_columns 'k, t', parquet_bloom_fpp '0.1'" if name == "local_foreign" else ""
            sql(db, f"CREATE FOREIGN TABLE {name} ({declared}) SERVER catalog OPTIONS "
                    f"(table '{db}.{name}', writable 'true', parquet_row_group_rows '{GROUP}'{local})")
        cow = managed_tables(lambda query: sql(db, query))
        if cow is not None:
            # Each costs a large file. On an unmodified server one of each write mode, with and without options.
            for name in ("cow", "staged", "local_cow", "local_staged") if cow else ("cow", "local_staged"):
                # An option of the table for one, its row for the other.
                given = {"write_mode": name.removeprefix("local_"), "parquet_row_group_rows": GROUP}
                if name == "local_staged":
                    given |= {"parquet_bloom_columns": "k, t", "parquet_bloom_fpp": 0.1}
                clause = "WITH (" + ", ".join(f"{option} = '{value}'" for option, value in given.items()) + ")"
                sql(db, f"CREATE TABLE {name} ({declared}) USING lakehouse {clause if cow else ''}; "
                        f"SELECT lakehouse.attach_table('{name}', '{db}.{name}', 'catalog')")
                if not cow:
                    # An unmodified server takes every option as a row.
                    sql(db, "SELECT " + ", ".join(f"lakehouse.set_table_option('{name}', '{option}', '{value}')"
                                                  for option, value in given.items()))
                made.append(name)
            if "local_cow" in made:
                sql(db, "SELECT lakehouse.set_table_option('local_cow', 'parquet_bloom_columns', 'k, t'), "
                        "lakehouse.set_table_option('local_cow', 'parquet_bloom_fpp', '0.1')")
        for name in made:
            # Two statements: a small file first, then a large one.
            for begin, end, large in ((1, 10, []), (11, rows, [TOO_LARGE])):
                encoding = "UTF8" if large else "LATIN1"
                lines = told(db, f"SET client_encoding = {encoding}; INSERT INTO {name} SELECT {VALUES} FROM generate_series({begin}, {end}) g")
                if name.endswith("staged"):
                    assert lines == [], lines
                    lines = told(db, f"SET client_encoding = {encoding}; SELECT lakehouse.publish_staged('{name}')")
                want = OPENED + large if large else [line.replace("日本", "??????") for line in OPENED]
                assert sorted(lines) == ([] if quiet(name) else sorted(want)), (name, lines)
            check_files(db, origin, name, NO_FILTER if name == "plain" else FILTERS, rows)
            check_answers(db, name, "plain", GROUPS)
            sections, bounded = map(sum, zip((sections, bounded), check_sections(origin, name)))
        check_rate(origin, made)
        check_names(db, origin, "quoted")
        for name in made:
            pin = json.loads(origin["state"][name]["metadata"])["current-snapshot-id"]
            before = committed(origin, name)
            lines = told(db, f"SELECT * FROM lakehouse.rewrite_data_files('{name}', {pin}, min_input_files => 2, dry_run => false)")
            assert sorted(lines) == ([] if quiet(name) else sorted([*OPENED, TOO_LARGE])), (name, lines)
            assert committed(origin, name) != before, name
        for name in made:
            check_answers(db, name, "plain", GROUPS)
            sections, bounded = map(sum, zip((sections, bounded), check_sections(origin, name)))
        for name in {"foreign_", "cow"}.intersection(made):
            check_discarded(db, name)
            check_interrupted(db, origin, name)
        check_refused(db, origin, cow)
    return {"tables": made, "rows": rows, "column_chunks_checked": sections,
            "left_out": [name for name in names if name not in made], "with_bounds_pyarrow_shows": bounded}


if __name__ == "__main__":
    name = f"bloom_writer_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as scratch:
            result = main(name, Path(scratch))
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "bloom-writer", **result, "all_checks_passed": True}), flush=True)
