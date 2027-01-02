#!/usr/bin/env python3
"""A bytea column gets the bytes of a value of fixed length, in every read.

A Parquet file does not say whether 16 bytes of a fixed length are an Iceberg
`uuid` or a `fixed[16]`. They were once rendered as the text of a uuid for
every column, so a `bytea` column held the 36 characters of that text, and no
condition on the right bytes held. A value of any other length stopped the
query. PyArrow writes one table with such columns. A heap table holds the
truth. A fake catalog and object origin serve them, no storage stack.

Pins:
  1. Every query returns what it returns on the heap table: each operator, join,
     grouping, order and aggregate, serial, parallel and with helpers, with each
     way to skip rows on and off, before and after ANALYZE; as a foreign table,
     a bound one and, where the server has them, a managed one.
  2. A uuid or text column over such values gives what it always gave. A text
     column over another length is refused by name.
  3. An equality delete keyed on such a column takes its rows, and no others.
     So it does where the data files and the delete file store the field as
     different types of Parquet.
  4. INSERT ... SELECT stores the bytes, in a heap table and in a lake table. An
     UPDATE, DELETE or MERGE on a managed table keeps those of a binary column.
     Every write on a `fixed` field is refused.
  5. IMPORT FOREIGN SCHEMA declares `fixed` and `binary` as bytea.
  6. The search that the release notes give for values that were stored wrongly
     finds them, and nothing else, in UTF8 and SQL_ASCII; the repair they give
     restores the bytes.
"""

from importlib import import_module
import inspect
import io
import json
import os
import re
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(__file__))
from embedded_reader_fixture import MANIFEST_LIST_SCHEMA, MANIFEST_SCHEMA, write_avro  # noqa: E402
from publication_fixture import sql  # noqa: E402

strings = import_module("unmarked-strings-check")
pruning = strings.pruning
write_origin = import_module("fdw-direct-write-check").write_origin
ask, compare, outcome = strings.ask, strings.compare, strings.outcome

FILES, GROUP = 4, 1000
ROWS = 3 * GROUP
# The Iceberg type of a column, the type of its values in the file, and how the
# table declares it. `w` is out of the format: its type has no length.
COLUMNS = {"id": ("long", pa.int64(), "bigint"), "k": ("long", pa.int64(), "bigint"),
           "b": ("uuid", pa.binary(16), "bytea"), "w": ("binary", pa.binary(16), "bytea"),
           "u": ("uuid", pa.binary(16), "uuid"), "f4": ("fixed[4]", pa.binary(4), "bytea"),
           "f16": ("fixed[16]", pa.binary(16), "bytea")}
# A bound table takes no `binary` field whose values have a fixed length.
BOUND = ("id", "k", "b", "u", "f4", "f16")
BYTES = ("b", "w", "f4", "f16")
# A plan that is serial by its cost, since a limit of no workers allows no helper.
HELPERS = "SET parallel_setup_cost = 1e12; SET lakehouse.scan_helpers = 2; SET lakehouse.instance_cache = off; "
LATE = ("id", "f4", "f16", "u")
# An Iceberg type with the length of its values, and the ways to store them.
STORED = {"binary16": ("binary", 16, (pa.binary(16), pa.binary())), "binary5": ("binary", 5, (pa.binary(5), pa.binary())),
          "fixed16": ("fixed[16]", 16, (pa.binary(16), pa.binary())), "fixed5": ("fixed[5]", 5, (pa.binary(5), pa.binary())),
          "uuid": ("uuid", 16, (pa.binary(16), str.lower, str.upper)),
          # A `uuid` column cannot be read from byte arrays, but the other columns can.
          "unread_uuid": ("uuid", 16, (pa.binary(16), pa.binary(), str.upper, str.encode, lambda text: text.upper().encode()))}
# The keys of a delete file: numbers of values, or NULL, each with its `k`.
KEYS = {"one": [(0, 7)], "null": [(0, None)], "many": [(0, n) for n in (*range(3, 90, 7), None)],
        "pairs": [(1, 4), (2, 11), (0, None), (1, 200), (2, 7)]}
LITERALS = {"some": 7, "high": 200, "single": 1234, "nowhere": None}
QUERIES = """
    SELECT id, {c} FROM {t} WHERE {c} = {some} ORDER BY id
    SELECT count(*), sum(id) FROM {t} WHERE {c} = {single}
    SELECT count(*), sum(id) FROM {t} WHERE {c} = {nowhere}
    SELECT count(*), sum(id) FROM {t} WHERE {c} <> {some}
    SELECT count(*), sum(id) FROM {t} WHERE {c} < {high}
    SELECT count(*), sum(id) FROM {t} WHERE {c} >= {high}
    SELECT count(*), sum(id) FROM {t} WHERE {c} BETWEEN {some} AND {high}
    SELECT count(*), sum(id) FROM {t} WHERE {c} IN ({some}, {single}, {nowhere})
    SELECT count(*), sum(id) FROM {t} WHERE {c} NOT IN ({some}, {high})
    SELECT count(*), sum(id) FROM {t} WHERE {c} IS NULL
    SELECT count(*), count({c}), sum(id) FROM {t} WHERE {c} IS NOT NULL
    SELECT count(*), sum(id) FROM {t} WHERE {c} = {some} AND k = 3
    SELECT count(*), sum(id) FROM {t} WHERE {c} = {some} OR id < 10
    SELECT count(*), count({c}), count(DISTINCT {c}), sum(octet_length({c})) FROM {t}
    SELECT k, count({c}), count(DISTINCT {c}) FROM {t} GROUP BY k ORDER BY k
    SELECT {c}, count(*) FROM {t} GROUP BY {c} ORDER BY count(*) DESC, {c} LIMIT 9
    SELECT {c}, id FROM {t} ORDER BY {c}, id LIMIT 9
    SELECT {c}, id FROM {t} ORDER BY {c} DESC NULLS LAST, id LIMIT 9
    SELECT {c}, id FROM {t} WHERE k = 2 ORDER BY {c} DESC NULLS FIRST, id DESC LIMIT 3
    SELECT count(*), sum(a.id), sum(j.id) FROM {t} a JOIN keys j ON a.{c} = j.{c}
    SELECT count(*), sum(a.id) FROM {t} a JOIN keys j ON a.{c} = j.{c} AND a.id = j.id
    SELECT count(*), sum(a.id), sum(o.id) FROM {t} a JOIN {t} o ON a.{c} = o.{c} WHERE o.id < 40
    SELECT count(*), sum(a.id) FROM {t} a WHERE EXISTS (SELECT FROM keys j WHERE j.{c} = a.{c})
    SELECT count(*), sum(a.id) FROM {t} a WHERE {c} NOT IN (SELECT {c} FROM keys)
    SELECT j.id, s.n, s.m FROM keys j, LATERAL (SELECT count(*) n, sum(a.id) m FROM {t} a WHERE a.{c} = j.{c}) s ORDER BY 1
    WITH q AS MATERIALIZED (SELECT {c}, count(*) n FROM {t} GROUP BY {c}) SELECT max(n), sum(n) FROM q WHERE {c} > {some}
"""
MIN_MAX = """
    SELECT min({c}), max({c}) FROM {t}
    SELECT k, min({c}), max({c}) FROM {t} GROUP BY k ORDER BY k
"""
WHOLE = """
    SELECT {all} FROM {t} ORDER BY id
    SELECT count(*), sum(id) FROM {t} WHERE u = '{uuid}'
    SELECT count(DISTINCT u), min(u::text), max(u::text) FROM {t}
    SELECT count(*), sum(a.id) FROM {t} a JOIN {t} b USING (u) WHERE b.id < 40
"""
DAMAGED = r"octet_length({c}) = 36 AND encode({c}, 'escape') ~ '^[0-9a-f]{{8}}(-[0-9a-f]{{4}}){{3}}-[0-9a-f]{{12}}$'"
REPAIRED = "decode(replace(encode({c}, 'escape'), '-', ''), 'hex')"


def stored(number, width):
    """The bytes for a number: of either sign, and in no order of their own."""
    return bytes((number * 89 + at * 37) % 256 for at in range(width - 2)) + number.to_bytes(2, "big")


def rows():
    """Runs of equal values, values of one row, and NULLs."""
    found = []
    for n in range(FILES * ROWS):
        run = n // 40
        number = {0: run // 4 % 300, 1: n, 2: 200}.get(run % 4)
        cells = [None if number is None else stored(number, 4 if name == "f4" else 16) for name in COLUMNS]
        found.append((n, run % 7, *cells[2:]))
    return found


def literal(value):
    return "NULL" if value is None else f"'\\x{value.hex()}'::bytea"


def write(root, db, origin, name, columns, data, key=None):
    """A table of one file for each 3000 rows. `key` names the column and the
    value of an equality delete."""
    directory = root / name
    directory.mkdir()
    location, identity = f"s3://warehouse/{db}/{name}", uuid4()
    numbers = {column: number for number, column in enumerate(COLUMNS, 1)}
    fields = [pruning.fid(column, COLUMNS[column][1], numbers[column]) for column in columns]
    ice = [{"id": numbers[c], "name": c, "required": False, "type": COLUMNS[c][0]} for c in columns]
    places, files = [list(COLUMNS).index(column) for column in columns], []
    for start in range(0, len(data), ROWS):
        part = data[start:start + ROWS]
        cells = [[row[place] for row in part] for place in places]
        bounds = [{}, {}, {}, {}]
        for column, held in zip(columns, cells):
            known = [cell if isinstance(cell, bytes) else cell.to_bytes(8, "little") for cell in
                     (pick([cell for cell in held if cell is not None]) for pick in (min, max))]
            for into, value in zip(bounds, (*known, len(held), held.count(None))):
                into[numbers[column]] = value
        files.append((f"part-{start // ROWS}.parquet",
                      [pa.array(held, field.type) for held, field in zip(cells, fields)], bounds))
    plain, kinds = pq.write_table, [c for c in columns if c in BYTES]

    def store(table, path, **options):
        number = int(Path(path).stem.split("-")[1])
        plain(table, path, **options, store_schema=False, write_page_index=True, data_page_size=4096,
              write_batch_size=128, use_dictionary=number % 2 == 0,
              bloom_filter_options={c: {"ndv": GROUP, "fpp": 0.001} for c in kinds})
        for field in pq.ParquetFile(path).schema:
            if field.name in kinds:
                assert (field.physical_type, str(field.logical_type)) == ("FIXED_LEN_BYTE_ARRAY", "None"), field

    pq.write_table = store
    try:
        pruning.write_iceberg_table(directory, location, identity, fields, ice, files, row_group_size=GROUP)
    finally:
        pq.write_table = plain
    if key is not None:
        field = fields[columns.index(key[0])]
        keys = pa.table([pa.array([key[1]], field.type)], schema=pa.schema([field]))
        delete(directory, location, keys, [numbers[key[0]]], len(data))
    for path in directory.iterdir():
        origin["objects"][f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
    origin["tables"][name] = {"route": f"/v1/enrolled/namespaces/{db}/tables/{name}",
                              "pointer": f"{location}/metadata.json"}
    return identity


def delete(directory, location, keys, numbers, count):
    """Add an equality delete of the rows of `keys` to a table."""
    path, manifest = directory / "deletes.parquet", directory / "deletes.avro"
    pq.write_table(keys, path, store_schema=False)
    metadata = json.loads((directory / "metadata.json").read_text())
    write_avro(manifest, MANIFEST_SCHEMA, {
        "schema": json.dumps(metadata["schemas"][0]), "schema-id": "0", "partition-spec": "[]",
        "partition-spec-id": "0", "format-version": "2", "content": "deletes",
    }, [{"status": 1, "snapshot_id": 1, "data_file": {
        "content": 2, "file_path": f"{location}/{path.name}", "file_format": "PARQUET", "record_count": len(keys),
        "partition": {}, "file_size_in_bytes": path.stat().st_size, "equality_ids": numbers}}])

    def entry(avro, content, held):
        return {"manifest_path": f"{location}/{avro.name}", "manifest_length": avro.stat().st_size,
                "partition_spec_id": 0, "content": content, "sequence_number": content + 1,
                "min_sequence_number": content + 1, "added_snapshot_id": 1, "added_files_count": 1,
                "existing_files_count": 0, "deleted_files_count": 0, "added_rows_count": held,
                "existing_rows_count": 0, "deleted_rows_count": 0}

    (directory / "snap.avro").unlink()
    write_avro(directory / "snap.avro", MANIFEST_LIST_SCHEMA, {
        "snapshot-id": "1", "parent-snapshot-id": "null", "sequence-number": "2", "format-version": "2",
    }, [entry(directory / "data.avro", 0, count), entry(manifest, 1, len(keys))])
    metadata["last-sequence-number"] = metadata["snapshots"][0]["sequence-number"] = 2
    (directory / "metadata.json").write_text(json.dumps(metadata))


def declared(columns, types=()):
    return ", ".join(f"{c} {dict(types).get(c, COLUMNS[c][2])}" for c in columns)


def faces(db, name, columns, identity, managed):
    """Every kind of table that reads `name`, by its local name."""
    remote, url = f"{db}.{name}", ask(db, "SELECT option_value FROM pg_foreign_server, pg_options_to_table(srvoptions)"
                                          " WHERE srvname = 'catalog' AND option_name = 'endpoint'")
    found = [name]
    ask(db, f"CREATE FOREIGN TABLE {name} ({declared(columns)}) SERVER catalog OPTIONS (table '{remote}')")
    if set(columns) <= set(BOUND):
        found.append(f"bound_{name}")
        bind(db, name, declared(columns), identity, url)
    if managed:
        found.append(f"managed_{name}")
        attach(db, f"managed_{name}", name, declared(columns))
    return found


def bind(db, name, columns, identity, url):
    remote = f"{db}.{name}"
    ask(db, f"""
        CREATE SERVER bound_{name} FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{url}', warehouse 'smoke', s3_endpoint '{url}', catalog_prefix 'enrolled',
             s3_region 'us-east-1', storage_root 's3://warehouse/{db}/{name}', expected_table_uuid '{identity}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER bound_{name} OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret', token 'fixture-token');
        CREATE FOREIGN TABLE bound_{name} ({columns}) SERVER bound_{name}
            OPTIONS (table '{remote}', snapshot_id '1')""")


def attach(db, local, name, columns):
    ask(db, f"CREATE TABLE {local} ({columns}) USING lakehouse;"
            f"SELECT lakehouse.attach_table('{local}', '{db}.{name}', 'catalog')")


def expand(lines, columns, major):
    """The queries for each column of bytes."""
    found = []
    for column in columns:
        width = 4 if column == "f4" else 16
        values = {name: literal(bytes(width) if number is None else stored(number, width))
                  for name, number in LITERALS.items()}
        queries = lines + (MIN_MAX if major >= 18 else "")
        found += [q.strip().format(c=column, t="{t}", **values) for q in queries.strip().splitlines()]
    return found


def reads(db, tables, columns, major):
    """Every query gives the answer of the heap table, on each table."""
    kinds = [column for column in columns if column in BYTES]
    uuid = UUID(bytes=stored(7, 16))
    whole = [q.strip().format(all=", ".join(columns), t="{t}", uuid=uuid) for q in WHOLE.strip().splitlines()]
    queries = expand(QUERIES, kinds, major) + (whole if "u" in columns else whole[:1])
    settings = [name for name in strings.SETTINGS if name != "helpers"] if "w" in kinds else ["as shipped", "every reduction"]
    asked = compare(db, queries, "heap", tables, settings)
    if "lakehouse.scan_helpers" in strings.KNOWN:
        want = strings.each(db, "", queries, "heap")
        # A bound read has no helpers.
        for table in (name for name in tables if not name.startswith("bound_")):
            # One at a time: a server may allow no more helpers than one scan asks for.
            plan = json.loads(ask(db, HELPERS + f"EXPLAIN (ANALYZE, FORMAT JSON) SELECT {', '.join(kinds)} FROM {table}"))[0]["Plan"]
            assert plan.get("Lakehouse Helpers Started", 0) > 0, plan
            for query, right, got in zip(queries, want, strings.each(db, HELPERS, queries, table)):
                assert got == right, ("helpers", table, query, got[:300], right[:300])
                asked += 1
    for table in tables:
        ask(db, f"ANALYZE {table}")
    asked += compare(db, queries, "heap", tables, ["as shipped"])
    described = [ask(db, "SELECT attname, null_frac, avg_width, n_distinct, most_common_vals, most_common_freqs,"
                         f" histogram_bounds FROM pg_stats WHERE tablename = '{table}'"
                         f" AND attname IN ({', '.join(repr(c) for c in kinds)}) ORDER BY 1") for table in ("heap", *tables)]
    assert described[0] and described[1:] == described[:1] * len(tables), described
    return asked


def deletes(db, tables, column, value):
    """The rows that the delete leaves, also where a query leaves the column out."""
    same = "IS NULL" if value is None else f"= {literal(value) if column != 'u' else repr(str(UUID(bytes=value)))}"
    left = f"heap WHERE ({column} {same}) IS NOT TRUE"
    for table in tables:
        for what in ("count(*), sum(id)", f"count(*), sum(id), count({column}), count(DISTINCT {column})"):
            want = ask(db, f"SELECT {what} FROM {left}")
            assert ask(db, f"SELECT {what} FROM {table}") == want, (table, what, want)
        gone = ask(db, f"SELECT count(*) FROM {table} WHERE {column} {same}")
        assert gone == "0", (table, gone)


def column_of(way, values):
    """These values as one file stores them."""
    if isinstance(way, pa.DataType):
        return pa.array(values, way)
    kind = pa.string() if isinstance(way(""), str) else pa.binary()
    return pa.array([value and way(str(UUID(bytes=value))) for value in values], kind)


def apart(root, db, origin):
    """Tables whose files store `v` in each way of its type, and a delete file
    that stores it in one of them. Gives the identity and the rows left of each."""
    left = {}
    for kind, (ice, width, ways) in STORED.items():
        data = [(n, n % 3, None if n % 9 == 5 else stored(n // len(ways) % 100, width)) for n in range(300 * len(ways))]
        for at, way in enumerate(ways):
            for what, keys in KEYS.items():
                name = f"apart_{kind}_{at}_{what}"
                directory, location, identity = root / name, f"s3://warehouse/{db}/{name}", uuid4()
                directory.mkdir()
                fields = [pruning.fid("id", pa.int64(), 1), pruning.fid("k", pa.int64(), 2), pruning.fid("v", pa.binary(), 3)]
                schema = [{"id": n, "name": c, "required": False, "type": t} for n, (c, t) in
                          enumerate((("id", "long"), ("k", "long"), ("v", ice)), 1)]
                parts = [[list(cells) for cells in zip(*data[n::len(ways)])] for n in range(len(ways))]
                plain = pq.write_table

                def store(table, path, **options):
                    held = column_of(ways[int(Path(path).stem.split("-")[1])], table.column("v").to_pylist())
                    plain(table.set_column(2, pruning.fid("v", held.type, 3), held), path, **options, store_schema=False)

                pq.write_table = store
                try:
                    pruning.write_iceberg_table(directory, location, identity, fields, schema, [
                        (f"part-{n}.parquet", [pa.array(c, f.type) for c, f in zip(part, fields)], None)
                        for n, part in enumerate(parts)], row_group_size=100)
                finally:
                    pq.write_table = plain
                values = [None if n is None else stored(n, width) for _, n in keys]
                held = column_of(way, values)
                table, numbers = pa.table([held], schema=pa.schema([pruning.fid("v", held.type, 3)])), [3]
                if what == "pairs":
                    table, numbers = table.append_column(fields[1], pa.array([k for k, _ in keys], pa.int64())), [3, 2]
                    gone = {(k, value) for (k, _), value in zip(keys, values)}
                    rest = [row for row in data if row[1:] not in gone]
                else:
                    rest = [row for row in data if row[2] not in values]
                assert len(rest) < len(data)
                delete(directory, location, table, numbers, len(data))
                for path in directory.iterdir():
                    origin["objects"][f"/warehouse/{db}/{name}/{path.name}"] = path.read_bytes()
                origin["tables"][name] = {"route": f"/v1/enrolled/namespaces/{db}/tables/{name}", "pointer": f"{location}/metadata.json"}
                left[name] = identity, rest
    return left


def keys_apart(db, left, url, managed):
    """A key finds its rows however either file stores it. A bound table takes
    no file that stores a field in another way than the type does."""
    wrong = []
    modes = {strings.PARALLEL: "Workers Launched"}
    if "lakehouse.scan_helpers" in strings.KNOWN:
        modes[HELPERS] = "Lakehouse Helpers Started"
    for name, (identity, rest) in left.items():
        kind = "uuid" if "uuid" in name else "bytea"
        columns = f"id bigint, k bigint, v {kind}"
        ask(db, f"CREATE FOREIGN TABLE {name} ({columns}) SERVER catalog OPTIONS (table '{db}.{name}')")
        bind(db, name, columns, identity, url)
        try:
            raise AssertionError((name, ask(db, f"SELECT count(*) FROM bound_{name}")))
        except RuntimeError as error:
            assert 'field "v" has incompatible physical type' in str(error), error
        tables = [name]
        if managed:
            attach(db, f"managed_{name}", name, columns)
            tables.append(f"managed_{name}")
        want = [f"{n}|{'' if v is None else UUID(bytes=v) if kind == 'uuid' else chr(92) + 'x' + v.hex()}" for n, _, v in rest]
        read = "k" if "unread" in name else "v"
        if read == "k":
            want = [f"{n}|{k}" for n, k, _ in rest]
        for table in tables:
            whole, counted = f"SELECT id, {read} FROM {table} ORDER BY id", f"SELECT count(*), sum(id) FROM {table}"
            for plan, proof in modes.items():
                for query in (whole, counted):
                    shown = ask(db, f"{plan} EXPLAIN (ANALYZE, COSTS OFF) {query}")
                    assert re.search(f"{proof}: [1-9]", shown), (query, shown)
            for plan in (strings.SERIAL, *modes):
                rows_ = ask(db, f"{plan} {whole}").splitlines()
                count = ask(db, f"{plan} {counted}")
                if rows_ != want or count != f"{len(rest)}|{sum(row[0] for row in rest)}":
                    wrong.append((table, len(rows_), count, len(want)))
    assert not wrong, wrong
    return len(left)


def added(db, tables):
    """A file from before a field was added has NULL there. A default is refused.
    So is every such file in a bound table, whatever the type of the field."""
    for name, column in (("late", "f4"), ("late", "u"), ("filled", "u")):
        kind, text = outcome(db, f"SELECT {column} FROM bound_{name}")
        assert kind == "error" and f'column "{column}" not in parquet schema' in text, text
    late, filled = ([name for name in names if "bound" not in name] for names in tables)
    for table in late:
        want = ask(db, "SELECT id, NULL, NULL, NULL FROM heap ORDER BY id")
        for prefix in (strings.SERIAL, strings.PARALLEL):
            assert ask(db, f"{prefix} SELECT {', '.join(LATE)} FROM {table} ORDER BY id") == want, table
        found = ask(db, f"SELECT count(*), count(f4), count(f16), count(u) FROM {table} WHERE f4 IS NULL AND f16 IS NULL")
        assert found == f"{FILES * ROWS}|0|0|0", (table, found)
        assert ask(db, f"SELECT count(*) FROM {table} WHERE f16 = {literal(stored(7, 16))} OR f4 IS NOT NULL") == "0"
    for table in filled:
        kind, text = outcome(db, f"SELECT f4 FROM {table}")
        assert kind == "error" and 'column "f4" not in parquet schema' in text, text
        assert ask(db, f"SELECT count(*), sum(id) FROM {table}") == ask(db, "SELECT count(*), sum(id) FROM heap")


def other_types(db):
    """A column of another type gives what it gave, or says what it cannot."""
    remote = f"SERVER catalog OPTIONS (table '{db}.whole')"
    ask(db, f"CREATE FOREIGN TABLE as_uuid (id bigint, f16 uuid, b uuid) {remote};"
            f"CREATE FOREIGN TABLE as_text (id bigint, f16 text, u text, f4 text) {remote};"
            "CREATE DOMAIN raw AS bytea CHECK (octet_length(VALUE) IN (4, 16));"
            f"CREATE FOREIGN TABLE as_raw (id bigint, f16 raw, f4 raw, w raw) {remote}")
    for query, want in (
            ("SELECT id, f16, b FROM as_uuid", "SELECT id, encode(f16, 'hex')::uuid, encode(b, 'hex')::uuid FROM heap"),
            ("SELECT id, f16, u FROM as_text", "SELECT id, encode(f16, 'hex')::uuid::text, u::text FROM heap"),
            ("SELECT id, f16, f4, w FROM as_raw", "SELECT id, f16, f4, w FROM heap")):
        assert ask(db, query + " ORDER BY id") == ask(db, want + " ORDER BY id"), query
    for query in ("SELECT f4 FROM as_text", "SELECT f4 FROM as_text WHERE id = 120"):
        kind, text = outcome(db, query)
        assert kind == "error" and 'column "f4" is stored as FixedSizeBinary(4), which is read into a column of' \
            " type bytea only" in text, (kind, text)
    assert ask(db, "SELECT count(*), sum(id) FROM as_text") == ask(db, "SELECT count(*), sum(id) FROM heap")


def imported(db):
    ask(db, f'CREATE SCHEMA taken; IMPORT FOREIGN SCHEMA "{db}" LIMIT TO (whole) FROM SERVER catalog INTO taken')
    got = ask(db, "SELECT attname, atttypid::regtype FROM pg_attribute WHERE attrelid = 'taken.whole'::regclass"
                  " AND attnum > 0 ORDER BY attnum").splitlines()
    want = {name: "bytea" if kind != "uuid" and name in BYTES else kind for name, (kind, _, _) in COLUMNS.items()}
    assert got == [f"{c}|{'bigint' if want[c] == 'long' else want[c]}" for c in COLUMNS], got
    same = "SELECT count(*), count(f4), count(f16), count(w) FROM {} WHERE f16 = " + literal(stored(7, 16))
    assert ask(db, same.format("taken.whole")) == ask(db, same.format("heap"))


def copies(db, origin, table, staged):
    """A change stores the bytes of every row that it keeps, and of the new ones."""
    ask(db, f"DROP TABLE IF EXISTS same; CREATE TABLE same AS SELECT * FROM {table}")
    for change in ("UPDATE {t} SET id = -id - 1 WHERE id IN (1, 125, 4001)",
                   "DELETE FROM {t} WHERE w = " + literal(stored(200, 16)) + " AND id BETWEEN 0 AND 2000",
                   "MERGE INTO {t} t USING (SELECT * FROM heap WHERE id BETWEEN 490 AND 500) h ON t.id = h.id"
                   " WHEN MATCHED THEN UPDATE SET id = -t.id - 1, w = h.f4"):
        puts = len(origin["puts"])
        for name in ("same", table):
            ask(db, change.format(t=name))
        if staged:
            ask(db, f"SELECT lakehouse.publish_staged('{table}')")
        want = ask(db, "SELECT id, w, u FROM same ORDER BY id, w")
        assert ask(db, f"SELECT id, w, u FROM {table} ORDER BY id, w") == want, change
        # What another engine reads in the new files, which hold whole files of rows.
        new = [pq.read_table(io.BytesIO(origin["objects"][path])) for path, _ in origin["puts"][puts:] if path.endswith(".parquet")]
        held = {(row["id"], row["w"], getattr(row["u"], "bytes", row["u"])) for part in new for row in part.to_pylist()}
        truth = ((int(key), bytes.fromhex(text[2:]) if text else None, UUID(uuid).bytes if uuid else None)
                 for key, text, uuid in (line.split("|") for line in want.splitlines()))
        assert len(held) > 2000 and held <= set(truth), (change, len(held))


def writes(db, origin, managed):
    """What a statement stores, and what the managed tables refuse."""
    ask(db, "CREATE TABLE copied AS SELECT id, b, w, f4, f16 FROM whole")
    same = "SELECT count(*) FROM copied c JOIN heap h USING (id) WHERE (c.b, c.w, c.f4, c.f16) IS DISTINCT FROM (h.b, h.w, h.f4, h.f16)"
    assert ask(db, same) == "0" and ask(db, "SELECT count(*) FROM copied") == str(FILES * ROWS)
    ask(db, f"CREATE FOREIGN TABLE target (id bigint, v bytea) SERVER catalog OPTIONS (table '{db}.target', writable 'true')")
    ask(db, "INSERT INTO target SELECT id, f16 FROM whole WHERE id < 200; INSERT INTO target SELECT id + 200, f4 FROM whole WHERE id < 200")
    held = []
    for path, _ in origin["puts"]:
        if path.endswith(".parquet"):
            table = pq.read_table(io.BytesIO(origin["objects"][path]))
            held += zip(table.column("id").to_pylist(), table.column("v").to_pylist())
    data = rows()[:200]
    place = {name: at for at, name in enumerate(COLUMNS)}
    assert sorted(held, key=lambda row: row[0]) == [(r[0], r[place["f16"]]) for r in data] + \
        [(r[0] + 200, r[place["f4"]]) for r in data], held[:3]
    if not managed:
        return
    state = origin["state"]
    for mode in ("cow", "staged"):
        attach(db, f"own_{mode}", f"own_{mode}", "id bigint, w bytea, u uuid")
        if mode == "staged":
            ask(db, "SELECT lakehouse.set_table_option('own_staged', 'write_mode', 'staged')")
        ask(db, f"INSERT INTO own_{mode} SELECT id + 100000, f16, u FROM whole WHERE id < 100")
        new = "SELECT id + 100000, f16, u FROM heap WHERE id < 100"
        if mode == "staged":
            # Such a table reads the files of others once it has published.
            assert ask(db, "SELECT id, w, u FROM own_staged ORDER BY id") == ask(db, new + " ORDER BY 1")
            ask(db, "SELECT lakehouse.publish_staged('own_staged')")
        want = ask(db, f"SELECT id, w, u FROM heap UNION ALL {new} ORDER BY 1")
        assert ask(db, f"SELECT id, w, u FROM own_{mode} ORDER BY id") == want, mode
        pin = json.loads(state[f"own_{mode}"]["metadata"])["current-snapshot-id"]
        kind, text = outcome(db, f"SELECT status FROM lakehouse.rewrite_data_files('own_{mode}', {pin}, min_input_files => 2, dry_run => false)")
        assert kind == "error" and "could not verify the pinned replacement" in text, text
        assert json.loads(state[f"own_{mode}"]["metadata"])["current-snapshot-id"] == pin
        copies(db, origin, f"own_{mode}", mode == "staged")
    for column in ("f4", "f16"):
        attach(db, f"own_{column}", f"own_{column}", f"id bigint, {column} bytea")
        for change in (f"INSERT INTO own_{column} VALUES (-1, '\\x00')", f"INSERT INTO own_{column} SELECT id, {column} FROM whole",
                       f"UPDATE own_{column} SET id = -1 WHERE id = 1", f"DELETE FROM own_{column} WHERE id = 1"):
            kind, text = outcome(db, change)
            assert kind == "error" and "in its current schema; the definition writes Binary" in text, (change, text)
        pin = json.loads(state[f"own_{column}"]["metadata"])["current-snapshot-id"]
        for dry in ("true", "false"):
            kind, text = outcome(db, f"SELECT status FROM lakehouse.rewrite_data_files('own_{column}', {pin}, min_input_files => 2, dry_run => {dry})")
            assert kind == "error", (column, dry, text)
        assert json.loads(state[f"own_{column}"]["metadata"])["current-snapshot-id"] == pin
        assert ask(db, f"SELECT id, {column} FROM own_{column} ORDER BY id") == ask(db, f"SELECT id, {column} FROM heap ORDER BY id")
    attach(db, "own_u", "own_u", "id bigint, u uuid")
    ask(db, "UPDATE own_u SET id = -1 WHERE id = 1; DELETE FROM own_u WHERE id = 7")
    want = ask(db, "SELECT CASE id WHEN 1 THEN -1 ELSE id END, u FROM heap WHERE id <> 7 ORDER BY 1")
    assert ask(db, "SELECT id, u FROM own_u ORDER BY id") == want


def search(encoding):
    """What earlier versions stored is found, and the bytes come back."""
    db = f"fixed_search_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING '{encoding}' LOCALE 'C'")
    try:
        sql(db, "CREATE TABLE kept (id int, v bytea); CREATE TABLE damaged (id int, v bytea)")
        values = [stored(n, 16) for n in range(0, 1000, 7)]
        text = str(UUID(bytes=values[1]))
        near = [*values, *(stored(n, 36) for n in range(300)), b"", b"\\", text.upper().encode(), text[:-1].encode(),
                text.replace("-", "").encode(), (text + "0").encode(), b"\xff" * 36, b"-" * 36, b"\n" + text[1:].encode(),
                text[:-1].encode() + b"\n", text[:-1].encode() + b"\0", text[:-1].encode() + "é".encode("latin-1")]
        for table, held in (("kept", near), ("damaged", [str(UUID(bytes=value)).encode() for value in values])):
            rows_ = ", ".join(f"({n}, {literal(value)})" for n, value in enumerate(held))
            sql(db, f"INSERT INTO {table} VALUES {rows_}, (-1, NULL)")
        find, fix = DAMAGED.format(c="v"), REPAIRED.format(c="v")
        assert sql(db, f"SELECT count(*) FROM kept WHERE {find}") == "0"
        assert sql(db, f"SELECT count(*) FROM damaged WHERE {find}") == str(len(values))
        sql(db, f"UPDATE damaged SET v = {fix} WHERE {find}")
        got = sql(db, "SELECT encode(v, 'hex') FROM damaged WHERE v IS NOT NULL ORDER BY id").split()
        assert got == [value.hex() for value in values], got[:3]
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


def main(db, directory):
    root, data = Path(directory), rows()
    origin = {"objects": {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'},
              "tables": {}}
    tables = {"whole": tuple(COLUMNS), "bindable": BOUND}
    identities = {name: write(root, db, origin, name, columns, data) for name, columns in tables.items()}
    keyed = {}
    for column in ("b", "w", "u", "f4", "f16"):
        for what, value in (("value", stored(7, 4 if column == "f4" else 16)), ("null", None)):
            name = f"gone_{column}_{what}"
            keyed[name] = (column, value, ("id", column))
            identities[name] = write(root, db, origin, name, ("id", column), data, (column, value))
    for name, columns in {"own_cow": ("id", "w", "u"), "own_staged": ("id", "w", "u"), "own_f4": ("id", "f4"),
                          "own_f16": ("id", "f16"), "own_u": ("id", "u")}.items():
        write(root, db, origin, name, columns, data)
    left = apart(root, db, origin)
    for name in ("late", "filled"):
        # The files have the first field, and the table got the others since.
        identities[name] = write(root, db, origin, name, ("id",), data)
        place = f"/warehouse/{db}/{name}/metadata.json"
        metadata = json.loads(origin["objects"][place])
        fields = [{"id": number, "name": c, "required": False, "type": COLUMNS[c][0]}
                  for number, c in enumerate(COLUMNS, 1) if c in LATE]
        if name == "filled":
            next(field for field in fields if field["name"] == "f4")["initial-default"] = "00ff00ff"
        metadata["schemas"][0]["fields"] = fields
        origin["objects"][place] = json.dumps(metadata).encode()
    location = f"s3://warehouse/{db}/target"
    metadata = json.loads(origin["objects"][f"/warehouse/{db}/own_cow/metadata.json"])
    metadata |= {"table-uuid": str(uuid4()), "location": location, "last-sequence-number": 0,
                 "current-snapshot-id": None, "refs": {}, "snapshots": [], "snapshot-log": [],
                 "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                     {"id": 1, "name": "id", "required": False, "type": "long"},
                     {"id": 2, "name": "v", "required": False, "type": "binary"}]}]}
    origin["objects"][f"/warehouse/{db}/target/metadata.json"] = json.dumps(metadata).encode()
    origin["tables"]["target"] = {"route": f"/v1/enrolled/namespaces/{db}/tables/target", "pointer": f"{location}/metadata.json"}
    origin["objects"][f"/v1/enrolled/namespaces/{db}/tables"] = json.dumps(
        {"identifiers": [{"namespace": [db], "name": "whole"}]}).encode()

    with write_origin(origin["objects"], origin["tables"], {}) as served:
        ask(db, f"""
            CREATE EXTENSION lakehouse;
            CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
                (endpoint '{served["url"]}', warehouse 'smoke', s3_endpoint '{served["url"]}');
            CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
                (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
            CREATE TABLE heap ({declared(COLUMNS)});""")
        cells = "".join("\t".join("\\N" if cell is None else str(cell) if isinstance(cell, int) else
                                  str(UUID(bytes=cell)) if column == "u" else "\\\\x" + cell.hex()
                                  for column, cell in zip(COLUMNS, row)) + "\n" for row in data)
        ask(db, "COPY heap FROM STDIN;\n" + cells + "\\.\nANALYZE heap;"
                "CREATE TABLE keys AS SELECT * FROM heap WHERE id % 997 = 0 OR id = 1234; ANALYZE keys;")
        if ask(db, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1":
            ask(db, "CREATE EXTENSION lakehouse_managed")
        managed = ask(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1"
        major = int(ask(db, "SHOW server_version_num")) // 10000
        local = {name: faces(db, name, columns, identities[name], managed) for name, columns in tables.items()}
        strings.KNOWN.update(ask(db, "SELECT count(*) FROM whole WHERE id < 0;"
                                     " SELECT name FROM pg_settings WHERE name LIKE 'lakehouse.%'").split())
        asked = reads(db, local["whole"], tables["whole"], major) + reads(db, ["bound_bindable"], BOUND, major)
        for name, (column, value, columns) in keyed.items():
            deletes(db, faces(db, name, columns, identities[name], managed), column, value)
        apart_checked = keys_apart(db, left, served["url"], managed)
        added(db, [faces(db, name, LATE, identities[name], managed) for name in ("late", "filled")])
        other_types(db)
        imported(db)
        writes(db, served, managed)
    for encoding in ("UTF8", "SQL_ASCII"):
        search(encoding)
    return {"answers_checked": asked, "tables": local, "deletes": len(keyed) + apart_checked, "managed": managed}


if __name__ == "__main__":
    assert "bloom_filter_options" in inspect.signature(pq.write_table).parameters, f"PyArrow {pa.__version__} writes no Bloom filters"
    database = f"fixed_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {database} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as scratch:
            result = main(database, scratch)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
    print(json.dumps({"case": "fixed-bytes", **result, "all_checks_passed": True}), flush=True)
