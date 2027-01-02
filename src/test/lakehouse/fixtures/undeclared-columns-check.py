#!/usr/bin/env python3
"""A write never loses a column of the lake table that the local table lacks.

An UPDATE, DELETE or MERGE on a managed table writes the files of its rows
again. They once held the declared columns alone, so the values of every other
column were gone from the lake table, without a message. A file without a column
that the lake table requires stopped every later read of that column. PyArrow
writes the tables. A fake catalog and object origin serve them, no storage
stack. Every check reads all columns back and looks at the requests.

Pins:
  1. UPDATE, DELETE and MERGE are refused (0A000) while the lake table has a
     column that the managed table does not declare: one that it never declared,
     one that it dropped, one that another engine added since, one of a nested
     type, or one dropped and added again under its name. The columns are named,
     nothing is stored or committed, and no value is lost. This holds for cow and
     staged tables, and also where whole files go. The statement is refused, not
     the commit: no other table of the transaction, managed or foreign, has
     changed by then, and after ROLLBACK TO a savepoint the transaction goes on.
  2. INSERT, TRUNCATE and a change that copies no row of the lake still work.
  3. Both ways out that the hint gives work: another table that declares every
     column, and dropping the column from the lake table. A column that only the
     files have is left out.
  4. rewrite_data_files keeps every column or is refused, with each strategy.
  5. Every write is refused (0A000) if the local table lacks a column that the
     lake table requires, and if the lake table is to be encrypted.
  6. ALTER TABLE ... DROP COLUMN says what it means for later changes, in a
     session that has loaded the library. Run this fixture with and without
     shared_preload_libraries.
"""

from functools import partial
from importlib import import_module
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

pruning = import_module("unmarked-strings-check").pruning
direct = import_module("fdw-direct-write-check")
expect_error = direct.expect_error

ROWS = 3
WHOLE = {"id": "bigint", "v": "bigint", "w": "bigint"}
LESS = {"id": "bigint", "v": "bigint"}
REWRITE = "UPDATE, DELETE and MERGE need every column of the lake table"
SORTED = {"sort-orders": [{"order-id": 1, "fields": [
    {"transform": "identity", "source-id": 1, "direction": "asc", "null-order": "nulls-first"}]}],
    "default-sort-order-id": 1}
CHANGES = {
    "update": "UPDATE {t} SET v = 0 WHERE id = 1",
    "update every row": "UPDATE {t} SET v = 0",
    "delete": "DELETE FROM {t} WHERE id = 1",
    "delete a whole file": "DELETE FROM {t} WHERE id BETWEEN 1 AND 3",
    "delete every row": "DELETE FROM {t}",
    "merge": "MERGE INTO {t} USING (VALUES (1), (9)) s(i) ON {t}.id = s.i WHEN MATCHED THEN UPDATE SET v = 0"
             " WHEN NOT MATCHED THEN INSERT VALUES (9, 90)",
    "merge that deletes": "MERGE INTO {t} USING (VALUES (1)) s(i) ON {t}.id = s.i WHEN MATCHED THEN DELETE",
    "after an insert": "BEGIN; INSERT INTO {t} VALUES (9, 90); DELETE FROM {t} WHERE id = 1; COMMIT",
}


class Lake:
    def __init__(self, db, root):
        self.db, self.root = db, root
        config = b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'
        self.objects = {"/v1/config": config, "/v1/config?warehouse=smoke": config}
        self.tables = {}
        self.served = None

    def build(self, name, *, nested=False, **metadata):
        """A table of two files with the columns id, v and w, and perhaps s."""
        folder = self.root / name
        folder.mkdir()
        location = f"s3://warehouse/{self.db}/{name}"
        fields = [pruning.fid(column, pa.int64(), number) for number, column in enumerate(WHOLE, 1)]
        schema = [{"id": number, "name": column, "required": False, "type": "long"}
                  for number, column in enumerate(WHOLE, 1)]
        if nested:
            inner = pa.struct([pruning.fid("a", pa.int64(), 5)])
            fields.append(pruning.fid("s", inner, 4))
            schema.append({"id": 4, "name": "s", "required": False, "type": {"type": "struct", "fields": [
                {"id": 5, "name": "a", "required": False, "type": "long"}]}})
        files = []
        for file in range(2):
            ids = range(1 + file * ROWS, 1 + (file + 1) * ROWS)
            cells = [[i * factor for i in ids] for factor in (1, 10, 100)]
            arrays = [pa.array(c, pa.int64()) for c in cells]
            if nested:
                arrays.append(pa.array([{"a": i} for i in ids], fields[3].type))
            numbers = range(1, len(fields) + 1)
            bounds = [{n: pick(c).to_bytes(8, "little") for n, c in enumerate(cells, 1)} for pick in (min, max)]
            files.append((f"part-{file}.parquet", arrays,
                          [*bounds, {n: ROWS for n in numbers}, {n: 0 for n in numbers}]))
        pruning.write_iceberg_table(folder, location, uuid4(), fields, schema, files, row_group_size=10)
        path = folder / "metadata.json"
        path.write_text(json.dumps({**json.loads(path.read_text()), **metadata}))
        for path in folder.iterdir():
            self.objects[f"/warehouse/{self.db}/{name}/{path.name}"] = path.read_bytes()
        self.tables[name] = {"route": f"/v1/enrolled/namespaces/{self.db}/tables/{name}",
                             "pointer": f"{location}/metadata.json"}

    def metadata(self, name):
        return json.loads(self.served["state"][name]["metadata"])

    def change(self, name, document):
        """Another engine commits this metadata, without a snapshot."""
        state = self.served["state"][name]
        state["pointer"] = f"s3://warehouse/{self.db}/{name}/{uuid4().hex}.json"
        state["metadata"] = json.dumps(document).encode()
        self.objects["/" + state["pointer"].split("://", 1)[1]] = state["metadata"]

    def evolve(self, name, change):
        """Another engine changes the fields of the schema."""
        document = self.metadata(name)
        current, = [s for s in document["schemas"] if s["schema-id"] == document["current-schema-id"]]
        number = max(s["schema-id"] for s in document["schemas"]) + 1
        fields = change(json.loads(json.dumps(current["fields"])))
        document["schemas"].append({**current, "schema-id": number, "fields": fields})
        document["current-schema-id"] = number
        self.change(name, document)

    def sql(self, text):
        return sql(self.db, text)

    def session(self, text):
        """These lines in one session, which goes on after an error."""
        done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-v", "VERBOSITY=verbose", "-d", self.db],
                              input=text, text=True, capture_output=True, timeout=60)
        assert done.returncode == 0, done
        return done

    def foreign(self, local, name, columns):
        self.sql(f"CREATE FOREIGN TABLE {local} ({declared(columns)}) SERVER catalog"
                 f" OPTIONS (table '{self.db}.{name}', writable 'true')")
        return local

    def managed(self, local, name, columns, mode):
        self.sql(f"CREATE TABLE {local} ({declared(columns)}) USING lakehouse;"
                 f" SELECT lakehouse.attach_table('{local}', '{self.db}.{name}', 'catalog');"
                 f" SELECT lakehouse.set_table_option('{local}', 'write_mode', '{mode}')")
        if mode == "staged":  # such a table sees no row of the lake before that
            self.sql(f"SELECT lakehouse.adopt_base('{local}')")
        return local

    def rows(self, table):
        return self.sql(f"SELECT {table} FROM {table} ORDER BY id").splitlines()

    def refused(self, statement, *words):
        """The statement fails with 0A000, and the lake is not asked to change."""
        posts, puts = self.served["posts"], self.served["puts"]
        posts.clear()
        puts.clear()
        error = expect_error(self.db, statement, "0A000", *words)
        assert posts == [] and puts == [], (statement, posts, puts)
        return error


def declared(columns):
    return ", ".join(f"{name} {kind}" for name, kind in columns.items())


def insert(lake, table, values, mode):
    lake.sql(f"INSERT INTO {table} VALUES {values}")
    if mode == "staged":
        assert lake.sql(f"SELECT lakehouse.publish_staged('{table}')") != "0"


def every_change(lake, table, whole, *columns):
    """Each change is refused, names these columns and leaves every value."""
    before = lake.rows(whole)
    for name, change in CHANGES.items():
        error = lake.refused(change.format(t=table), REWRITE, *(f'"{column}"' for column in columns), "HINT:  ")
        assert lake.rows(whole) == before, (table, name, error)
    return len(CHANGES)


def among_others(lake, table, whole, other, mode):
    """The statement is refused before another table of its transaction changes."""
    foreign = lake.foreign(f"outside_{mode}", f"outside_{mode}", WHOLE)
    tables = (whole, other, foreign)
    before = [lake.rows(t) for t in tables]
    bad = f"DELETE FROM {table} WHERE id = 1"
    rest = [f"INSERT INTO {foreign} VALUES (9, 9, 9)", f"DELETE FROM {other} WHERE id = 1"]
    for statements in ([*rest, bad], [*rest[::-1], bad], [bad, *rest], [rest[1], bad, rest[0]],
                       [f"INSERT INTO {table} VALUES (8, 80)", rest[0], bad]):
        lake.refused("; ".join(["BEGIN", *statements, "COMMIT"]), REWRITE)
        assert [lake.rows(t) for t in tables] == before, statements

    # It asks the catalog for the table as often as a statement that is allowed.
    full = lake.managed(f"asked_{mode}", f"less_{mode}", WHOLE, mode)
    asked = []
    for target in (full, table):
        lake.served["loads"].clear()
        text = f"BEGIN; DELETE FROM {target} WHERE id = 1; ROLLBACK"
        lake.refused(text, REWRITE) if target == table else lake.sql(text)
        asked.append(lake.served["loads"].count(f"less_{mode}"))
    assert asked[0] == asked[1] > 0, asked

    # Twice in one transaction, and the rest of it is committed.
    lake.served["posts"].clear()
    done = lake.session("\n".join([
        "BEGIN;", *(f"{s};" for s in rest), "SAVEPOINT s;", f"{bad};", "ROLLBACK TO s;",
        f"UPDATE {table} SET v = 0;", "ROLLBACK TO s;", f"INSERT INTO {table} VALUES (8, 80);", "COMMIT;"]))
    assert done.stderr.count("ERROR:  0A000") == done.stderr.count("ERROR:") == 2, done.stderr
    if mode == "staged":
        assert lake.sql(f"SELECT lakehouse.publish_staged('{table}')") == "1"
    assert sorted(name for name, _ in lake.served["posts"]) == sorted(
        (f"less_{mode}", f"beside_{mode}", f"outside_{mode}")), lake.served["posts"]
    after = [before[0] + ["(8,80,)"], before[1][1:], before[2] + ["(9,9,9)"]]
    assert [lake.rows(t) for t in tables] == after, [lake.rows(t) for t in tables]
    return 8


def undeclared(lake, mode):
    """A managed table that never declared w."""
    name = f"less_{mode}"
    other = lake.managed(f"beside_{mode}", f"beside_{mode}", WHOLE, mode)
    table = lake.managed(name, name, LESS, mode)
    whole = lake.foreign(f"{name}_whole", name, WHOLE)
    checked = every_change(lake, table, whole, "w")
    checked += among_others(lake, table, whole, other, mode)
    before = lake.rows(whole)
    insert(lake, table, "(7, 70)", mode)
    for statement in (f"UPDATE {table} SET v = 0 WHERE id = 99",
                      f"MERGE INTO {table} t USING (VALUES (1), (9)) s(i) ON t.id = s.i"
                      " WHEN NOT MATCHED THEN INSERT VALUES (9, 90)"):
        lake.sql(statement)
    if mode == "staged":
        lake.sql(f"SELECT lakehouse.publish_staged('{table}')")
    assert lake.rows(whole) == sorted(before + ["(7,70,)", "(9,90,)"]), lake.rows(whole)

    # The first way out of the hint: a table that declares every column.
    full = lake.managed(f"{name}_full", name, WHOLE, mode)
    lake.sql(f"UPDATE {full} SET v = 0 WHERE id = 1; DELETE FROM {full} WHERE id = 2")
    assert lake.rows(whole)[:3] == ["(1,0,100)", "(3,30,300)", "(4,40,400)"], lake.rows(whole)
    lake.sql(f"TRUNCATE {lake.managed(f'{name}_empty', name, LESS, mode)}")
    assert lake.rows(whole) == []
    return checked


def dropped(lake, mode):
    """A column that we dropped. The second way out: the lake drops it too."""
    name = f"dropped_{mode}"
    table = lake.managed(name, name, WHOLE, mode)
    whole = lake.foreign(f"{name}_whole", name, WHOLE)
    # Without preloading, a session has the library once it has used a table of it.
    done = lake.session(f"SELECT count(*) FROM {table};\n"
                        f"ALTER TABLE {table} DROP COLUMN w, DROP COLUMN IF EXISTS nosuch;")
    assert "ERROR" not in done.stderr, done
    assert done.stderr.count('DROP COLUMN does not drop "w" from the lake table') == 1, done.stderr
    assert "UPDATE, DELETE and MERGE" in done.stderr and "HINT:  " in done.stderr, done.stderr
    done = lake.session(f"SELECT count(*) FROM {table};\nALTER TABLE {table} DROP COLUMN ctid;")
    assert "ERROR" in done.stderr and "NOTICE" not in done.stderr, done.stderr
    checked = every_change(lake, table, whole, "w")
    was = lake.metadata(name)["current-snapshot-id"]
    lake.evolve(name, lambda fields: fields[:2])
    lake.sql(f"UPDATE {table} SET v = 0 WHERE id = 1")
    assert lake.rows(table)[:3] == ["(1,0)", "(2,20)", "(3,30)"], lake.rows(table)
    # The new file has no value under the old ID, and the old snapshot has all.
    old = lake.sql(f"CREATE FOREIGN TABLE {name}_was ({declared(WHOLE)}) SERVER catalog OPTIONS"
                   f" (table '{lake.db}.{name}', snapshot_id '{was}'); SELECT sum(w) FROM {name}_was")
    assert old == "2100", old
    # Added again under its name, w is another column.
    lake.evolve(name, lambda fields: [*fields, {"id": 9, "name": "w", "required": False, "type": "long"}])
    return checked + every_change(lake, table, lake.foreign(f"{name}_again", name, WHOLE), "w")


def added(lake, mode):
    """Another engine adds columns after the table was attached."""
    name = f"added_{mode}"
    table = lake.managed(name, name, WHOLE, mode)
    lake.evolve(name, lambda fields: [*fields, {"id": 7, "name": "x", "required": False, "type": "long"},
                                      {"id": 8, "name": 'Odd "one', "required": False, "type": "string"}])
    whole = lake.foreign(f"{name}_whole", name, {**WHOLE, "x": "bigint"})
    if mode == "cow":  # a staged table that is behind the lake is refused for that
        lake.sql(f"INSERT INTO {whole} VALUES (7, 70, 700, 7000)")
    before = lake.rows(whole)
    for change in ("UPDATE {t} SET v = 0 WHERE id = 2", "DELETE FROM {t} WHERE id = 1"):
        lake.refused(change.format(t=table), REWRITE, '"x"', '"Odd ""one"', "HINT:  ")
    assert lake.rows(whole) == before and before[6:] == ["(7,70,700,7000)"] * (mode == "cow"), before
    return 2


def nested(lake, mode):
    """A nested column counts whole. Declared, it cannot be read, so no row of it is ever written again."""
    name = f"nested_{mode}"
    table = lake.managed(f"{name}_less", name, WHOLE, mode)
    whole = lake.foreign(f"{name}_whole", name, WHOLE)
    checked = every_change(lake, table, whole, "s")
    before = lake.rows(whole)
    lake.managed(f"{name}_text", name, {**WHOLE, "s": "text"}, "cow")
    for change in CHANGES.values():
        try:
            lake.sql(change.format(t=f"{name}_text"))
        except RuntimeError as error:
            assert "type Struct" in str(error), error
        else:
            raise AssertionError(f"not refused: {change}")
    assert lake.rows(whole) == before
    return checked + len(CHANGES)


def encoding(lake):
    """A database whose encoding lacks a letter of the name gives the same error."""
    db = f"{lake.db}_latin1"
    lake.evolve("letters", lambda fields: [
        *fields, {"id": 7, "name": "\u6570\u00e9", "required": False, "type": "long"}])
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'LATIN1' LOCALE 'C'")
    try:
        connect(db, lake.served["url"])
        sql(db, f"CREATE TABLE letters ({declared(WHOLE)}) USING lakehouse;"
                f" SELECT lakehouse.attach_table('letters', '{lake.db}.letters', 'catalog')")
        expect_error(db, "SET client_encoding = 'UTF8'; DELETE FROM letters WHERE id = 1", "0A000",
                     REWRITE, '"\\6570\u00e9"', "HINT:  ")
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
    return 1


def maintenance(lake):
    """Each strategy keeps every column, or is refused for a table that lacks one."""
    checked = 0
    for strategy in ("binpack", "sort", "sort_tiered"):
        name = f"pack_{strategy}"
        less, whole = lake.foreign(f"{name}_less", name, LESS), lake.foreign(f"{name}_whole", name, WHOLE)
        before = lake.rows(whole)
        call = ("SELECT status FROM lakehouse.rewrite_data_files('{}', {}, min_input_files => 2,"
                f" strategy => '{strategy}', dry_run => false)")
        pin = lake.metadata(name)["current-snapshot-id"]
        lake.refused(call.format(less, pin), "schema")
        assert lake.sql(call.format(whole, pin)) == "replaced", strategy
        assert lake.rows(whole) == before, strategy
        checked += 2
    return checked


def closed(lake, name, columns, modes, words, shut, reopen):
    """Every statement that opens a writer is refused between these two changes by another engine."""
    less, whole = lake.foreign(f"{name}_less", name, columns), lake.foreign(f"{name}_whole", name, WHOLE)
    for mode in modes:
        lake.managed(f"{less}_{mode}", name, columns, mode)
    if modes:
        lake.sql(f"INSERT INTO {less}_staged (id) VALUES (8)")
    before = lake.rows(whole)
    shut(name)
    statements = [f"INSERT INTO {less} (id) VALUES (7)", f"COPY {less} (id) FROM STDIN;\n7\n\\.\n",
                  f"SELECT * FROM lakehouse.rewrite_data_files('{less}', 1)"]
    for mode in modes:
        statements += [change.format(t=f"{less}_{mode}").replace("VALUES (9, 90)", "(id) VALUES (9)")
                       for change in [*CHANGES.values(), "TRUNCATE {t}"]]
    if modes:
        statements += [f"INSERT INTO {less}_cow (id) VALUES (7)", f"SELECT lakehouse.publish_staged('{less}_staged')"]
    for statement in statements:
        lake.refused(statement, *words)
    reopen(name)
    assert lake.rows(whole) == before
    lake.sql(statements[0])
    if modes:
        assert lake.sql(statements[-1]) == "1"
    assert lake.rows(whole) == before + ["(7,,)"] + ["(8,,)"] * bool(modes), lake.rows(whole)
    return len(statements)


def connect(db, url):
    """Whether the package has managed tables."""
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{url}', warehouse 'smoke', s3_endpoint '{url}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');""")
    if sql(db, "SELECT count(*) FROM pg_available_extensions WHERE name = 'lakehouse_managed'") == "1":
        sql(db, "CREATE EXTENSION lakehouse_managed")
    return sql(db, "SELECT count(*) FROM pg_am WHERE amname = 'lakehouse'") == "1"


def main(db, root):
    lake = Lake(db, Path(root))
    modes = ("cow", "staged")
    for mode in modes:
        for name in ("less", "beside", "outside", "dropped", "added"):
            lake.build(f"{name}_{mode}")
        lake.build(f"nested_{mode}", nested=True)
    for strategy in ("binpack", "sort", "sort_tiered"):
        lake.build(f"pack_{strategy}", **SORTED)
    lake.build("required")
    lake.build("encrypted")
    lake.build("letters")

    def require(required, name):
        lake.evolve(name, lambda fields: [{**field, "required": required and field["name"] == "w"}
                                          for field in fields])

    def encrypt(key, name):
        lake.change(name, {**lake.metadata(name), "properties": key})

    with direct.write_origin(lake.objects, lake.tables, {}) as served:
        lake.served = served
        managed = connect(db, served["url"])
        modes = modes if managed else ()
        checks = {"maintenance": lambda: maintenance(lake),
                  "required": lambda: closed(lake, "required", LESS, modes, ("the required column w",),
                                             partial(require, True), partial(require, False)),
                  "encrypted": lambda: closed(lake, "encrypted", WHOLE, modes, ("encryption.key-id",),
                                              partial(encrypt, {"encryption.key-id": "key"}), partial(encrypt, {}))}
        for mode in modes:
            for check in (undeclared, dropped, added, nested):
                checks[f"{check.__name__} {mode}"] = partial(check, lake, mode)
        if managed:
            checks["encoding"] = partial(encoding, lake)
        checked, failed = {}, []
        for name, check in checks.items():
            try:
                checked[name] = check()
            except (AssertionError, RuntimeError) as error:
                failed.append(f"{name}: {error!r}")
    assert not failed, "\n".join(failed)
    return {"refusals": checked, "managed": managed}


if __name__ == "__main__":
    database = f"undeclared_{os.getpid()}"
    sql("postgres", f"CREATE DATABASE {database} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as scratch:
            result = main(database, scratch)
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
    print(json.dumps({"case": "undeclared-columns", **result, "all_checks_passed": True}), flush=True)
