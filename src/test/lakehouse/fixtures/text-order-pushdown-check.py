#!/usr/bin/env python3
"""Which comparisons on text reach the reader, and which collation decides.

Self-contained: one Iceberg v2 table of six files behind the fake catalog and
object origin of fdw-join-pruning-check.py (no external containers; runs on the
fork and on stock PostgreSQL 19). Each file holds the rows of one range of the
text column k, with the bounds in its manifest entry, so a comparison that
reaches the reader leaves it fewer files to examine. Ground truth is a heap
table with the same rows and the same column collations: every predicate runs
on both.

Databases are created here, each with another default collation, and dropped:

    c        libc C           PostgreSQL compares by bytes
    c_utf8   libc C.UTF-8     PostgreSQL compares by its locale
    icu      ICU en-US        PostgreSQL compares by its locale
    builtin  builtin C.UTF-8  PostgreSQL compares by bytes

A database is skipped, and the receipt says so, where the platform has no such
locale or the build has no ICU.

Pins:
  1. The comparison's own collation decides. It is the operator's input
     collation, and a constant's explicit COLLATE overrides the column's own.
     `k COLLATE "C" < 'b' COLLATE icu_en` and `k COLLATE "C" = 'apple' COLLATE nd_ci`
     keep every file and return the rows of that collation's order. Before, the
     column's collation alone was read and both went to the reader as bytes:
     the first skipped the file holding 'àpple', the second the one holding
     'Apple'. The receipt's `witnesses` say which of its collations order
     differently from bytes on the platform.
  2. Ordering reaches the reader wherever PostgreSQL compares by bytes: the
     default collation of the c and builtin databases, a column in "C" or
     "POSIX", a named libc collation with either locale, and a constant that
     names "C" in a database of any other collation.
  3. Ordering stays local for every other collation: the default collation of
     the c_utf8 and icu databases, a named libc collation with another locale,
     a column in ICU, and a constant that names one of those.
  4. Equality reaches the reader under a deterministic collation and stays
     local under a non-deterministic one, a column's or a constant's.
  5. Every answer equals the heap table's, from one file per range of k and
     from one file with every row, where the reader drops rows one by one. So
     it does where text is declared over a decimal or binary field: there the rendered values are compared, and the
     statistics of the stored bytes decide nothing. (A writer that does not
     mark its statistics exact cannot show the error this guards against; the
     core's test statistics_speak_only_for_values_the_host_compares does.)
  6. An xid column stays local against an integer constant.
  7. A comparison whose collation PostgreSQL cannot determine raises its error.
  8. The bounds of a row group exclude it although the file does not call them
     exact, as in files of Spark. PyArrow marks them from version 22 on: the
     marks are then set to false in the finished file.

With --require-icu a build without ICU fails instead of skipping its cases.
"""
import importlib.util
import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql_recorded as sql  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "fdw_join_pruning", Path(__file__).with_name("fdw-join-pruning-check.py"))
pruning = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pruning)

# One file per range of k in byte order: an empty range is impossible here, so
# every pushed comparison below skips at least one file. The last file holds
# one NULL and reports no bounds: nothing skips it.
FILES = [
    ("upper", [("Apple", 8)]),
    ("a", [("apple", 1), ("apricot", 2)]),
    ("b", [("banana", 3), ("blueberry", 4)]),
    ("c", [("cherry", 5), ("cranberry", 6)]),
    ("accented", [("àpple", 7)]),
    ("null", [(None, 9)]),
]
# Helpers are off unless a session asks for them, so a serial plan is one without a Gather.
XID_MAX = 4294967295
OTHER = [("2.50", b"\x42"), ("10.00", b"\x01"), ("300.00", b"\xff"), ("4.75", b"B2")]
SERIAL = "SET parallel_setup_cost = 1e12; "
# kind, CREATE DATABASE options, whether PostgreSQL compares the default
# collation by bytes
DATABASES = [
    ("c", "LOCALE 'C'", True),
    ("c_utf8", "LOCALE 'C.UTF-8'", False),
    ("icu", "LOCALE_PROVIDER icu ICU_LOCALE 'en-US' LOCALE 'C'", False),
    ("builtin", "LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'", True),
]
# name, definition, collation of a column that names it, whether PostgreSQL
# compares that collation by bytes, whether its equality is byte equality
COLLATIONS = [
    ("other", ["(provider = libc, locale = 'en_US.UTF-8')", "(provider = libc, locale = 'en_US.utf8')",
               "(provider = libc, locale = 'en_GB.UTF-8')", "(provider = libc, locale = 'de_DE.UTF-8')",
               "(provider = libc, locale = 'C.UTF-8')", "(provider = libc, locale = 'C.utf8')"], False, True),
    ("alias_c", ["(provider = libc, locale = 'C')", "(provider = libc, locale = 'POSIX')"], True, True),
    ("alias_c_utf8", ["(provider = libc, locale = 'C.UTF-8')", "(provider = libc, locale = 'C.utf8')"],
     False, True),
    ("icu_en", ["(provider = icu, locale = 'en-US', deterministic = true)"], False, True),
    ("nd_ci", ["(provider = icu, locale = 'und-u-ks-level2', deterministic = false)"], False, False),
]


WORDS = sorted(k for _, table_rows in FILES for k, _ in table_rows if k is not None)
# Of the four row groups with two words each, those that can hold a match.
GROUPS = [("k = 'banana'", 1), ("k = 'b'", 1), ("k = 'zzz'", 1), ("k = '0'", 0), ("k < 'b'", 2), ("k > 'd'", 1),
          ("k >= 'cherry'", 2), ("k <= 'Apple'", 1), ("k IN ('Apple', 'cherry')", 2), ("k <> 'banana'", 4)]


def without_marks(parquet):
    """The same file, whose text bounds no longer say that they are exact."""
    for word in WORDS[::2]:
        # The minimum, two marks that are true, and the end of the statistics.
        least = bytes([len(word.encode())]) + word.encode()
        parquet = parquet.replace(least + b"\x11\x11\0", least + b"\x12\x12\0")
        assert least + (b"\x12\x12\0" if int(pa.__version__.split(".")[0]) >= 22 else b"\0") in parquet, word
    return parquet


def build_table(root: Path, namespace: str):
    fields = [pruning.fid("k", pa.string(), 1), pruning.fid("i", pa.int32(), 2)]
    ice = [{"id": 1, "name": "k", "required": False, "type": "string"},
           {"id": 2, "name": "i", "required": False, "type": "int"}]
    files = []
    for name, rows in FILES:
        words = [k for k, _ in rows if k is not None]
        arrays = [pa.array([k for k, _ in rows], type=pa.string()),
                  pa.array([i for _, i in rows], type=pa.int32())]
        bounds = None
        if words:
            bounds = ({1: min(words).encode()}, {1: max(words).encode()})
        files.append((f"{name}.parquet", arrays, bounds))
    other_fields = [pruning.fid("d", pa.decimal128(30, 2), 1), pruning.fid("b", pa.binary(), 2),
                    pruning.fid("i", pa.int32(), 3), pruning.fid("x", pa.int64(), 4)]
    other_ice = [{"id": 1, "name": "d", "required": False, "type": "decimal(30, 2)"},
                 {"id": 2, "name": "b", "required": False, "type": "binary"},
                 {"id": 3, "name": "i", "required": False, "type": "int"},
                 {"id": 4, "name": "x", "required": False, "type": "long"}]
    other_files = [(f"o{i}.parquet", [pa.array([Decimal(d)], type=pa.decimal128(30, 2)),
                                      pa.array([b], type=pa.binary()), pa.array([i], type=pa.int32()),
                                      pa.array([XID_MAX - i], type=pa.int64())], None)
                   for i, (d, b) in enumerate(OTHER)]
    objects = {"/v1/config?warehouse=smoke": b'{"defaults": {}, "overrides": {"prefix": "enrolled"}}'}
    everything = [row for _, table_rows in FILES for row in table_rows]
    one_file = [("one.parquet", [pa.array([k for k, _ in everything], type=pa.string()),
                                 pa.array([i for _, i in everything], type=pa.int32())], None)]
    groups = [("groups.parquet", [pa.array(WORDS), pa.array(range(len(WORDS)), type=pa.int32())], None)]
    for table, parts in (("groups", (fields, ice, groups, 2)), ("txt", (fields, ice, files)), ("one", (fields, ice, one_file)), ("other", (other_fields, other_ice, other_files))):
        directory = root / table
        directory.mkdir()
        location = f"s3://warehouse/{namespace}/{table}"
        pruning.write_iceberg_table(directory, location, uuid4(), *parts)
        for path in directory.iterdir():
            content = path.read_bytes()
            if path.name == "groups.parquet":
                content = without_marks(content)
            objects[f"/warehouse/{namespace}/{table}/{path.name}"] = content
        objects[f"/v1/enrolled/namespaces/{namespace}/tables/{table}"] = json.dumps({
            "metadata-location": f"{location}/metadata.json",
            "metadata": json.loads((directory / "metadata.json").read_bytes()),
        }).encode()
    return objects


def unavailable(error):
    """The reason the platform lacks a locale or the build lacks ICU, or None: any
    other error is a failure of this check."""
    line = next((text for text in str(error).splitlines() if "ERROR:" in text), str(error))
    known = ("ICU is not supported in this build", "could not create locale", "invalid LC_COLLATE locale name")
    return line[:200] if any(text in line for text in known) else None


def create_database(kind, name, options):
    try:
        sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' {options}")
        return True
    except RuntimeError as error:
        reason = unavailable(error)
        if reason is None or kind in ("c", "builtin") or "--require-icu" in sys.argv and kind == "icu":
            raise
        print(json.dumps({"database": kind, "skipped": reason}), flush=True)
        return False


def rows(db, table, predicate):
    return sql(db, f"SELECT coalesce(string_agg(i::text, ',' ORDER BY i), '') FROM {table} WHERE {predicate}")


def scan_report(db, table, predicate):
    plan = json.loads(sql(db, SERIAL + f"EXPLAIN (ANALYZE, FORMAT JSON) "
                            f"SELECT i FROM {table} WHERE {predicate}"))[0]["Plan"]
    scans = [n for n in pruning.iter_plans(plan) if "Iceberg files examined" in n]
    assert len(scans) == 1, ("one foreign scan was expected", plan)
    return scans[0]


def files(db, table, predicate):
    scan = scan_report(db, table, predicate)
    # The report names every file of the plan as examined and the pruned ones apart.
    return int(scan["Iceberg files examined"]), int(scan.get("Iceberg files pruned", 0))


def exercise(db, kind, endpoint, namespace, default_ordered):
    sql(db, f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');
    """)
    have = {}
    for name, definitions, _, _ in COLLATIONS:
        for definition in definitions:
            try:
                sql(db, f"CREATE COLLATION to_{name} {definition}")
                have[name] = f"to_{name}"
                break
            except RuntimeError as error:
                if unavailable(error) is None:
                    raise
    if "--require-icu" in sys.argv:
        assert {"icu_en", "nd_ci"} <= set(have), ("this build should have ICU", sorted(have))
    assert "alias_c" in have, sorted(have)

    # variant, the collation of its column k, whether PostgreSQL compares by
    # bytes there, whether its equality is byte equality
    variants = [("def", "", default_ordered, True), ("c", 'COLLATE "C"', True, True),
                ("posix", 'COLLATE "POSIX"', True, True)]
    for name, _, ordered, equal in COLLATIONS:
        if name in have:
            variants.append((name, f"COLLATE {have[name]}", ordered, equal))
    values = ", ".join(f"({sql_literal(k)}, {i})" for _, table_rows in FILES for k, i in table_rows)
    for variant, collation, _, _ in variants:
        sql(db, f"CREATE FOREIGN TABLE f_{variant} (k text {collation}, i int) "
                f"SERVER catalog OPTIONS (table '{namespace}.txt'); "
                f"CREATE FOREIGN TABLE o_{variant} (k text {collation}, i int) "
                f"SERVER catalog OPTIONS (table '{namespace}.one'); "
                f"CREATE TABLE h_{variant} (k text {collation}, i int); "
                f"INSERT INTO h_{variant} VALUES {values};")

    # label, variant, predicate, whether it reaches the reader, the collation it needs
    cases = [
        ("default collation, ordering", "def", "k < 'b'", default_ordered, None),
        ("default collation, equality", "def", "k = 'apple'", True, None),
        ("column in C, ordering", "c", "k < 'b'", True, None),
        ("column in POSIX, ordering", "posix", "k >= 'c'", True, None),
        ("constant names C, ordering", "def", "k < 'b' COLLATE \"C\"", True, None),
        ("column in C, constant on the left", "c", "'b' > k", True, None),
        ("column in C, constant on the left, the other way", "c", "'bz' < k", True, None),
        ("column in C, constant on the left, or equal", "c", "'cherry' <= k", True, None),
        ("column in C, constant on the left, or equal, the other way", "c", "'apple' >= k", True, None),
        ("a name constant orders in C", "def", "k < 'b'::name", True, None),
        ("column in C, constant names another libc locale, ordering", "c", "k < 'b' COLLATE {other}", False, "other"),
        ("column in C, constant names a case-folded collation, equality", "c", "k = 'apple' COLLATE {nd_ci}",
         False, "nd_ci"),
        ("column in C, constant names ICU, ordering", "c", "k < 'b' COLLATE {icu_en}", False, "icu_en"),
        ("column names a libc alias of C, ordering", "alias_c", "k <= 'apple'", True, "alias_c"),
        ("column names a libc alias of C, equality", "alias_c", "k = 'apple'", True, "alias_c"),
        ("column names another libc locale, ordering", "alias_c_utf8", "k > 'a'", False, "alias_c_utf8"),
        ("column names another libc locale, equality", "alias_c_utf8", "k = 'apple'", True, "alias_c_utf8"),
        ("column names ICU, ordering", "icu_en", "k < 'b'", False, "icu_en"),
        ("column names ICU, equality", "icu_en", "k = 'apple'", True, "icu_en"),
        ("column names a case-folded collation, ordering", "nd_ci", "k < 'b'", False, "nd_ci"),
        ("column names a case-folded collation, equality", "nd_ci", "k = 'apple'", False, "nd_ci"),
        ("column in C, a list", "c", "k IN ('apple', 'zzz')", True, None),
        ("column names a case-folded collation, a list", "nd_ci", "k IN ('apple', 'zzz')", False, "nd_ci"),
        ("column in C, a list names a case-folded collation", "c", "k COLLATE {nd_ci} IN ('apple', 'zzz')",
         False, "nd_ci"),
    ]
    results, skipped = [], []
    for label, variant, predicate, pushed, needs in cases:
        if needs and needs not in have:
            skipped.append(label)
            continue
        predicate = predicate.format(**have)
        want = rows(db, f"h_{variant}", predicate)
        got = rows(db, f"f_{variant}", predicate)
        assert got == want, (label, "the lakehouse table answered", got, "the heap table", want)
        # In one file no row is skipped with its file: the row filter decides alone.
        got = rows(db, f"o_{variant}", predicate)
        assert got == want, (label, "the table of one file answered", got, "the heap table", want)
        examined, pruned = files(db, f"f_{variant}", predicate)
        assert (pruned > 0) == pushed, (label, "reaches the reader" if pushed else "stays local", examined, pruned)
        results.append(dict(case=label, pushed=pushed, files_examined=examined, files_pruned=pruned, rows=got))

    # Two columns' implicit collations conflict: PostgreSQL cannot compare, and
    # a comparison handed to the reader would hide that.
    for table in ("h", "f"):
        sql(db, f"SELECT count(*) FROM {table}_posix t, (SELECT 'A' COLLATE \"C\" AS c) s WHERE t.k < s.c", error="42P22")
        sql(db, f"SELECT count(*) FROM {table}_c t, (SELECT 'A' COLLATE \"POSIX\" AS c) s WHERE t.k = s.c", error="42P22")

    # The rendered value decides where text is declared over another type.
    sql(db, f"CREATE FOREIGN TABLE f_typed (d text COLLATE \"C\", b text COLLATE \"C\", i int, x xid) "
            f"SERVER catalog OPTIONS (table '{namespace}.other'); "
            f"CREATE TABLE h_typed (d text COLLATE \"C\", b text COLLATE \"C\", i int, x xid); "
            f"INSERT INTO h_typed VALUES " + ", ".join(
                f"('{d}', '\\x{b.hex()}', {i}, '{XID_MAX - i}')" for i, (d, b) in enumerate(OTHER)) + ";")
    for column, literals in (("d", ("2", "2.50", "30.00")), ("b", ("\\x4", "\\x42", "B"))):
        for op in ("=", "<", "<=", ">", ">="):
            for literal in literals:
                predicate = f"{column} {op} {sql_literal(literal)}"
                want, got = rows(db, "h_typed", predicate), rows(db, "f_typed", predicate)
                assert got == want, (predicate, "the lakehouse table answered", got, "the heap table", want)

    # xid = int4 compares unsigned, the reader signed: -1 is the largest xid.
    assert rows(db, "h_typed", "x = -1") == "0"
    assert rows(db, "f_typed", "x = -1") == "0", "an xid column was compared as a signed integer"

    sql(db, f"CREATE FOREIGN TABLE f_groups (k text COLLATE \"C\", i int) "
            f"SERVER catalog OPTIONS (table '{namespace}.groups'); "
            f"CREATE TABLE h_groups (k text COLLATE \"C\", i int); INSERT INTO h_groups VALUES "
            + ", ".join(f"({sql_literal(k)}, {i})" for i, k in enumerate(WORDS)) + ";")
    for predicate, kept in GROUPS:
        assert rows(db, "f_groups", predicate) == rows(db, "h_groups", predicate), predicate
        scan = scan_report(db, "f_groups", predicate)
        found = [int(scan[f"Iceberg row groups {what}"]) for what in ("examined", "pruned")]
        assert found == [4, 4 - kept], (predicate, "row groups examined and pruned", found, "kept", kept)

    # The witnesses of pin 1: under each of these comparisons the heap table
    # holds a row that the byte comparison leaves out.
    witnesses = {}
    if "other" in have:
        witnesses["the other locale's order differs from byte order"] = (
            rows(db, "h_c", "k < 'b'") != rows(db, "h_c", f"k < 'b' COLLATE {have['other']}"))
    if "icu_en" in have:
        witnesses["ICU order differs from byte order"] = (
            rows(db, "h_c", "k < 'b'") != rows(db, "h_c", f"k < 'b' COLLATE {have['icu_en']}"))
    if "nd_ci" in have:
        witnesses["case-folded equality differs from byte equality"] = (
            rows(db, "h_c", "k = 'apple'") != rows(db, "h_c", f"k = 'apple' COLLATE {have['nd_ci']}"))
    return dict(database=kind, default_compared_by_bytes=default_ordered,
                collations=sorted(have), skipped=skipped, witnesses=witnesses, cases=results)


def sql_literal(value):
    return "NULL" if value is None else "'" + value.replace("'", "''") + "'"


if __name__ == "__main__":
    stamp = os.getpid()
    made, receipt = [], []
    try:
        with TemporaryDirectory() as directory:
            objects = build_table(Path(directory), str(stamp))
            with pruning.delayed_origins(objects, {}) as (endpoint, calls):
                for kind, options, default_ordered in DATABASES:
                    name = f"to_{stamp}_{kind}"
                    if create_database(kind, name, options):
                        made.append(name)
                        receipt.append(exercise(name, kind, endpoint, str(stamp), default_ordered))
    finally:
        for name in made:
            sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "text-order-pushdown", "databases": receipt, "all_checks_passed": True}),
          flush=True)
