#!/usr/bin/env python3
"""Parameters, now(), LIKE prefixes and varchar columns, against a heap table.

Self-contained: the tables `spread` and `one` of condition-pushdown-check.py,
and one of texts, behind the same fake catalog and object origin (no
containers; runs on the fork and on stock PostgreSQL 17 to 19).

Pins:
  1. Under a generic plan, which knows no parameter's value, every answer
     equals the heap table's for random conditions over parameters, serially,
     in a parallel plan and with scan helpers where the server has them. On
     PostgreSQL 19 that holds for managed tables over the same files as well.
  2. Such a scan skips what the same condition with constants skips, for a
     parameter, a list of them, an array, and what now() and current_date make.
  3. A value that raises an error raises it only where PostgreSQL comes to it:
     not behind a guard, wherever that stands, and not in a scan that is not
     run. In parallel mode, where the error could not be caught, such a value
     is left to PostgreSQL. A statement that is cancelled while a value is worked out ends. A
     condition that a volatile or a user's function takes part in stays with
     PostgreSQL.
  4. A condition whose own truth is asked for, as in (f OR $1) IS NULL, keeps
     the difference between NULL and false.
  5. LIKE and ^@ skip files by the text before the first wildcard, at the ends
     of UTF-8 too, and agree with the heap table for every pattern. Under a
     collation that takes different texts for equal, and for a char(n) column,
     whose blanks a stored text lacks, they stay with PostgreSQL.
  6. A cursor returns the rows of a heap table when a setting, the user or the
     time has changed since it was opened. Parameters and now() skip files in
     it, and in a plain statement so does what depends on a setting.
  7. A varchar column is compared like a text column, but not when it is
     declared with a length: a longer stored text is an error of the scan.

The nondeterministic collation needs ICU and PostgreSQL 18, which gave LIKE to
such collations; with --require-icu a build without them fails.
"""
import importlib.util
from functools import partial
import json
import os
import random
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import PSQL, RECORDED_STATS, sql_recorded as sql  # noqa: E402
from scan_helper_checks import answers_at_once, has_helpers, managed_tables  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "conditions", Path(__file__).with_name("condition-pushdown-check.py"))
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)
SERIAL, PARALLEL, COLUMNS, ORDERED, literal = base.SERIAL, base.PARALLEL, base.COLUMNS, base.ORDERED, base.literal

GENERIC = "SET plan_cache_mode = force_generic_plan; "
CONDITIONS = 200
# In the order of their bytes; the sixth to eighth end at the edges of UTF-8.
WORDS = ["", "a", "a%b", "a\\b", "a_b", "ab", "abc", "ab\ud7ff", "ab\ue000", "ab\U0010ffff", "ab\U0010ffffz",
         "ac", "b", "ba  ", "\u00e9a", "\u00e9b", "\U0010ffff", "\U0010ffffa", None, None]
LATIN = ["a", "a\u00e9", "b", "z", "\u00e9", "\u00e9a"]
PATTERNS = ["", "%", "_", "a\\b",
            "a%", "ab%", "ab_", "abc", "a\\%%", "a\\_%", "a\\\\%", "ab\ud7ff%", "ab\ue000%", "ab\U0010ffff%",
            "\U0010ffff%", "\u00e9%", "\u00e9_", "a%c", "%b", "ba%", "ba  ", "z%", "ab\\c", "a_c%"]


def quoted(text):
    return "'" + text.replace("'", "''") + "'"


class Statement:
    """A condition over parameters, with their types and values."""

    def __init__(self, rng):
        self.rng, self.types, self.values = rng, [], []
        self.text = self.condition(2)

    def param(self, name, n=None, null=0.05):
        n = self.rng.randrange(13) if n is None else n
        return self.add(COLUMNS[name][2], "NULL" if self.rng.random() < null else literal(name, n))

    def add(self, kind, value):
        self.types.append(kind)
        self.values.append(value)
        return f"${len(self.types)}"

    def leaf(self):
        rng, name = self.rng, self.rng.choice(ORDERED)
        kind = rng.randrange(10)
        if kind < 3:
            sides = [name, self.param(name)]
            rng.shuffle(sides)
            return f"{sides[0]} {rng.choice(('=', '<', '<=', '>', '>='))} {sides[1]}"
        if kind == 3:
            return f"{name} IN ({', '.join(self.param(name) for _ in range(rng.randrange(1, 4)))})"
        if kind == 4:
            items = ", ".join(literal(name, rng.randrange(13)) for _ in range(rng.randrange(1, 4)))
            return f"{name} = ANY ({self.add(COLUMNS[name][2] + '[]', f'ARRAY[{items}]')})"
        if kind == 5:
            wanted = self.param(name, null=0.5)
            return f"({wanted} IS NULL OR {name} = {wanted})"
        if kind == 6:
            divisor = self.add("int", str(rng.randrange(4)))
            return f"({divisor} = 0 OR a < 24 / {divisor})"
        if kind == 7:
            days = self.add("int", str(rng.randrange(13)))
            return f"d >= current_date - (current_date - date '2020-01-01') + {days}"
        if kind == 8:
            return f"t LIKE {self.add('text', rng.choice(('NULL', quoted('k0%'), quoted('k01'), quoted('k_1'), quoted('%1'))))}"
        return rng.choice((f"{name} IS NULL", "f", f"a + 0 = {self.param('a')}", f"x > {self.add('float8', '3')}"))

    def condition(self, depth):
        if depth == 0 or self.rng.random() < 0.2:
            return self.leaf()
        parts = [self.condition(depth - 1) for _ in range(self.rng.randrange(2, 4))]
        return f" {self.rng.choice(('OR', 'AND'))} ".join(f"({p})" for p in parts)


def judged():
    """What a condition with a parameter says when something asks for its own
    truth: there NULL is not the same as false."""
    found = []
    for value in ("true", "false", "NULL"):
        for part in ("f {} $1", "$1 {} f", "f {} ($1 {} a = 3)", "NOT (f {} $1)", "NOT f {} $1"):
            for word in ("AND", "OR"):
                inner = part.format(word, word)
                for test in ("({}) IS NULL", "({}) IS NOT NULL", "({}) IS TRUE", "({}) IS NOT TRUE", "({}) IS FALSE",
                             "({}) IS UNKNOWN", "({}) = f", "({}) = false", "NOT ({})", "coalesce({}, true)",
                             "a = 5 OR ({}) IS NULL"):
                    s = Statement.__new__(Statement)
                    s.types, s.values, s.text = ["bool"], [value], test.format(inner)
                    found.append(s)
    return found


def guarded():
    """Conditions that keep a division by zero away from every row."""
    found = []
    for value in ("0", "2", "NULL"):
        for text in ("$1 <> 0 AND a < 24 / $1", "($1 = 0 OR a < 24 / $1) AND f", "NOT ($1 = 0 OR a >= 24 / $1)",
                     "CASE WHEN $1 = 0 THEN f ELSE a < 24 / $1 END", "a < CASE WHEN $1 = 0 THEN 3 ELSE 24 / $1 END",
                     "coalesce($1 = 0, true) OR a < 24 / $1", "a < coalesce(nullif($1, 0), 24 / (1 - $1))",
                     "(a = 3 OR $1 <> 0 AND a < 24 / $1) IS NOT TRUE", "false AND a < 24 / $1"):
            s = Statement.__new__(Statement)
            s.types, s.values, s.text = ["int"], [value], text
            found.append(s)
    return found


def answers(db, table, statements, plan):
    listed = "coalesce(string_agg(i::text, ',' ORDER BY i), 'none')"
    lines = []
    for first in range(0, len(statements), 50):
        text, execute = plan + GENERIC, []
        for n, s in enumerate(statements[first:first + 50]):
            types, values = (f"({', '.join(v)})" if v else "" for v in (s.types, s.values))
            text += f"PREPARE q{n}{types} AS SELECT {listed} FROM {table} WHERE {s.text}; "
            execute.append(f"EXECUTE q{n}{values}")
        lines += answers_at_once(partial(sql, db), text, execute)
    assert len(lines) == len(statements), (table, len(lines))
    return lines


def scan(db, table, condition, types="", values=""):
    """What base.scan counts, for a prepared statement under a generic plan."""
    text = sql(db, SERIAL + GENERIC + f"PREPARE q{types} AS SELECT i FROM {table} WHERE {condition}; "
               f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE q{values}")
    for node in base.pruning.iter_plans(json.loads(text)[0]["Plan"]):
        if "Iceberg files examined" in node:
            return (int(node.get("Iceberg files pruned", 0)), int(node.get("Iceberg row groups pruned", 0)),
                    int(node.get("Rows Removed by Filter", 0)))
    return None


def reaches(db, tables):
    day = literal("d", 5)
    since = f"current_date - (current_date - {day})"
    moment = "now()::timestamp - (now()::timestamp - timestamp '2020-01-01 05:00')"
    for condition, types, values, constants in [
        ("a = $1", "(int)", "(3)", "a = 3"),
        ("a = $1", "(bigint)", "(3)", "a = 3"),
        ("$1 <= a", "(int)", "(9)", "a >= 9"),
        ("t = $1", "(text)", "('k03')", "t = 'k03'"),
        ("m < $1", "(numeric)", "(0.75)", "m < 0.75"),
        ("a IN ($1, $2)", "(int, int)", "(3, 9)", "a IN (3, 9)"),
        ("a = ANY ($1)", "(int[])", "('{3,9}')", "a IN (3, 9)"),
        ("a = $1 OR a IS NULL", "(int)", "(5)", "a = 5 OR a IS NULL"),
        ("$1 IS NULL OR a = $1", "(int)", "(5)", "a = 5"),
        ("$1 = 0 OR a = 10 / $1", "(int)", "(2)", "a = 5"),
        ("a = $1 + 1", "(int)", "(4)", "a = 5"),
        (f"d = {since}", "", "", f"d = {day}"),
        (f"ts < {moment}", "", "", "ts < timestamp '2020-01-01 05:00'"),
        ("t LIKE $1", "(text)", "('k03%')", "t LIKE 'k03%'"),
        ("t LIKE $1", "(text)", "('k03%')", "t >= 'k03' AND t < 'k04'"),
    ]:
        for table in tables:
            got, want = scan(db, table, condition, types, values), base.scan(db, table.removeprefix("managed_"), constants)
            assert got == want, (table, condition, got, want)
        if condition.startswith(("a", "$")):
            assert want[1] > 0, (condition, want)
    # Nothing here tells the reader anything.
    for condition, types, values in [
        ("$1 IS NULL OR a = $1", "(int)", "(NULL)"),
        ("$1 = 0 OR a = 10 / $1", "(int)", "(0)"),
        ("a = mine()", "", ""),
        ("a = 3 + (random() * 0)::int", "", ""),
        ("a = $1 OR x = $1", "(int)", "(3)"),
        ("a = $1", "(int)", "(NULL)"),
        ("f = $1", "(bool)", "(true)"),
        ("a = greatest($1, 1)", "(int)", "(3)"),
        ("a = ($1)[1]", "(int[])", "('{3}')"),
        ("a = CASE WHEN $1 = 1 THEN 3 ELSE 4 END", "(int)", "(1)"),
        # The scan may begin in an earlier message of a client than it runs in.
        ("a = 3 + extract(epoch FROM statement_timestamp() - statement_timestamp())::int", "", ""),
        # More than 64 KiB; the last one below is sent.
        ("t = repeat($1, 65537)", "(text)", "('x')"),
    ]:
        for table in tables:
            assert scan(db, table, condition, types, values)[:2] == (0, 0), (table, condition)
    for table in tables:
        # A condition that turns out false takes nothing from the other one.
        plain = table.removeprefix("managed_")
        got = scan(db, table, "a = $1 AND ($2 = 'x' AND f OR $2 = 'y' AND NOT f)", "(int, text)", "(3, 'z')")
        assert got[:2] == base.scan(db, plain, "a = 3")[:2] != (0, 0), (table, got)
        # Nor does it lose what the plan knew of it.
        got = scan(db, table, "a >= $1 AND (a = 3 AND $2 = 'x' OR a = 4 AND $2 = 'y')", "(int, text)", "(0, 'z')")
        assert got[:2] == base.scan(db, plain, "a IN (3, 4)")[:2] != (0, 0), (table, got)
        got = scan(db, table, "t = repeat($1, 65536)", "(text)", "('x')")
        assert got == base.scan(db, plain, "t = 'xx'") != scan(db, table, "t = repeat($1, 65537)", "(text)", "('x')"), (table, got)
    # A name has a fixed length and no header, whatever its first bytes look like.
    for table in (t for t in tables if t.endswith("spread")):
        got = sql(db, SERIAL + GENERIC + f"PREPARE q(name) AS SELECT count(*) FROM {table} WHERE t = $1; "
                  r"EXECUTE q(E'\x01\x01abc')")
        assert got == "0", (table, got)
    # Many texts that grow when they are escaped still fit into one predicate.
    for table in (t for t in tables if t.endswith("spread")):
        got = sql(db, SERIAL + GENERIC + f"PREPARE q(text[]) AS SELECT count(*) FROM {table} WHERE t = ANY ($1) "
                  "AND t >= ANY ($1) AND t <= ANY ($1); "
                  r"EXECUTE q(array_fill(repeat(E'\x01', 1000000), ARRAY[60]))")
        assert got == "0", (table, got)
    # The limit holds for a constant as well.
    for column, table in (("t", "spread"), ("w", "words"), ("w", "words_varchar")):
        for condition in ("{} = repeat('x', {})", "{} LIKE repeat('x', {} - 1) || '%'"):
            sent, kept = (base.scan(db, table, condition.format(column, n))[0] for n in (65536, 65537))
            assert sent > 0 == kept, (table, condition, sent, kept)


NO_CACHE = "SET lakehouse.instance_cache = off; "


def data_gets(db, table, calls, text):
    calls.clear()
    sql(db, SERIAL + GENERIC + NO_CACHE + text)
    folder = f"/warehouse/{db}/{table.removeprefix('managed_')}/"
    return sum(m == "GET" and path.startswith(folder) and path.endswith(".parquet") for m, path in calls)


def stored_values(db, tables, calls):
    """The limit speaks of the text, not of the few bytes a stored one is read as."""
    sql(db, """CREATE TABLE stored (n int, v text);
               INSERT INTO stored SELECT n, repeat('x', n) FROM unnest('{65536,65537}'::int[]) n;""")
    # The files of the other tables have no bounds, and not every PyArrow marks those of a row group exact.
    for table in (t for t in tables if t.endswith("spread")):
        sql(db, f"""CREATE FUNCTION stored_{table}(asked int) RETURNS bigint LANGUAGE plpgsql AS $$
                    DECLARE long text; BEGIN
                        SELECT v INTO long FROM stored WHERE n = asked;
                        RETURN (SELECT count(*) FROM {table} WHERE t = long); END $$""")
        sent, kept = (data_gets(db, table, calls, f"SELECT stored_{table}({n})") for n in (65536, 65537))
        assert sent < kept, (table, sent, kept)


def cursors(db, tables, calls):
    """A cursor opened as one user with some settings, and read later as
    another with others: each row counts by what holds when it is read."""
    asks = ["CURRENT_USER = 'pg_monitor'", "USER = 'pg_monitor'", "pg_catalog.\"current_user\"() = 'pg_monitor'",
            "CURRENT_SCHEMA = 'pg_catalog'", "pg_catalog.current_schemas(false) = '{pg_catalog}'::name[]",
            "current_setting('foo.k') = '03'", "extract(hour FROM now()::timestamp - now() AT TIME ZONE 'UTC') = 14",
            "LOCALTIMESTAMP - now() AT TIME ZONE 'UTC' = '14 hours'", "CURRENT_DATE <> opening_day",
            "'01/02/2020'::text::date = date '2020-02-01'", "age(march, january) <> opening_age",
            "statement_timestamp() - now() > '1 s'", "NOT pg_has_role('pg_read_all_data', 'member')",
            "txid_current_if_assigned() IS NOT NULL",
            # PostgreSQL calls age() above and these immutable: the last two before version 19.
            "quote_ident(word) = '\"x\"'", "third::text = '0.3'", "raw::text = 'x'"]
    if sql(db, "SELECT count(*) FROM pg_proc WHERE proname = 'getpgusername'") == "1":
        asks.append("getpgusername() = 'pg_monitor'")
    rows = {}
    for table in ("heap", *tables):
        text = "".join(f"OPEN c{n} FOR SELECT i FROM {table} WHERE a = 5 AND {asked} OR a = 9 AND NOT ({asked}); "
                       for n, asked in enumerate(asks))
        names = "".join(f"c{n} refcursor := 'c{n}'; " for n in range(len(asks)))
        rows[table] = sql(db, SERIAL + f"""
            CREATE OR REPLACE FUNCTION opened() RETURNS void LANGUAGE plpgsql SECURITY DEFINER
                SET search_path = public SET plan_cache_mode = force_generic_plan SET quote_all_identifiers = off
                SET extra_float_digits = 1 SET bytea_output = hex SET foo.k = '05' SET timezone = '<y>+12' SET datestyle = 'ISO, MDY'
                AS $$ DECLARE {names} word text := 'x'; third float8 := 0.1::float8 + 0.2::float8;
                    raw bytea := 'x'; opening_day date := CURRENT_DATE;
                    january timestamptz := '2020-01-31 06:00Z'; march timestamptz := '2020-03-01 06:00Z';
                    opening_age interval := age(march, january); BEGIN {text} END $$;
            SET quote_all_identifiers = on; SET extra_float_digits = 0; SET bytea_output = escape; SET foo.k = '03'; SET timezone = '<x>-14'; SET datestyle = 'ISO, DMY';
            SET ROLE pg_monitor; SET search_path = pg_catalog;
            BEGIN; SELECT public.opened(); SELECT FROM pg_sleep(1.1);
            DO $$ BEGIN PERFORM txid_current(); END $$;
            """ + "".join(f"SELECT 'c{n}'; FETCH ALL FROM c{n}; " for n in range(len(asks))) + "COMMIT").split()
        assert sorted(rows[table]) == sorted(rows["heap"]), (table, asks, rows)
    # Every cursor sees the later value, so that each of these can fail.
    late = sql(db, "SELECT i FROM heap WHERE a = 5").split()
    assert late and all(rows["heap"].count(i) == len(asks) for i in late), (asks, rows["heap"])
    for table in (t for t in tables if t.endswith("spread")):
        # EXPLAIN loads the library, whose settings then exist.
        start = f"EXPLAIN SELECT FROM {table}; SET foo.n = 5; "
        def gets(value, how):
            query = f"SELECT i FROM {table} WHERE a = {value}"
            return data_gets(db, table, calls, start + how.format(query))
        plain, bound, executed = "{};", "{} \\bind \\g\n", "PREPARE q AS {}; EXECUTE q"
        cursor = "BEGIN; DECLARE c CURSOR FOR {}; FETCH ALL FROM c; COMMIT"
        setting, moment = "current_setting('foo.n')::int", "5 + (now() IS NULL OR CURRENT_TIMESTAMP IS NULL)::int"
        few = gets("5", plain)
        assert few == gets(setting, plain) == gets(setting, bound) == gets(setting, executed), (table, few)
        assert few == gets(moment, cursor), table
        assert few < gets(setting, cursor), table
        for value in ("n", "n::numeric::int + (today - today)"):
            given = ("DO $$ DECLARE n int := 5; today date := '2020-01-01'; r record; BEGIN "
                     f"FOR r IN SELECT i FROM {table} WHERE a = {value} LOOP END LOOP; END $$")
            assert few == data_gets(db, table, calls, start + "SET plan_cache_mode = force_generic_plan; " + given), (table, value)


def domain_checks(db, tables):
    """A text that is read as a domain runs the function of its check."""
    sql(db, """CREATE SEQUENCE checked;
               CREATE FUNCTION counted(int) RETURNS bool LANGUAGE sql AS 'SELECT nextval(''checked'') > 0';
               CREATE DOMAIN checked_int AS int CHECK (counted(VALUE));""")
    for table in tables:
        sql(db, SERIAL + GENERIC + f"PREPARE q(bool, text) AS SELECT count(*) FROM {table} WHERE $1 AND "
            "a = cardinality($2::checked_int[]); EXECUTE q(false, '{1,2}')")
        assert sql(db, "SELECT is_called FROM checked") == "f", table


def errors(db, tables):
    for table in tables:
        unused = f"SELECT CASE WHEN $1 = 0 THEN 7 ELSE (SELECT count(*) FROM {table} WHERE a < 24 / $1) END"
        assert sql(db, SERIAL + GENERIC + f"PREPARE q(int) AS {unused}; EXECUTE q(0)").strip() == "7", table
        raising = f"PREPARE q(int) AS SELECT count(*) FROM {table} WHERE a < 24 / $1; EXECUTE q(0)"
        for plan in (SERIAL, PARALLEL):
            sql(db, plan + GENERIC + raising, error="22012")
        for types, values, condition in (("bool, text", "false, 'x'", "a = $2::int"),
                                         ("bool, int[], int[]", "false, '{1}', '{2,3}'", "a = ANY (ARRAY[$2, $3])"),
                                         ("bool, text", "false, 'x'", "d = to_date($2, 'YYYY-MM-DD')"),
                                         ("bool, int", "false, -1", "t = substr('k03', 1, $2)"),
                                         ("bool, text, text[]", "false, 'xy', ARRAY['x\\']", "(a = 3 OR $2 LIKE ANY ($3))")):
            kept = f"PREPARE q({types}) AS SELECT count(*) FROM {table} WHERE $1 AND {condition}; EXECUTE q({values})"
            assert sql(db, SERIAL + GENERIC + kept) == "0", (table, condition)
        # To read a field of a record that has none is an error, too. The first
        # call gives the field its type.
        five = sql(db, "SELECT count(*) FROM heap WHERE a = 5")
        for asked in ("SELECT count(*) INTO n FROM {} WHERE given = 1 AND a = r.a",
                      "n := CASE WHEN given = 1 THEN (SELECT count(*) FROM {} WHERE a = r.a) ELSE 0 END"):
            for t in ("heap", table):
                got = sql(db, SERIAL + GENERIC + f"""
                    CREATE OR REPLACE FUNCTION pick(given int) RETURNS bigint LANGUAGE plpgsql AS $$
                    DECLARE r record; n bigint; BEGIN
                        IF given = 1 THEN SELECT 5 AS a INTO r; ELSIF given = 2 THEN SELECT 5 AS other INTO r;
                        ELSIF given = 3 THEN SELECT 5::bigint AS a INTO r; END IF;
                        {asked.format(t)};
                        RETURN n; END $$;
                    SELECT pick(1); SELECT pick(0); SELECT pick(2); SELECT pick(3);""").split()
                assert got == [five, "0", "0", "0"], (t, asked, got)
        # Seconds of work with a check for a cancel in it.
        slow = f"PREPARE q(int) AS SELECT count(*) FROM {table} WHERE m < factorial($1); EXECUTE q(30000)"
        sql(db, SERIAL + GENERIC + "SET statement_timeout = '300ms'; " + slow, error="57014")


def server(endpoint):
    return f"""
        CREATE EXTENSION lakehouse;
        CREATE SERVER catalog FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
            (endpoint '{endpoint}', warehouse 'smoke', s3_endpoint '{endpoint}');
        CREATE USER MAPPING FOR CURRENT_USER SERVER catalog OPTIONS
            (s3_access_key 'fixture', s3_secret_key 'fixture-secret');"""


def add_words(root, namespace, objects, table, words):
    """An Iceberg table of texts, three to a file, each file with its bounds."""
    files = []
    for first in range(0, len(words), 3):
        part = words[first:first + 3]
        known = [w.encode() for w in part if w is not None]
        files.append((f"w{first:02d}.parquet", [pa.array(part, pa.string()),
                                                pa.array(range(first, first + len(part)), pa.int32())],
                      ({1: min(known)}, {1: max(known)}) if known else None))
    (root / table).mkdir()
    location = f"s3://warehouse/{namespace}/{table}"
    base.pruning.write_iceberg_table(
        root / table, location, base.uuid4(),
        [base.pruning.fid("w", pa.string(), 1), base.pruning.fid("i", pa.int32(), 2)],
        [{"id": 1, "name": "w", "required": False, "type": "string"},
         {"id": 2, "name": "i", "required": False, "type": "int"}], files)
    for path in (root / table).iterdir():
        objects[f"/warehouse/{namespace}/{table}/{path.name}"] = path.read_bytes()
    objects[f"/v1/enrolled/namespaces/{namespace}/tables/{table}"] = json.dumps({
        "metadata-location": f"{location}/metadata.json",
        "metadata": json.loads((root / table / "metadata.json").read_bytes())}).encode()


def in_latin1(name, endpoint):
    """Here the bytes of a pattern are not those the files hold."""
    db = f"{name}_latin1"
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'LATIN1' LOCALE 'C'")
    try:
        sql(db, server(endpoint) + f"""
            CREATE FOREIGN TABLE latin (w text, i int) SERVER catalog OPTIONS (table '{name}.latin');""")
        for condition, want in (("w LIKE '\u00e9%'", "2"), ("w ^@ '\u00e9'", "2"), ("w LIKE 'b%'", "1"), ("w LIKE 'x%'", "0")):
            got = sql(db, f"SET client_encoding = 'UTF8'; SELECT count(*) FROM latin WHERE {condition}")
            assert got == want, (condition, got)
    finally:
        sql("postgres", f"DROP DATABASE {db} WITH (FORCE)")


def in_parallel_mode(db, tables, calls):
    """A scan that begins in the leader of a parallel statement, which cannot
    end a subtransaction once the statement has used its command ID."""
    sql(db, "CREATE TABLE big AS SELECT g FROM generate_series(1, 20000) g; ANALYZE big")
    for table in tables:
        sent = []
        # The one that is sent goes first: no cache holds what it must not ask for.
        for n, (condition, values, want) in enumerate((("a = $1", "(5)", "a = 5"), ("a = $1 + 1", "(4)", "a = 5"),
                                                       ("a < 24 / $1", "(0)", None))):
            calls.clear()
            # EXPLAIN loads the library, which cannot take its settings in parallel mode.
            text = PARALLEL + GENERIC + NO_CACHE + f"""
                EXPLAIN SELECT FROM {table};
                CREATE OR REPLACE FUNCTION probe(int) RETURNS bigint STABLE PARALLEL RESTRICTED LANGUAGE plpgsql AS
                    'BEGIN IF $1 = 0 THEN RETURN 0; END IF; RETURN (SELECT count(*) FROM {table} WHERE {condition}); END';
                CREATE TABLE made_{table}_{n} AS SELECT g, probe{values} AS n FROM big WHERE g % 5000 = 0;
                SELECT DISTINCT n FROM made_{table}_{n};"""
            result = subprocess.run(PSQL + ["-d", db], input=RECORDED_STATS + text, capture_output=True, text=True, timeout=35)
            expected = "0" if want is None else sql(db, f"SELECT count(*) FROM heap WHERE {want}").strip()
            assert result.returncode == 0 and "WARNING" not in result.stderr, (table, condition, result.stderr)
            assert result.stdout.split()[-1:] == [expected], (table, condition, result.stdout, expected)
            folder = f"/warehouse/{db}/{table.removeprefix('managed_')}/"
            sent.append(sum(m == "GET" and path.startswith(folder) and path.endswith(".parquet") for m, path in calls))
        assert 0 < sent[0] < sent[1], (table, sent)


def texts(db):
    checked = pruned = 0
    for table in ("words", "words_varchar", "words_short"):
        conditions = [f"w LIKE {quoted(p)}" for p in PATTERNS] + [f"w ^@ {quoted(p)}" for p in PATTERNS]
        conditions += [f"w {op} {quoted(w)}" for op in ("=", "<", ">=") for w in WORDS if w is not None]
        conditions += ["w IN ('ab', 'b')", "w NOT LIKE 'a%'", "w ILIKE 'A%'", "w LIKE 'aXb' ESCAPE 'X'", "'ab' LIKE w || '%'"]
        heap = "heap_short" if table == "words_short" else "heap_words"
        for c, want, got in zip(conditions, base.answers(db, heap, conditions, SERIAL),
                                base.answers(db, table, conditions, SERIAL)):
            assert got == want, (table, c, got, want)
            checked += 1
        for prefix, at_least in (("a%", 1), ("ab%", 2), ("z%", 4), ("ab\U0010ffff%", 2), ("\u00e9%", 4)):
            files = base.scan(db, table, f"w LIKE {quoted(prefix)}")[0]
            assert files == 0 if table == "words_short" else files >= at_least, (table, prefix, files)
            pruned += files
        if table != "words_short":
            # The range ends with the prefix: PostgreSQL removes NULLs alone.
            for pattern in ("a%", "ab%", "ab\ud7ff%", "ab\ue000%", "ab\U0010ffff%", "\u00e9%", "\U0010ffff%"):
                left = base.scan(db, table, f"w LIKE {quoted(pattern)}")[2]
                assert left <= WORDS.count(None), (table, pattern, left)
        assert base.scan(db, table, "w LIKE '%b'")[:2] == (0, 0)
    padded = [f"w {op} {quoted(p)}" for op in ("LIKE", "^@") for p in PATTERNS + ["ab  ", "b   ", "ab %"]]
    assert base.answers(db, "heap_char", ["w LIKE 'ab  '"], SERIAL) != ["none"]
    for c, want, got in zip(padded, base.answers(db, "heap_char", padded, SERIAL),
                            base.answers(db, "words_char", padded, SERIAL)):
        assert got == want, ("words_char", c, got, want)
        checked += 1
    icu = sql(db, "SELECT count(*) > 0 AND current_setting('server_version_num')::int >= 180000 "
              "FROM pg_collation WHERE collname = 'und-x-icu'").strip() == "t"
    assert icu or "--require-icu" not in sys.argv, "this build should have ICU"
    if icu:
        sql(db, "CREATE COLLATION folds (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
        folded = [f"w LIKE {quoted(p)} COLLATE folds" for p in ("AB%", "ab%", "ABC", "\u00c9%")]
        assert "none" not in base.answers(db, "heap_words", folded, SERIAL)
        for c, want, got in zip(folded, base.answers(db, "heap_words", folded, SERIAL),
                                base.answers(db, "words", folded, SERIAL)):
            assert got == want, ("folds", c, got, want)
            checked += 1
    assert pruned > 0
    sql(db, SERIAL + "SELECT count(*) FROM words WHERE w LIKE 'ab\\'", error="22025")
    return checked


if __name__ == "__main__":
    name = f"starts_{os.getpid()}"
    rows = base.data()
    sql("postgres", f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        with TemporaryDirectory() as directory:
            root = Path(directory)
            objects = base.build(root, name, rows)
            add_words(root, name, objects, "words", WORDS)
            add_words(root, name, objects, "latin", LATIN)
            with base.pruning.delayed_origins(objects, {}) as (endpoint, calls):
                columns = ", ".join(f"{c} {COLUMNS[c][2]}" for c in COLUMNS) + ", i int"
                value = lambda r, c: "NULL" if r[c] is None else literal(c, r[c])
                heap = ", ".join(f"({', '.join(value(r, c) for c in COLUMNS)}, {n})" for n, r in enumerate(rows))
                words = ", ".join(f"({'NULL' if w is None else quoted(w)}, {n})" for n, w in enumerate(WORDS))
                sql(name, server(endpoint) + f"""
                    CREATE FUNCTION mine() RETURNS int STABLE LANGUAGE plpgsql AS 'BEGIN RETURN 3; END';
                    CREATE TABLE heap ({columns}); INSERT INTO heap VALUES {heap};
                    CREATE FOREIGN TABLE spread ({columns}) SERVER catalog OPTIONS (table '{name}.spread');
                    CREATE FOREIGN TABLE one ({columns}) SERVER catalog OPTIONS (table '{name}.one');
                    CREATE TABLE heap_words (w text, i int); INSERT INTO heap_words VALUES {words};
                    CREATE TABLE heap_short (w varchar(4), i int); INSERT INTO heap_short VALUES {words};
                    CREATE TABLE heap_char (w char(4), i int); INSERT INTO heap_char VALUES {words};
                    CREATE FOREIGN TABLE words_char (w char(4), i int) SERVER catalog OPTIONS (table '{name}.words');
                    CREATE FOREIGN TABLE words (w text, i int) SERVER catalog OPTIONS (table '{name}.words');
                    CREATE FOREIGN TABLE words_varchar (w varchar, i int) SERVER catalog OPTIONS (table '{name}.words');
                    CREATE FOREIGN TABLE words_short (w varchar(4), i int) SERVER catalog OPTIONS (table '{name}.words');
                """)
                tables = ["spread", "one"]
                # Managed tables read the same files through the access method.
                cow = managed_tables(lambda query: sql(name, query))
                if cow is not None:
                    for table in tuple(tables):
                        sql(name, f"CREATE TABLE managed_{table} ({columns}) USING lakehouse {cow}; "
                                  f"SELECT lakehouse.attach_table('managed_{table}', '{name}.{table}', 'catalog');")
                        tables.append(f"managed_{table}")
                reaches(name, tables)
                errors(name, tables)
                cursors(name, tables, calls)
                domain_checks(name, tables)
                stored_values(name, tables, calls)
                in_parallel_mode(name, tables, calls)
                in_latin1(name, endpoint)
                checked = texts(name)
                helpers = has_helpers(lambda query: sql(name, query))
                rng = random.Random(23)
                statements = [Statement(rng) for _ in range(CONDITIONS)]
                want = answers(name, "heap", statements, SERIAL)
                assert sum(w != "none" and w.count(",") < base.ROWS - 1 for w in want) > CONDITIONS / 2
                plans = [(SERIAL, statements), (PARALLEL, statements[:50])]
                if helpers:
                    plans.append((SERIAL + "SET lakehouse.scan_helpers = 4; ", statements[:50]))
                for asked, ways in ((guarded(), [SERIAL, PARALLEL]), (judged(), [SERIAL])):
                    expected = answers(name, "heap", asked, SERIAL)
                    for table in tables:
                        for plan in ways:
                            for s, w, got in zip(asked, expected, answers(name, table, asked, plan)):
                                assert got == w, (table, s.text, s.values, got, w)
                                checked += 1
                for table in tables:
                    for plan, asked in plans:
                        if table.startswith("managed_") and not cow:
                            asked = asked[:50]  # the fork compares them all
                        for s, w, got in zip(asked, want, answers(name, table, asked, plan)):
                            assert got == w, (table, s.text, s.values, got, w)
                            checked += 1
    finally:
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    print(json.dumps({"case": "start-value-pushdown", "answers_checked": checked, "all_checks_passed": True}), flush=True)
