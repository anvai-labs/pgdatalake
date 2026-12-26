"""Compare the fixed TPC-DS statements on two independently verified PG19 schemas."""

from collections import Counter
from hashlib import sha256
from itertools import groupby
from pathlib import Path
import re

from pinned_receipt import _encoded_rows, result_fingerprints


# Outer ORDER BY keys expressed over one-based output positions. Keep
# aliases out of the comparison (some statements repeat output names).
# In the three ROLLUPs, c4 is zero precisely at the detail level.
SQL_SET = "4cde649ed09c7fd35abbfda5b69f395115e2f8b2dfdd22cb42005883d70ef68e"
ORDER = {
    1: "c1",
    2: "c1",
    3: "c1, c4 DESC, c2",
    4: "c1, c2, c3, c4",
    5: "c1, c2",
    6: "c2, c1",
    7: "c1",
    8: "c1",
    9: "",
    10: "c1, c2, c3, c5, c7, c9, c11, c13",
    11: "c1, c2, c3, c4",
    12: "c3, c4, c1, c2, c7",
    13: "",
    14: "c1, c2, c3, c4",
    15: "c1, c2, c3, c4",
    16: "c1",
    17: "c1",
    18: "c1, c2, c3",
    19: "c2, c3, c4, c1",
    20: "c5 DESC, c2, c1, c3, c4",
    21: "c3, c4, c1, c2, c7",
    22: "c1, c2",
    23: "c5, c1, c2, c3, c4",
    24: "",
    25: "c1, c2, c3",
    26: "c1, c2, c3",
    27: "c1, c2, c3",
    28: "c1, c2, c3, c4",
    29: "c1",
    30: "c1, c2",
    31: "",
    32: "c1, c2, c3, c4",
    33: "c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13",
    34: "c6",
    35: "",
    36: "c2",
    37: "c1, c2, c3, c4 DESC, c5",
    38: "c1, c2, c3, c4, c9, c14",
    39: "c4 DESC, case when c4 = 0 then c2 end, c5",
    40: "c1",
    41: "",
    42: "c1, c2, c3, c4, c5, c8, c9, c10",
    43: "c1, c2, c3, c4, c5, c8, c9, c10",
    44: "c1, c2",
    45: "c1",
    46: "c4 DESC, c1, c2, c3",
    47: "c1, c2, c3, c4, c5, c6, c7, c8, c9",
    48: "c1",
    49: "c1, c2",
    50: "c1, c2, c3, c4, c5",
    51: "c5 - c4, c7",
    52: "",
    53: "c1, c4, c5, c2",
    54: "c1, c2, c3, c4, c5, c6, c7, c8, c9, c10",
    55: "c1, c2",
    56: "c1, c4 DESC, c2",
    57: "c3, c2, c1",
    58: "c1, c2",
    59: "c3 DESC, c1",
    60: "c2, c1",
    61: "c6 - c5, c5",
    62: "c1, c2",
    63: "c1, c2, c3",
    64: "c1, c2",
    65: "c1, c2",
    66: "c1, c2, c3",
    67: "c1, c3, c2",
    68: "c1, c2, c21, c14, c17",
    69: "c1, c2",
    70: "c1",
    71: "c1, c2, c3, c4, c5, c6, c7, c8, c9, c10",
    72: "c1, c5",
    73: "c1, c2, c3, c5, c7",
    74: "c4 DESC, case when c4 = 0 then c2 end, c5",
    75: "c5 DESC, c1",
    76: "c6 DESC, c1, c2, c3",
    77: "c6 DESC, c1",
    78: "c1, c3, c2",
    79: "c9, c10",
    80: "c1, c2, c3, c4, c5",
    81: "c1, c2",
    82: "c1, c3 DESC, c4 DESC, c5 DESC, c6, c7, c8, c2",
    83: "c1, c2, c3, c6",
    84: "c1, c2",
    85: "c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16",
    86: "c1",
    87: "c1, c2",
    88: "c1",
    89: "c1, c2, c3, c4",
    90: "c4 DESC, case when c4 = 0 then c2 end, c5",
    91: "",
    92: "",
    93: "c7 - c8, c4",
    94: "c1",
    95: "c4 DESC",
    96: "c1",
    97: "c2, c1",
    98: "c1",
    99: "c1",
    100: "c1",
    101: "",
    102: "c3, c4, c1, c2, c7",
    103: "c1, c2, c3",
}
LIMIT = re.compile(r"\blimit\s+100\s*\Z", re.I)


def corpus():
    directory = Path(__file__).resolve().parent / "tpcds/queries99"
    files = {i: (directory / f"query{i}.sql").read_bytes() for i in range(1, 104)}
    if sha256(b"".join(sha256(b).digest() for b in files.values())).hexdigest() != SQL_SET:
        raise ValueError("review the ORDER BY keys for the changed corpus")
    return {i: (b.decode("utf8"), ORDER[i]) for i, b in files.items()}


def witness(query, order):
    """Only for corpus() SQL. Ask PostgreSQL for complete native peer groups."""
    if not order:
        return None
    width = max(map(int, re.findall(r"c(\d+)", order)))
    aliases = ", ".join(f"c{i}" for i in range(1, width + 1))
    expanded = LIMIT.sub("FETCH FIRST 100 ROWS WITH TIES", query)
    return (f"SELECT dense_rank() OVER (ORDER BY {order}), q.* "
            f"FROM ({expanded}\n) AS q({aliases}) ORDER BY 1")


def full_key(native, candidate):
    """All columns ASC NULLS LAST, C/UTF8 text, integers and finite numeric only."""
    from decimal import Decimal

    def key(row):
        for v in row:
            if v is not None and type(v) not in (int, str) and not (
                type(v) is Decimal and v.is_finite()
            ):
                raise ValueError("unsupported full-key value")
        return tuple((v is None, v) for v in row)

    if sorted(native, key=key) != native:
        return "INVALID_REFERENCE"
    return "MATCH" if _encoded_rows(native) == _encoded_rows(candidate) else "MISMATCH"


def judge(native, candidate, ranked, limit):
    """Each full peer group must match. Only the cut group permits a subset."""
    original = _encoded_rows(native)
    observed = _encoded_rows(candidate)
    if ranked is not None:
        if len(native) != (len(ranked) if limit is None else min(limit, len(ranked))):
            return "INVALID_REFERENCE"
        start = 0
        matches = len(candidate) == len(native)
        for index, (rank, group) in enumerate(groupby(ranked, key=lambda r: r[0]), 1):
            if rank != index or start >= len(native):
                return "INVALID_REFERENCE"
            available = Counter(_encoded_rows([row[1:] for row in group]))
            stop = min(start + available.total(), len(native))
            if not Counter(original[start:stop]) <= available:
                return "INVALID_REFERENCE"
            if not Counter(observed[start:stop]) <= available:
                matches = False
            start = stop
        if not matches:
            return "MISMATCH"
        if len(ranked) > len(native) and Counter(original) != Counter(observed):
            return "TIE_VARIANT"
    elif limit is not None and len(native) >= limit:
        # The five unordered limited files are scalar aggregates.
        return "INVALID_REFERENCE"
    return "MATCH" if Counter(original) == Counter(observed) else "MISMATCH"


def _fetch(db, query, schema):
    from psycopg import sql

    db.execute(sql.SQL("SET LOCAL search_path = pg_catalog, {}, pg_temp").format(sql.Identifier(schema)))
    cur = db.execute(query, prepare=False)
    rows = cur.fetchall()
    types = [(cur.pgresult.ftype(i), cur.pgresult.fmod(i)) for i in range(len(cur.description))]
    count, digest, sequence = result_fingerprints(rows)
    return rows, dict(rows=count, types=types, sha256=digest, sequence_sha256=sequence)


def _check_full_key(db, schema):
    # The pinned queries inherit their text ordering from the inputs.
    ok, = db.execute("""
        SELECT datlocprovider = 'c' AND datcollate IN ('C', 'POSIX')
           AND pg_catalog.pg_encoding_to_char(encoding) = 'UTF8'
           AND NOT EXISTS (
               SELECT FROM pg_catalog.pg_attribute a
               JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
               JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
               WHERE n.nspname = %s AND a.attnum > 0 AND NOT a.attisdropped
                 AND a.attcollation NOT IN (0, 'pg_catalog."default"'::pg_catalog.regcollation)
           )
        FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()
    """, (schema,)).fetchone()
    if not ok:
        raise ValueError("single pass requires default C/POSIX collation and UTF8")


def compare(native_db, candidate_db, query, order, native_schema, foreign_schema, *,
            single_pass=False):
    """Run one corpus entry. Caller verifies bindings and controls timeouts."""
    if any(db.info.server_version // 10000 != 19 for db in (native_db, candidate_db)):
        raise ValueError("requires PostgreSQL 19")
    if native_schema == foreign_schema:
        raise ValueError("requires distinct schemas")
    import psycopg

    result = dict(sql_sha256=sha256(query.encode()).hexdigest())
    if single_pass:
        cases = corpus()
        if (query, order) not in [cases[i] for i in (1, 33, 85)]:
            raise ValueError("single pass requires pinned file 1, 33 or 85")
    phase = "native"
    try:
        with native_db.transaction(force_rollback=True), candidate_db.transaction(force_rollback=True):
            if single_pass:
                _check_full_key(native_db, native_schema)
            native, result["native"] = _fetch(native_db, query, native_schema)
            phase = "candidate"
            if single_pass:
                _check_full_key(candidate_db, foreign_schema)
            candidate, result["candidate"] = _fetch(candidate_db, query, foreign_schema)
            types = result["native"]["types"]
            if result["candidate"]["types"] != types:
                return dict(result, status="TYPE_MISMATCH")
            if single_pass:
                keys = ", ".join(f"c{i+1}" for i in range(len(types)))
                if keys != order or any(oid not in (20, 23, 25, 1700) for oid, _ in types):
                    raise ValueError("unexpected full-key result shape")
                return dict(result, status=full_key(native, candidate), order_check="full_key")
            ranked = None
            companion = witness(query, order)
            if companion:
                phase = "witness"
                ranked, result["witness"] = _fetch(native_db, companion, native_schema)
                if result["witness"]["types"][1:] != types:
                    return dict(result, status="INVALID_REFERENCE")
    except psycopg.Error as exc:
        return dict(result, status="INCOMPLETE", phase=phase, state=exc.sqlstate)
    return dict(result, status=judge(native, candidate, ranked, 100 if LIMIT.search(query) else None))
