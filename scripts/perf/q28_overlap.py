"""One untimed, offline comparison for the filtered file 28 edge."""
from collections import Counter
from contextlib import closing
import sqlite3

ROWS = 18_000_000
KEYS = 2_000_000
PAIRS = 1_000_000


def compare(rows, dates, returns, sales):
    """Caller verifies pins, file coverage and field IDs in the order below.

    Supply three physical row counts and three streams of nullable int64
    triples. Return None on incomplete counts, ambiguous domain or overflow.
    SQL counts raw pairs separately, without consulting the summaries.
    """
    if (len(rows) != 3 or any(type(n) is not int or n < 0 for n in rows)
            or sum(rows) > ROWS):
        return None
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("CREATE TABLE dates (d, year, month)")
        db.execute("CREATE TABLE returns (d, customer, item)")
        db.execute("CREATE TABLE sales (d, customer, item)")
        for table, source, expected in zip(("dates", "returns", "sales"),
                                           (dates, returns, sales), rows):
            seen = 0
            for row in source:
                seen += 1
                if (seen > expected or len(row) != 3
                        or any(v is not None and (type(v) is not int or not -2**63 <= v < 2**63)
                               for v in row)):
                    return None
                db.execute(f"INSERT INTO {table} VALUES (?, ?, ?)", row)
            if seen != expected:
                return None

        domain = set()
        for key, year, month in db.execute("SELECT * FROM dates"):
            if year == 1999 and month is not None and 4 <= month <= 10:
                if key is None or key in domain:
                    return None
                domain.add(key)
        result = dict(dates=len(domain))
        remaining = KEYS
        left, right = Counter(), Counter()
        for table, name, counts in (("returns", "store_returns", left),
                                    ("sales", "catalog_sales", right)):
            filtered = 0
            for day, customer, item in db.execute(f"SELECT * FROM {table}"):
                if day not in domain:
                    continue
                filtered += 1
                if customer is None or item is None:
                    continue
                key = customer, item
                if key not in counts:
                    if remaining == 0:
                        return None
                    remaining -= 1
                counts[key] += 1
            result[name] = dict(filtered=filtered, complete=sum(counts.values()),
                                distinct=len(counts))

        pairs = sum(n * right[key] for key, n in left.items())
        result["shared_keys"] = sum(key in right for key in left)
        result["bounds"] = [pairs, pairs]

        db.execute("""CREATE TEMP TABLE filtered AS
                      SELECT customer, item FROM returns JOIN dates USING (d)
                      WHERE year = 1999 AND month BETWEEN 4 AND 10""")
        db.execute("CREATE INDEX matches ON filtered (customer, item)")
        reference, = db.execute("""
            SELECT count(*) FROM (
                SELECT 1 FROM sales JOIN dates USING (d)
                JOIN filtered USING (customer, item)
                WHERE year = 1999 AND month BETWEEN 4 AND 10
                LIMIT ?
            )""", (PAIRS + 1,)).fetchone()
        if reference > PAIRS:
            return None
        result["reference"] = reference
        return result
