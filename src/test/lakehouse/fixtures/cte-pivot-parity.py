"""Check the shipped TPC-DS q4, q11 and q78 SQL on one portable adversarial dataset.

The unchanged PostgreSQL plan and DuckDB independently determine the answer.
Use exact small integers represented as doubles and binary-exact ratios. This
is a result and plan test, not a relative timing or scale-factor benchmark.
"""
import os
from pathlib import Path
import random
import subprocess
from uuid import uuid4

import duckdb

from publication_fixture import PSQL, sql


QUERIES = Path(__file__).resolve().parents[4] / "scripts/perf/tpcds/queries99"


def fixture(seed):
    rng = random.Random(seed)
    ddl = ["""
        CREATE TABLE customer (
            c_customer_sk integer, c_customer_id text, c_first_name text, c_last_name text,
            c_preferred_cust_flag text, c_birth_country text, c_login text, c_email_address text);
        CREATE TABLE date_dim (d_date_sk integer, d_year bigint);
        INSERT INTO date_dim VALUES (1,1998),(2,1999),(3,2000),(4,2001);
    """]
    # Two distinct groups share the join key. The output must retain every
    # cross-product duplicate, even where the projected names coincide.
    customers = []
    for key in range(1, 29):
        identifier = "shared" if key <= 2 else f"id{key:02}"
        country = "NULL" if key % 5 == 0 else "'CA'"
        customers.append(f"({key},'{identifier}','f{key}','last','Y',{country},NULL,'m{key}')")
    ddl.append("INSERT INTO customer VALUES " + ",".join(customers) + ";")

    channels = [
        ("ss", "store_sales", "ss_customer_sk", [8, 8, 8]),
        ("ws", "web_sales", "ws_bill_customer_sk", [8, 16, 16]),
        ("cs", "catalog_sales", "cs_bill_customer_sk", [8, 8, 32]),
    ]
    for prefix, table, owner, totals in channels:
        ddl.append(f"""
            CREATE TABLE {table} (
                {owner} integer, {prefix}_sold_date_sk integer,
                {prefix}_ext_list_price double precision,
                {prefix}_ext_wholesale_cost double precision,
                {prefix}_ext_discount_amt double precision,
                {prefix}_ext_sales_price double precision,
                {prefix}_net_paid numeric(7,2));
        """)
        rows = []
        for key in range(1, 29):
            for date in range(1, 5):
                if key == 3 and prefix == "ws" and date == 2:
                    continue                 # no subset for one alias
                if key > 6 and rng.randrange(6) == 0:
                    continue
                amount = (totals + [128])[date - 1]
                if key > 6:
                    amount = rng.choice([-8, 0, 4, 8, 16, 32])
                if key == 4 and date == 2:
                    amount = "NULL"           # present group with NULL measure
                if key == 5 and date == 2:
                    amount = 0                # guarded zero denominator
                # The fixed-scale MAX query compares 1999 and 2000. Make
                # web sales grow faster than store sales for the shared key.
                paid = 2 * amount if prefix == "ws" and date == 3 else amount
                # Duplicate facts and one hot key exercise repeated contributions.
                for _ in range(64 if key == 6 else 2):
                    rows.append(f"({key},{date},{amount},0,0,0,{paid})")
        rng.shuffle(rows)
        ddl.append(f"INSERT INTO {table} VALUES " + ",".join(rows) + ";")
    return "\n".join(ddl)


def postgres(db, query, fold, hashagg):
    stmt = f"""
        SET client_min_messages=debug1;
        SET enable_hashagg={hashagg};
        SET lakehouse.cte_pivot={fold};
        {query}
    """
    result = subprocess.run(PSQL + ["-P", "null=<NULL>", "-d", db], input=stmt,
                            text=True, capture_output=True, timeout=45,
                            env=dict(os.environ, PGCONNECT_TIMEOUT="5"))
    if result.returncode:
        raise RuntimeError(result.stderr)
    assert ("cte-pivot: folded" in result.stderr) == (fold == "on"), result.stderr
    if fold == "on":
        assert "(merged)" in result.stderr, result.stderr
    return result.stdout.splitlines()


def check(seed):
    db = "pivot_parity_" + uuid4().hex[:12]
    sql("postgres", f"CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
    try:
        setup = fixture(seed)
        sql(db, setup)
        with duckdb.connect(":memory:") as oracle:
            oracle.execute(setup)
            # The web ratio overflows if a missing store year is allowed to
            # participate in the join. The original has no such pair.
            sparse = """
                INSERT INTO customer VALUES (29,'missing','f29','last','Y','CA',NULL,'m29');
                INSERT INTO store_sales VALUES (29,1,1,0,0,0,NULL);
                INSERT INTO web_sales VALUES (29,1,1e-100,0,0,0,NULL),(29,2,1e308,0,0,0,NULL);
            """
            oracle.execute(sparse)
            sql(db, sparse)
            for n, copies in [(4, 64), (11, 16), (78, 16)]:
                query = (QUERIES / f"query{n}.sql").read_text()
                wrapped = f"SELECT count(*) FROM ({query.strip().rstrip(';')}) q;"
                rows = oracle.execute(query).fetchall()
                expected = ["|".join("<NULL>" if x is None else x for x in row) for row in rows]
                assert sum(row[0] == "shared" for row in rows) == copies, (n, rows)
                assert len(rows) < 100, "LIMIT must not hide unexpected duplicates"
                assert any(row[0] == "id06" for row in rows)
                assert not any(row[0] in ("id03", "id04", "id05", "missing") for row in rows)
                for hashagg in ("on", "off"):
                    for fold in ("off", "on"):
                        actual = postgres(db, query, fold, hashagg)
                        assert actual == expected, (seed, n, hashagg, fold, actual, expected)
                        assert postgres(db, wrapped, fold, hashagg) == [str(len(rows))]
                print(f"q{n} seed={seed} rows={len(rows)} duplicates_checked={copies} "
                      f"postgres_plans=8 duckdb={duckdb.__version__}")
    finally:
        sql("postgres", f"DROP DATABASE {db}")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("requires Python assertions")
    for seed in (288, 1999, 2026):
        check(seed)
