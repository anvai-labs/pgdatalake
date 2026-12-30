"""Untimed EXPLAIN preflight on a disposable, preloaded SF10 database.

Use standard PG connection variables and a fresh superuser connection.
Restore the pinned foreign tables and recorded statistics first. Emit only
statement numbers and summary counts, never SQL, plans or server settings.
"""
import csv
from hashlib import sha256
import json
from pathlib import Path

from tpcds_sweep import ORIGIN_SQL, REQUEST_SQL

HERE = Path(__file__).resolve().parent
REFERENCE = HERE / "staged_readers_20261229"


def pinned_queries():
    with (REFERENCE / "published.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    if [int(r["q"]) for r in rows] != list(range(1, 104)):
        raise ValueError("expected all 103 statements exactly once")
    queries = {}
    for i, row in enumerate(rows, 1):
        sql = (HERE / "tpcds/queries99" / f"query{i}.sql").read_text().strip()
        if sha256(sql.encode()).hexdigest() != row["sql_sha256"]:
            raise ValueError(f"statement {i} hash mismatch")
        queries[i] = sql
    return queries


def check_tables(tables, pins):
    targets = {name: name for name in pins}
    targets.update(customer_c="customer", catalog_returns_cr2="catalog_returns",
                   web_returns_wr2="web_returns", store_sales_full="store_sales", date_dim_d="date_dim")
    expected = sorted((name, "tpcds." + target, pins[target]) for name, target in targets.items())
    if sorted(tables) != expected:
        raise ValueError("foreign table pins differ from the SF10 fixture")


class Diagnostics(list):
    """Keep only our messages, even when EXPLAIN emits over 50 notices."""
    def append(self, message):
        if " shadow" in message:
            super().append(message)


def scan_candidate(plan):
    """Necessary root shape only. EXPLAIN cannot certify Arrow eligibility."""
    if plan["Node Type"] == "Aggregate":
        children = plan.get("Plans", [])
        if plan.get("Strategy") != "Plain" or len(children) != 1:
            return False
        plan = children[0]
    return plan["Node Type"] == "Foreign Scan" and "Filter" in plan


def check_pair(control, observed):
    if control["plan"] != observed["plan"]:
        raise ValueError("EXPLAIN plan changed")
    for sample in (control, observed):
        gets = [n for key, n in sample["requests"].items() if key.endswith("_gets")]
        if not gets or any(gets) or len(sample["origin"]) != 7 or any(sample["origin"]):
            raise ValueError("missing counters or unexpected planning I/O")


def observe(conn, sql, shadow):
    with conn, conn.cursor() as x:
        x.execute("SET TRANSACTION READ ONLY")
        x.execute("SET LOCAL client_min_messages=debug1; SET LOCAL statement_timeout='30s'; "
                  "SET LOCAL lakehouse.stats_source=recorded; "
                  "SET LOCAL lakehouse.join_count_capture=off; SET LOCAL lakehouse.join_count_session=off")
        x.execute("SET LOCAL lakehouse.join_count_mode=%s; SET LOCAL lakehouse.reader_shadow=%s",
                  ("shadow" if shadow else "off", shadow))
        expected = {"lakehouse.join_count_mode": "shadow" if shadow else "off",
                    "lakehouse.reader_shadow": "on" if shadow else "off",
                    "lakehouse.stats_source": "recorded", "lakehouse.join_count_capture": "off",
                    "lakehouse.join_count_session": "off"}
        x.execute("SELECT name, setting FROM pg_settings WHERE name = ANY(%s)", (list(expected),))
        if dict(x.fetchall()) != expected:
            raise ValueError("missing or ineffective shadow controls")
        x.execute("SELECT lakehouse.request_stats_reset(),lakehouse.origin_stats_reset()")
        conn.notices.clear()
        x.execute("EXPLAIN (FORMAT JSON, COSTS TRUE) " + sql)
        plan = x.fetchone()[0][0]["Plan"]
        events = list(conn.notices)
        x.execute(REQUEST_SQL)
        requests = json.loads(x.fetchone()[0])
        x.execute(ORIGIN_SQL.format(""))
        return dict(plan=plan, requests=requests, origin=x.fetchone(),
                    cte=any("CTE spill shadow" in s for s in events),
                    join=any("membership shadow" in s or "join shadow host=" in s for s in events))


def replay(conn):
    conn.notices = Diagnostics()
    queries = pinned_queries()
    pins = json.loads((REFERENCE / "published.json").read_text())["pins"]
    with conn, conn.cursor() as x:
        x.execute("SET TRANSACTION READ ONLY")
        x.execute("SELECT lakehouse.version()")
        x.execute("SELECT c.relname, "
                  "(SELECT option_value FROM pg_options_to_table(ftoptions) WHERE option_name='table'), "
                  "(SELECT option_value FROM pg_options_to_table(ftoptions) WHERE option_name='snapshot_id') "
                  "FROM pg_foreign_table JOIN pg_class c ON c.oid=ftrelid "
                  "JOIN pg_foreign_server s ON s.oid=ftserver "
                  "JOIN pg_foreign_data_wrapper w ON w.oid=s.srvfdw "
                  "WHERE c.relnamespace='public'::regnamespace AND pg_table_is_visible(c.oid) "
                  "AND w.fdwhandler='lakehouse.lakehouse_fdw_handler()'::regprocedure")
        check_tables(x.fetchall(), pins)
        x.execute("SELECT count(*) FROM pg_statistic s JOIN pg_class c ON c.oid=s.starelid WHERE c.relkind='f'")
        if x.fetchone() != (435,):
            raise ValueError("unexpected recorded statistics inventory")
    report = dict(statements=len(queries), scan_root=[], cte=[], join=[])
    for i, sql in queries.items():
        control = observe(conn, sql, False)
        sample = observe(conn, sql, True)
        try:
            check_pair(control, sample)
        except ValueError as exc:
            raise ValueError(f"statement {i}: {exc}") from exc
        if scan_candidate(control["plan"]):
            report["scan_root"].append(i)
        for key in ("cte", "join"):
            if control[key]:
                raise ValueError(f"unexpected control diagnostic on statement {i}")
            if sample[key]:
                report[key].append(i)
    return report


def main(connect):
    from contextlib import closing
    try:
        with closing(connect("")) as connection:
            report = replay(connection)
    except Exception:
        # Driver messages can contain connection details and fragments of SQL.
        raise SystemExit("SF10 preflight failed. Check the connection, fixture and plan pairs.") from None
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    import psycopg2
    main(psycopg2.connect)
