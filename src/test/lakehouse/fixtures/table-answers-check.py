#!/usr/bin/env python3
"""Table answers across statements (spec 23 §4): what lakehouse.catalog_table_ttl_sec
keeps, and the three rules that bound it.

One fixture database and one table, written by Trino and through the foreign
table by PostgreSQL. A long-lived backend plans and reads with the setting
on; a second backend writes. Requests are read from the backend's own request
ledger (lakehouse.request_stats()).

- Within the age a statement makes no catalog request for a table it read.
- Another engine's commit is not seen within the age, and is at once with the
  age at zero (the trade-off the default makes, stated in spec 23).
- A commit this instance sends (an INSERT through the foreign table, from
  another backend or from the backend itself) ends every kept answer at once:
  the long-lived backend reads it in its next statement.
- Changing the setting drops what was kept.
- EXPLAIN ANALYZE says where each scan had its table's answer, and its age.
- Within lakehouse.metadata_validation_ttl_sec (spec 23 §6) a statement also sends the
  object store no check of the metadata it stored but the manifest list's,
  whether or not the catalog was asked; a commit of this instance, a statement that writes, and the age
  at zero bring the checks back.
- A statement over two tables checks their manifest lists together before its
  scans open, with the requests it makes one after another.

The CI clusters run at the default age. A fixture that pins per-statement
request shapes, or reads another engine's commit in one backend, sets
lakehouse.catalog_table_ttl_sec = 0 for itself; most fixtures run each statement in a
backend of its own and never see a kept answer. This fixture sets the age
itself.
"""

import importlib
import json
import os
import re
import subprocess
import sys
from uuid import uuid4

sys.path.insert(0, os.path.dirname(__file__))
from publication_fixture import sql  # noqa: E402

trino = importlib.import_module("bound-publication-restart").trino
provider = importlib.import_module("scoped-read-check")

CATALOG = os.getenv("LH_CATALOG", "http://localhost:8181/catalog")
S3 = os.getenv("LH_S3", "http://localhost:9000")
S3_AK = os.getenv("LH_S3_ACCESS_KEY", "lakehouse-test")
S3_SK = os.getenv("LH_S3_SECRET_KEY", "lakehouse-test-password")
STATS = ("SELECT (s->>'catalog_config_gets')::int, (s->>'catalog_load_table_gets')::int, "
         "(s->>'table_answers_used')::int FROM lakehouse.request_stats() s")


# validate_gets counts the checks of retained data files too, which
# delivery_v1 counts alone.
CHECKS = ("SELECT (s->>'validate_gets')::int, (s->'delivery_v1'->>'validation_probes')::int, "
          "(s->>'validations_skipped')::int FROM lakehouse.request_stats() s")


def metadata_checks(run, name, ns, receipt):
    """What lakehouse.metadata_validation_ttl_sec saves, and what ends it."""
    def checks(query="SELECT count(k) FROM events"):
        """One statement's checks: of metadata, of data files, and of
        metadata an earlier check stood for."""
        run("SELECT lakehouse.request_stats_reset()")
        run(query)
        every, data, skipped = (int(v) for v in run(CHECKS)[0].split("|"))
        return every - data, data, skipped

    for table_age in ("5min", "0"):
        run(f"SET lakehouse.catalog_table_ttl_sec = '{table_age}'")
        run("SET lakehouse.metadata_validation_ttl_sec = 0")
        checks()
        zero = sent, data, skipped = checks()
        # metadata.json, the manifest list and at least one manifest
        assert sent >= 3 and data > 0 and skipped == 0, ("age zero checks every object", zero)
        run("SET lakehouse.metadata_validation_ttl_sec = '5min'")
        first = checks()
        assert first == zero, ("a new age starts with a check", table_age, zero, first)
        within = checks()
        assert within == (1, data, sent - 1), (
            "a recent check of metadata.json and the manifests stands for a new one; the "
            "manifest list and the data files are still checked",
            table_age, zero, within)
        receipt[f"checks_table_age_{table_age}"] = {"zero": zero, "within": within}
    # The catalog is asked every time now (catalog_table_ttl_sec = 0): what a commit
    # does to the checks is seen alone.
    sql(name, "INSERT INTO events SELECT x FROM generate_series(211, 215) x")
    after = checks()
    # Planning checks each manifest the commit carried forward and fetches the
    # rest; what it checked or fetched stands for the executor's reads, which
    # ask about the list alone.
    carried = sent - 2
    assert after in ((carried + 1, 0, carried + 2), (carried + 1, data, carried + 2)), (
        "another backend's commit ends the checks", carried, data, after)
    again = checks()
    assert again[0] == 1 and again[2] > 0, again
    # Data files (lakehouse.parquet_validation_ttl_sec, off by default): a check
    # of any backend stands for a new one until this instance commits, to any
    # table (a commit to this one makes a snapshot with nothing cached).
    run("SET lakehouse.parquet_validation_ttl_sec = '5min'")
    checks()
    assert checks()[1] == 0, "a recent check of each data file"
    sql(name, f"CREATE FOREIGN TABLE elsewhere (k bigint) SERVER s OPTIONS (table '{ns}.others', writable 'true'); "
              "INSERT INTO elsewhere VALUES (5000); DROP FOREIGN TABLE elsewhere")
    assert checks()[1] > 0, "another backend's commit ends the checks of data files"
    assert checks()[1] == 0
    run("RESET lakehouse.parquet_validation_ttl_sec")
    # A statement that fails in the executor's last phase, where foreign keys
    # are checked, ends the checks as any failed statement does.
    run("CREATE TABLE parent (id int PRIMARY KEY)")
    run("CREATE TABLE child (id int REFERENCES parent)")
    run("INSERT INTO parent VALUES (1)")
    insert = ("DO $$ BEGIN INSERT INTO child VALUES ({}); "
              "EXCEPTION WHEN foreign_key_violation THEN NULL; END $$")
    run(insert.format(1))
    kept = checks()
    assert kept[0] == 1 and kept[2] > 0, ("a statement that succeeds ends no check", kept)
    run(insert.format(2))
    failed = checks()
    assert failed[0] == again[0] + again[2] and failed[2] == 0, (
        "a foreign key error ends every check", again, failed)
    # A volatile function makes the statement one that asks.
    asks = checks("SELECT count(k) FROM events WHERE random() >= 0")
    assert asks[0] > 0 and asks[2] == 0, ("a statement that asks", asks)
    run("RESET lakehouse.metadata_validation_ttl_sec")


def explained_answers(run, ns, receipt):
    """What EXPLAIN ANALYZE says of where a scan had its table's answer."""
    def answer(statement="SELECT k FROM events", options="ANALYZE"):
        lines = run(f"EXPLAIN ({options}, FORMAT JSON) {statement}")
        node = json.loads("\n".join(lines))[0]["Plan"]
        while "Plans" in node:
            node = node["Plans"][0]
        assert node["Node Type"] == "Foreign Scan", node
        return node.get("Iceberg table answer"), node.get("Iceberg table answer age")

    run("SET lakehouse.catalog_table_ttl_sec = 0")
    planned = answer()
    assert planned[0] == "planned" and 0 <= planned[1] < 300_000, planned
    # A plan made earlier: its later runs ask the catalog themselves.
    run("SET plan_cache_mode = force_generic_plan")
    run("PREPARE again AS SELECT k FROM events")
    run("EXECUTE again")
    fetched = answer("EXECUTE again")
    assert fetched == ("fetched", None), fetched
    run("RESET plan_cache_mode")
    run("SET lakehouse.catalog_table_ttl_sec = '5min'")
    assert answer()[0] == "planned", "a new age starts with nothing kept"
    # Two foreign tables over one remote table, nothing kept: one request, by
    # this statement's planning, answers both scans.
    run("SET lakehouse.catalog_table_ttl_sec = 0")
    run("SET lakehouse.catalog_table_ttl_sec = '5min'")
    run(f"CREATE FOREIGN TABLE twin (k bigint) SERVER s OPTIONS (table '{ns}.events')")
    run("SELECT lakehouse.request_stats_reset()")
    lines = run("EXPLAIN (ANALYZE, FORMAT JSON) SELECT e.k, t.k FROM events e JOIN twin t ON e.k = t.k")
    nodes, scans = [json.loads("\n".join(lines))[0]["Plan"]], []
    while nodes:
        node = nodes.pop()
        nodes += node.get("Plans", [])
        if node["Node Type"] == "Foreign Scan":
            scans.append((node["Relation Name"], node.get("Iceberg table answer")))
    loads = run(STATS)[0].split("|")[1]
    assert sorted(scans) == [("events", "planned"), ("twin", "planned")], scans
    assert loads == "1", loads
    run("SELECT pg_sleep(1.1)")
    cached = answer()
    assert cached[0] == "cached" and 1_100 <= cached[1] < 300_000, cached
    assert answer(options="ANALYZE, TIMING OFF") == ("cached", None)
    assert answer(options="VERBOSE") == (None, None), "only a run has an answer"
    receipt["explain"] = {"planned": planned[0], "fetched": fetched[0], "cached": cached[0]}


def lists_together(name, ns, receipt):
    """The manifest lists of a join's tables: checked together, by the same
    requests as one after another."""
    sql(name, f"CREATE FOREIGN TABLE others (k bigint) SERVER s OPTIONS (table '{ns}.others')")
    join = "SELECT count(*) FROM events e JOIN others o ON e.k = o.k"

    def second_run(settings, query=join, between=""):
        """The second run of `query` in one backend: its rows, its checks, and
        how many lists each wave checked."""
        script = ("SET lakehouse.catalog_table_ttl_sec = '5min'; SET lakehouse.metadata_validation_ttl_sec = '5min'; "
                  f"{settings} {query}; {between} SELECT lakehouse.request_stats_reset(); "
                  f"SET client_min_messages = debug1; {query}; RESET client_min_messages; {CHECKS};")
        done = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", name],
                              input=script, capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr
        rows = [line for line in done.stdout.splitlines() if line]
        waves = [int(n) for n in re.findall(r"checked (\d+) manifest lists together", done.stderr)]
        return rows[-2], [int(v) for v in rows[-1].split("|")], waves

    serial = second_run("SET lakehouse.catalog_concurrency = 1;")
    together = second_run("")
    assert serial[0] == together[0] == "50", (serial, together)
    assert serial[1][0] - serial[1][1] == 2, ("one check for each table's list", serial)
    assert serial[2] == [] and together[2] == [2], (serial, together)
    assert serial[1] == together[1], ("the requests are the scans' own", serial, together)
    # one table, and a plan that only is explained: nothing to send together
    assert second_run("", "SELECT count(k) FROM events")[2] == []
    assert second_run("", "EXPLAIN (COSTS OFF) " + join)[2] == []
    # With the block cache off no scan would use an early check. It goes off
    # after the first run, which stored the lists.
    assert second_run("", between="SET lakehouse.cache_max_bytes_kb = 0;")[2] == []
    receipt["lists_together"] = {"serial": serial[1], "together": together[1]}


def main():
    if not __debug__:
        raise RuntimeError("the table answers fixture requires Python assertions")
    ns = "tans_" + uuid4().hex[:12]
    name = "tans_" + uuid4().hex[:8]
    events = f"iceberg.{ns}.events"
    others = f"iceberg.{ns}.others"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        trino(f"CREATE TABLE {events} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {events} SELECT x FROM UNNEST(sequence(1, 100)) u(x)")
        trino(f"CREATE TABLE {others} (k bigint) WITH (format_version = 2)")
        trino(f"INSERT INTO {others} SELECT x FROM UNNEST(sequence(51, 100)) u(x)")
        sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE); "
                        f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
        try:
            sql(name, f"""
                CREATE EXTENSION lakehouse;
                CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
                CREATE SERVER s FOREIGN DATA WRAPPER lh OPTIONS
                    (endpoint '{CATALOG}', warehouse 'smoke', s3_endpoint '{S3}');
                CREATE USER MAPPING FOR CURRENT_USER SERVER s OPTIONS
                    (s3_access_key '{S3_AK}', s3_secret_key '{S3_SK}');
                CREATE FOREIGN TABLE events (k bigint) SERVER s OPTIONS (table '{ns}.events', writable 'true');
            """)
            receipt = {"case": "table-answers"}
            with provider.login(name, os.environ.get("PGUSER", "postgres")) as run:
                run("SET lakehouse.catalog_table_ttl_sec = '5min'")

                def statement(query):
                    """One statement's rows and its (config, load-table) requests."""
                    run("SELECT lakehouse.request_stats_reset()")
                    rows = run(query)
                    config, loads, used = (int(v) for v in run(STATS)[0].split("|"))
                    # a kept answer used is a load-table request not sent
                    assert (used > 0) == (loads == 0), (query, config, loads, used)
                    return rows, (config, loads)

                count = "SELECT count(k) FROM events"
                first = statement(count)
                assert first[0] == ["100"] and first[1][1] == 1, first
                kept = statement(count)
                assert kept == (["100"], (0, 0)), ("a kept answer: no catalog request", kept)

                # Another engine's commit: unseen within the age, seen at
                # once with the age at zero.
                trino(f"INSERT INTO {events} SELECT x + 100 FROM UNNEST(sequence(1, 10)) u(x)")
                stale = statement(count)
                assert stale == (["100"], (0, 0)), ("another engine's commit within the age", stale)
                run("SET lakehouse.catalog_table_ttl_sec = 0")
                fresh = statement(count)
                assert fresh[0] == ["110"] and fresh[1][1] == 1, ("age zero asks again", fresh)
                again = statement(count)
                assert again[0] == ["110"] and again[1][1] == 1, ("age zero keeps nothing", again)

                # Changing the age drops what was kept; a kept answer then
                # serves again.
                run("SET lakehouse.catalog_table_ttl_sec = '5min'")
                assert statement(count)[1][1] == 1
                assert statement(count) == (["110"], (0, 0))

                # A commit this instance sends, from another backend: the
                # instance's epoch moves and the long-lived backend reads the
                # table again in its next statement, and sees the write.
                assert statement(count) == (["110"], (0, 0))
                sql(name, "INSERT INTO events SELECT x FROM generate_series(201, 205) x")
                after = statement(count)
                assert after[0] == ["115"] and after[1][1] == 1, (
                    "another backend's commit ends the kept answers", after)
                assert statement(count) == (["115"], (0, 0))

                # The backend's own commit.
                run("INSERT INTO events SELECT x FROM generate_series(206, 210) x")
                own = statement(count)
                assert own[0] == ["120"] and own[1][1] == 1, (
                    "the backend's own commit ends its kept answers", own)
                receipt["ledgers"] = {"first": first[1], "kept": kept[1], "stale": stale[1],
                                      "fresh": fresh[1], "after_other_backend": after[1],
                                      "after_own_commit": own[1]}
                metadata_checks(run, name, ns, receipt)
                explained_answers(run, ns, receipt)
            lists_together(name, ns, receipt)
            print(json.dumps(receipt), flush=True)
        finally:
            sql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
    finally:
        trino(f"DROP TABLE IF EXISTS {events}")
        trino(f"DROP TABLE IF EXISTS {others}")
        trino(f"DROP SCHEMA IF EXISTS iceberg.{ns}")


if __name__ == "__main__":
    main()
