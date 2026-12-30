"""Check staged Arrow retention in a new socket-only Linux fork cluster."""

import argparse
import json
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import psycopg2
from staged_readers import cluster, local_environment, require


def memory(cur):
    cur.execute("SELECT lakehouse.cache_memory_stats()->'owner'->'memory'")
    return cur.fetchone()[0]


def verify(cur, connect):
    def one(q):
        cur.execute(q)
        return cur.fetchone()[0]

    def reload_reserve(fraction):
        cur.execute("ALTER SYSTEM SET lakehouse.memory_execution_reserve=%s", (fraction,))
        assert one("SELECT pg_reload_conf()")
        target = int(Decimal(fraction) * (16 << 20))
        for _ in range(450):
            ledger = memory(cur)
            if (
                ledger
                and ledger["total_bytes"] == 16 << 20
                and ledger["execution_reserve_bytes"] == target
            ):
                return ledger
            time.sleep(0.1)
        raise AssertionError("owner did not apply limits")

    def check_aggregate():
        cur.execute(query)
        assert tuple(map(int, cur.fetchone())) == (12000, 72006000, 1536000)

    def set_workspace(session, kb):
        session.execute("SET work_mem=%s", (str(kb) + "kB",))
        session.execute("SELECT pg_size_bytes(current_setting('work_mem'))")
        assert session.fetchone()[0] == kb * 1024

    cur.execute("CREATE EXTENSION lakehouse")
    assert one("SHOW block_size") == "8192"
    assert one("SHOW lakehouse.memory_budget") == "on"
    assert one("SELECT setting::int FROM pg_catalog.pg_settings "
               "WHERE name='lakehouse.memory_total_kb' AND unit='kB'") == 16 * 1024
    cur.execute("""CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
      CREATE SERVER offline FOREIGN DATA WRAPPER lh OPTIONS
        (endpoint 'http://127.0.0.1:9',warehouse 'wh',s3_endpoint 'http://127.0.0.1:9');
      CREATE USER MAPPING FOR PUBLIC SERVER offline;
      CREATE TABLE stg(id bigint, val text) USING lakehouse;
      SELECT lakehouse.attach_table('stg'::regclass,'analytics.staged_offline','offline');
      SET lakehouse.write_mode='staged'""")
    for i in range(6):
        cur.execute(
            "INSERT INTO stg SELECT id, repeat('a',128) FROM generate_series(%s,%s) id",
            (i * 2000 + 1, (i + 1) * 2000),
        )
    query = "SELECT count(*),sum(id),sum(length(val)) FROM stg"
    explain = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF, SUMMARY OFF) " + query
    check_aggregate()
    for fraction in ["0.25", "0.75", "0.90"]:
        ledger = reload_reserve(fraction)
        for kb in [64, 512, 1024, 1536, 1638, 1639, 2048, 3072, 4096, 4097, 8192, 12288, 12289, 131072]:
            set_workspace(cur, kb)
            before = memory(cur)
            plan = one(explain)[0]["Plan"]
            after = memory(cur)
            check_aggregate()
            temp = plan.get("Temp Written Blocks", 0)
            print(
                json.dumps(
                    {
                        "total_bytes": ledger["total_bytes"],
                        "fraction": fraction,
                        "execution_reserve_bytes": ledger["execution_reserve_bytes"],
                        "work_mem_kB": kb,
                        "temp_blocks": temp,
                        "read_blocks": plan.get("Temp Read Blocks", 0),
                        "rows": 12000,
                        "refused_delta": after["refused"] - before["refused"],
                        "retained_after_bytes": after["retention_bytes"],
                    }
                ),
                flush=True,
            )
    reload_reserve("0.75")
    for size in [2048, 4096, 8192]:
        with connect("postgres") as active:
            reader = active.connection
            reader.autocommit = False
            active.execute("SET lakehouse.write_mode='staged'")
            set_workspace(active, size)
            active.execute("DECLARE held NO SCROLL CURSOR FOR SELECT id,val FROM stg")
            active.execute("FETCH 1 FROM held")
            first = active.fetchone()
            assert len(first[1]) == 128
            held = memory(cur)
            set_workspace(cur, size)
            plan = one(explain)[0]["Plan"]
            check_aggregate()
            active.execute("FETCH ALL FROM held")
            assert sorted([first[0]] + [r[0] for r in active.fetchall()]) == list(range(1, 12001))
            active.execute("CLOSE held")
            reader.commit()
        for _ in range(120):
            after = memory(cur)
            if after["retention_bytes"] == 0:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("credit not released")
        print(
            json.dumps(
                {
                    "concurrent": True,
                    "work_mem_kB": size,
                    "held_bytes": held["retention_bytes"],
                    "second_blocks": plan.get("Temp Written Blocks", 0),
                    "after_bytes": after["retention_bytes"],
                }
            ),
            flush=True,
        )
    cur.execute("SET work_mem='64kB'; SET temp_file_limit=0")
    try:
        cur.execute(query)
    except psycopg2.Error as err:
        assert err.pgcode == "53400" and "temp_file_limit" in str(err)
        print(json.dumps({"temp_file_limit_kB": 0, "sqlstate": err.pgcode}), flush=True)
    else:
        raise AssertionError("temp guard did not fire")
    cur.execute("RESET temp_file_limit")
    check_aggregate()


if __name__ == "__main__":
    require(__debug__, "Run with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", required=True, type=Path, help="Installed Linux fork")
    args = parser.parse_args()
    with (
        local_environment(),
        tempfile.TemporaryDirectory(prefix="staged-", dir="/tmp") as directory,
        cluster(args.prefix.resolve(), Path(directory) / "owner", tracked=True) as (
            admin,
            connect,
            _,
            build,
        ),
    ):
        print(json.dumps({"build": build}))
        verify(admin, connect)
