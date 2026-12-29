#!/usr/bin/env python3
"""Run in a fresh disposable publisher database with 1s lag and 5s max delay.

Stop the worker on its first selected table. A later table opts out before
its turn, and the third table proves that the worker finished the cycle.
"""
from importlib import import_module
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import time

from publication_fixture import PSQL, sql

writes = import_module("fdw-direct-write-check")


def check(c):
    for name, target in zip(("queue_a", "queue_b", "queue_c"), ("eventsb", "restored", "cow_repeat")):
        c.sql(f"CREATE TABLE {name} (score bigint, label text) USING lakehouse "
              "WITH (write_mode = 'staged', auto_publish = 'on'); "
              f"SELECT lakehouse.attach_table('{name}', '{c.db}.{target}', 'fdwcat')")

    def wait(query):
        until = time.monotonic() + 20
        while c.sql(query) != "t":
            assert time.monotonic() < until, query
            time.sleep(0.1)

    with subprocess.Popen(PSQL + ["-d", c.db], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as holder:
        holder.stdin.write("SELECT pg_advisory_lock('queue_a'::regclass::oid::bigint); "
                           "BEGIN; INSERT INTO queue_a VALUES (1, 'a'); "
                           "INSERT INTO queue_b VALUES (2, 'b'); "
                           "INSERT INTO queue_c VALUES (3, 'c'); COMMIT;\n")
        holder.stdin.flush()
        try:
            wait("SELECT EXISTS (SELECT FROM pg_stat_activity WHERE "
                 "backend_type = 'lakehouse publisher' AND wait_event = 'advisory')")
            c.sql("ALTER TABLE queue_b SET (auto_publish = 'off')")
        finally:
            holder.stdin.close()
    assert holder.returncode == 0
    wait("SELECT NOT EXISTS (SELECT FROM lakehouse.lakehouse_delta_segments "
         "WHERE relid = 'queue_c'::regclass AND NOT published)")
    pending = c.sql("SELECT relid::regclass FROM lakehouse.lakehouse_delta_segments WHERE NOT published")
    assert pending == "queue_b", f"expected only the opted-out table, got {pending!r}"
    assert c.sql("SELECT lakehouse.publish_staged('queue_b')") == "1"


if __name__ == "__main__":
    db = os.environ["PGDATABASE"]
    sql(db, "CREATE EXTENSION lakehouse")
    with TemporaryDirectory() as directory:
        writes.exercise(db, Path(directory), False, only=check)
