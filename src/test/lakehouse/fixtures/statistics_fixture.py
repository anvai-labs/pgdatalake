"""One immutable Trino table per pair of independent PostgreSQL databases."""

from contextlib import contextmanager
from uuid import uuid4

from trino_fixture import trino


@contextmanager
def events(suite, shared=None):
    rows, groups = {"planner": (5000, 7), "counters": (2000, 5)}[suite]
    if not __debug__:
        raise RuntimeError("statistics fixtures require assertions")
    if shared is not None:
        yield shared
        return
    ns = "stats_" + uuid4().hex[:12]
    table = f"iceberg.{ns}.events"
    trino(f"CREATE SCHEMA iceberg.{ns}")
    try:
        trino(f"CREATE TABLE {table} (id bigint, grp varchar) WITH (format_version = 2)")
        trino(f"INSERT INTO {table} SELECT x, CAST(x % {groups} AS varchar) "
              f"FROM UNNEST(sequence(1, {rows})) u(x)")
        yield ns
    finally:
        trino(f"DROP TABLE IF EXISTS {table}; DROP SCHEMA iceberg.{ns}")
