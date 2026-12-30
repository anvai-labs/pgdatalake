"""Compare protected mixed-cut residuals with PostgreSQL on the same heap rows."""

from datetime import date, datetime, time, timezone
from decimal import Decimal
from importlib import import_module
from unittest.mock import patch
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq


# Two distinct visible values, one NULL, and an otherwise matching hidden row.
# The overlay duplicates the published rows to detect lost multiplicities.
FIELDS = (
    ("label", "string", pa.string(), "text", "Alpha11", "beta22"),
    ("day", "date", pa.date32(), "date", date(1969, 12, 31), date(2024, 2, 29)),
    ("clock", "time", pa.time64("us"), "time", time(0, 0, 0, 1), time(23, 59, 59, 999999)),
    ("stamp", "timestamp", pa.timestamp("us"), "timestamp",
     datetime(1969, 12, 31, 23, 59, 59, 999999), datetime(2024, 2, 29)),
    ("instant", "timestamptz", pa.timestamp("us", "UTC"), "timestamptz",
     datetime(2020, 1, 1, tzinfo=timezone.utc), datetime(2020, 1, 2, tzinfo=timezone.utc)),
    ("payload", "binary", pa.binary(), "bytea", b"\x00\xff", b"\x01"),
    ("token", "uuid", pa.uuid(), "uuid", UUID(int=1).bytes, UUID(int=2).bytes),
    ("price", "decimal(12, 2)", pa.decimal128(12, 2), "numeric(12,2)", Decimal("-0.01"), Decimal("5.25")),
    ("flag", "boolean", pa.bool_(), "boolean", True, False),
    ("ratio", "double", pa.float64(), "double precision", -1.5, 0.5),
    ("pad", "int", pa.int32(), "integer", 71, -19),
)


# The supplied values are synthetic fixture constants.
def literal(value, pg):
    if pg == "uuid":
        value = UUID(bytes=value)
    if pg == "bytea":
        return f"decode('{value.hex()}', 'hex')"
    return f"'{value}'::{pg}"


CASES = (
    ("label ~ '^Alpha[0-9]+$'", [1]),
    ("label !~ '11$'", [2]),
    ("label ~* '^alpha'", [1]),
    ("label !~* 'BETA'", [1]),
    ("label IS NULL", [3]),
    ("label ~ NULL::text", []),
    ("(id <= 2 AND label ~ 'a') OR (id = 1 AND NOT (label ~ '^beta'))", [1, 2]),
    ("NOT (id = 1 OR (label ~* '^beta' AND flag IS TRUE))", [2, 3]),
    ("id < 2 OR label ~ '^beta'", [1, 2]),
    ("day = DATE '2024-02-29'", [2]),
    ("clock < TIME '00:00:00.000002'", [1]),
    ("stamp < TIMESTAMP '1970-01-01'", [1]),
    ("instant = TIMESTAMPTZ '2019-12-31 19:00:00-05'", [1]),
    ("payload = decode('00ff', 'hex')", [1]),
    ("token = '00000000-0000-0000-0000-000000000002'::uuid", [2]),
    ("price BETWEEN -0.01 AND 0", [1]),
    ("flag IS NOT TRUE", [2, 3]),
    ("ratio >= 0.5", [2]),
)


def hidden_error(fixture, login, reload_gate):
    # The excluded group's unreferenced field still has to pass conversion.
    # A row-group hint or projection must not turn an error into an answer.
    columns = [("id", "long", pa.int64(), [1, 10]),
               ("pad", "int", pa.int32(), [1, 2]),
               ("label", "string", pa.string(), ["ok", "a\x00b"])]
    write = pq.write_table

    def one_row_groups(table, path, **kwargs):
        write(table, path, row_group_size=1, **kwargs)

    with (patch.object(pq, "write_table", one_row_groups),
          fixture.enrolled_database(columns=columns, descriptor="id bigint, pad integer, label text")
          as (db, role, _)):
        fixture.sql(db, f"""
            ALTER ROLE {role} LOGIN;
            ALTER TABLE managed SET (managed_rls=on);
            INSERT INTO managed VALUES (1, 3, 'staged');
            ALTER TABLE managed ENABLE ROW LEVEL SECURITY;
            ALTER TABLE managed FORCE ROW LEVEL SECURITY;
            CREATE POLICY visible ON managed FOR SELECT USING (id < 10);
        """)
        with login(db, role) as reader:
            reader("SET max_parallel_workers_per_gather=0")
            for mode in ("off", "on"):
                reload_gate(reader, "on", hints=mode)
                for query in ("SELECT id FROM managed", "SELECT count(*) FROM managed"):
                    reader(query, "22000")


def check():
    if not __debug__:
        raise RuntimeError("protected residuals require assertions")
    rls = import_module("managed-rls-check")
    with rls.cluster() as reload_gate:
        fixture = import_module("managed-projection-check")
        login = import_module("scoped-read-check").login
        hidden_error(fixture, login, reload_gate)
        ids = [1, 2, 3, 10]
        columns = [("id", "long", pa.int64(), ids)]
        descriptor = ["id bigint"]
        rows = [[str(i)] for i in ids]
        for name, ice, arrow, pg, a, b in FIELDS:
            values = [a, b, None, a]
            columns.append((name, ice, arrow, values))
            descriptor.append(f"{name} {pg}")
            for row, value in zip(rows, values):
                row.append("NULL" if value is None else literal(value, pg))
        # Distinguish a missing published row from a duplicate overlay row.
        columns.append(("staged", "boolean", pa.bool_(), [False] * len(ids)))
        descriptor.append("staged boolean")
        values_sql = ", ".join("(" + ",".join(row) + ",{source})" for row in rows)
        schema = ", ".join(descriptor)
        with fixture.enrolled_database(columns=columns, descriptor=schema) as (db, role, _):
            fixture.sql(db, f"""
                ALTER ROLE {role} LOGIN;
                ALTER TABLE managed SET (managed_rls=on);
                CREATE TABLE reference_rows({schema});
                INSERT INTO reference_rows VALUES {values_sql.format(source="false")};
                GRANT SELECT ON reference_rows TO {role};
                GRANT EXECUTE ON FUNCTION lakehouse.managed_read_cut_evidence() TO {role};
            """)
            tables = ("reference_rows", "managed")
            for table in tables:
                fixture.sql(db, f"""
                    INSERT INTO {table} VALUES {values_sql.format(source="true")};
                    ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
                    ALTER TABLE {table} FORCE ROW LEVEL SECURITY;
                    CREATE POLICY visible ON {table} FOR SELECT USING (id < 10);
                """)
            with login(db, role) as reader:
                reader("SET max_parallel_workers_per_gather=0")
                reader("SET plan_cache_mode=force_generic_plan")
                for table in tables:
                    reader(f"PREPARE cached_{table} AS SELECT id, staged FROM {table}")

                def compare(statement, expected):
                    wanted = sorted(f"{i}|{stage}" for i in expected for stage in ("t", "f"))
                    for table in tables:
                        actual = reader(statement.format(table=table))
                        assert sorted(actual) == wanted, (mode, table, statement, actual)

                def policy(expression):
                    for table in tables:
                        fixture.sql(db, f"ALTER POLICY visible ON {table} USING (id < 10 AND ({expression}))")

                for mode in ("off", "on"):
                    reload_gate(reader, "on", hints=mode)
                    for predicate, expected in CASES:
                        compare("SELECT id, staged FROM {table} WHERE " + predicate, expected)
                    # A cached plan must recheck the new policy, including its residual branch.
                    policy("id = 1 OR label ~* '^beta'")
                    compare("EXECUTE cached_{table}", [1, 2])
                    policy("label !~ '^Alpha' OR label IS NULL")
                    compare("EXECUTE cached_{table}", [2, 3])
                    policy("true")
                    compare("EXECUTE cached_{table}", [1, 2, 3])
                    cut = rls.current_cut(reader)
                    assert cut["pin"] == fixture.analyze.HEAD and len(cut["overlay"]) == 1
                    for table in tables:
                        reader(f"SELECT id FROM {table} WHERE label ~ '['", "2201B")
                    print("protected mixed residuals passed", mode, len(CASES), flush=True)


if __name__ == "__main__":
    check()
