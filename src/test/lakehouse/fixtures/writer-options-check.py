"""Offline writer layout validation and schema restore on either PostgreSQL package."""
from contextlib import contextmanager
import os
import subprocess
import uuid


def sql(db, statement, error=None):
    result = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-v", "ON_ERROR_STOP=1",
                             "-v", "VERBOSITY=verbose", "-d", db],
                            input=statement, text=True, capture_output=True, timeout=30)
    if error:
        assert result.returncode and error in result.stderr, (statement, result.stderr)
    else:
        assert result.returncode == 0, result.stderr
    return result.stdout.strip()


@contextmanager
def database():
    name = "layout_" + uuid.uuid4().hex
    sql("postgres", f"CREATE DATABASE {name}")
    try:
        yield name
    finally:
        sql("postgres", f"DROP DATABASE {name}")


def check():
    with database() as db, database() as restored:
        version = sql(db, "CREATE EXTENSION lakehouse; "
                          "SELECT extversion FROM pg_extension WHERE extname='lakehouse'")
        managed = not version.endswith("-fdw")
        # Loading the library in this backend must register real GUCs on stock too.
        defaults = sql(db, """
            SELECT lakehouse.version();
            SHOW lakehouse.target_file_size;
            SHOW lakehouse.parquet_row_group_size;
            SHOW lakehouse.parquet_row_group_rows;
            SHOW lakehouse.parquet_compression;
            SET lakehouse.target_file_size = '4GB';
            SHOW lakehouse.target_file_size;
        """).splitlines()[1:]
        assert defaults == ["128MB", "32MB", "262144", "zstd", "4GB"], defaults
        sql(db, """
            CREATE SERVER files FOREIGN DATA WRAPPER lakehouse_fdw;
            CREATE FOREIGN TABLE direct(n bigint) SERVER files OPTIONS
              (table 'ns.direct', target_file_size '4294967296', parquet_row_group_size '1kB',
               parquet_row_group_rows '1', parquet_compression 'snappy');
        """)
        sql(db, "ALTER SERVER files OPTIONS (ADD parquet_compression 'zstd')", "HV00D")
        sql(db, "CREATE USER MAPPING FOR PUBLIC SERVER files OPTIONS (target_file_size '128MB')", "HV00D")
        for key, value in [("target_file_size", "-32MB"), ("target_file_size", "4294967297"),
                           ("parquet_row_group_size", "129MB"), ("parquet_row_group_rows", "0"),
                           ("parquet_compression", "bogus")]:
            sql(db, f"ALTER FOREIGN TABLE direct OPTIONS (SET {key} '{value}')", "22023")
        for key, value in [("target_file_size", "31MB"), ("parquet_row_group_size", "129MB"),
                           ("parquet_row_group_rows", "1048577"), ("parquet_compression", "bogus")]:
            sql(db, f"SELECT lakehouse.version(); SET lakehouse.{key} = '{value}'", "22023")
        if managed:
            sql(db, """
                CREATE TABLE deferred(n bigint) USING lakehouse WITH
                  (write_mode = staged, target_file_size = '4GB', parquet_row_group_size = '128MB',
                   parquet_row_group_rows = 1048576, parquet_compression = uncompressed);
            """)
        dump = subprocess.check_output([os.getenv("PG_DUMP", "pg_dump"), "--schema-only", db],
                                       text=True, timeout=30)
        sql(restored, dump)
        for target in (db, restored):
            assert sql(target, """
                SELECT ftoptions @> ARRAY['target_file_size=4294967296', 'parquet_row_group_size=1kB',
                                          'parquet_row_group_rows=1', 'parquet_compression=snappy']
                FROM pg_foreign_table WHERE ftrelid='direct'::regclass;
            """) == "t"
            sql(target, "SET ROLE pg_read_all_data; "
                        "ALTER FOREIGN TABLE direct OPTIONS (DROP target_file_size)", "42501")
            sql(target, "INSERT INTO direct VALUES (1)", "0A000")
            sql(target, "ALTER FOREIGN TABLE direct OPTIONS (ADD writable 'true', ADD snapshot_id '12')")
            sql(target, "INSERT INTO direct VALUES (1)", "0A000")
            if managed:
                sql(target, "SET ROLE pg_read_all_data; "
                            "ALTER TABLE deferred RESET (target_file_size)", "42501")
                sql(target, "SELECT lakehouse.attach_table('deferred', 'ns.deferred', 'files')")
                assert sql(target, """
                    SELECT reloptions @> ARRAY['target_file_size=4GB', 'parquet_row_group_size=128MB',
                                               'parquet_row_group_rows=1048576',
                                               'parquet_compression=uncompressed', 'write_mode=staged']
                    FROM pg_class WHERE oid='deferred'::regclass;
                """) == "t"
        print(f"lakehouse {version} writer defaults, option scope, read-only refusal and schema restore passed")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    check()
