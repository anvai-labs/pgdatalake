"""Exercise removed catalog and join settings across real fork restarts."""
import os
from pathlib import Path
import subprocess
import tempfile

OLD = "lakehouse.catalog_config_ttl"
AGE = "lakehouse.catalog_config_ttl_sec"


def exercise(root):
    profile = (Path(__file__).resolve().parents[4] /
               "scripts/perf/analytics_data_age.sql").read_text()
    data = root / "data"
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env["TMPDIR"] = str(root)

    def run(program, *args):
        subprocess.run([program, "-D", data, *args], env=env,
                       check=True, stdout=subprocess.DEVNULL)

    run("initdb", "-A", "trust", "-U", "postgres", "--no-locale", "-E", "UTF8")
    conf = data / "postgresql.conf"
    base = conf.read_text() + f"""
listen_addresses = ''
unix_socket_directories = '{root}'
shared_preload_libraries = 'lakehouse'
lakehouse.publisher_enabled = off
"""
    # Check catalog migration and join mode selection across the same restarts.
    join_cases = [
        (None, None, "off"), ("on", None, "off"), ("off", None, "off"),
        ("true", "off", "off"), ("off", "estimate", "estimate"),
        ("invalid", None, "off"), ("on", "shadow", "off"),
        (None, "shadow", "off"), ("on", "invalid", "off"),
    ]
    # Retired server opt-outs cannot silently adopt a longer window.
    metadata = [(None, None, 300), ("0", None, 0), ("2min", None, 120),
                ("700", None, 600), ("bad", None, 0), ("0", 30, 30)]
    # Retired switch, old capacity, new capacity, effective kB.
    caches = [
        (None, None, None, 262144), ("off", "64MB", None, 0),
        ("on", "64MB", None, 65536), (None, "4GB", None, 4194304),
        ("off", "64MB", "1kB", 1), ("on", None, "0", 0),
        ("bad", None, None, 0), (None, "31MB", None, 0),
        ("off", None, None, 0), ("on", None, None, 262144),
        (None, "bad", None, 0), (None, "5GB", None, 0),
    ]
    # Retired names, current names and their original default in kB.
    limits = [
        ("cross_execution_cache", "range_cache_memory_kb", 65536),
        ("disk_cache_max_bytes", "range_cache_disk_kb", 4194304),
        ("instance_cache_memory", "instance_cache_memory_kb", 524288),
        ("memory_total", "memory_total_kb", 0),
    ]
    # Old milliseconds, old switch, explicit seconds, expected seconds.
    for index, (old, keep, new, expected) in enumerate((
        (None, None, None, 600), ("0", None, None, 0), ("499", None, None, 0),
        ("500ms", None, None, 1), ("1499ms", None, None, 1), ("1500", None, None, 2),
        ("15s", None, None, 15), ("599999", None, None, 600), ("10min", None, None, 600),
        ("600001", None, None, 0), ("invalid", None, None, 0), ("1500", None, 12, 12),
        (None, "off", None, 0), (None, "on", None, 600), (None, "bad", None, 0),
        ("15s", "off", None, 0), ("15s", "on", None, 15), ("15s", "off", 12, 12),
        (None, "off", None, 0), (None, None, None, 60), (None, None, 10, 10),
    )):
        text = base
        switch, size, cap, kb = caches[index % len(caches)]
        for key, value in (("cache_enabled", switch), ("cache_max_bytes", size),
                           ("cache_max_bytes_kb", cap)):
            if value is not None:
                text += f"lakehouse.{key} = '{value}'\n"
        if index >= 18:
            text += "lakehouse.catalog_config_max_age = 60\n"
            text += "lakehouse.table_max_age = 42\n"
            text += "lakehouse.data_validation_max_age = 15\n"
        if index == 20:
            text += "lakehouse.catalog_table_ttl_sec = 0\n"
            text += "lakehouse.parquet_validation_ttl_sec = 0\n"
        data_age = "15s" if index in (18, 19) else "0"
        table = "42s" if index in (18, 19) else ("0" if index == 20 else "5min")
        prior, setting, age = metadata[index % len(metadata)]
        if prior is not None:
            text += f"lakehouse.validation_max_age = '{prior}'\n"
        if setting is not None:
            text += f"lakehouse.metadata_validation_ttl_sec = {setting}\n"
        if keep is not None:
            text += f"lakehouse.cache_catalog_config = '{keep}'\n"
        previous, current, fallback = [
            (None, None, None), ("1MB", None, 1024), ("bad", None, 0),
            ("1MB", "2MB", 2048), ("0", None, 0), ("-1", None, 0),
            ("3GB", "0", 0), ("2147483648kB", None, 0),
        ][index % 8]
        for retired, active, _ in limits:
            if previous is not None:
                text += f"lakehouse.{retired} = '{previous}'\n"
            if current is not None:
                text += f"lakehouse.{active} = '{current}'\n"
        legacy, mode, effective = join_cases[index % len(join_cases)]
        if legacy is not None:
            text += f"lakehouse.join_count_estimates = '{legacy}'\n"
        if mode is not None:
            text += f"lakehouse.join_count_mode = '{mode}'\n"
        if old is not None:
            text += f"{OLD} = '{old}'\n"
        if new is not None:
            text += f"{AGE} = {new}\n"
        conf.write_text(text)
        run("pg_ctl", "-w", "-l", root / "server.log", "start")
        try:
            psql = ["psql", "-XqAt", "-h", root, "-p", "5432", "-U", "postgres",
                    "-d", "postgres", "-v", "ON_ERROR_STOP=1"]
            names = ", ".join(f"'lakehouse.{name}'" for a, b, _ in limits for name in (a, b))
            result = subprocess.check_output(psql, text=True, env=env,
                input=f"""
                SELECT name, setting, unit FROM pg_settings WHERE name IN ({names}) ORDER BY name;
                SELECT name, setting, unit FROM pg_settings
                    WHERE name IN ('lakehouse.cache_max_bytes_kb',
                                   'lakehouse.cache_enabled', 'lakehouse.cache_max_bytes');
                SET lakehouse.cache_max_bytes_kb = 2;
                RESET lakehouse.cache_max_bytes_kb;
                SELECT setting FROM pg_settings WHERE name='lakehouse.cache_max_bytes_kb';
                SHOW lakehouse.join_count_mode;
                SET lakehouse.join_count_mode = shadow;
                SHOW lakehouse.join_count_mode;
                RESET lakehouse.join_count_mode;
                SHOW lakehouse.join_count_mode;
                SHOW lakehouse.parquet_validation_ttl_sec;
                {profile}
                SHOW lakehouse.parquet_validation_ttl_sec;
                RESET lakehouse.parquet_validation_ttl_sec;
                SHOW lakehouse.parquet_validation_ttl_sec;
                SHOW lakehouse.catalog_table_ttl_sec;
                SELECT setting FROM pg_settings WHERE name='lakehouse.metadata_validation_ttl_sec';
                SELECT name, setting, unit FROM pg_settings WHERE name IN
                    ('{AGE}', '{OLD}', 'lakehouse.validation_max_age',
                     'lakehouse.catalog_config_max_age', 'lakehouse.table_max_age', 'lakehouse.data_validation_max_age', 'lakehouse.cache_catalog_config');
                BEGIN;
                SET LOCAL {AGE} = 3;
                SELECT setting FROM pg_settings WHERE name = '{AGE}';
                ROLLBACK;
                SELECT setting FROM pg_settings WHERE name = '{AGE}';
                SET {AGE} = 4;
                RESET {AGE};
                SELECT setting FROM pg_settings WHERE name = '{AGE}';
                """)
            assert result.splitlines() == [
                *sorted(f"lakehouse.{active}|{default if fallback is None else fallback}|kB"
                        for _, active, default in limits),
                f"lakehouse.cache_max_bytes_kb|{kb}|kB", str(kb),
                effective, "shadow", effective, data_age, "10min", data_age, table, str(age), f"{AGE}|{expected}|s", "3",
                str(expected), str(expected),
            ], (old, keep, new, prior, setting, legacy, mode, result)
            if index == 0:
                matrix = Path(__file__).with_name("settings-check.sql")
                subprocess.run([*psql, "-f", matrix], check=True, env=env)
            print(old, keep, new, expected)
        finally:
            run("pg_ctl", "-w", "-m", "fast", "stop")

    # Without preload, a retired placeholder can come from SET LOCAL.
    # Do not give its size a session lifetime. An explicit new limit wins.
    conf.write_text(base.replace("shared_preload_libraries = 'lakehouse'", ""))
    run("pg_ctl", "-w", "-l", root / "server.log", "start")
    try:
        # Grants follow names, even when the old value can supply a default.
        result = subprocess.check_output(psql, text=True, env=env, input="""
            CREATE ROLE range_operator;
            GRANT SET, ALTER SYSTEM ON PARAMETER lakehouse.cross_execution_cache TO range_operator;
            LOAD 'lakehouse';
            SELECT parname FROM pg_catalog.pg_parameter_acl
              WHERE parname = 'lakehouse.cross_execution_cache';
            SELECT has_parameter_privilege('range_operator', 'lakehouse.range_cache_memory_kb', 'SET'),
                   has_parameter_privilege('range_operator', 'lakehouse.range_cache_memory_kb', 'ALTER SYSTEM');
            GRANT SET ON PARAMETER lakehouse.range_cache_memory_kb TO range_operator;
            SET ROLE range_operator;
            SET lakehouse.range_cache_memory_kb = 8192;
            SELECT setting, has_parameter_privilege(current_user, name, 'ALTER SYSTEM')
              FROM pg_settings WHERE name = 'lakehouse.range_cache_memory_kb';
        """)
        assert result.splitlines() == ["lakehouse.cross_execution_cache", "f|f", "8192|f"], result
        for explicit, expected in (("", "0"), ("SET lakehouse.cache_max_bytes_kb = 7;", "7")):
            result = subprocess.check_output(psql, text=True, env=env, input=f"""
                {explicit}
                BEGIN;
                SET LOCAL lakehouse.cache_max_bytes = '512MB';
                SET LOCAL lakehouse.cross_execution_cache = '512MB';
                SET LOCAL lakehouse.disk_cache_max_bytes = '256MB';
                LOAD 'lakehouse';
                SELECT setting FROM pg_settings WHERE name IN
                    ('lakehouse.range_cache_memory_kb', 'lakehouse.range_cache_disk_kb');
                SELECT setting FROM pg_settings WHERE name='lakehouse.cache_max_bytes_kb';
                ROLLBACK;
                SELECT setting FROM pg_settings WHERE name='lakehouse.cache_max_bytes_kb';
            """)
            assert result.splitlines() == ["0", "0", expected, expected], result
    finally:
        run("pg_ctl", "-w", "-m", "fast", "stop")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("catalog age checks require Python assertions")
    with tempfile.TemporaryDirectory(prefix="catalog-age-", dir="/tmp") as home:
        exercise(Path(home))
