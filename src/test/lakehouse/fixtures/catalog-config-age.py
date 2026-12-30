"""Exercise removed catalog and join settings across real fork restarts."""
import os
from pathlib import Path
import subprocess
import tempfile

OLD = "lakehouse.catalog_config_ttl"
AGE = "lakehouse.catalog_config_max_age"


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
    for index, (old, new, expected) in enumerate((
        (None, None, 600), ("0", None, 0), ("499", None, 0),
        ("500ms", None, 1), ("1499ms", None, 1), ("1500", None, 2),
        ("15s", None, 15), ("599999", None, 600), ("10min", None, 600),
        ("600001", None, 0), ("invalid", None, 0), ("1500", 12, 12),
    )):
        text = base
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
            result = subprocess.check_output(
                ["psql", "-XqAt", "-h", root, "-p", "5432", "-U", "postgres",
                 "-d", "postgres", "-v", "ON_ERROR_STOP=1"], text=True, env=env,
                input=f"""
                SHOW lakehouse.join_count_mode;
                SET lakehouse.join_count_mode = shadow;
                SHOW lakehouse.join_count_mode;
                RESET lakehouse.join_count_mode;
                SHOW lakehouse.join_count_mode;
                SHOW lakehouse.data_validation_max_age;
                {profile}
                SHOW lakehouse.data_validation_max_age;
                RESET lakehouse.data_validation_max_age;
                SHOW lakehouse.data_validation_max_age;
                SELECT name, setting, unit FROM pg_settings WHERE name IN ('{AGE}', '{OLD}');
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
                effective, "shadow", effective, "0", "10min", "0", f"{AGE}|{expected}|s", "3",
                str(expected), str(expected),
            ], (old, new, legacy, mode, result)
            print(old, new, expected)
        finally:
            run("pg_ctl", "-w", "-m", "fast", "stop")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("catalog age checks require Python assertions")
    with tempfile.TemporaryDirectory(prefix="catalog-age-", dir="/tmp") as home:
        exercise(Path(home))
