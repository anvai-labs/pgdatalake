#!/usr/bin/env python3
"""B17 (module 05c section 7 items 3 and 5): a discard that fails is retried.

A failed switch to streamed mode returns the entry to staged mode and must
leave nothing in the writer. If its discard fails too, the rollback that
follows retries it. Rows left there would reach the next commit a second time,
or after they were rolled back.

No input is known that makes a discard fail. This fixture relinks the module
under test with one wrapped symbol, so the built and installed artifacts have
no fault hook, and runs it on a private server.
"""

import argparse
import os
import subprocess
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

direct = import_module("fdw-direct-write-check")
probe = import_module("scan-helper-admission")

SYMBOL = "pg_datalake_write_discard_from"


def link(bindir, build, module):
    includes = subprocess.check_output([bindir / "pg_config", "--includedir-server"], text=True).strip()
    objects = sorted((build / "lakehouse.so.p").glob("*.o"))
    assert any(path.name == "fdw_modify.c.o" for path in objects), objects
    subprocess.run(["cc", "-std=gnu17", "-O2", "-shared", "-fPIC", "-fvisibility=hidden",
                    "-Werror=implicit-function-declaration", f"-Wl,--wrap={SYMBOL}", "-I", includes,
                    Path(__file__).with_name("fdw-discard-retry.c"), *objects,
                    build / "libpgdatalake_core.a", "-lpthread", "-ldl", "-lm", "-o", module], check=True)


def b17_discard_retry(c, module):
    c.sql(f"""
        CREATE FUNCTION fail_discards(int) RETURNS int AS '{module}' LANGUAGE C STRICT;
        CREATE FOREIGN TABLE ev_wide (score bigint, label text, f float8) SERVER fdwcat
            OPTIONS (table '{c.ns}.events_wide', writable 'true');
    """)

    def run(first, faults, before, nan_at, after):
        """Fail one switch inside savepoint s. Return the rows it committed."""
        c.resets()
        state, unused = c.sql(f"""
            SET lakehouse.direct_stage_max_size = '16kB';
            BEGIN;
            INSERT INTO ev_wide VALUES ({first}, 'outer', 1.5);
            {before}
            SAVEPOINT s;
            DO 'BEGIN PERFORM fail_discards({faults}); END';
            \\set ON_ERROR_STOP off
            INSERT INTO ev_wide SELECT g, repeat('x', 1100),
                CASE WHEN g = {first + 10 + nan_at} THEN 'NaN'::float8 ELSE 1.5 END
                FROM generate_series({first + 10}, {first + 29}) g;
            \\set state :SQLSTATE
            \\set ON_ERROR_STOP on
            {after}
            COMMIT;
            SELECT :'state', fail_discards(0);
        """).split("|")
        # Below the threshold the INSERT succeeds and only COMMIT renders the
        # NaN, so this refusal shows that a switch started and failed.
        assert state == "0A000", (first, "the INSERT did not fail in a switch", state)
        assert unused == "0", (first, "discards that never failed", unused)
        assert len(c.snapshot_posts("events_wide")) == 1
        return c.sql(f"SELECT string_agg(score::text, ',' ORDER BY score) FROM ev_wide "
                     f"WHERE score BETWEEN {first} AND {first + 99}")

    # The control, then one failure. The savepoint's third row stops the
    # switch, so the writer holds rows of both owners.
    assert run(100, 0, "", 2, "ROLLBACK TO s;") == "100"
    assert run(200, 1, "", 2, "ROLLBACK TO s;") == "200"
    # Its first row stops the switch, so the writer's buffer belongs to the
    # surviving parent. A retry limited to the savepoint would keep it.
    assert run(300, 1, "", 0, "ROLLBACK TO s;") == "300"
    # The retry fails as well. An enclosing rollback tries again.
    child = "SAVEPOINT a; INSERT INTO ev_wide VALUES (401, 'child', 1.5);"
    assert run(400, 2, child, 2, "ROLLBACK TO a;") == "400"
    c.report(case="b17-discard-retry")


def main():
    if not __debug__:
        raise RuntimeError("the fixture requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bindir", type=Path, required=True)
    parser.add_argument("--build", type=Path, required=True)
    args = parser.parse_args()
    bindir, build = args.bindir.resolve(), args.build.resolve()
    with TemporaryDirectory() as directory:
        module = Path(directory) / "lakehouse.so"
        link(bindir, build, module)
        with probe.cluster(bindir, module) as (params, _, _):
            # The extension names $libdir/lakehouse, which the server looks up
            # on this path before the installed directory.
            os.environ.update(PGHOST=params["host"], PGPORT=str(params["port"]), PGUSER=params["user"],
                              PGOPTIONS=f"-c dynamic_library_path={directory}:$libdir")
            direct.run_database(False, "UTF8", lambda c: b17_discard_retry(c, module))


if __name__ == "__main__":
    main()
