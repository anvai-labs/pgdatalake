"""Iceberg Java reads tables before and after a sorted rewrite.

Needs the smoke stack, a server with `lakehouse` preloaded, the usual PG*
variables, a JDK from 17 on and Maven. Maven fetches the libraries that pom.xml
pins, and everything is built in a temporary folder. Not part of CI.
"""
import json
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
sort = runpy.run_path(str(HERE.parents[3] / "src/test/lakehouse/fixtures/sort-rewrite-check.py"))
sql, remote, head, insert, rows = (sort[k] for k in ("sql", "remote", "head", "insert", "rows"))
COLUMNS = "(scope bigint, seq integer, note text)"
WIDE = "SET lakehouse.parquet_compression = 'uncompressed'; "
LARGE = """INSERT INTO large SELECT n * 7919 % 1000, n, repeat(md5(n::text), 16)
           FROM generate_series({}, {}) AS n"""


def build(folder):
    for name in ("pom.xml", "SortedRead.java"):
        shutil.copy(HERE / name, folder)
    subprocess.run(["mvn", "-q", "-B", "compile", "dependency:build-classpath", "-Dmdep.outputFile=classpath"],
                   cwd=folder, check=True)
    # Lakekeeper names the store as its containers see it.
    Path(folder, "hosts").write_text("127.0.0.1 s3 localhost\n")
    path = Path(folder, "classpath").read_text().strip()
    return ["java", f"-Djdk.net.hosts.file={folder}/hosts", "-cp", f"{folder}/target/classes:{path}", "SortedRead"]


def check(java, db, name, claimed, ordered, scope=5):
    """Java counts and adds up what PostgreSQL does, and sees `claimed` files with the order ID."""
    out = subprocess.run([*java, db, name, str(scope)], check=True, capture_output=True, text=True, timeout=60).stdout
    found = dict(part.split("=") for part in out.strip().split("\n")[-1].split())
    expected = sql(db, f"""SELECT (SELECT count(*) FROM {name}), count(*), coalesce(sum(seq), 0)
                           FROM {name} WHERE scope = {scope}""")
    assert "|".join(found[k] for k in ("rows", "scope_rows", "scope_seq_sum")) == expected, (found, expected)
    assert (out.count("order_id=1 "), found["in_order"]) == (claimed, ordered), out
    print(f"{name}: {found}", flush=True)
    return int(found["files"])


def rewrite(db, name, path, strategy, settings=""):
    done = json.loads(sql(db, settings + f"""SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}',
        {head(path)["current-snapshot-id"]}, strategy => '{strategy}', min_input_files => 1,
        target_size => '32MB', dry_run => false) AS r"""))
    assert done["status"] == "replaced", done
    return done


def main():
    with tempfile.TemporaryDirectory() as folder, sort["scratch"]() as (db, tables):
        java = build(folder)
        sql(db, """
            CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        table = "CREATE FOREIGN TABLE {0}" + COLUMNS + " SERVER fixture OPTIONS (table '{1}.{0}', writable 'true'); "
        # NULL keys and the limits of both integer types.
        with remote(tables, "edge") as path:
            sql(db, table.format("edge", db) + "\n".join(insert("edge", part) for part in rows("shuffled")))
            check(java, db, "edge", 0, "false")
            rewrite(db, "edge", path, "sort")
            assert check(java, db, "edge", 1, "true") == 1
        # Several files, then a tier beside them.
        with remote(tables, "large") as path:
            sql(db, table.format("large", db) + WIDE + LARGE.format(1, 90000))
            check(java, db, "large", 0, "false")
            files = rewrite(db, "large", path, "sort", WIDE)["files_out"]
            assert check(java, db, "large", files, "true") == files >= 2
            sql(db, WIDE + LARGE.format(90001, 91000))
            check(java, db, "large", files, "false")
            assert rewrite(db, "large", path, "sort_tiered", WIDE)["files_in"] == 1
            assert check(java, db, "large", files + 1, "true") == files + 1


if __name__ == "__main__":
    main()
