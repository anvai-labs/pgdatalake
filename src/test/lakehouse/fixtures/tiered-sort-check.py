"""Repeated tiered sorts on the publisher-off Lakekeeper/SeaweedFS smoke stack.

A sorted table gets appends of 1%, each followed by one tiered sort: 10, or the
number given as an argument. PyArrow and Avro read back what each call took,
wrote and left alone. The cost limits are those of 30 appends in
specs/lakehouse/modules/08-tiered-sort.md.
"""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import runpy
import sys

import pyarrow.fs as fs
import pyarrow.parquet as pq

sort = runpy.run_path(str(Path(__file__).with_name("sort-rewrite-check.py")))
sql, refuse, remote, head, version, rank = (sort[k] for k in ("sql", "refuse", "remote", "head", "version", "rank"))
manifest_files, gateway, through, objects = (sort[k] for k in ("manifest_files", "gateway", "through", "objects"))
KEYS, BASE, STEPS = 100000, 100000, int(sys.argv[1]) if sys.argv[1:] else 10
COLUMNS = "(scope bigint, seq integer, note text)"
# Rows of about 1,100 bytes, in files of about 32 MB, the smallest target.
SETTINGS = "SET lakehouse.parquet_compression = 'uncompressed'; SET lakehouse.parquet_row_group_rows = 5000; "
NOTE = "repeat(md5(g::text), 34)"
# New rows for step s, as an expression over g. NULL keys come first in the order.
PATTERNS = {
    "all": "CASE WHEN g % 400 = 0 THEN NULL ELSE g::bigint * 7919 % {keys} END",
    "same": "{keys} / 2 + g % ({keys} / 20)",
    "rising": "{keys} + {step} * 1000 + g % 1000",
}


def call(name, pin, strategy="sort_tiered", options="min_input_files => 1, dry_run => false"):
    return SETTINGS + (f"SELECT row_to_json(r) FROM lakehouse.rewrite_data_files('{name}', {pin}, "
                       f"strategy => '{strategy}', target_size => '32MB', {options}) AS r;")


def run(db, *args, **options):
    return json.loads(sql(db, call(*args, **options)))


def current(s3, path):
    md = head(path)
    return md["current-snapshot-id"], manifest_files(s3, md, md["current-snapshot-id"])


def claims(files):
    return {path: (f["record_count"], f["file_size_in_bytes"], f["sort_order_id"]) for path, f in files.items()}


def keys_of(s3, path):
    """The first and last rank of the first key, and the check that the file is in order."""
    data = pq.read_table(path.removeprefix("s3://"), filesystem=s3, columns=["scope", "seq"]).to_pydict()
    ranks = [rank(row) for row in zip(data["scope"], data["seq"])]
    return (ranks[0][:2], ranks[-1][:2]), ranks == sorted(ranks)


def depth(ranges):
    """The most files that hold one key between their ends. One sort may split a key over two files."""
    ends = sorted([(low, 1) for low, high in ranges if low < high] + [(high, 0) for low, high in ranges if low < high])
    most = now = 0
    for _, opens in ends:
        now += 1 if opens else -1
        most = max(most, now)
    return most


def totals(db, name):
    return sql(db, f"SELECT count(*), sum(scope), sum(seq), sum(hashtextextended(note, seq)::numeric) FROM {name}")


def fill(db, name, pattern, step, first, count):
    rows = (f"SELECT {PATTERNS[pattern].format(keys=KEYS, step=step)}, g, {NOTE} "
            f"FROM generate_series({first}, {first + count - 1}) AS g")
    sql(db, SETTINGS + f"INSERT INTO {name} {rows}; INSERT INTO {name}_truth {rows}")


def foreign(db, name):
    sql(db, f"""CREATE TABLE {name}_truth{COLUMNS};
        CREATE FOREIGN TABLE {name}{COLUMNS} SERVER fixture OPTIONS (table '{db}.{name}', writable 'true')""")


def sorted_base(db, name, path):
    fill(db, name, "all", 0, 1, BASE)
    done = run(db, name, head(path)["current-snapshot-id"], strategy="sort")
    assert done["status"] == "replaced" and done["files_out"] >= 3, done


def check_appends(db, tables, s3, pattern):
    name = f"tier_{pattern}"
    with remote(tables, name) as path:
        foreign(db, name)
        sorted_base(db, name, path)
        _, files = current(s3, path)
        ranges = {p: keys_of(s3, p)[0] for p in files}
        size = sum(f["file_size_in_bytes"] for f in files.values())
        appended = written = most = 0
        for step in range(STEPS):
            fill(db, name, pattern, step, BASE + 1 + step * BASE // 100, BASE // 100)
            pin, before = current(s3, path)
            new = before.keys() - files.keys()
            appended += sum(before[p]["file_size_in_bytes"] for p in new)
            done = run(db, name, pin)
            child, files = current(s3, path)
            assert done["status"] == "replaced" and done["new_snapshot"] == child, done
            taken, made = before.keys() - files.keys(), files.keys() - before.keys()
            assert new <= taken and (len(taken), len(made)) == (done["files_in"], done["files_out"]), done
            written += done["bytes_out"]
            # What was not taken is the same file with the same claim.
            kept = claims(files)
            assert all(kept[p] == c for p, c in claims(before).items() if p not in taken)
            assert all(f["sort_order_id"] == 1 for f in files.values())
            for p in made:
                ranges[p], ordered = keys_of(s3, p)
                assert ordered, p
            most = max(most, depth([ranges[p] for p in files]))
        assert totals(db, name) == totals(db, f"{name}_truth")
        print(f"{pattern}: base {size / 1e6:.1f} MB, appended {appended / 1e6:.1f} MB, written {written / 1e6:.1f} MB "
              f"({written / appended:.1f} times), at most {most} files for a key, {len(files)} files", flush=True)
        assert written <= 10 * appended and most <= 5, (written / appended, most)
        # Without new rows the calls end, and one full sort brings back one file for a key.
        for _ in range(5):
            stored, installed = objects(s3, head(path)["location"]), version(path)
            done = run(db, name, head(path)["current-snapshot-id"])
            if done["status"] == "noop":
                break
        assert done["status"] == "noop" and done["files_in"] == 0, done
        assert objects(s3, head(path)["location"]) == stored and version(path) == installed
        if pattern == "all":
            assert run(db, name, head(path)["current-snapshot-id"], strategy="sort")["status"] == "replaced"
            assert depth([keys_of(s3, p)[0] for p in current(s3, path)[1]]) == 1
            assert totals(db, name) == totals(db, f"{name}_truth")


def check_recovery(db, tables, s3):
    """A lost reply with most of the table left alone, a stale call, and the limits of a dry run."""
    with remote(tables, "tier_lost") as path:
        foreign(db, "tier_lost")
        sorted_base(db, "tier_lost", path)
        fill(db, "tier_lost", "all", 0, BASE + 1, 500)
        pin, before = current(s3, path)
        execute = call("tier_lost", pin)
        plan = run(db, "tier_lost", pin, options="min_input_files => 1")
        exact = run(db, "tier_lost", pin, options="min_input_files => 1, exact => true")
        full = run(db, "tier_lost", pin, strategy="sort", options="min_input_files => 1")
        assert (plan["status"], plan["files_in"], exact["status"]) == ("planned", 1, "exact"), (plan, exact)
        assert plan["operation_id"] == exact["operation_id"] != full["operation_id"]
        assert full["files_in"] == len(before)
        # One new file is below the default of three.
        assert run(db, "tier_lost", pin, options="dry_run => false")["status"] == "noop"

        def lose(forward):
            status, _ = forward()
            assert status == 200, status
            return 504, b""
        with gateway(lose) as (port, posts):
            through(db, port, lambda: refuse(db, execute, "40003"))
            assert len(posts) == 1
        child, after = current(s3, path)
        assert child != pin and len(before.keys() & after.keys()) == len(before) - 1
        installed = version(path)
        replay = json.loads(sql(db, execute))
        assert (replay["status"], replay["new_snapshot"], replay["files_in"]) == ("replayed", child, 1), replay
        assert version(path) == installed and totals(db, "tier_lost") == totals(db, "tier_lost_truth")
        # The same call as a full sort is another operation, and so is a later one.
        refuse(db, call("tier_lost", pin, strategy="sort"), "40001")
        fill(db, "tier_lost", "all", 0, BASE + 501, 500)
        refuse(db, execute, "40001")
        assert totals(db, "tier_lost") == totals(db, "tier_lost_truth")


def check_managed(db, tables, s3):
    """The local cut follows, and a table with row security stays closed."""
    with remote(tables, "tier_managed") as path:
        sql(db, f"""CREATE TABLE tier_managed{COLUMNS} USING lakehouse WITH (write_mode=staged);
            CREATE TABLE tier_managed_truth{COLUMNS};
            SELECT lakehouse.attach_table('tier_managed', '{db}.tier_managed', 'fixture')""")
        for step, (first, count) in enumerate([(1, BASE), (BASE + 1, 600), (BASE + 601, 600)]):
            fill(db, "tier_managed", "all", 0, first, count)
            assert sql(db, "SELECT lakehouse.publish_staged('tier_managed')") == "1"
            pin, before = current(s3, path)
            if step == 1:
                sql(db, "ALTER TABLE tier_managed ENABLE ROW LEVEL SECURITY")
                refuse(db, call("tier_managed", pin), "42501")
                sql(db, "ALTER TABLE tier_managed DISABLE ROW LEVEL SECURITY")
            done = run(db, "tier_managed", pin)
            child, after = current(s3, path)
            cut = sql(db, "SELECT base_snapshot_id FROM lakehouse.managed_tables WHERE relid='tier_managed'::regclass")
            assert done["status"] == "replaced" and cut == str(child), done
            assert step == 0 or before.keys() & after.keys(), done
            assert totals(db, "tier_managed") == totals(db, "tier_managed_truth")


def main():
    s3 = fs.S3FileSystem(endpoint_override="http://127.0.0.1:9000", scheme="http", region="us-east-1",
                         access_key="lakehouse-test", secret_key="lakehouse-test-password")
    with sort["scratch"]() as (db, tables):
        sql(db, """
            CREATE EXTENSION lakehouse;
            CREATE SERVER fixture FOREIGN DATA WRAPPER lakehouse_fdw OPTIONS
              (endpoint 'http://127.0.0.1:8181/catalog', warehouse 'smoke', s3_endpoint 'http://127.0.0.1:9000');
            CREATE USER MAPPING FOR CURRENT_USER SERVER fixture OPTIONS
              (s3_access_key 'lakehouse-test', s3_secret_key 'lakehouse-test-password');
        """)
        # It moves the server's catalog, so it runs before the others.
        check_recovery(db, tables, s3)
        if not sql(db, "SELECT extversion FROM pg_extension WHERE extname='lakehouse'").endswith("-fdw"):
            check_managed(db, tables, s3)
        with ThreadPoolExecutor(3) as pool:
            for result in [pool.submit(check_appends, db, tables, s3, p) for p in PATTERNS]:
                result.result()
        print("recovery, untouched files and cost limits hold", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("this smoke requires assertions")
    main()
