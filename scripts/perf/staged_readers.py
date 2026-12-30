"""Compare two local lakehouse installations on one shared staged table per build."""
import argparse
import ctypes
import hashlib
import json
import mmap
import os
import re
import statistics
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier

import aws_cost
from pinned_receipt import BLOCK_CACHE, LEGACY_CACHE_SETTINGS, LEGACY_KB_NAMES, result_digest
from tpcds_sweep import MEMORY_SETTINGS, ORIGIN_KEYS, ORIGIN_SQL

SQL = {
    "ids": "SELECT sum(id) FROM stg WHERE id > 0",
    "band": "SELECT count(*),sum(id) FROM stg WHERE id BETWEEN 17001 AND 51000",
    "names": "SELECT left(name,1),count(*),sum(octet_length(name)) FROM stg GROUP BY 1",
    "wide": ("SELECT count(*),sum(id),sum(octet_length(name)),sum(octet_length(descr)),"
             "sum(hashtextextended(row(id,name,descr)::text,0)) FROM stg"),
}
# Two analysts, a name-only report and a key-only report on one relation.
STREAMS = (
    ("wide", "ids", "names", "band") * 4,
    ("names", "wide", "band", "ids") * 4,
    ("ids", "names", "band", "names") * 4,
    ("band", "ids") * 8,
)
GRANTS = ("SELECT", "SELECT", "SELECT (id,name)", "SELECT (id)")
ARMS = ("before", "after")
SETTINGS = ("server_version", *MEMORY_SETTINGS, "jit",
            "max_parallel_workers_per_gather", "lakehouse.instance_cache",
            "lakehouse.parquet_validation_ttl_sec",
            "lakehouse.reuse_metadata", "lakehouse.write_mode")
now = time.monotonic_ns


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def schedule():
    for pair in range(1, 4):
        for phase in ("start", "steady"):
            for arm in ARMS if pair % 2 else ARMS[::-1]:
                yield pair, phase, arm


def check_clients(clients, refs):
    require(len(clients) == len(STREAMS), "missing client")
    for client, stream in zip(clients, STREAMS):
        require(not client.get("error"), "client failed")
        require(0 <= client["start_ns"] < client["end_ns"], "invalid clock")
        require(client["results"] == [refs[key] for key in stream], "result mismatch")
    require(max(c["start_ns"] for c in clients) < min(c["end_ns"] for c in clients),
            "clients did not overlap")
    return max(c["end_ns"] for c in clients) - min(c["start_ns"] for c in clients)


def summary(run):
    """Recompute throughput from raw intervals only for complete, matched pairs."""
    blocks = run.get("blocks", [])
    require(run["completed"] and len(blocks) == len(list(schedule())), "incomplete run")
    require(run["sql"] == SQL and run["streams"] == [list(s) for s in STREAMS],
            "workload changed")
    require(run["facts"]["refs"] == run["refs"] and set(run["refs"]) == set(SQL)
            and run["facts"]["segments"][:2] == [51, 102000], "inconsistent control")
    builds = run["builds"]
    require(builds["before"]["server"] == builds["after"]["server"]
            and builds["before"]["library"] != builds["after"]["library"], "wrong build")
    rates = {phase: {arm: [] for arm in ARMS} for phase in ("start", "steady")}
    end = 0
    for block, expected in zip(blocks, schedule()):
        require(not block.get("failures"), "failed queries")
        pair, phase, arm = expected
        require((block["pair"], block["phase"], block["arm"]) == expected, "wrong pair")
        require(block["offset_ns"] >= end, "overlapping measurements")
        end = block["offset_ns"] + block["elapsed_ns"]
        require(block["origin"] == dict.fromkeys(ORIGIN_KEYS, 0)
                and block["get"] == block["head"] == 0 and block["list"] is None
                and block["basis"] == "logical", "unexpected origin traffic")
        require(all(p == 0 if phase == "start" else p > 0
                    for p in block["resident_pages"]) and len(block["resident_pages"]) == 2,
                "wrong starting residency")
        elapsed = check_clients(block["clients"], run["refs"])
        require(elapsed == block["elapsed_ns"] and
                block["offset_ns"] == min(c["start_ns"] for c in block["clients"]),
                "inconsistent block clock")
        rates[phase][arm].append(sum(map(len, STREAMS)) * 1e9 / elapsed)
    require(end <= run["elapsed_ns"], "block outside launch")
    return {phase: {arm: dict(median=statistics.median(v), low=min(v), high=max(v))
                    for arm, v in arms.items()} for phase, arms in rates.items()}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


@contextmanager
def local_environment():
    # libpq can use PGHOSTADDR or service defaults even with an explicit
    # socket path. Enter once in the standalone driver before starting threads.
    saved = {key: value for key, value in os.environ.items() if key.startswith("PG")}
    try:
        for key in saved:
            del os.environ[key]
        yield
    finally:
        os.environ.update(saved)


@contextmanager
def cluster(prefix, root, *, tracked=False):
    """Only the new private directory can be the target of setup or eviction."""
    import psycopg2
    root.mkdir(mode=0o700)
    data = root / "data"
    lib = Path(subprocess.check_output([prefix / "bin/pg_config", "--pkglibdir"],
                                       text=True).strip())
    env = dict(os.environ, TMPDIR=str(root), LD_LIBRARY_PATH=str(lib))

    def command(program, *args):
        subprocess.run([prefix / "bin" / program, "-D", data, *args], env=env,
                       stdout=subprocess.DEVNULL, check=True)

    command("initdb", "-A", "trust", "--no-locale", "--encoding=UTF8", "-U", "postgres")
    with (data / "postgresql.conf").open("a") as conf:
        conf.write("\nlisten_addresses = ''\nport = 5432\n"
                   "shared_preload_libraries = 'lakehouse'\n"
                   "lakehouse.publisher_enabled = off\nlog_temp_files = 0\n"
                   f"unix_socket_directories = '{root}'\n")
        if tracked:
            conf.write("lakehouse.memory_budget = on\nlakehouse.memory_total_kb = '16MB'\n")
    log = root / "server.log"
    command("pg_ctl", "-w", "-l", log, "start")
    try:
        with ExitStack() as stack:
            def connect(role):
                conn = stack.enter_context(closing(psycopg2.connect(
                    host=str(root), port=5432, user=role, dbname="postgres")))
                conn.autocommit = True
                require(conn.info.host == str(root) and conn.info.user == role,
                        "unexpected session endpoint")
                return conn.cursor()

            admin = connect("postgres")
            admin.execute("SHOW data_directory")
            require(Path(admin.fetchone()[0]).resolve() == data.resolve(), "unexpected cluster")
            library = lib / "lakehouse.so"
            pid = admin.connection.get_backend_pid()
            require(str(library) in Path(f"/proc/{pid}/maps").read_text(), "library mismatch")
            yield admin, connect, data, dict(server=digest(prefix / "bin/postgres"),
                                            library=digest(library))
    finally:
        command("pg_ctl", "-w", "-m", "fast", "stop")


def setup(admin, connect, items):
    admin.execute("""
        CREATE EXTENSION lakehouse;
        CREATE EXTENSION pg_buffercache;
        CREATE FOREIGN DATA WRAPPER lh HANDLER lakehouse.lakehouse_fdw_handler;
        CREATE SERVER offline FOREIGN DATA WRAPPER lh OPTIONS
           (endpoint 'http://127.0.0.1:9',warehouse 'wh',s3_endpoint 'http://127.0.0.1:9');
        CREATE USER MAPPING FOR PUBLIC SERVER offline;
        CREATE TABLE stg(id bigint,name text,descr text) USING lakehouse;
        SELECT lakehouse.attach_table('stg'::regclass,'analytics.staged_offline','offline');
        SET lakehouse.write_mode='staged';
        CREATE TEMP TABLE src(id bigint PRIMARY KEY,name text,descr text)
    """)
    items.seek(0)
    admin.copy_expert("COPY src FROM STDIN (FORMAT binary)", items)
    admin.execute("SELECT count(*), min(id), max(id) FROM src")
    require(admin.fetchone() == (102000, 1, 102000), "expected SF10 item keys")
    for low in range(0, 102000, 2000):
        admin.execute("INSERT INTO stg SELECT * FROM src WHERE id>%s AND id<=%s ORDER BY id",
                      (low, low + 2000))
    admin.execute("SELECT count(*), sum(row_count)::bigint, sum(octet_length(payload)) "
                  "FROM lakehouse.lakehouse_delta_segments WHERE relid='stg'::regclass "
                  "AND NOT published")
    segments = list(admin.fetchone())
    require(segments[:2] == [51, 102000], "unexpected staging layout")
    refs = {}
    for key, sql in SQL.items():
        admin.execute(sql.replace("FROM stg", "FROM src"))
        refs[key] = list(result_digest(admin.fetchall()))

    admin.execute("VACUUM (FREEZE, ANALYZE) lakehouse.lakehouse_delta_segments")
    admin.execute("CHECKPOINT")
    clients, plans = [], []
    for i, (grant, stream) in enumerate(zip(GRANTS, STREAMS)):
        role = f"reader{i}"
        admin.execute(f"CREATE ROLE {role} LOGIN; GRANT USAGE ON FOREIGN SERVER offline TO "
                      f"{role}; GRANT {grant} ON stg TO {role}")
        cur = connect(role)
        cur.execute("SET lakehouse.write_mode='staged'; SET default_transaction_read_only=on")
        clients.append(cur)
        plans.append({})
        for key in sorted(set(stream)):
            cur.execute("EXPLAIN (COSTS OFF) " + SQL[key])
            plans[-1][key] = [line for line, in cur.fetchall()]

    # Exercise both a column denial and revocation in the same live session.
    for cur in clients[2:]:
        denied(cur, SQL["wide"])
    cur = clients[-1]
    cur.execute(SQL["ids"])
    require(list(result_digest(cur.fetchall())) == refs["ids"], "pre-revoke mismatch")
    admin.execute("REVOKE SELECT(id) ON stg FROM reader3")
    denied(cur, SQL["ids"])
    admin.execute("GRANT SELECT(id) ON stg TO reader3")
    cur.execute(SQL["ids"])
    require(list(result_digest(cur.fetchall())) == refs["ids"], "regrant mismatch")
    return clients, dict(segments=segments, refs=refs, settings=client_settings(clients), plans=plans)


def client_settings(clients):
    """Check each measured login before comparing the two installations."""
    require(len(clients) == len(STREAMS), "missing client")
    common = {}
    for i, cur in enumerate(clients):
        cur.execute("SELECT name,setting,unit FROM pg_catalog.pg_settings WHERE name=ANY(%s)",
                    ([*SETTINGS, *LEGACY_CACHE_SETTINGS, *LEGACY_KB_NAMES.values(),
                      "lakehouse.data_validation_max_age"],))
        settings = {}
        for name, value, unit in cur.fetchall():
            if name in LEGACY_KB_NAMES or name in LEGACY_KB_NAMES.values():
                require(unit == "kB", f"client {i}: unexpected unit for {name}")
            settings[name] = value
        for current, old in LEGACY_KB_NAMES.items():
            if old in settings:
                require(current not in settings, f"client {i}: ambiguous {current}")
                settings[current] = settings[old]
        # Compare effective capacities with pre-consolidation servers. Both
        # old controls are required, and both sizes use raw pg_settings kB.
        if BLOCK_CACHE not in settings:
            enabled, cap = (settings.get(k) for k in LEGACY_CACHE_SETTINGS)
            if enabled in ("on", "off") and cap is not None:
                settings[BLOCK_CACHE] = cap if enabled == "on" else "0"
        # Historical servers reported the same seconds under the old name.
        if "lakehouse.parquet_validation_ttl_sec" not in settings and "lakehouse.data_validation_max_age" in settings:
            settings["lakehouse.parquet_validation_ttl_sec"] = settings["lakehouse.data_validation_max_age"]
        for name in SETTINGS:
            require(settings.get(name) is not None, f"client {i}: missing {name}")
            require(common.setdefault(name, settings[name]) == settings[name],
                    f"client {i}: inconsistent {name}")
    return common


def denied(cur, sql):
    import psycopg2
    try:
        cur.execute(sql)
    except psycopg2.errors.InsufficientPrivilege:
        return
    raise ValueError("unexpected access")


def linux_pages(path, evict):
    with path.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        if size == 0:
            return 0
        if evict:
            os.fsync(f.fileno())
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as mapping:
            address = ctypes.addressof(ctypes.c_char.from_buffer(mapping))
            vec = (ctypes.c_ubyte * ((size + mmap.PAGESIZE - 1) // mmap.PAGESIZE))()
            libc = ctypes.CDLL(None, use_errno=True)
            if libc.mincore(ctypes.c_void_p(address), ctypes.c_size_t(size), vec):
                raise OSError(ctypes.get_errno(), "mincore")
            return sum(v & 1 for v in vec)


def residency(admin, data, evict):
    # The ledger, TOAST and their indexes. Scope all work to this disposable DB.
    admin.execute("""
        WITH heaps AS (
            SELECT 'lakehouse.lakehouse_delta_segments'::regclass::oid AS oid
            UNION SELECT reltoastrelid FROM pg_class
                WHERE oid='lakehouse.lakehouse_delta_segments'::regclass
        ), rels AS (
            SELECT oid FROM heaps UNION SELECT indexrelid FROM pg_index
                WHERE indrelid IN (SELECT oid FROM heaps)
        )
        SELECT oid, pg_relation_filenode(oid), pg_relation_filepath(oid),
               pg_relation_size(oid) FROM rels WHERE oid <> 0
    """)
    relations = admin.fetchall()
    require(len(relations) >= 4, "missing staged relations")
    paths = []
    for oid, _, relpath, size in relations:
        path = data / relpath
        require(path.resolve().is_relative_to(data / "base") and path.stat().st_size == size,
                "unexpected or segmented relation")
        paths.extend([path, *path.parent.glob(path.name + "_*")])
        if evict:
            admin.execute("SELECT buffers_skipped FROM pg_buffercache_evict_relation(%s::regclass)",
                          (oid,))
            require(admin.fetchone()[0] == 0, "pinned buffer")
    admin.execute("SELECT count(*) FROM pg_buffercache WHERE reldatabase = "
                  "(SELECT oid FROM pg_database WHERE datname=current_database()) "
                  "AND relfilenode=ANY(%s::oid[])", ([r[1] for r in relations],))
    pages = [admin.fetchone()[0], sum(linux_pages(p, evict) for p in paths)]
    require(pages == [0, 0] if evict else min(pages) > 0, "unexpected residency")
    return pages


def workload(pool, clients, origin):
    # A single launch barrier. No coordination, cache work or digesting between SQLs.
    gate = Barrier(len(clients), timeout=30)

    def stream(cur, queries):
        rows = []
        gate.wait()
        start = now() - origin
        try:
            for key in queries:
                cur.execute(SQL[key])
                rows.append(cur.fetchall())
        except Exception as exc:
            # Do not put raw SQL errors or connection details in a public receipt.
            return start, now() - origin, rows, type(exc).__name__
        return start, now() - origin, rows, None

    pending = [pool.submit(stream, cur, seq) for cur, seq in zip(clients, STREAMS)]
    responses = [job.result() for job in pending]
    return [dict(start_ns=start, end_ns=end, error=error,
                 results=[list(result_digest(rows)) for rows in answers])
            for start, end, answers, error in responses]


def record(run, block):
    """Preserve measured work even if a query or a later counter read failed."""
    clients = block["clients"]
    start = min(c["start_ns"] for c in clients)
    failures = []
    block.update(offset_ns=start, elapsed_ns=max(c["end_ns"] for c in clients) - start,
                 failures=failures, basis="logical", head=None, get=None, list=None)
    run["blocks"].append(block)
    for i, (reply, queries) in enumerate(zip(clients, STREAMS)):
        answers = reply["results"]
        for j, key in enumerate(queries):
            if j == len(answers):
                failures.append(dict(client=i, statement=j, query=key, status="error"))
                break
            if answers[j] != run["refs"][key]:
                failures.append(dict(client=i, statement=j, query=key, status="mismatch"))
    check_clients(clients, run["refs"])


def resources(clients, data):
    ticks = 0
    for client in clients:
        pid = client.connection.get_backend_pid()
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        ticks += int(fields[11]) + int(fields[12])
    log = (data.parent / "server.log").read_text()
    temp = sum(map(int, re.findall(r"temporary file: .*?, size (\d+)", log)))
    return ticks, temp


def run_pair(args, run, start):
    with local_environment(), ExitStack() as stack:
        d = stack.enter_context(tempfile.TemporaryDirectory(prefix="readers-", dir="/tmp"))
        servers = {}
        items = stack.enter_context(args.items.open("rb"))
        for arm in ARMS:
            prefix = getattr(args, arm).resolve()
            admin, connect, data, build = stack.enter_context(cluster(prefix, Path(d) / arm))
            clients, facts = setup(admin, connect, items)
            require(run.setdefault("facts", facts) == facts, "inputs, answers, plans or settings differ")
            run["builds"][arm] = build
            servers[arm] = admin, clients, data
        before, after = run["builds"].values()
        require(before["server"] == after["server"], "server mismatch")
        require(before["library"] != after["library"], "same library")
        refs = run["refs"] = run["facts"]["refs"]
        if args.check_only:
            for admin, clients, data in servers.values():
                residency(admin, data, True)
                for cur, stream in zip(clients, STREAMS):
                    for key in sorted(set(stream)):
                        cur.execute(SQL[key])
                        require(list(result_digest(cur.fetchall())) == refs[key], "smoke mismatch")
                residency(admin, data, False)
            return
        with ThreadPoolExecutor(max_workers=4) as pool:
            for pair, phase, arm in schedule():
                if phase == "start" and arm == (ARMS[0] if pair % 2 else ARMS[1]):
                    if args.output.with_suffix(".pause").exists():
                        raise RuntimeError("paused between pairs")
                admin, clients, data = servers[arm]
                pages = residency(admin, data, phase == "start")
                admin.execute("SELECT lakehouse.server_origin_stats_reset()")
                ticks, temp = resources(clients, data)
                block = dict(pair=pair, phase=phase, arm=arm, resident_pages=pages,
                             clients=workload(pool, clients, start))
                try:
                    record(run, block)
                finally:
                    admin.execute(ORIGIN_SQL.format("server_"))
                    counters = dict(zip(ORIGIN_KEYS, admin.fetchone()))
                    block.update(origin=counters, head=counters["head_gets"],
                                 get=sum(counters[k] for k in
                                         ("whole_gets", "range_gets", "stream_gets")))
                after_ticks, after_temp = resources(clients, data)
                block.update(leader_ticks=after_ticks - ticks, logged_temp_bytes=after_temp - temp)
                require(not any(counters.values()), "unexpected origin traffic")
                print(pair, phase, arm, "verified", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True, help="installed PostgreSQL prefix")
    parser.add_argument("--after", type=Path, required=True, help="installed PostgreSQL prefix")
    parser.add_argument("--items", type=Path, required=True, help="SF10 item binary COPY file")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check-only", action="store_true", help="untimed fixture checks")
    mode.add_argument("--output", type=Path, help="new receipt file")
    args = parser.parse_args()
    run = dict(completed=False, clock_ticks=os.sysconf("SC_CLK_TCK"), sql=SQL, streams=[list(s) for s in STREAMS], builds={},
               items_sha256=digest(args.items), harness_sha256=digest(Path(__file__)),
               blocks=[], start=utc())
    if args.check_only:
        run_pair(args, run, None)
        print("Fixture, roles, cache states and heap comparisons passed")
        return
    with args.output.open("x") as out:
        start = now()
        try:
            run_pair(args, run, start)
            run["completed"] = True
        except BaseException as exc:
            run["failure"] = type(exc).__name__
            raise
        finally:
            run.update(end=utc(), elapsed_ns=now() - start)
            run["cost"] = aws_cost.estimate(run["elapsed_ns"], run["blocks"])
            del run["blocks"]
            json.dump(run, out, separators=(",", ":"))
            out.write("\n")
    print(json.dumps(verify(run), indent=2))


def verify(run):
    blocks = run["cost"]["blocks"]
    stats = summary(dict(run, blocks=blocks))
    require(run["cost"] == aws_cost.estimate(run["elapsed_ns"], blocks,
                                              profile=run["cost"]["profile"]),
            "cost mismatch")
    return stats


if __name__ == "__main__":
    main()
