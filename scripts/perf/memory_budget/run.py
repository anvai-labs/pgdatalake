"""Run a workload against a private preloaded cluster inside a cgroup (memory plan M0).

Starts one cluster from an installed build under a `systemd-run --user --scope`
cgroup of its own, samples the cgroup while the workload runs, takes PSS
snapshots on a slow separate pass after the workload when asked, and writes
one JSON receipt. Nothing pre-existing is ever deleted: a run directory that
already exists is refused, and the run's own directory is removed only after
its server has stopped.

    run.py --pg <tmp_install/usr/local/pgsql> --label warm --output r.json \\
           [--set lakehouse.instance_cache_memory_kb=512kB] [--pss-seconds 3] \\
           -- python3 ../instance_cache_probe.py --managed

The cluster lives under ~/scratch/lh-memory-<label>/ on port 5595
(LH_MEMORY_BUDGET_PORT overrides it on a shared machine), with its socket and
its cache directory inside that directory; the cgroup scope ends with the
postmaster. The workload's complete output is written beside the
receipt (`.stdout`, and `.stderr` when there was any). Exit: the workload's
own code, or 2 when the harness itself failed.
"""
import argparse
import json
import os
import pathlib
import shutil
import subprocess
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from cgroup import Scope  # noqa: E402
import pss  # noqa: E402

DEFAULT_PORT = 5595
ROOT = pathlib.Path.home() / "scratch"
READY_TIMEOUT_S = 60
STOP_TIMEOUT_S = 60


def port():
    """The cluster's port; LH_MEMORY_BUDGET_PORT overrides the default."""
    value = int(os.environ.get("LH_MEMORY_BUDGET_PORT", DEFAULT_PORT))
    if not 1024 <= value <= 65535:
        raise ValueError(f"LH_MEMORY_BUDGET_PORT={value} is not a TCP port")
    return value


def initdb(pgbin, data, user):
    """Create the cluster's data directory. A failure keeps initdb's words."""
    result = subprocess.run(
        [str(pgbin / "initdb"), "-D", str(data), "-A", "trust", "-U", user, "--no-locale"],
        capture_output=True, text=True)
    if result.returncode != 0:
        words = (result.stdout + result.stderr).strip()[-2000:]
        raise RuntimeError(f"initdb exited with {result.returncode}: {words}")


def run_dir(label):
    """The run's own directory, claimed before anything is started: a label
    names one run, and a directory that already exists belongs to that run."""
    if not label.replace("-", "").replace("_", "").isalnum():
        raise SystemExit(f"bad label {label!r}")
    home = ROOT / f"lh-memory-{label}"
    if home.exists():
        raise SystemExit(f"refusing to reuse existing {home}; choose another label")
    return home


def check_settings(sql, options):
    """Do not start a workload with a custom placeholder in place of a limit."""
    requested = {opt.partition("=")[0].lower() for opt in options if opt.lower().startswith("lakehouse.")}
    if requested:
        result = sql("SELECT name FROM pg_catalog.pg_settings WHERE name LIKE 'lakehouse.%'")
        if result.returncode or not requested.issubset(result.stdout.splitlines()):
            raise RuntimeError("unregistered lakehouse startup setting")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pg", required=True, type=pathlib.Path, help="an installed pgsql directory")
    p.add_argument("--label", required=True)
    p.add_argument("--output", type=pathlib.Path)
    p.add_argument("--set", action="append", default=[], help="-c name=value for the server")
    p.add_argument("--pss-seconds", type=float, default=0, help="PSS pass length after the workload (0 = none)")
    p.add_argument("--cpu-cores", type=int, help="scope CPU quota in whole cores")
    p.add_argument("--memory-mib", type=int, help="scope memory limit in MiB, with swap disabled")
    p.add_argument("--cg-every", type=float, default=0.5)
    p.add_argument("command", nargs=argparse.REMAINDER)
    args = p.parse_args()
    command = args.command[1:] if args.command and args.command[0] == "--" else args.command
    if not command:
        raise SystemExit("usage: run.py --pg DIR --label NAME -- <workload command>")
    home = run_dir(args.label)
    pg = args.pg.resolve()
    pgbin = pg / "bin"
    libdir = subprocess.run(
        [str(pg / "bin" / "pg_config"), "--libdir"], capture_output=True, text=True, check=True
    ).stdout.strip()
    data = home / "data"
    env = dict(os.environ, PATH=f"{pgbin}:{os.environ['PATH']}",
               LD_LIBRARY_PATH=f"{libdir}:{os.environ.get('LD_LIBRARY_PATH', '')}",
               PGHOST=str(home), PGPORT=str(port()), PGUSER=os.environ.get("USER"),
               PGDATABASE="postgres")
    # An inherited libpq address or service can supersede the private socket.
    env.pop("PGHOSTADDR", None)
    env.pop("PGSERVICE", None)
    receipt = {"label": args.label, "settings": args.set, "pg": str(pg), "pss": [], "cg": [],
               "pss_phase": "after_workload",
               "note": "cgroup `file` includes `shmem`; the two overlap."}
    pss_stop = threading.Event()

    def pss_loop(postmaster):
        while not pss_stop.is_set():
            receipt["pss"].append(pss.snapshot(postmaster))
            pss_stop.wait(1.0)

    def sql(statement):
        return subprocess.run([str(pgbin / "psql"), "-X", "-Atc", statement], env=env,
                             capture_output=True, text=True)

    def in_scope(pid):
        procs = cg.dir / "cgroup.procs"
        return procs.is_file() and str(pid) in procs.read_text().split()

    postmaster = None
    process = None
    properties = []
    if args.cpu_cores is not None:
        if args.cpu_cores <= 0:
            p.error("--cpu-cores must be positive")
        properties.append(f"CPUQuota={args.cpu_cores * 100}%")
    if args.memory_mib is not None:
        if args.memory_mib <= 0:
            p.error("--memory-mib must be positive")
        properties.extend([f"MemoryMax={args.memory_mib}M", "MemorySwapMax=0"])
    cg = Scope(args.label, properties)
    env["LH_MEMORY_SCOPE"] = args.label
    receipt["scope_properties"] = properties
    cg_stop = None
    workload_rc = None
    # Only the launch that created the run directory may stop a server in
    # it or remove it. The claim is the mkdir itself: it fails when another
    # run already holds the label.
    claimed = False
    try:
        try:
            home.mkdir(parents=True)
        except FileExistsError:
            raise RuntimeError(f"another run holds {home}") from None
        claimed = True
        initdb(pgbin, data, env["PGUSER"])
        # The postmaster itself is the scope's process: every backend, worker and
        # background worker it forks is born inside the cgroup. The cache
        # directory sits inside the run directory, never in shared /tmp.
        settings = ["lakehouse.instance_cache_dirs=" + str(home / "cache")] + list(args.set)
        with (home / "server.log").open("ab") as log:
            process = cg.run([str(pgbin / "postgres"), "-D", str(data), "-k", str(home), "-p", str(port()),
                              "-c", "listen_addresses=", "-c", "shared_preload_libraries=lakehouse",
                              "-c", "lakehouse.publisher_enabled=off",
                              *[token for setting in settings for token in ("-c", setting)]],
                             env=env, stdout=log, stderr=subprocess.STDOUT)
        # Ready means accepting connections from inside the run's own cgroup,
        # not merely a PID file.
        deadline = time.time() + READY_TIMEOUT_S
        while time.time() < deadline:
            if (data / "postmaster.pid").exists():
                postmaster = int((data / "postmaster.pid").read_text().split()[0])
                if in_scope(postmaster) and sql("SELECT 1").returncode == 0:
                    break
            if process.poll() is not None:
                raise RuntimeError(f"the postmaster exited with {process.returncode} during startup")
            time.sleep(0.1)
        else:
            raise RuntimeError("the postmaster did not accept connections in time")
        receipt["postmaster"] = postmaster
        check_settings(sql, args.set)
        # A synchronous baseline before the workload, so the CPU delta and
        # the summary cover its whole interval.
        receipt["cg_baseline"] = cg.sample()
        cg.samples.append(receipt["cg_baseline"])
        cg_stop = cg.start(args.cg_every)
        # The per-process counters (lakehouse.cache_memory_stats()) belong to
        # the backend that answers, so a fresh connection here would read
        # zeros: workloads that want them print them from their own sessions.
        started = time.time()
        work = subprocess.run(command, env=env, capture_output=True, text=True)
        receipt.update(workload_rc=work.returncode, workload_seconds=round(time.time() - started, 3),
                       workload_stdout_tail=work.stdout[-4000:], workload_stderr_tail=work.stderr[-4000:])
        workload_rc = work.returncode
        if args.output:
            # The complete workload output stays beside the receipt; the
            # stderr file is written only when there was stderr.
            args.output.with_suffix(".stdout").write_text(work.stdout)
            if work.stderr:
                args.output.with_suffix(".stderr").write_text(work.stderr)
        # The sampler is stopped and joined first, then one synchronous
        # sample while the scope is still live: the summary is computed over
        # a series that ends with its latest reading.
        try:
            receipt["cg_final"] = cg.finish(cg_stop)
        except FileNotFoundError:
            raise RuntimeError("the cgroup scope ended before the workload did") from None
        receipt["cg_summary"] = cg.summary()
        receipt["cg"] = cg.samples
        if args.pss_seconds > 0:
            # A separate, slow pass after the timing: never during the workload.
            sampler = threading.Thread(target=pss_loop, args=(postmaster,), daemon=True)
            sampler.start()
            time.sleep(args.pss_seconds)
            pss_stop.set()
            sampler.join()
    except Exception as error:
        receipt["harness_error"] = f"{type(error).__name__}: {error}"
    finally:
        # Stop the owned server, confirm it is gone, and only then remove the
        # run directory. Nothing here may raise before the receipt is written.
        pss_stop.set()
        if cg_stop is not None:
            cg_stop.set()
            cg.thread.join()
        if cg.samples and not receipt["cg"]:
            # A fault after sampling began keeps the samples taken so far.
            receipt["cg_summary"] = cg.summary()
            receipt["cg"] = cg.samples
        if claimed and not data.exists():
            # Nothing was ever started in the directory.
            receipt["stopped"] = True
        if claimed and data.exists():
            stop = subprocess.run([str(pgbin / "pg_ctl"), "-D", str(data), "-m", "fast", "-w",
                                   "-t", str(STOP_TIMEOUT_S), "stop"], env=env, capture_output=True, text=True)
            if "postmaster" in receipt and stop.returncode:
                receipt["harness_error"] = (receipt.get("harness_error", "")
                                            + f"; pg_ctl stop exited {stop.returncode}: {stop.stderr[-500:]}")
            status = subprocess.run([str(pgbin / "pg_ctl"), "-D", str(data), "status"],
                                   env=env, capture_output=True, text=True)
            # pg_ctl status: 3 when no server is running, 0 when one is;
            # anything else is unknown, and keeps the directory.
            receipt["stopped"] = status.returncode == 3
            if status.returncode == 0:
                receipt["harness_error"] = receipt.get("harness_error", "") + "; server still running after stop"
            elif status.returncode != 3:
                receipt["harness_error"] = (receipt.get("harness_error", "")
                                            + f"; pg_ctl status exited {status.returncode}: {status.stderr[-500:]}")
        if claimed and process is not None and process.poll() is None:
            try:
                process.wait(timeout=STOP_TIMEOUT_S)
            except subprocess.TimeoutExpired:
                receipt["harness_error"] = receipt.get("harness_error", "") + "; postmaster did not exit"
        if "postmaster" in receipt and process.poll():
            receipt["harness_error"] = (receipt.get("harness_error", "")
                                        + f"; postmaster exited {process.returncode}")
        if claimed and home.exists():
            log = home / "server.log"
            receipt["server_log_tail"] = log.read_text()[-4000:] if log.exists() else ""
            # Before any spawn nothing can run in the directory, so a failed
            # initdb cleans up its own. After a spawn, only a confirmed stop
            # and exit allow removal.
            if process is None or (receipt.get("stopped") and process.poll() is not None):
                try:
                    shutil.rmtree(home)
                except OSError as error:
                    receipt["harness_error"] = (receipt.get("harness_error", "")
                                                + f"; could not remove {home}: {error}")
        if args.output:
            args.output.write_text(json.dumps(receipt, indent=1))
    if "harness_error" in receipt:
        print(json.dumps({"label": args.label, "harness_error": receipt["harness_error"]}), file=sys.stderr)
        raise SystemExit(2)
    print(json.dumps({k: receipt[k] for k in ("label", "workload_rc", "workload_seconds", "cg_summary")}))
    raise SystemExit(workload_rc)


if __name__ == "__main__":
    main()
