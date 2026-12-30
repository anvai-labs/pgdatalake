#!/usr/bin/env python3
"""R2 load drill for the publication scheduler (module 04c, delivery row 5).

Inserts one row per transaction into one staged table at a declared rate for
a declared time. The roadmap's R2 gate asks that the age of the oldest
unpublished commit stays within the table's delay plus one worker sleep.

The table's delay is its own `publish_max_delay` when --delay sets one, and
the instance's otherwise (the drill's server sets none). The default delay is
one hour, so a short run names --delay. While the drill's table is opted in,
a cycle starts no later after the one before than publish_max_lag, the
instance's publish_max_delay if that is on, or the table's delay, and the
sleep is never under one second, so

    bound = delay + max(1, min(publish_max_lag, delay, instance delay if on))

Another opted-in table with a shorter delay shortens the sleep further; the
bound does not count on that.

The worker learns a table's delay at a scan that sees the table. Until then
it sleeps by publish_max_lag and the instance's delay alone, so the first
rows of a new table with a shorter delay can wait that long. The bound above
describes the worker after that scan. When --delay is shorter than that
earlier sleep, the drill therefore waits one such sleep and two seconds more
between creating its table and the first insert. It does not observe the
scan. The time a cycle takes comes off the worker's sleep, so the wait is
enough unless a cycle that was running when the table was created is still
running at its end; the first rows can then exceed the bound.

A worker that finds a segment just short of its deadline wakes again one
floor second later, so on a healthy worker the publication that takes a
segment can start publish_max_delay + 1 second after its staging, and later
by what the scan and the tables published before it take. Under the measure
the verdict judges, what the bound leaves beyond that second is the sleep
minus it. At a sleep of one second (publish_max_lag of 0 or 1) it leaves
nothing, and the drill refuses to run: it would fail a healthy publisher.
(Until 2026-12-27 the same refusal stood for the earlier measures, where
that remainder was the time left for the publish itself.)

One measure is judged against the bound, since 2026-12-27: a commit's age
when the publication that takes it starts, described after the two measures
below. Until then the two below were judged; they are still reported, each
with its own answer on the bound, and decide nothing.

1. Sampled age: `lakehouse.publication_status.oldest_age`, read about once a
   second. The samples run in step with the inserts and miss what happens
   between them; the receipt records the longest gap between two samples.
2. Ledger lag, for every segment: the commit time of the transaction that
   published it, minus its `staged_at`. That transaction deletes the segment's
   ledger row, so a trigger of the drill's copies what the row said to a table
   of its own, together with the transaction's start. The commit time is
   `pg_xact_commit_timestamp` of the copy, so the server needs
   `track_commit_timestamp = on`; the drill refuses to run without it.
   `staged_at` is the start of the inserting transaction, a little before
   its commit, which overstates the lag. The commit timestamp is taken
   before the commit's log flush, so other sessions stop seeing the segment
   as unpublished some milliseconds later, which understates the lag by that
   much. Probes on a loaded machine saw 3 to 12 ms; nothing bounds it.

Since 2026-12-24 the roadmap's gate bounds a commit's age when the
publication that takes it starts, not the two measures above, which add the
time the publication takes. That age is, for every published segment, the
start of the publishing transaction minus the segment's `staged_at`.
`staged_at` is the start of the inserting transaction, a little before its
commit, which overstates the age. A segment whose inserting transaction
began after the publishing one, and was still claimed by it, has a small
negative age. The worker starts that transaction just before it calls
`lakehouse.publish_staged` for the table, so its start is the publication's
start; the trigger's copy carries it. A publish that failed and was tried
again shows only the start of the attempt that succeeded, so the age is then
no smaller than at the first attempt. The receipt reports a summary of the
age over the published segments (count, median, percentiles, maximum),
whether the largest value is within the bound, and how many segments were
still unpublished at the end, which that answer does not cover.

The drill passes when the largest such age is within the bound and at least
one segment was published, the achieved rate is at least 95% of the declared
one, at least 95% of the expected samples were taken and one of them showed
pending work, every published segment has a commit time, no insert, no
sample and no publish failed, every inserted row is published at the end,
and the table returns exactly the inserted rows with their values. The rows
are read back through the extension's own reader: the drill makes no
independent read of the remote table.

What a pass no longer shows: how long a publication ran. A publication that
starts within the bound and then runs for a long time passes, by the owner's
decision of 2026-12-24 that the gate sets no bound of its own on that time.
A publisher that never publishes still fails (no segment is published, and
segments are left at the end), and so does one that leaves any segment
unpublished after the drain. The drain ends when nothing is unpublished, and
at the latest the bound plus 30 seconds after the last insert: a last
publication that is still running then leaves its segments unpublished and
fails the run, by this limit of the drill's and not by a miss of the bound.
The receipt reports how long each publish took,
from the start of the publishing transaction to its commit, and whether the
two earlier measures were within the bound: read those for the time a
publication takes.

The receipt also reports, per publish (one ledger commit), two intervals
around the stamp the writer puts on the publish's first snapshot
(`timestamp-ms`). Before that stamp lie the wait for the worker, the claim,
the catalog reads of the publish (four table loads: its session, the target
check, the reconciliation and the base table), the read of the base's
manifest list and the first data file's upload. After it lie the manifest uploads,
the catalog commit, its verification, any further snapshots of the same
publish and the ledger commit. The intervals are reported, not judged. They
do not tell a late worker from a slow catalog or a slow store, and they are
wrong for a publish that adopts the snapshot of an earlier, interrupted
attempt.

The drill reads the instance's settings from its own session, and the worker
took its own when it connected. So the drill removes PGOPTIONS from psql's
environment and refuses to run when a setting comes from a role, a database
or the connection string, or when `pg_db_role_setting` holds one: the worker
may not have that value. It also refuses to run as another role than the
worker's (the worker connects as the bootstrap superuser): it has only been
run as that role. A delay set on the table is in the catalog, where the
worker reads it too; the drill checks after creating the table that
`lakehouse.publish_policy` reports the delay and the source it expects. It
cannot see a worker that still runs with a role or database setting since
removed; restart the worker after such a change. It does not look for
other tables with pending work in the database; one worker serves them all,
so run it in a database where it is alone.

It runs on the fork and on the stock managed package of PostgreSQL 19. The
drill's table gets its `write_mode`, `auto_publish` and delay through
`lakehouse.set_table_option`, into the table's row, and nothing through WITH
(...): the stock package has no table options, so this one form runs on both
builds. A database without managed tables is refused: on the stock package for
PostgreSQL 19 run CREATE EXTENSION lakehouse_managed CASCADE first (those
for 17 and 18 have the reader only). The drill also refuses a database whose
lakehouse.set_table_option does not know `write_mode` (extension 0.13 or
later). The receipt names the version of each of the two extensions,
`lakehouse` and `lakehouse_managed`; `extension_version` is the reader's.

It needs a PostgreSQL server with the lakehouse library preloaded, the
publisher worker running for the target database, and the fixture stack's
REST catalog and S3 store. It creates one remote table (and its namespace if
absent) and the SQL objects named below, and drops what it created at the
end. If a run was killed, drop its leftovers by hand (table pub_drill_load,
wrapper pubdrill_wrapper, remote table pubdrill.load and, if empty, the
namespace pubdrill). Python 3 standard library and `psql` only.

The ages and lags are an operational distribution over a sustained load, not
timing samples of a benchmark arm (RULES section 10). Percentiles are nearest
rank and are reported only where the count supports them.
"""

import argparse
import json
import math
import os
import subprocess
import sys
import textwrap
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

NAMESPACE = "pubdrill"
REMOTE_TABLE = "load"
LOCAL_TABLE = "pub_drill_load"
WRAPPER = "pubdrill_wrapper"
SERVER = "pubdrill_srv"
RECORD = "pub_drill_published"
# the share of the declared rate and of the expected samples a run must reach
MIN_SHARE = 0.95
# What the drill asks of the database before it runs.
EXTENSIONS_SQL = ("SELECT extname, extversion FROM pg_extension WHERE extname IN"
                  " ('lakehouse', 'lakehouse_managed') ORDER BY extname")
MANAGED_SQL = "SELECT to_regclass('lakehouse.managed_tables') IS NOT NULL"
# lakehouse.set_table_option takes write_mode from extension 0.13, and its
# definition names the setting from then on.
WRITE_MODE_SQL = ("SELECT position('write_mode' IN pg_get_functiondef("
                  "'lakehouse.set_table_option(regclass,text,text)'::regprocedure)) > 0")


def percentile(values, pct):
    """Nearest-rank percentile of a non-empty list."""
    if not values:
        raise ValueError("no values")
    if not 0 < pct <= 100:
        raise ValueError("percentile out of range")
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100.0 * len(ordered)))
    return ordered[rank - 1]


def summarize(values):
    """Count, median and maximum; p95 from 20 values, p99 from 100."""
    if not values:
        return {"count": 0}
    out = {"count": len(values), "p50_s": round(percentile(values, 50), 2)}
    if len(values) >= 20:
        out["p95_s"] = round(percentile(values, 95), 2)
    if len(values) >= 100:
        out["p99_s"] = round(percentile(values, 99), 2)
    out["max_s"] = round(max(values), 2)
    return out


def sleep_seconds(delay_s, lag_s, instance_delay_s=None):
    """The worker's longest sleep between cycles while a table with this delay
    is opted in: never under one second. No instance delay means it is off."""
    longest = min(lag_s, delay_s)
    if instance_delay_s is not None:
        longest = min(longest, instance_delay_s)
    return max(1, longest)


def bound_seconds(delay_s, lag_s, instance_delay_s=None):
    """The gate's bound: the table's delay plus one worker sleep."""
    return delay_s + sleep_seconds(delay_s, lag_s, instance_delay_s)


MAX_DELAY_S = 30 * 24 * 3600    # the longest publish_max_delay the server takes
SETTLE_MARGIN_S = 2


def settle_seconds(delay_s, lag_s, instance_delay_s=None):
    """How long to wait after creating the table before the first insert, so
    that the worker has scanned once with the table present. Zero when the
    table's delay is no shorter than the sleep the worker was already in."""
    earlier = lag_s if instance_delay_s is None else min(lag_s, instance_delay_s)
    earlier = max(1, earlier)
    return earlier + SETTLE_MARGIN_S if delay_s < earlier else 0


def delay_option(delay_s):
    """The range of --delay is checked here, and the table option it would be
    returned: nothing when the table follows the instance. The drill sets
    the delay through the table's row (table_ddl), so it keeps only the
    check."""
    if delay_s is None:
        return ""
    if not 5 <= delay_s <= MAX_DELAY_S:
        raise SystemExit(f"--delay must be from 5 to {MAX_DELAY_S} seconds")
    return f", publish_max_delay = '{delay_s}s'"


def server_wide(source):
    """Whether a pg_settings source is one every backend of the server has."""
    return source in ("default", "configuration file", "command line",
                      "environment variable")


def as_measured(seconds):
    """Seconds for a message, to the microsecond the ledger's stamps have and
    without trailing zeros: 10.0004 s is not shown as the 10.00 s a bound of
    10 s allows."""
    return f"{seconds:.6f}".rstrip("0").rstrip(".")


def judge(run):
    """The drill's verdict: a list of reasons it failed, empty on a pass.

    The one timing measure is a segment's age when its publication starts
    (run["start_ages"]). The sampled age and the ledger lag, judged until
    2026-12-27, are reported by timing_report and decide nothing here.

    run: a dict with the keys read below.
    """
    reasons = []
    bound = run["bound_s"]
    ages, start_ages = run["ages"], run["start_ages"]
    # the one timing measure: a segment's age when its publication starts
    if not start_ages:
        reasons.append("no segment was published")
    elif max(start_ages) > bound:
        reasons.append(
            f"a publication started {as_measured(max(start_ages))}s after a segment it took "
            f"was staged, over the bound of {bound}s")
    # the samples are not judged against the bound; they show the drill watched
    if not ages:
        reasons.append("no age was sampled")
    elif max(ages) <= 0:
        reasons.append("the status view never showed pending work for the table")
    if len(ages) < MIN_SHARE * run["expected_samples"]:
        reasons.append(
            f"only {len(ages)} of about {run['expected_samples']} samples were taken")
    if run["sample_errors"]:
        reasons.append(f"{run['sample_errors']} samples failed")
    if run["segments_without_commit_time"]:
        reasons.append(
            f"{run['segments_without_commit_time']} published segments have no "
            "commit time")
    inserted = run["inserted"]
    if inserted <= 0:
        reasons.append("no row was inserted")
    if run["insert_errors"]:
        reasons.append(f"{run['insert_errors']} inserts failed")
    if run["achieved_rate"] < MIN_SHARE * run["declared_rate"]:
        reasons.append(
            f"the achieved rate was {run['achieved_rate']:.2f} rows/s, under "
            f"{MIN_SHARE:.0%} of the declared {run['declared_rate']}")
    if run["failures"]:
        reasons.append(
            f"the table's publish failed: up to {run['failures']} consecutive "
            "failures were seen")
    if run["unpublished_at_end"]:
        reasons.append(
            f"{run['unpublished_at_end']} segments were still unpublished at the end")
    if run["published_rows"] != inserted:
        reasons.append(
            f"{run['published_rows']} rows are in published segments, "
            f"{inserted} were inserted")
    if run["read_rows"] != inserted:
        reasons.append(
            f"the table returns {run['read_rows']} rows, {inserted} were inserted")
    if run["distinct_ids"] != run["read_rows"]:
        reasons.append(
            f"the table returns {run['read_rows']} rows but "
            f"{run['distinct_ids']} distinct ids")
    if run["wrong_values"]:
        reasons.append(f"{run['wrong_values']} rows do not carry their value")
    return reasons


def parse_ledger(text):
    """psql's `snapshot_id|staged_ms|commit_ms|xmin|start_ms` lines as tuples.

    The snapshot id is read as an integer: a float cannot hold its 19 digits.
    The three times are floats of milliseconds and keep the fraction the
    server gives (its timestamps have microseconds); a float holds a time of
    today to under a microsecond. commit_ms is None where the server has no
    commit time for the row.
    """
    rows = []
    for line in text.splitlines():
        snapshot_id, staged_ms, commit_ms, xmin, start_ms = line.split("|")
        rows.append((int(snapshot_id), float(staged_ms),
                     float(commit_ms) if commit_ms else None, int(xmin),
                     float(start_ms)))
    return rows


def ledger_lags(ledger_rows):
    """Seconds from each segment's staging to the commit that published it.

    Returns the lags and the count of segments without a commit time.
    """
    lags, missing = [], 0
    for _, staged_ms, commit_ms, *_ in ledger_rows:
        if commit_ms is None:
            missing += 1
        else:
            lags.append((commit_ms - staged_ms) / 1000.0)
    return lags, missing


def publish_durations(ledger_rows):
    """Seconds from the start to the commit of each publishing transaction
    (one xmin) whose commit time is known, in commit order."""
    spans = {xmin: (commit_ms, start_ms)
             for _, _, commit_ms, xmin, start_ms in ledger_rows if commit_ms is not None}
    return [(commit - start) / 1000.0 for commit, start in sorted(spans.values())]


def ages_at_publish_start(ledger_rows):
    """Seconds from each segment's staging to the start of the transaction
    that published it: the age the roadmap's gate bounds since 2026-12-24.

    A segment staged by a transaction that began after the publishing one,
    and committed before its snapshot, has a small negative age.
    """
    return [(start_ms - staged_ms) / 1000.0
            for _, staged_ms, _, _, start_ms in ledger_rows]


def within(values, bound):
    """Whether the largest value is within the bound; None without values.

    The comparison uses the values as they are, not the two decimals a
    summary shows: 10.004 s at a bound of 10 s is over it. The values from
    the ledger are differences of the server's timestamps, read with their
    microseconds (parse_ledger).
    """
    return max(values) <= bound if values else None


def age_at_start_report(ledger_rows, run):
    """The receipt's fields on the age at a publication's start.

    `run` is what judge() reads: its bound is the one the verdict uses, and
    its count of segments unpublished at the end says what the answer on the
    bound leaves out.
    """
    ages = ages_at_publish_start(ledger_rows)
    return {
        "age_at_publish_start": summarize(ages),
        "age_at_publish_start_within_bound": within(ages, run["bound_s"]),
        "age_at_publish_start_segments_not_covered": run["unpublished_at_end"],
        "age_at_publish_start_method": "a summary over published segments only: the start"
                                       " of the publishing transaction minus the segment's"
                                       " staged_at (the start of the inserting transaction,"
                                       " which overstates the age a little). A segment"
                                       " whose inserting transaction began after the"
                                       " publishing one has a slightly negative age. The"
                                       " answer on the bound uses the largest age as"
                                       " measured, not the rounded maximum shown. Segments"
                                       " still unpublished at the end have no such age;"
                                       " their count is beside the answer and was read by"
                                       " a statement of its own just before the published"
                                       " segments were, so a publish between the two reads"
                                       " is in both. This is the age the roadmap's gate"
                                       " bounds since 2026-12-24, and since 2026-12-27 the"
                                       " one timing measure the verdict judges",
    }


def timing_report(ledger_rows, run):
    """The receipt's timing fields: the two earlier measures with their own
    answers on the bound, the judged age at a publication's start, and how
    long each publish took. `run` is what judge() reads."""
    bound = run["bound_s"]
    return {
        "sampled_oldest_age": summarize(run["ages"]),
        "sampled_oldest_age_within_bound": within(run["ages"], bound),
        "ledger_lag": summarize(run["lags"]),
        "ledger_lag_within_bound": within(run["lags"], bound),
        "earlier_measures_note": "the sampled age and the ledger lag add the time a"
                                 " publication takes. Until 2026-12-27 the verdict"
                                 " judged them; they are reported and decide nothing",
        **age_at_start_report(ledger_rows, run),
        "publish_duration": summarize(publish_durations(ledger_rows)),
        "publish_duration_method": "per publish: from the start of the publishing"
                                   " transaction to its commit timestamp. Reported; the"
                                   " gate sets no bound on it",
    }


def build_run(bound_s, ages, ledger_rows, counts):
    """What judge() reads: the bound, the sampled ages, what the ledger rows
    give (each segment's age at its publication's start, the lags and the
    count of segments without a commit time) and the run's counts."""
    lags, without_commit_time = ledger_lags(ledger_rows)
    return {
        "bound_s": bound_s, "ages": ages, "lags": lags,
        "start_ages": ages_at_publish_start(ledger_rows),
        "segments_without_commit_time": without_commit_time,
        **counts,
    }


def finish_receipt(head, ledger_rows, run, tail):
    """The receipt: the head, the timing fields, the tail, then the measure
    the verdict judges, the verdict and its reasons."""
    reasons = judge(run)
    return {
        **head,
        **timing_report(ledger_rows, run),
        **tail,
        "verdict_measure": "a segment's age when its publication starts"
                           " (age_at_publish_start), since 2026-12-27",
        "verdict": "PASS" if not reasons else "FAIL",
        "reasons": reasons,
    }


def around_stamp(ledger_rows, snapshot_ms):
    """Per publish, the two intervals around its first snapshot's stamp.

    A publish is one ledger commit (one xmin). Returns (staged_to_stamp,
    stamp_to_commit) in seconds, for the publishes whose commit time and
    snapshot stamps are known.
    """
    oldest, commit, stamp = {}, {}, {}
    for snapshot_id, staged_ms, commit_ms, xmin, _ in ledger_rows:
        if commit_ms is None or snapshot_id not in snapshot_ms:
            continue
        oldest[xmin] = min(oldest.get(xmin, staged_ms), staged_ms)
        commit[xmin] = commit_ms
        stamp[xmin] = min(stamp.get(xmin, snapshot_ms[snapshot_id]),
                          snapshot_ms[snapshot_id])
    order = sorted(oldest, key=lambda x: (commit[x], x))
    return ([(stamp[x] - oldest[x]) / 1000.0 for x in order],
            [(commit[x] - stamp[x]) / 1000.0 for x in order])


def literal(text):
    """A SQL string literal."""
    return "'" + str(text).replace("'", "''") + "'"


def utc(epoch_s):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


class Psql:
    """Runs statements through psql's standard input, never its arguments."""

    def __init__(self, psql, dbname):
        self.base = [psql, "-X", "-v", "ON_ERROR_STOP=1", "-d", dbname]
        # a session setting from the environment would hide the server's
        self.env = {k: v for k, v in os.environ.items() if k != "PGOPTIONS"}

    def run(self, sql):
        subprocess.run(self.base + ["-q", "-1", "-f", "-"], input=sql, text=True,
                       check=True, stdout=subprocess.DEVNULL, env=self.env)

    def value(self, sql):
        out = subprocess.run(self.base + ["-tAq", "-f", "-"], input=sql, text=True,
                             check=True, capture_output=True, env=self.env).stdout
        return out.strip()


def rest(uri, method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f"{uri}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as reply:
            raw = reply.read()
            return reply.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as err:
        return err.code, None


def catalog_prefix(uri, warehouse):
    status, cfg = rest(uri, "GET",
                       "/v1/config?warehouse=" + urllib.parse.quote(warehouse, safe=""))
    if status != 200:
        raise SystemExit(f"catalog config: HTTP {status}")
    prefix = cfg.get("defaults", {}).get("prefix") or cfg.get("overrides", {}).get("prefix")
    if not prefix:
        raise SystemExit("the catalog config carries no warehouse prefix")
    return prefix


def create_remote(uri, prefix):
    """Creates the remote table; returns whether it created the namespace."""
    status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces",
                     {"namespace": [NAMESPACE], "properties": {}})
    if status not in (200, 201, 409):
        raise SystemExit(f"namespace create: HTTP {status}")
    created_namespace = status != 409
    status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces/{NAMESPACE}/tables", {
        "name": REMOTE_TABLE,
        "schema": {"type": "struct", "fields": [
            {"id": 1, "name": "id", "type": "long", "required": False},
            {"id": 2, "name": "val", "type": "string", "required": False}]},
        "properties": {"format-version": "2"},
        "write": {"order": {"order-id": 0, "fields": []}}})
    if status != 200:
        if created_namespace:
            rest(uri, "DELETE", f"/v1/{prefix}/namespaces/{NAMESPACE}")
        raise SystemExit(
            f"create of {NAMESPACE}.{REMOTE_TABLE}: HTTP {status} "
            "(409: it exists; another drill may be running, or one left it)")
    return created_namespace


def drop_remote(uri, prefix, drop_namespace):
    status, _ = rest(
        uri, "DELETE",
        f"/v1/{prefix}/namespaces/{NAMESPACE}/tables/{REMOTE_TABLE}?purge=true")
    done = status in (204, 404)
    if drop_namespace:
        status, _ = rest(uri, "DELETE", f"/v1/{prefix}/namespaces/{NAMESPACE}")
        done = done and status in (204, 404)
    return done


def remote_snapshots(uri, prefix):
    """Snapshot id -> the writer's stamp in epoch milliseconds, or None."""
    status, body = rest(uri, "GET",
                        f"/v1/{prefix}/namespaces/{NAMESPACE}/tables/{REMOTE_TABLE}")
    if status != 200:
        return None
    return {int(snap["snapshot-id"]): int(snap["timestamp-ms"])
            for snap in (body.get("metadata") or {}).get("snapshots", [])}


def setting_seconds(db, name):
    source = db.value(f"SELECT source FROM pg_settings WHERE name = {literal(name)}")
    if not server_wide(source):
        raise SystemExit(f"{name} comes from the source '{source}';"
                         " the worker may not have that value")
    if db.value("SELECT count(*) FROM pg_db_role_setting, unnest(setconfig) AS c"
                f" WHERE lower(split_part(c, '=', 1)) = {literal(name)}") != "0":
        raise SystemExit(f"a role or database setting of {name} exists;"
                         " the worker may not have that value")
    seconds = int(db.value(
        "SELECT (setting::bigint * CASE unit WHEN 'ms' THEN 1 ELSE 1000 END) / 1000"
        f" FROM pg_settings WHERE name = {literal(name)}"))
    return None if seconds < 0 else seconds     # -1 turns a rule off


def expected_policy(table_delay_s, instance_delay_s):
    """The delay and the source lakehouse.publish_policy must report for the
    drill's table, whose server sets none."""
    if table_delay_s is not None:
        return table_delay_s, "table"
    if instance_delay_s is None:
        raise SystemExit("the instance's age rule is off (lakehouse.publish_max_delay"
                         " = -1) and --delay sets none: there is no bound to judge")
    return instance_delay_s, "instance"


def extensions_of(answer):
    """{name: version} from psql's name|version lines."""
    return dict(line.split("|") for line in answer.splitlines())


def extension_refusal(extensions, managed):
    """Why the drill cannot run in this database, or None. The fork has its
    managed tables in `lakehouse`, the stock package in `lakehouse_managed`."""
    if "lakehouse" not in extensions:
        return "the lakehouse extension is not installed in this database"
    if not managed:
        return ("this database has no managed tables: on the stock package for"
                " PostgreSQL 19 run CREATE EXTENSION lakehouse_managed CASCADE")
    return None


def database_refusal(extensions_answer, managed_answer):
    """extension_refusal for what psql answered to EXTENSIONS_SQL and
    MANAGED_SQL. The second answer counts as yes only when it is `t`."""
    return extension_refusal(extensions_of(extensions_answer), managed_answer == "t")


def table_ddl(relation, remote, server, delay_s):
    """The statements that make the drill's table.

    Every setting goes through lakehouse.set_table_option, into the table's
    row, and none through WITH (...): the stock package has no table options,
    so this one form runs on both builds. The table is attached first, since
    a setting needs the table's row, and it is empty when its write mode is
    set. delay_s None leaves the delay to the instance.
    """
    settings = [("write_mode", "staged"), ("auto_publish", "on")]
    if delay_s is not None:
        settings.append(("publish_max_delay", f"{int(delay_s)}s"))
    out = [f"CREATE TABLE {relation} (id bigint, val text) USING lakehouse;",
           f"SELECT lakehouse.attach_table('{relation}'::regclass, '{remote}',"
           f" '{server}');"]
    out += [f"SELECT lakehouse.set_table_option('{relation}'::regclass, '{k}', '{v}');"
            for k, v in settings]
    return "\n".join(out) + "\n"


def drill_ddl(delay_s):
    """The statements that make the drill's table, as main sends them."""
    return textwrap.indent(
        table_ddl(LOCAL_TABLE, f"{NAMESPACE}.{REMOTE_TABLE}", SERVER, delay_s), " " * 12)


def build_identity(args, extensions, started):
    """The receipt's first fields: what ran, on which build, and when. It
    names the version of each of the two extensions; `extension_version`, the
    reader's, is what the earlier receipts carry."""
    return {
        "drill": "publication load drill (module 04c, R2 gate)",
        "evidence": "local runtime against the emulator fixture stack (RULES section 10)",
        "commit": args.commit,
        "build": args.build,
        "fixtures": args.fixture,
        "extension_version": extensions.get("lakehouse"),
        "extensions": extensions,
        "started_utc": utc(started),
    }


def preflight(db, delay):
    """Everything the drill asks of the database before it creates anything:
    the worker, the extensions, the functions and the settings. Where the
    drill cannot run, SystemExit says why, and nothing more is asked.
    Returns the extensions' versions, the table's delay as it was given
    (its range checked here) and the values the bound is made of."""
    delay_option(delay)     # its range; the table gets its delay through its row
    if db.value("SELECT count(*) FROM pg_stat_activity"
                " WHERE backend_type = 'lakehouse publisher'"
                " AND datname = current_database()") == "0":
        raise SystemExit("no lakehouse publisher worker serves this database")
    if db.value("SHOW track_commit_timestamp") != "on":
        raise SystemExit("the drill needs track_commit_timestamp = on (set at server start)")
    extensions_answer = db.value(EXTENSIONS_SQL)
    refused = database_refusal(extensions_answer, db.value(MANAGED_SQL))
    if refused:
        raise SystemExit(refused)
    extensions = extensions_of(extensions_answer)
    for needed, since in (
            ("lakehouse.publish_policy(regclass)", "0.7"),
            ("lakehouse.set_table_option(regclass,text,text)", "0.11")):
        if db.value(f"SELECT to_regprocedure('{needed}') IS NULL") == "t":
            raise SystemExit(f"the drill needs {needed} (extension {since} or later)")
    if db.value(WRITE_MODE_SQL) != "t":
        raise SystemExit("lakehouse.set_table_option does not know write_mode here"
                         " (extension 0.13 or later)")
    if db.value("SELECT count(*) FROM pg_stat_activity"
                " WHERE backend_type = 'lakehouse publisher'"
                " AND datname = current_database()"
                " AND usesysid IS DISTINCT FROM"
                " (SELECT oid FROM pg_roles WHERE rolname = current_user)") != "0":
        raise SystemExit("run the drill as the role the publisher worker runs as"
                         " (the bootstrap superuser)")
    instance_delay_s = setting_seconds(db, "lakehouse.publish_max_delay")
    lag_s = setting_seconds(db, "lakehouse.publish_max_lag")
    delay_s, delay_source = expected_policy(delay, instance_delay_s)
    bound_s = bound_seconds(delay_s, lag_s, instance_delay_s)
    if sleep_seconds(delay_s, lag_s, instance_delay_s) < 2:
        raise SystemExit(
            "at a worker sleep of one second the gate's bound leaves nothing"
            " beyond the worker's floor second, and the drill would fail a healthy"
            " publisher; set lakehouse.publish_max_lag to 2 or more")
    return {"extensions": extensions, "delay": delay, "delay_s": delay_s,
            "delay_source": delay_source, "instance_delay_s": instance_delay_s,
            "lag_s": lag_s, "bound_s": bound_s}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rate", type=float, default=5.0,
                    help="insert transactions per second, one row each (default 5)")
    ap.add_argument("--duration", type=int, default=600,
                    help="seconds of inserting (default 600)")
    ap.add_argument("--delay", type=int,
                    help="publish_max_delay of the drill's table in seconds, from 5 to"
                         " 2592000 (default: none, the table follows the instance)")
    ap.add_argument("--dbname", default=os.environ.get("PGDATABASE", "postgres"))
    ap.add_argument("--psql", default=os.environ.get("PSQL", "psql"))
    ap.add_argument("--catalog", default="http://localhost:8181/catalog")
    ap.add_argument("--s3", default="http://localhost:9000")
    ap.add_argument("--warehouse", default="smoke")
    ap.add_argument("--s3-access-key", default="lakehouse-test",
                    help="the fixture stack's synthetic key")
    ap.add_argument("--s3-secret-key", default="lakehouse-test-password",
                    help="the fixture stack's synthetic secret")
    ap.add_argument("--commit", default="unknown",
                    help="the commit the server was built from, for the receipt")
    ap.add_argument("--build", default="unknown",
                    help="the build type (for example cassert or release), for the receipt")
    ap.add_argument("--fixture", action="append", default=[],
                    help="a fixture's name and version or image digest, for the"
                         " receipt; repeat for each")
    ap.add_argument("--receipt", help="write the receipt as JSON to this path")
    args = ap.parse_args(argv)
    if args.rate <= 0 or args.duration <= 0:
        ap.error("--rate and --duration must be positive")
    db = Psql(args.psql, args.dbname)
    state = preflight(db, args.delay)
    extensions = state["extensions"]
    delay_s, delay_source = state["delay_s"], state["delay_source"]
    instance_delay_s, lag_s, bound_s = state["instance_delay_s"], state["lag_s"], state["bound_s"]

    prefix = catalog_prefix(args.catalog, args.warehouse)
    created_namespace = create_remote(args.catalog, prefix)
    created_sql = False
    try:
        table = drill_ddl(state["delay"])
        db.run(f"""
            CREATE FOREIGN DATA WRAPPER {WRAPPER}
                HANDLER lakehouse.lakehouse_fdw_handler;
            CREATE SERVER {SERVER} FOREIGN DATA WRAPPER {WRAPPER}
                OPTIONS (endpoint {literal(args.catalog)},
                         warehouse {literal(args.warehouse)},
                         s3_endpoint {literal(args.s3)});
            CREATE USER MAPPING FOR CURRENT_USER SERVER {SERVER}
                OPTIONS (s3_access_key {literal(args.s3_access_key)},
                         s3_secret_key {literal(args.s3_secret_key)});
{table}            CREATE TABLE public.{RECORD} (snapshot_id bigint, staged_at timestamptz,
                row_count bigint, publish_started timestamptz DEFAULT now());
            CREATE FUNCTION public.{RECORD}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF OLD.relid = pg_catalog.to_regclass('public.{LOCAL_TABLE}') THEN
                    INSERT INTO public.{RECORD} VALUES
                        (OLD.published_snapshot_id, OLD.staged_at, OLD.row_count);
                END IF;
                RETURN NULL;
            END $$;
            CREATE TRIGGER {RECORD} AFTER DELETE ON lakehouse.lakehouse_delta_segments
                FOR EACH ROW WHEN (OLD.published) EXECUTE FUNCTION public.{RECORD}();
        """)
        created_sql = True
        policy = db.value(
            "SELECT extract(epoch FROM max_delay)::bigint, max_delay_source,"
            " target_bytes, target_bytes_source"
            f" FROM lakehouse.publish_policy('{LOCAL_TABLE}'::regclass)").split("|")
        if policy[:2] != [str(delay_s), delay_source]:
            raise SystemExit(f"the drill's table has the delay {policy[0] or 'off'}"
                             f" from '{policy[1]}', not {delay_s} from '{delay_source}'")
        settle_s = settle_seconds(delay_s, lag_s, instance_delay_s)
        if settle_s:
            print(f"waiting {settle_s}s for the worker's next scan before the first insert",
                  file=sys.stderr, flush=True)
        time.sleep(settle_s)

        # appended to and read by one thread each; read here after the join
        ages, loads = [], []
        sample_errors = [0]
        worst_sample_gap = [0.0]
        worst_failures = [0]
        worst_sample_at = [time.time()]
        stop_sampling = threading.Event()

        def sampler():
            next_at = time.monotonic()
            last_sample = None
            while not stop_sampling.is_set():
                try:
                    out = db.value(
                        "SELECT coalesce(extract(epoch FROM max(oldest_age)), 0)"
                        " || ' ' || coalesce(max(consecutive_failures), 0)"
                        " FROM lakehouse.publication_status"
                        f" WHERE relation = '{LOCAL_TABLE}'::regclass")
                    age, fails = out.split()
                    if not ages or float(age) > max(ages):
                        worst_sample_at[0] = time.time()
                    ages.append(float(age))
                    taken = time.monotonic()
                    if last_sample is not None:
                        worst_sample_gap[0] = max(worst_sample_gap[0],
                                                  taken - last_sample)
                    last_sample = taken
                    worst_failures[0] = max(worst_failures[0], int(fails))
                except (subprocess.CalledProcessError, ValueError):
                    sample_errors[0] += 1
                try:
                    with open("/proc/loadavg", encoding="ascii") as f:
                        loads.append(float(f.read().split()[0]))
                except (OSError, ValueError):
                    pass
                next_at += 1.0
                stop_sampling.wait(max(0.0, next_at - time.monotonic()))

        watcher = threading.Thread(target=sampler, daemon=True)
        started = time.time()
        watcher.start()
        period = 1.0 / args.rate
        t0 = time.monotonic()
        n = inserted = insert_errors = 0
        last_done = t0
        worst_insert_gap = 0.0
        planned = max(1, round(args.rate * args.duration))
        while n < planned:
            due = t0 + n * period
            now = time.monotonic()
            if due > now:
                time.sleep(due - now)
            try:
                db.run(f"INSERT INTO {LOCAL_TABLE} VALUES ({n}, 'drill-{n}')")
                inserted += 1
            except subprocess.CalledProcessError:
                insert_errors += 1
            done = time.monotonic()
            worst_insert_gap = max(worst_insert_gap, done - last_done)
            last_done = done
            n += 1
        # never shorter than the planned time: the last row's period counts
        insert_seconds = max(time.monotonic() - t0, planned * period)

        # the drain: wait until nothing is unpublished, at most the bound and
        # 30 s more after the last insert. That limit is the drill's own, not
        # the gate's: a last publication still running at it leaves segments
        # unpublished, and the run fails for those, not for a miss of the bound
        pending_sql = ("SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                       f" WHERE relid = '{LOCAL_TABLE}'::regclass AND NOT published")
        drain_deadline = time.monotonic() + bound_s + 30
        while time.monotonic() < drain_deadline:
            if db.value(pending_sql) == "0":
                break
            time.sleep(1)
        drain_seconds = time.monotonic() - t0 - insert_seconds
        stop_sampling.set()
        watcher.join(timeout=30)

        unpublished = int(db.value(pending_sql))
        published_rows = int(db.value(
            f"SELECT coalesce(sum(row_count), 0) FROM public.{RECORD}"))
        read_rows, distinct_ids, wrong_values = (int(x) for x in db.value(
            "SELECT count(*), count(DISTINCT id),"
            " count(*) FILTER (WHERE val IS DISTINCT FROM 'drill-' || id"
            f" OR id NOT BETWEEN 0 AND {n - 1})"
            f" FROM {LOCAL_TABLE}").split("|"))
        snapshot_ms = remote_snapshots(args.catalog, prefix) or {}
        ledger = parse_ledger(db.value(
            "SELECT snapshot_id, extract(epoch FROM staged_at) * 1000,"
            " extract(epoch FROM pg_xact_commit_timestamp(xmin)) * 1000, xmin,"
            f" extract(epoch FROM publish_started) * 1000 FROM public.{RECORD}"))
        staged_to_stamp, stamp_to_commit = around_stamp(ledger, snapshot_ms)
        worst_row = max((r for r in ledger if r[2] is not None),
                        key=lambda r: r[2] - r[1], default=None)

        run = build_run(bound_s, ages, ledger, {
            "expected_samples": int(insert_seconds + drain_seconds),
            "sample_errors": sample_errors[0],
            "inserted": inserted, "insert_errors": insert_errors,
            "achieved_rate": inserted / insert_seconds, "declared_rate": args.rate,
            "failures": worst_failures[0], "unpublished_at_end": unpublished,
            "published_rows": published_rows, "read_rows": read_rows,
            "distinct_ids": distinct_ids, "wrong_values": wrong_values,
        })
        receipt = finish_receipt({
            **build_identity(args, extensions, started),
            "settings": {
                "publish_max_delay_s": delay_s,
                "publish_max_delay_source": delay_source,
                "instance_publish_max_delay_s": instance_delay_s,
                "publish_max_lag_s": lag_s,
                "publish_target_bytes": None if policy[2] == "" else int(policy[2]),
                "publish_target_bytes_source": policy[3],
            },
            "bound_s": bound_s,
            "bound_rule": "delay + max(1, min(publish_max_lag, delay, instance delay if on))",
            "waited_before_first_insert_s": settle_s,
            "load": {
                "declared_rate_per_s": args.rate,
                "declared_duration_s": args.duration,
                "rows_inserted": inserted,
                "inserts_failed": insert_errors,
                "achieved_rate_per_s": round(run["achieved_rate"], 2),
                "longest_gap_between_inserts_s": round(worst_insert_gap, 2),
                "insert_seconds": round(insert_seconds, 1),
                "drain_seconds": round(drain_seconds, 1),
            },
        }, ledger, run, {
            "sampled_method": "one-second samples of lakehouse.publication_status.oldest_age"
                              " during the inserts and the drain. They run in step with"
                              " the inserts and miss what happens between them",
            "longest_gap_between_samples_s": round(worst_sample_gap[0], 2),
            "worst_sample_at_utc": utc(worst_sample_at[0]),
            "samples_failed": sample_errors[0],
            "ledger_lag_method": "for every published segment, pg_xact_commit_timestamp of"
                                 " the publish (the commit that deleted its ledger row)"
                                 " minus its staged_at (the start of the inserting"
                                 " transaction). Other sessions see the commit some"
                                 " milliseconds after its timestamp; nothing bounds that",
            "worst_lag_staged_at_utc": utc(worst_row[1] / 1000.0) if worst_row else None,
            "publishes": len({r[3] for r in ledger}),
            "staged_to_first_snapshot_stamp": summarize(staged_to_stamp),
            "first_snapshot_stamp_to_ledger_commit": summarize(stamp_to_commit),
            "stamp_method": "per publish (one ledger commit): the stamp is the smallest"
                            " timestamp-ms of its snapshots. The first interval starts at"
                            " the publish's oldest staged_at. Before the stamp lie the wait"
                            " for the worker, the claim, the publish's catalog reads and the"
                            " first data file's upload; after it the manifest uploads, the"
                            " catalog commit, further snapshots and the ledger commit. The"
                            " intervals do not tell a late worker from a slow catalog or a"
                            " slow store",
            "host_load_1min": ({"min": min(loads), "max": max(loads)} if loads
                               else "not available on this platform"),
            "worst_consecutive_publish_failures": worst_failures[0],
            "unpublished_segments_at_end": unpublished,
            "rows_in_published_segments": published_rows,
            "rows_read_back": read_rows,
            "distinct_ids_read_back": distinct_ids,
            "rows_with_a_wrong_value": wrong_values,
            "read_back_method": "through the extension's reader; no independent read of"
                                " the remote table",
            "remote_snapshots": len(snapshot_ms),
        })
        text = json.dumps(receipt, indent=2)
        print(text)
        if args.receipt:
            with open(args.receipt, "w", encoding="utf-8") as out:
                out.write(text + "\n")
        return 0 if receipt["verdict"] == "PASS" else 1
    finally:
        if created_sql:
            try:
                db.run(f"DROP TABLE IF EXISTS {LOCAL_TABLE};"
                       f" DROP FOREIGN DATA WRAPPER IF EXISTS {WRAPPER} CASCADE;"
                       f" DROP FUNCTION IF EXISTS public.{RECORD}() CASCADE;"
                       f" DROP TABLE IF EXISTS public.{RECORD}")
            except subprocess.CalledProcessError:
                print("cleanup: could not drop the drill's SQL objects", file=sys.stderr)
        if not drop_remote(args.catalog, prefix, created_namespace):
            print("cleanup: could not drop the drill's remote table or namespace",
                  file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
