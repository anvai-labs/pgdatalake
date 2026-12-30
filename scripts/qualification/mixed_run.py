#!/usr/bin/env python3
"""R2 mixed run: append, publish and maintenance on staged tables.

The roadmap's R2 gate asks that "a 24-hour mixed append, publish and
maintenance run ends with no invariant violation". By the owner's decision of
2026-12-27 the maintenance of this run is a binpack rewrite
(`lakehouse.rewrite_data_files`) and nothing else: no snapshot expiry and no
orphan removal. This script is that run and names the invariants it checks.

The workload
- Writers insert one row per transaction into staged tables with
  `auto_publish` on, each at a declared rate. Writer w inserts the keys
  w * 10^9 + n for n = 0, 1, 2, ... with the value 'mix-<key>'.
- The publisher worker publishes. The script never calls
  `lakehouse.publish_staged`: every publication of the run is the worker's.
- Each table is rewritten once per --rewrite-interval, the tables in turn.
  The rewrite refuses a table with a pending segment (55000) and takes its
  locks without waiting (55P03), so before a rewrite the script holds that
  table's writers, waits until the worker has published what is pending (at
  most the bound and 30 s more), rewrites, and lets the writers go on. The
  held writers then catch up at no more than twice their rate. The other
  tables are written and published throughout. So "mixed" here means
  appends, publications and rewrites interleaved on one server and one
  worker, and a rewrite that never meets a pending append of its own table.

The invariants. Each has its own verdict in the receipt, with what it does
not show; the run passes when all pass.

1. rows: no row lost or doubled. At every check the table, read through the
   extension, holds for each writer the keys 0..m-1 once each, where m lies
   between the inserts acknowledged when the read began and those started
   when it ended, and every row carries its value. At the end, with all
   published, the table and the lake hold exactly the inserted keys; the lake
   is read by a reader of its own (PyIceberg), not through the extension.
2. publication_age: the load drill's verdict. For every published segment the
   start of the publishing transaction minus the segment's `staged_at` is
   within the table's delay plus one worker sleep, at least one segment was
   published for each table, and none is unpublished at the end.
3. rewrite: a rewrite changes no row. With the table's writers held and its
   ledger empty, the row count and an order-independent checksum of
   (key, value) are equal before and after, the data-file count does not
   rise, the call's own answer agrees with the file counts, and every table
   had at least one rewrite that replaced files.
4. errors: no insert fails (the specs name no error a plain staged INSERT may
   retry on), the status view never shows a failed publish, and a rewrite
   fails only with a state the specs name for it and only until a retry
   succeeds: 55P03 (a busy writer or publisher), 55000 (a pending segment),
   40001 (the main moved) and 40003 (an outcome that could not be verified,
   retried with the same arguments). After 55P03 the same call is made again
   after a pause; after 40003 the identical snapshot and settings are sent
   again; after 40001 the base is read again; after 55000 the script waits
   for an empty ledger again and then reads the base. Each state is counted.
5. ledger: pending work does not grow without bound. At every sample a
   table's pending segments are at most
   2 * ceil(2 * rate * (bound + sample interval)), where the inner 2 is the
   catch-up factor and the outer 2 is an allowance for the time a
   publication takes, on which the gate sets no bound. Pending bytes and the
   ledger relation's size are reported and not judged.
6. memory: the resident size of the publisher worker and of the server's
   backends is sampled and reported. The specs give no limit, so this
   invariant reports and decides nothing.
7. manifests: the current snapshot of each table holds no more manifests
   than `manifest_bound` says, the bound of module 05d for a table at the
   default properties of Iceberg's writer, which the owner chose as this
   gate item's limit. A reader of its own (PyIceberg) counts them at every
   row check and at the end.

A run also fails when it did not do what it declares: under 95% of the
declared rate, under 95% of the expected samples or checks, or a failed
sample or check; when a thread of the run ended with an exception or was
still running at the verdict; and when a count of the manifests never came.
An insert or a rewrite that has not answered after INSERT_TIMEOUT_S or
REWRITE_TIMEOUT_S is an error.

The rewrite is one standalone SELECT with `dry_run => false` (the call's
default is a dry run), pinned to `snapshot_id_resolved` of
`lakehouse.table_health(<table>)`, read with the table's ledger empty and its
writers held. A table that has had no publication has no base: no rewrite is
tried and the receipt says so. A rewrite that finds fewer small files than
`min_input_files` answers `noop`, which passes; each table must still have
one rewrite that replaced files.

Reported and not judged: insert commits per table per minute and segments per
publication; the publish and the rewrite duration with the medians of the
first and the last quarter of the run and their ratio; at each rewrite the
snapshot count and the size of the catalog's load-table reply, which carries
the table's metadata (the manifests of the current snapshot are counted
by the lake reader at every row check and at the end); and for each table
the largest age at a publication's start while another table was being
rewritten, since one worker publishes all tables in turn and waits behind a
rewrite.

The script refuses to start when `lock_timeout` or `statement_timeout` is
set for the run's role and database (an insert or a publish that waits
behind a rewrite could then fail by the setting), when a setting would
leave an invariant without
a judgement (see refusals()), when the server does not meet what the load
drill asks of it (the worker, `track_commit_timestamp`, server-wide
settings, the worker's role), and when the lake reader cannot read the empty
tables it has just created or count their manifests.

The lake reader is this file run with --lake-keys by a Python that has
PyIceberg and can reach the object store: --lake-python names the command
(default: this interpreter). With the fixture stack the store's endpoint is
the one inside the stack's network, so the command is usually a container
run on that network with this file mounted at the same path; a container's
input must be open (`docker run -i`) for the reader to be asked. The same
command runs the file with --lake-counts at every row check. The reader is
asked on its input, so the store's key is on no command line, where other
processes would read it, and the message of a read that did not answer
repeats none of it. The key is the fixture stack's public pair, or the two
named in the environment by MIXRUN_S3_ACCESS_KEY_ID and
MIXRUN_S3_SECRET_ACCESS_KEY: it is the argument of no option, and it
reaches the server through psql's input. A reader that gives no answer is
ended after ten minutes (an hour for the last read) and made again, twice;
what it started outside its own process, a container for one, is then not
ended by the script.

It creates remote tables mixrun.t0..tN (and the namespace if absent), local
tables mix_run_t0..tN, the wrapper mixrun_wrapper with its server, and the
record table and trigger mix_run_published, and drops them at the end. If a
run was killed, drop those by hand. It needs Python 3 and `psql`; the lake
reader needs PyIceberg with PyArrow.

The ages are an operational distribution over a sustained load, not timing
samples of a benchmark arm (RULES section 10). The run loads a machine for
its whole duration: reserve the machine first (RULES section 10.2) and give
the reservation to the receipt with --reservation-start, --reservation-end
and --also-ran.
"""

import argparse
import hashlib
import json
import math
import os
import re
import shlex
import subprocess
import sys
import threading
import time
import urllib.request

from publication_load_drill import (MIN_SHARE, Psql, ages_at_publish_start,
                                    as_measured, bound_seconds, catalog_prefix, delay_option,
                                    expected_policy, ledger_lags, literal,
                                    parse_ledger, publish_durations, rest,
                                    setting_seconds, settle_seconds,
                                    sleep_seconds, summarize, utc, within)

NAMESPACE = "mixrun"
LOCAL_PREFIX = "mix_run_t"
WRAPPER = "mixrun_wrapper"
SERVER = "mixrun_srv"
RECORD = "mix_run_published"
STRIDE = 10 ** 9                # keys of writer w: w * STRIDE + n
CATCH_UP = 2                    # a held writer catches up at most this fast
PUBLISH_ALLOWANCE = 2           # the ledger ceiling's factor for a publication's time
REWRITE_TRIES = 5
REWRITE_RETRY_S = 2
LAKE_TRIES = 3
LAKE_RETRY_S = 20
LAKE_COUNT_TIMEOUT_S = 600      # a count of the manifests not answered by then
INSERT_TIMEOUT_S = 300          # an insert not answered by then is an error
REWRITE_TIMEOUT_S = 1800        # a rewrite not answered by then is an error
# module 05d, "A bounded number of manifests": the defaults of Iceberg's writer
MANIFEST_MERGE_COUNT = 100              # commit.manifest.min-count-to-merge
MANIFEST_BIN_BYTES = 8 * 1024 * 1024    # commit.manifest.target-size-bytes
# what the specs name for the rewrite (module 08, "SQL and packaging")
REWRITE_RETRYABLE = {
    "55P03": "a busy local writer or publisher",
    "55000": "a pending staged segment",
    "40001": "a changed main",
    "40003": "a commit whose outcome could not be verified; retried with the same inputs",
}
REWRITE_DONE = ("replaced", "replayed")
# what the script does after each of those states (rewrite_step)
REWRITE_STEPS = {
    "55P03": "pause",   # a lock was busy: the same call again after a pause
    "40003": "same",    # outcome unknown: the identical snapshot and settings again
    "40001": "repin",   # the base moved or the snapshot was wrong: read the base again
    "55000": "drain",   # a segment is pending: wait for an empty ledger, then read again
}
TIMEOUTS = ("lock_timeout", "statement_timeout")
NOT_READ = "not read"
NOT_EXERCISED = [
    "A rewrite racing an append of its own table: the product refuses a rewrite"
    " while a segment is pending (55000) or a writer holds the table (55P03), so"
    " the script holds the table's writers and waits for an empty ledger first.",
    "Snapshot expiry and orphan-file removal: none runs, by the owner's decision"
    " of 2026-12-27. Snapshots and replaced files accumulate for the whole run,"
    " and the behaviour of a table under expiry is not shown.",
]
# process names the side log counts; a name absent here is not looked for
WATCHED = ("cc1", "cc1plus", "rustc", "cargo", "ninja", "meson", "make", "ld",
           "clang", "Runner.Worker", "pytest")

DOES_NOT_SHOW = {
    "rows": "Between two checks a row could be absent and return. The checks read"
            " through the extension; only the last one is compared with a reader of"
            " its own. A reader that pinned an older snapshot is not exercised, and"
            " neither are UPDATE, DELETE, a crash or a restart.",
    "publication_age": "How long a publication ran: the gate sets no bound on it."
                       " staged_at is the start of the inserting transaction, which"
                       " overstates the age a little. Rows inserted while their"
                       " table's writers were held do not exist, so the time around a"
                       " rewrite carries fewer segments.",
    "rewrite": "A rewrite that meets a pending append or a publication of the same"
               " table: the script holds the table's writers and waits for an empty"
               " ledger first, because the rewrite refuses otherwise. The checksum"
               " is of key and value as the extension reads them, not of the files'"
               " bytes. No snapshot is expired and no file removed, so what a"
               " rewrite leaves behind is not looked at, and neither is a table"
               " under expiry. A rewrite's duration, the snapshot count and the"
               " size of the catalog's reply are reported and not judged. A"
               f" rewrite that has not answered after {REWRITE_TIMEOUT_S} seconds"
               " is ended and fails the run.",
    "errors": "Errors the server logged without failing a statement, and publish"
              " failures that began and cleared between two samples of the status"
              " view.",
    "ledger": "Bytes are reported, not judged: the ceiling is in segments. The"
              " ceiling is the script's own, derived from the rate and the bound;"
              " the specs state none. Dead rows of the ledger relation are the"
              " server's autovacuum's to remove; its size is reported.",
    "memory": "Whether the growth, if any, is a leak: resident size includes shared"
              " memory a process has touched, and the specs give no limit. Nothing"
              " is judged.",
    "manifests": "Counted by a reader of its own at each row check and at the end,"
                 " not at each commit: the most between two counts is not seen."
                 " The bound is the one for a table at the default properties of"
                 " Iceberg's writer whose store answers in time. Manifests that"
                 " have to stay, a backlog and a slow store are not made here.",
}


def key(writer, n):
    return writer * STRIDE + n


def table_of(writer, tables):
    """The table a writer inserts into: the writers are dealt round."""
    return writer % tables


def checksum(pairs):
    """Order-independent checksum of (key, value) pairs: the sum over the rows
    of the first 15 hex digits of md5('<key>:<value>'). CHECKSUM_SQL is the
    same sum in SQL."""
    return sum(int(hashlib.md5(f"{k}:{v}".encode()).hexdigest()[:15], 16)
               for k, v in pairs)


CHECKSUM_SQL = ("coalesce(sum(('x' || substr(md5(id::text || ':' || val), 1, 15))"
                "::bit(60)::bigint::numeric), 0)")
WRONG_SQL = "count(*) FILTER (WHERE val IS DISTINCT FROM 'mix-' || id)"


def ledger_ceiling(rate, bound_s, sample_s):
    """The most pending segments a table may show at a sample."""
    return PUBLISH_ALLOWANCE * math.ceil(CATCH_UP * rate * (bound_s + sample_s))


def refusals(s):
    """Why a run with these settings must not start: each reason names an
    invariant that would be left without a judgement. Empty when it may."""
    out = []
    if s["duration_s"] <= 0 or s["rate"] <= 0:
        return ["the duration and the rate must be positive"]
    if s["tables"] < 1 or s["writers"] < s["tables"]:
        out.append("every table needs a writer: --writers must be at least --tables"
                   " (rows, ledger)")
    if s["sleep_s"] < 2:
        out.append("at a worker sleep of one second the bound leaves no time beyond"
                   " the worker's own floor; set lakehouse.publish_max_lag to 2 or"
                   " more (publication_age)")
    if s["duration_s"] < 2 * s["bound_s"]:
        out.append(f"the run is shorter than twice the bound of {s['bound_s']}s:"
                   " too few publications to judge (publication_age)")
    if s["rewrite_interval_s"] <= s["bound_s"] + 30:
        out.append("a rewrite waits up to the bound and 30 s for an empty ledger;"
                   " --rewrite-interval must be longer than that (rewrite)")
    elif s["rewrite_interval_s"] * 2 > s["duration_s"]:
        out.append("--rewrite-interval is over half the run: a table could end"
                   " without a rewrite that replaced files (rewrite)")
    if s["check_interval_s"] * 2 > s["duration_s"]:
        out.append("--check-interval is over half the run: fewer than two row"
                   " checks (rows)")
    if s["sample_interval_s"] > s["bound_s"]:
        out.append("--sample-interval is longer than the bound: pending work would"
                   " be sampled less than once per publication (ledger)")
    if s["rate"] * s["duration_s"] >= STRIDE:
        out.append(f"a writer would insert {STRIDE} keys or more: the key ranges of"
                   " two writers would meet (rows)")
    return out


def extensions_of(answer):
    """{name: version} from psql's name|version lines."""
    return dict(line.split("|") for line in answer.splitlines())


def extension_refusal(extensions, managed):
    """Why the run cannot start with these extensions, or None. The fork has its
    managed tables in `lakehouse`, the stock package in `lakehouse_managed`."""
    if "lakehouse" not in extensions:
        return "the lakehouse extension is not installed in this database"
    if not managed:
        return ("this database has no managed tables: on the stock package run"
                " CREATE EXTENSION lakehouse_managed CASCADE")
    return None


def run_ddl(catalog, warehouse, s3_endpoint, access_key, secret_key):
    """The statements for the run's own objects, before its tables: the
    wrapper and its server, and a record table with a trigger that copies
    into it each ledger row the publisher has published for one of the run's
    tables. Every object named here is one the script made."""
    return f"""            CREATE FOREIGN DATA WRAPPER {WRAPPER}
                HANDLER lakehouse.lakehouse_fdw_handler;
            CREATE SERVER {SERVER} FOREIGN DATA WRAPPER {WRAPPER}
                OPTIONS (endpoint {literal(catalog)},
                         warehouse {literal(warehouse)},
                         s3_endpoint {literal(s3_endpoint)});
            CREATE USER MAPPING FOR CURRENT_USER SERVER {SERVER}
                OPTIONS (s3_access_key {literal(access_key)},
                         s3_secret_key {literal(secret_key)});
            CREATE TABLE public.{RECORD} (relid oid, snapshot_id bigint,
                staged_at timestamptz, row_count bigint,
                publish_started timestamptz DEFAULT now());
            CREATE FUNCTION public.{RECORD}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF OLD.relid IN (SELECT c.oid FROM pg_catalog.pg_class c
                                  WHERE c.relnamespace = 'public'::regnamespace
                                    AND c.relname LIKE '{LOCAL_PREFIX}%') THEN
                    INSERT INTO public.{RECORD} VALUES (OLD.relid,
                        OLD.published_snapshot_id, OLD.staged_at, OLD.row_count);
                END IF;
                RETURN NULL;
            END $$;
            CREATE TRIGGER {RECORD} AFTER DELETE ON
                lakehouse.lakehouse_delta_segments
                FOR EACH ROW WHEN (OLD.published) EXECUTE FUNCTION public.{RECORD}();
"""


def table_ddl(relation, remote, server, delay_s):
    """The statements that make one of the run's tables.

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


def rewrite_statement(relation, pin):
    """The one statement that rewrites a table's small files.

    The server accepts the call only as a direct function scan of a client's
    own SELECT whose select list holds plain columns (or row_to_json of the
    row) and whose arguments are constants: an expression over a column, such
    as coalesce(), makes it "cannot be executed from a function or procedure".
    A NULL new_snapshot therefore arrives as an empty field. dry_run defaults
    to true.
    """
    return ("SELECT status, files_in, files_out, new_snapshot"
            f" FROM lakehouse.rewrite_data_files('{relation}',"
            f" snapshot_id => {int(pin)}, dry_run => false)")


def judge_row_check(check):
    """One read of one table during the run.

    check: {"table", "writers": {w: (rows, distinct, min_n, max_n)} as read,
    "bounds": {w: (lo, hi)} for the table's writers, "wrong_values"}.
    lo is the count of inserts acknowledged before the read began, hi the
    count started when it ended.
    """
    reasons = []
    name = check["table"]
    seen = check["writers"]
    for w in sorted(set(seen) - set(check["bounds"])):
        reasons.append(f"{name}: rows with keys of writer {w}, which does not write"
                       " to this table")
    for w, (lo, hi) in sorted(check["bounds"].items()):
        rows, distinct, min_n, max_n = seen.get(w, (0, 0, None, None))
        if rows != distinct:
            reasons.append(f"{name}: writer {w} has {rows} rows but {distinct}"
                           " distinct keys (a doubled row)")
        if distinct and (min_n != 0 or max_n != distinct - 1):
            reasons.append(f"{name}: writer {w} has {distinct} distinct keys from"
                           f" {min_n} to {max_n}, not 0 to {distinct - 1} (a lost row)")
        if not lo <= distinct <= hi:
            reasons.append(f"{name}: writer {w} has {distinct} keys; {lo} inserts"
                           f" were acknowledged before the read and {hi} started by"
                           " its end")
    if check["wrong_values"]:
        reasons.append(f"{name}: {check['wrong_values']} rows do not carry their value")
    return reasons


def judge_final_rows(final):
    """The last read of one table, with nothing pending and no writer running.

    final: {"table", "inserted": {w: n}, "table_side": side, "lake_side": side
    or None}; a side is {"writers": {w: (rows, distinct, min_n, max_n)},
    "wrong_values", "rows", "checksum"}.
    """
    reasons = []
    name = final["table"]
    sides = [("the table", final["table_side"])]
    if final["lake_side"] is None:
        reasons.append(f"{name}: the lake was not read")
    else:
        sides.append(("the lake", final["lake_side"]))
    for label, side in sides:
        exact = {w: (n, n) for w, n in final["inserted"].items()}
        reasons += [f"{label}: {r}" for r in judge_row_check(
            {"table": name, "writers": side["writers"], "bounds": exact,
             "wrong_values": side["wrong_values"]})]
        if side["rows"] != sum(final["inserted"].values()):
            reasons.append(f"{label}: {name} has {side['rows']} rows,"
                           f" {sum(final['inserted'].values())} were inserted")
    if len(sides) == 2 and (final["table_side"]["checksum"]
                            != final["lake_side"]["checksum"]):
        reasons.append(f"{name}: the checksum of the table's rows is not the lake's")
    return reasons


def expected_checks(duration_s, interval_s, tables):
    """Row checks a run should make: one round per interval after the first,
    less the one the end of the inserting may cut off."""
    return max(0, int(duration_s / interval_s) - 1) * tables


def judge_rows(checks, finals, expected_checks, check_errors):
    reasons = []
    for check in checks:
        reasons += judge_row_check(check)
    for final in finals:
        reasons += judge_final_rows(final)
    if not finals:
        reasons.append("no final read was made")
    if len(checks) < MIN_SHARE * expected_checks:
        reasons.append(f"only {len(checks)} of about {expected_checks} row checks"
                       " were made")
    if check_errors:
        reasons.append(f"{check_errors} row checks failed to run")
    return reasons


def judge_publication_age(per_table, bound_s):
    """The load drill's timing verdict, for every table.

    per_table: {name: {"start_ages": [...], "unpublished_at_end": n,
    "without_commit_time": n, "published_rows": n, "inserted": n}}.
    """
    reasons = []
    for name, t in sorted(per_table.items()):
        ages = t["start_ages"]
        if not ages:
            reasons.append(f"{name}: no segment was published")
        elif not within(ages, bound_s):
            reasons.append(f"{name}: a publication started {as_measured(max(ages))}s after a"
                           f" segment it took was staged, over the bound of {bound_s}s")
        if t["unpublished_at_end"]:
            reasons.append(f"{name}: {t['unpublished_at_end']} segments were still"
                           " unpublished at the end")
        if t["without_commit_time"]:
            reasons.append(f"{name}: {t['without_commit_time']} published segments"
                           " have no commit time")
        if t["published_rows"] != t["inserted"]:
            reasons.append(f"{name}: {t['published_rows']} rows are in published"
                           f" segments, {t['inserted']} were inserted")
    return reasons


def judge_rewrite(r):
    """One rewrite that returned an answer.

    r: {"table", "status", "files_in", "files_out", "new_snapshot",
    "before": (rows, checksum, files), "after": (rows, checksum, files)}.
    """
    reasons = []
    name = r["table"]
    (rows0, sum0, files0), (rows1, sum1, files1) = r["before"], r["after"]
    if rows0 != rows1:
        reasons.append(f"{name}: {rows0} rows before a rewrite, {rows1} after")
    if sum0 != sum1:
        reasons.append(f"{name}: the checksum of the rows changed over a rewrite")
    if files1 > files0:
        reasons.append(f"{name}: {files0} data files before a rewrite, {files1} after")
    if r["status"] in REWRITE_DONE:
        if r["new_snapshot"] is None:
            reasons.append(f"{name}: a rewrite answered '{r['status']}' without a"
                           " new snapshot")
        if not 0 < r["files_out"] < r["files_in"]:
            reasons.append(f"{name}: a rewrite replaced {r['files_in']} files by"
                           f" {r['files_out']}")
        elif files1 != files0 - r["files_in"] + r["files_out"]:
            reasons.append(f"{name}: a rewrite of {r['files_in']} files into"
                           f" {r['files_out']} left {files1} of {files0}")
    elif r["status"] == "noop":
        if r["new_snapshot"] is not None or files1 != files0:
            reasons.append(f"{name}: a rewrite answered 'noop' and the table changed")
    else:
        reasons.append(f"{name}: a rewrite answered '{r['status']}'")
    return reasons


def judge_rewrites(rewrites, tables, undrained):
    """Every rewrite, and that every table had one that replaced files.

    undrained: how often a table's ledger was not empty within the bound and
    30 s after its writers were held, so that no rewrite was tried.
    """
    reasons = []
    for r in rewrites:
        reasons += judge_rewrite(r)
    for name in tables:
        if not any(r["table"] == name and r["status"] in REWRITE_DONE
                   for r in rewrites):
            reasons.append(f"{name}: no rewrite replaced files")
    if undrained:
        reasons.append(f"{undrained} times a table's ledger was not empty within the"
                       " bound and 30 s after its writers were held")
    return reasons


def judge_errors(e):
    """e: {"insert_errors": {sqlstate: n}, "rewrite_errors": {sqlstate: n},
    "rewrites_given_up": n, "publish_failure_samples": n,
    "publish_sqlstates": [...], "sample_errors": n}."""
    reasons = []
    for state, n in sorted(e["insert_errors"].items()):
        reasons.append(f"{n} inserts failed with {state}")
    for state, n in sorted(e["rewrite_errors"].items()):
        if state not in REWRITE_RETRYABLE:
            reasons.append(f"{n} rewrites failed with {state}, which the specs do"
                           " not name for a rewrite")
    if e["rewrites_given_up"]:
        reasons.append(f"{e['rewrites_given_up']} rewrites still failed after"
                       f" {REWRITE_TRIES} tries")
    if e["publish_failure_samples"]:
        states = ", ".join(sorted(e["publish_sqlstates"])) or "no state recorded"
        reasons.append(f"{e['publish_failure_samples']} samples showed a failed"
                       f" publish ({states})")
    if e["sample_errors"]:
        reasons.append(f"{e['sample_errors']} samples failed to run")
    return reasons


def judge_ledger(pending, ceiling, expected_samples):
    """pending: {table: [pending segments at each sample]}."""
    reasons = []
    for name, values in sorted(pending.items()):
        if len(values) < MIN_SHARE * expected_samples:
            reasons.append(f"{name}: only {len(values)} of about {expected_samples}"
                           " samples were taken")
        if values and max(values) > ceiling:
            reasons.append(f"{name}: {max(values)} segments were pending at a"
                           f" sample, over the ceiling of {ceiling}")
        if values and max(values) <= 0:
            reasons.append(f"{name}: no sample showed pending work")
    if not pending:
        reasons.append("no table was sampled")
    return reasons


def quarters(values):
    """The maximum of the first and of the last quarter of a series: reported
    beside the ceiling, to show a drift the ceiling does not catch."""
    if len(values) < 4:
        return None
    q = len(values) // 4
    return {"first_quarter_max": max(values[:q]), "last_quarter_max": max(values[-q:])}


def memory_report(samples):
    """samples: [{"publisher_kb": n or None, "backends_kb": n}], in time
    order. Reported only: the specs give no limit."""
    pub = [s["publisher_kb"] for s in samples if s["publisher_kb"] is not None]
    back = [s["backends_kb"] for s in samples]
    if not samples:
        return {"samples": 0, "note": "the server's processes could not be read"
                                      " (not on this machine, or not permitted)"}
    out = {"samples": len(samples),
           "backends_kb": {"first": back[0], "last": back[-1], "max": max(back)}}
    if pub:
        out["publisher_kb"] = {"first": pub[0], "last": pub[-1], "max": max(pub),
                               **(quarters(pub) or {})}
    return out


def judge_load(inserted, planned, sample_count, expected_samples):
    reasons = []
    if inserted < MIN_SHARE * planned:
        reasons.append(f"{inserted} rows were inserted, under {MIN_SHARE:.0%} of the"
                       f" {planned} the declared rate gives")
    if sample_count < MIN_SHARE * expected_samples:
        reasons.append(f"only {sample_count} of about {expected_samples} samples"
                       " were taken")
    return reasons


def process_report(counts, samples):
    """The side log in words that claim no more than it saw."""
    if not samples:
        return {"samples": 0, "note": "no process sample was taken"}
    out = {"samples": samples, "names_looked_for": list(WATCHED), "seen": {}}
    for name in WATCHED:
        n = counts.get(name, 0)
        if n:
            out["seen"][name] = f"in {n} of {samples} samples"
    absent = [name for name in WATCHED if not counts.get(name, 0)]
    out["not_seen"] = f"no process named {', '.join(absent)} in {samples} samples"
    out["note"] = ("names only, sampled; a process with another name, or one that"
                   " ran between two samples, is not in this log")
    return out


def timeout_refusals(values):
    """Why a run must not start with these timeouts, as pg_settings gives
    them for the run's role and database ('0' is off). With one set, an
    insert that waits behind a rewrite can fail with 55P03 or 57014 and the
    worker can record a failed publish, and either would be the setting's
    doing, not the product's."""
    out = []
    for name in TIMEOUTS:
        value = values.get(name)
        if value is None:
            out.append(f"{name} could not be read (errors)")
        elif value.strip() != "0":
            out.append(f"{name} is {value.strip()} ms for this role and database:"
                       " a wait behind a rewrite could then fail an insert or a"
                       " publish; set it to 0 (errors)")
    return out


def rewrite_step(state):
    """What follows a failed rewrite: 'pause', 'same', 'repin' or 'drain'
    (REWRITE_STEPS), or None for a state that ends the attempt."""
    return REWRITE_STEPS.get(state)


def median(values):
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def trend(points):
    """A duration over the run: the medians of the first and of the last
    quarter of the (time, seconds) points in time order, and their ratio.
    Reported only. Under eight points there is no quarter of two."""
    values = [v for _, v in sorted(points)]
    out = {"count": len(values)}
    if len(values) < 8:
        out["note"] = "fewer than eight values: no quarters compared"
        return out
    q = len(values) // 4
    first, last = median(values[:q]), median(values[-q:])
    out.update({"first_quarter_median_s": round(first, 3),
                "last_quarter_median_s": round(last, 3),
                "last_over_first": round(last / first, 2) if first > 0 else None})
    return out


def commits_per_minute(segments, seconds):
    """Insert commits of one table per minute: each makes one segment. The
    size of a publication's note, and so of the table's metadata, depends on
    the segments per publication, which this rate and the delay decide."""
    return round(segments * 60.0 / seconds, 1) if seconds > 0 else None


def publish_points(ledger_rows):
    """(start in s, duration in s) of each publishing transaction (one xmin)
    whose commit time is known."""
    spans = {xmin: (start_ms / 1000.0, (commit_ms - start_ms) / 1000.0)
             for _, _, commit_ms, xmin, start_ms in ledger_rows
             if commit_ms is not None}
    return sorted(spans.values())


def segments_per_publish(ledger_rows):
    """How many segments each publishing transaction took: min, median, max."""
    counts = {}
    for _, _, _, xmin, _ in ledger_rows:
        counts[xmin] = counts.get(xmin, 0) + 1
    if not counts:
        return {"publishes": 0}
    values = list(counts.values())
    return {"publishes": len(values), "min": min(values),
            "median": median(values), "max": max(values)}


def metadata_facts(raw):
    """From the catalog's load-table reply: the snapshot count and the reply's
    size in bytes. The reply carries the table's metadata, so its size stands
    for the metadata file's; the file itself is not read."""
    body = json.loads(raw)
    return {"snapshots": len(body["metadata"].get("snapshots", [])),
            "load_table_reply_bytes": len(raw),
            "manifests": NOT_READ + " (the lake reader counts them at each row check"
                                  " and at the end)"}


def ages_by_window(points, windows, tail_s):
    """A table's ages at publication start, split by whether the publication
    started while another table was being rewritten.

    points: [(publication start in s, age in s)]; windows: [(from, to)] of the
    rewrite calls on OTHER tables; a publication counts as inside up to tail_s
    after a window, because one worker publishes all tables in turn and waits
    behind a rewrite. Reported only."""
    inside, outside = [], []
    for at, age in points:
        hit = any(lo <= at <= hi + tail_s for lo, hi in windows)
        (inside if hit else outside).append(age)
    out = {"windows": len(windows),
           "in_windows": {"count": len(inside),
                          "max_s": round(max(inside), 2) if inside else None},
           "outside": {"count": len(outside),
                       "max_s": round(max(outside), 2) if outside else None}}
    out["rise_s"] = (round(max(inside) - max(outside), 2)
                     if inside and outside else None)
    return out


def verdicts(parts):
    """parts: {invariant: reasons or None}; None marks one that only reports.
    Returns the receipt's invariants and the overall verdict."""
    out = {}
    for name, reasons in parts.items():
        entry = {"does_not_show": DOES_NOT_SHOW[name]} if name in DOES_NOT_SHOW else {}
        if reasons is None:
            out[name] = {"verdict": "REPORTED, NOT JUDGED", "reasons": [], **entry}
        else:
            out[name] = {"verdict": "PASS" if not reasons else "FAIL",
                         "reasons": reasons, **entry}
    failed = any(v["verdict"] == "FAIL" for v in out.values())
    return out, "FAIL" if failed else "PASS"


def parse_writers(text):
    """psql's `writer|rows|distinct|min_n|max_n` lines as a dict."""
    out = {}
    for line in text.splitlines():
        w, rows, distinct, min_n, max_n = (int(x) for x in line.split("|"))
        out[w] = (rows, distinct, min_n, max_n)
    return out


WRITERS_SQL = (f"SELECT id / {STRIDE}, count(*), count(DISTINCT id),"
               f" min(id % {STRIDE}), max(id % {STRIDE}) FROM {{table}} GROUP BY 1")


def side_of(pairs):
    """A side of the final comparison from (key, value) pairs."""
    by_writer = {}
    wrong = 0
    for k, v in pairs:
        by_writer.setdefault(k // STRIDE, []).append(k % STRIDE)
        wrong += v != f"mix-{k}"
    return {"writers": {w: (len(ns), len(set(ns)), min(ns), max(ns))
                        for w, ns in by_writer.items()},
            "wrong_values": wrong, "rows": len(pairs), "checksum": checksum(pairs)}


# ---- the store's key: on no command line ----

KEY_VARIABLES = ("MIXRUN_S3_ACCESS_KEY_ID", "MIXRUN_S3_SECRET_ACCESS_KEY")
FIXTURE_KEY = ("lakehouse-test", "lakehouse-test-password")   # public, in the fixture


def store_key(environ):
    """(access key id, secret key) of the store: the fixture stack's public
    pair, or the two the environment names. One named alone, or named
    without a value, refuses the run before it has made anything."""
    named = [environ.get(name) for name in KEY_VARIABLES]
    if named == [None, None]:
        return FIXTURE_KEY
    if not all(named):
        raise SystemExit("refused: name the store's key with both"
                         f" {KEY_VARIABLES[0]} and {KEY_VARIABLES[1]}, each with a"
                         " value, or with neither")
    return tuple(named)


# ---- the lake reader: this file, run by a Python that has PyIceberg ----

def lake_request():
    """What the run asked of the lake reader, {"properties", "tables"}: JSON
    on its input, so that the store's key is on no command line."""
    return json.loads(sys.stdin.read())


def store_properties(properties):
    """What the lake reader needs to open files with the store's own keys.

    A catalog may tell PyIceberg to have it sign each request. The fixture's
    does, and under load such a request is refused now and then with "Access
    Denied", which would say nothing about the rows."""
    out = {k: v for k, v in properties.items()
           if k.startswith("s3.") and not k.startswith("s3.signer")}
    out.setdefault("s3.region", "us-east-1")
    out["py-io-impl"] = "pyiceberg.io.pyarrow.PyArrowFileIO"
    return out


def lake_table(catalog, properties, name):
    """A remote table whose files the reader opens with the store's own keys."""
    from pyiceberg.io import load_file_io           # only the lake reader needs it
    table = catalog.load_table(f"{NAMESPACE}.{name}")
    table.io = load_file_io(store_properties(properties), table.metadata.location)
    return table


def manifest_lengths(table):
    """The lengths in the list of the manifests of the table's current
    snapshot; none when the table has no snapshot."""
    current = table.current_snapshot()
    if not current:
        return []
    return [m.manifest_length for m in current.manifests(table.io)]


def lake_keys():
    """Prints, as JSON, a side for each named remote table."""
    spec = lake_request()
    from pyiceberg.catalog import load_catalog      # only this mode needs it
    catalog = load_catalog("mixrun", **spec["properties"])
    out = {}
    for name in spec["tables"]:
        table = lake_table(catalog, spec["properties"], name)
        rows = table.scan(selected_fields=("id", "val")).to_arrow()
        side = side_of(list(zip(rows.column("id").to_pylist(),
                                rows.column("val").to_pylist())))
        side["writers"] = {str(w): v for w, v in side["writers"].items()}
        try:
            lengths = manifest_lengths(table)
            side["manifests"] = len(lengths)
            side["manifest_bytes"] = sum(lengths)
            side["snapshots"] = len(table.metadata.snapshots)
        except Exception:                           # reported only, never judged
            side["manifests"] = side["manifest_bytes"] = side["snapshots"] = None
        out[name] = side
    print(json.dumps(out))
    return 0


def lake_counts_of():
    """Prints, as JSON, the current snapshot's count of manifests and their
    bytes for each named remote table. A table that cannot be counted is an
    error, where lake_keys leaves a blank: the run judges these counts."""
    spec = lake_request()
    from pyiceberg.catalog import load_catalog      # only this mode needs it
    catalog = load_catalog("mixrun", **spec["properties"])
    out = {}
    for name in spec["tables"]:
        lengths = manifest_lengths(lake_table(catalog, spec["properties"], name))
        out[name] = {"manifests": len(lengths), "manifest_bytes": sum(lengths)}
    print(json.dumps(out))
    return 0


def read_lake(command, properties, names):
    """Runs the lake reader; a dict of sides, or raises RuntimeError."""
    spec = json.dumps({"properties": properties, "tables": names})
    done = subprocess.run(command + [os.path.abspath(__file__), "--lake-keys"],
                          input=spec, capture_output=True, text=True, timeout=3600)
    if done.returncode != 0:
        raise RuntimeError("the lake reader failed: " + done.stderr.strip()[-400:])
    out = json.loads(done.stdout)
    for side in out.values():
        side["writers"] = {int(w): tuple(v) for w, v in side["writers"].items()}
    return out


def lake_counts(command, properties, names):
    """{table: {"manifests", "manifest_bytes"}} of the current snapshots, by
    the lake reader; raises RuntimeError."""
    spec = json.dumps({"properties": properties, "tables": names})
    script = [os.path.abspath(__file__), "--lake-counts"]
    done = subprocess.run(command + script, input=spec, capture_output=True,
                          text=True, timeout=LAKE_COUNT_TIMEOUT_S)
    if done.returncode != 0:
        raise RuntimeError("the lake reader failed: " + done.stderr.strip()[-400:])
    return json.loads(done.stdout)


def read_lake_patiently(read, say, sleep, what="a last lake read"):
    """(answer, failed reads): a read that failed is made again, three in all.
    Only a read without an answer is repeated; the rows it returns are not."""
    for failed in range(LAKE_TRIES):
        try:
            return read(), failed
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as err:
            say(f"{what} failed: {err}")
        if failed + 1 < LAKE_TRIES:
            sleep(LAKE_RETRY_S)
    return {}, LAKE_TRIES


# ---- manifests (module 05d, "A bounded number of manifests") ----

def manifest_bound(manifest_bytes):
    """The most manifests the current snapshot of a table at the default
    properties of Iceberg's writer holds: one merge short of
    MANIFEST_MERGE_COUNT in the newest bin, then two for each bin of
    MANIFEST_BIN_BYTES behind it, and one less."""
    bins = math.ceil(manifest_bytes / MANIFEST_BIN_BYTES)
    return MANIFEST_MERGE_COUNT - 1 + 2 * bins - 1


def judge_manifests(counts, tables, failures):
    """Why the manifests are not shown to be bounded: every table needs a
    count, no count may lie above manifest_bound of its own bytes, and no
    count may have gone without an answer.

    counts: {table: [{"at_s", "manifests", "manifest_bytes"}]}; failures: how
    many counts gave no answer."""
    out = []
    for name in tables:
        samples = counts.get(name) or []
        if not samples:
            out.append(f"{name}: the lake's manifests were not counted")
        for sample in samples:
            bound = manifest_bound(sample["manifest_bytes"])
            if sample["manifests"] > bound:
                out.append(f"{name}: {sample['manifests']} manifests of"
                           f" {sample['manifest_bytes']} bytes at"
                           f" {sample['at_s']} s, above the bound of {bound}")
    if failures:
        out.append(f"{failures} counts of the lake's manifests gave no answer")
    return out


def run_guarded(body, name, ended, lock):
    """Runs a thread's body. An exception it lets out is written to `ended`
    under its name, so that the run fails and says why."""
    try:
        body()
    except Exception as err:                       # a thread must not end unmarked
        with lock:
            ended.append(f"{name}: {type(err).__name__}: {err}")


def judge_threads(ended, alive):
    """Why the other verdicts may stand on nothing: a thread of the run that
    ended with an exception, or one still running when the verdict is made.

    ended: what run_guarded wrote; alive: the names of those still running."""
    return ([f"a thread of the run ended early: {text}" for text in ended]
            + [f"the {name} thread was still running at the verdict"
               for name in alive])


def verdict_parts(state):
    """{invariant: reasons or None} from what the run collected; None marks
    one that only reports. The threads invariant and the declared load have
    no entry in DOES_NOT_SHOW: they say whether the run was made at all."""
    names = state["names"]
    return {
        "rows": judge_rows(state["checks"], state["finals"],
                           state["expected_checks"], state["check_errors"]),
        "publication_age": judge_publication_age(state["per_table"],
                                                 state["bound_s"]),
        "rewrite": judge_rewrites(state["rewrites"], names, state["undrained"]),
        "errors": judge_errors({
            "insert_errors": state["insert_errors"],
            "rewrite_errors": state["rewrite_errors"],
            "rewrites_given_up": state["rewrites_given_up"],
            "publish_failure_samples": state["publish_failure_samples"],
            "publish_sqlstates": state["publish_sqlstates"],
            "sample_errors": state["sample_errors"]}),
        "ledger": sum((judge_ledger({name: state["pending"][name]},
                                    state["ceilings"][name],
                                    state["expected_samples"])
                       for name in names), []),
        "manifests": judge_manifests(state["manifests"], names,
                                     state["lake_counts_missing"]),
        "threads": judge_threads(state["ended"], state["alive"]),
        "memory": None,
        "declared_load": judge_load(state["rows_inserted"], state["rows_planned"],
                                    state["samples"], state["expected_samples"]),
    }


def manifest_report(counts):
    """Per table: its counts, the most manifests among them, when, and the
    bound at that count."""
    out = {}
    for name, samples in counts.items():
        if not samples:
            out[name] = {"samples": 0}
            continue
        top = max(samples, key=lambda s: s["manifests"])
        out[name] = {"samples": len(samples), "max_manifests": top["manifests"],
                     "at_s": top["at_s"],
                     "bound_at_max": manifest_bound(top["manifest_bytes"]),
                     "max_manifest_bytes": max(s["manifest_bytes"] for s in samples)}
    return out


def sqlstate_of(stderr):
    """The SQLSTATE in psql's message at VERBOSITY=sqlstate, or 'unknown'."""
    found = re.search(r"(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5})\b", stderr)
    return found.group(1) if found else "unknown"


class Sql(Psql):
    """The drill's psql runner, with the SQLSTATE of a failure."""

    def attempt(self, sql, timeout=None):
        """(output, None) or (None, sqlstate) of one statement. Raises
        subprocess.TimeoutExpired when it is not answered in `timeout` seconds,
        INSERT_TIMEOUT_S unless given."""
        done = subprocess.run(
            self.base + ["-tAq", "-v", "VERBOSITY=sqlstate", "-f", "-"],
            input=sql, text=True, capture_output=True, env=self.env,
            timeout=INSERT_TIMEOUT_S if timeout is None else timeout)
        if done.returncode == 0:
            return done.stdout.strip(), None
        return None, sqlstate_of(done.stderr)


def rss_kb(pid):
    """A postgres process's resident size in kB, or None."""
    try:
        with open(f"/proc/{pid}/comm", encoding="ascii") as f:
            if not f.read().startswith("postgres"):
                return None
        with open(f"/proc/{pid}/status", encoding="ascii") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        pass
    return None


def watched_now():
    """The watched names that have a process now, or None off Linux."""
    seen = set()
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return None
    for pid in pids:
        try:
            with open(f"/proc/{pid}/comm", encoding="utf-8", errors="replace") as f:
                name = f.read().strip()
        except OSError:
            continue
        if name in WATCHED:
            seen.add(name)
    return seen


def probe_metadata(uri, prefix, name):
    """metadata_facts of one remote table, or the reason it was not read."""
    try:
        with urllib.request.urlopen(
                f"{uri}/v1/{prefix}/namespaces/{NAMESPACE}/tables/{name}",
                timeout=30) as reply:
            return metadata_facts(reply.read())
    except (OSError, ValueError, KeyError) as err:
        return {"snapshots": NOT_READ, "load_table_reply_bytes": NOT_READ,
                "manifests": NOT_READ, "reason": type(err).__name__}


def create_remote(uri, prefix, names):
    """Creates the remote tables; returns whether it created the namespace."""
    status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces",
                     {"namespace": [NAMESPACE], "properties": {}})
    if status not in (200, 201, 409):
        raise SystemExit(f"namespace create: HTTP {status}")
    created_namespace = status != 409
    made = []
    for name in names:
        status, _ = rest(uri, "POST", f"/v1/{prefix}/namespaces/{NAMESPACE}/tables", {
            "name": name,
            "schema": {"type": "struct", "fields": [
                {"id": 1, "name": "id", "type": "long", "required": False},
                {"id": 2, "name": "val", "type": "string", "required": False}]},
            "properties": {"format-version": "2"},
            "write": {"order": {"order-id": 0, "fields": []}}})
        if status != 200:
            drop_remote(uri, prefix, made, created_namespace)
            raise SystemExit(f"create of {NAMESPACE}.{name}: HTTP {status} (409: it"
                             " exists; another run may be going, or one left it)")
        made.append(name)
    return created_namespace


def drop_remote(uri, prefix, names, drop_namespace):
    done = True
    for name in names:
        status, _ = rest(uri, "DELETE",
                         f"/v1/{prefix}/namespaces/{NAMESPACE}/tables/{name}?purge=true")
        done = done and status in (204, 404)
    if drop_namespace:
        status, _ = rest(uri, "DELETE", f"/v1/{prefix}/namespaces/{NAMESPACE}")
        done = done and status in (204, 404)
    return done


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["--lake-keys"]:
        return lake_keys()
    if argv[:1] == ["--lake-counts"]:
        return lake_counts_of()
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--duration", type=int, default=24 * 3600,
                    help="seconds of inserting (default 86400; the trial passes 3600)")
    ap.add_argument("--tables", type=int, default=2)
    ap.add_argument("--writers", type=int, default=2,
                    help="dealt round over the tables (default 2)")
    ap.add_argument("--rate", type=float, default=2.5,
                    help="insert transactions per second of each writer (default 2.5)")
    ap.add_argument("--delay", type=int,
                    help="publish_max_delay of the run's tables in seconds (default:"
                         " none, the tables follow the instance)")
    ap.add_argument("--rewrite-interval", type=int, default=1800,
                    help="seconds between two rewrites of one table (default 1800)")
    ap.add_argument("--sample-interval", type=int, default=5,
                    help="seconds between samples of status, ledger and memory")
    ap.add_argument("--check-interval", type=int, default=300,
                    help="seconds between row checks of every table (default 300)")
    ap.add_argument("--dbname", default=os.environ.get("PGDATABASE", "postgres"))
    ap.add_argument("--psql", default=os.environ.get("PSQL", "psql"))
    ap.add_argument("--catalog", default="http://localhost:8181/catalog")
    ap.add_argument("--s3", default="http://localhost:9000")
    ap.add_argument("--warehouse", default="smoke")
    ap.add_argument("--lake-python", default=sys.executable,
                    help="the command that runs this file as the lake reader: a"
                         " Python with PyIceberg that can reach the store. The"
                         " reader is asked on its input, so a command that starts"
                         " a container keeps it open: docker run -i")
    ap.add_argument("--lake-property", action="append", default=[],
                    help="name=value for PyIceberg's catalog, replacing a default;"
                         " repeat for each")
    ap.add_argument("--commit", default="unknown")
    ap.add_argument("--build", default="unknown",
                    help="the build type, for the receipt")
    ap.add_argument("--fixture", action="append", default=[])
    ap.add_argument("--reservation-start", default="not given",
                    help="the reservation's start in UTC (RULES section 10.2)")
    ap.add_argument("--reservation-end", default="not given",
                    help="its expected end in UTC; the holder corrects it at the end")
    ap.add_argument("--also-ran", action="append", default=[],
                    help="what else the holder saw running; repeat for each")
    ap.add_argument("--receipt", help="write the receipt as JSON to this path; a"
                                      " .progress file beside it is rewritten at"
                                      " every row check")
    args = ap.parse_args(argv)
    access_key, secret_key = store_key(os.environ)
    table_delay = delay_option(args.delay)

    db = Sql(args.psql, args.dbname)
    extensions = extensions_of(db.value(
        "SELECT extname, extversion FROM pg_extension"
        " WHERE extname IN ('lakehouse', 'lakehouse_managed') ORDER BY extname"))
    refused = extension_refusal(extensions, db.value(
        "SELECT to_regclass('lakehouse.managed_tables') IS NOT NULL") == "t")
    if refused:
        raise SystemExit(refused)
    if db.value("SELECT count(*) FROM pg_stat_activity"
                " WHERE backend_type = 'lakehouse publisher'"
                " AND datname = current_database()") == "0":
        raise SystemExit("no lakehouse publisher worker serves this database")
    if db.value("SHOW track_commit_timestamp") != "on":
        raise SystemExit("the run needs track_commit_timestamp = on")
    if db.value("SELECT count(*) FROM pg_stat_activity"
                " WHERE backend_type = 'lakehouse publisher'"
                " AND datname = current_database() AND usesysid IS DISTINCT FROM"
                " (SELECT oid FROM pg_roles WHERE rolname = current_user)") != "0":
        raise SystemExit("run as the role the publisher worker runs as")
    instance_delay_s = setting_seconds(db, "lakehouse.publish_max_delay")
    publish_database = db.value("SHOW lakehouse.publish_database")
    lag_s = setting_seconds(db, "lakehouse.publish_max_lag")
    delay_s, delay_source = expected_policy(args.delay, instance_delay_s)
    bound_s = bound_seconds(delay_s, lag_s, instance_delay_s)
    settings = {
        "duration_s": args.duration, "tables": args.tables, "writers": args.writers,
        "rate": args.rate, "bound_s": bound_s,
        "sleep_s": sleep_seconds(delay_s, lag_s, instance_delay_s),
        "rewrite_interval_s": args.rewrite_interval,
        "sample_interval_s": args.sample_interval,
        "check_interval_s": args.check_interval,
    }
    timeouts = dict(line.split("|") for line in db.value(
        "SELECT name, setting FROM pg_settings WHERE name IN"
        " ('lock_timeout', 'statement_timeout')").splitlines())
    refused = refusals(settings) + timeout_refusals(timeouts)
    if refused:
        raise SystemExit("the run would leave an invariant unjudged:\n  "
                         + "\n  ".join(refused))

    names = [f"t{i}" for i in range(args.tables)]
    local = {name: f"{LOCAL_PREFIX}{i}" for i, name in enumerate(names)}
    writers_of = {name: [w for w in range(args.writers)
                         if table_of(w, args.tables) == i]
                  for i, name in enumerate(names)}
    per_table_rate = {name: args.rate * len(ws) for name, ws in writers_of.items()}
    ceilings = {name: ledger_ceiling(rate, bound_s, args.sample_interval)
                for name, rate in per_table_rate.items()}
    properties = {"type": "rest", "uri": args.catalog, "warehouse": args.warehouse,
                  "s3.endpoint": args.s3, "s3.access-key-id": access_key,
                  "s3.secret-access-key": secret_key}
    for item in args.lake_property:
        name, _, value = item.partition("=")
        properties[name] = value
    lake_command = shlex.split(args.lake_python)

    prefix = catalog_prefix(args.catalog, args.warehouse)
    created_namespace = create_remote(args.catalog, prefix, names)
    created_sql = False
    try:
        try:
            empty = read_lake(lake_command, properties, names)
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as err:
            raise SystemExit("the lake reader cannot read the new tables, so the last"
                             f" comparison could not be made (rows): {err}")
        try:
            lake_counts(lake_command, properties, names)
        except (RuntimeError, OSError, ValueError, subprocess.TimeoutExpired) as err:
            raise SystemExit("the lake reader cannot count the manifests of the new"
                             f" tables (manifests): {err}")
        if sorted(empty) != sorted(names) or any(s["rows"] for s in empty.values()):
            raise SystemExit("the lake reader did not return the new tables empty")
        ddl = [run_ddl(args.catalog, args.warehouse, args.s3, access_key, secret_key)]
        for name in names:
            ddl.append(table_ddl(local[name], f"{NAMESPACE}.{name}", SERVER, args.delay))
        db.run("".join(ddl))
        created_sql = True
        for name in names:
            policy = db.value(
                "SELECT extract(epoch FROM max_delay)::bigint, max_delay_source"
                f" FROM lakehouse.publish_policy('{local[name]}'::regclass)").split("|")
            if policy != [str(delay_s), delay_source]:
                raise SystemExit(f"{local[name]} has the delay {policy[0] or 'off'}"
                                 f" from '{policy[1]}', not {delay_s} from"
                                 f" '{delay_source}'")
        settle_s = settle_seconds(delay_s, lag_s, instance_delay_s)
        time.sleep(settle_s)

        lock = threading.Lock()
        stop = threading.Event()        # the end of the inserting
        done = threading.Event()        # the end of the sampling
        hold = {name: threading.Event() for name in names}
        idle = {w: threading.Event() for w in range(args.writers)}
        acked = [0] * args.writers      # inserts acknowledged
        begun = [0] * args.writers      # inserts started
        insert_errors, rewrite_errors = {}, {}
        no_base, windows = [], {name: [] for name in names}
        counters = {"rewrites_given_up": 0, "undrained": 0, "sample_errors": 0,
                    "check_errors": 0, "publish_failure_samples": 0,
                    "process_samples": 0, "samples": 0, "lake_counts_missing": 0,
                    "lake_counts_retried": 0, "lake_count_seconds_max": 0.0}
        publish_sqlstates, process_counts = set(), {}
        pending = {name: [] for name in names}
        pending_bytes = {name: [] for name in names}
        manifests = {name: [] for name in names}
        ledger_size, loads, memory, checks, rewrites = [], [], [], [], []
        period = 1.0 / args.rate
        t0 = time.monotonic()
        started = time.time()
        end_at = t0 + args.duration

        def writer(w):
            name = names[table_of(w, args.tables)]
            n, last = 0, 0.0
            while not stop.is_set():
                if hold[name].is_set():
                    idle[w].set()
                    # held past the end of the run, the writer ends: the rewrite
                    # that holds it is then a thread still running at the verdict
                    if time.monotonic() >= end_at:
                        break
                    time.sleep(0.2)
                    continue
                idle[w].clear()
                # behind its schedule a writer runs at most CATCH_UP times its rate
                due = max(t0 + n * period, last + period / CATCH_UP)
                if due >= end_at:
                    break
                now = time.monotonic()
                if due > now:
                    stop.wait(due - now)
                    continue
                with lock:
                    begun[w] = n + 1
                last = time.monotonic()
                try:
                    _, state = db.attempt(f"INSERT INTO {local[name]} VALUES"
                                          f" ({key(w, n)}, 'mix-{key(w, n)}')")
                except subprocess.TimeoutExpired:
                    state = "timeout"
                with lock:
                    if state is None:
                        acked[w] = n + 1
                    else:
                        insert_errors[state] = insert_errors.get(state, 0) + 1
                n += 1
            idle[w].set()

        def pending_of(name):
            return int(db.value("SELECT count(*) FROM lakehouse.lakehouse_delta_segments"
                                f" WHERE relid = '{local[name]}'::regclass"
                                " AND NOT published"))

        def sampler():
            next_at = time.monotonic()
            while not done.is_set():
                try:
                    out = db.value(
                        "SELECT c.relname, s.pending_segments, s.pending_bytes,"
                        " s.consecutive_failures, coalesce(s.last_error_sqlstate, '')"
                        " FROM lakehouse.publication_status s JOIN pg_class c"
                        " ON c.oid = s.relation"
                        f" WHERE c.relname LIKE '{LOCAL_PREFIX}%'")
                    for line in out.splitlines():
                        rel, segs, size, fails, state = line.split("|")
                        name = "t" + rel[len(LOCAL_PREFIX):]
                        pending[name].append(int(segs))
                        pending_bytes[name].append(int(size))
                        if int(fails):
                            counters["publish_failure_samples"] += 1
                            publish_sqlstates.add(state or "none")
                    ledger_size.append(int(db.value(
                        "SELECT pg_total_relation_size("
                        "'lakehouse.lakehouse_delta_segments')")))
                    pids = [line.split("|") for line in db.value(
                        "SELECT pid, backend_type FROM pg_stat_activity").splitlines()]
                    sizes = [(kind, rss_kb(pid)) for pid, kind in pids]
                    if any(size is not None for _, size in sizes):
                        memory.append({
                            "publisher_kb": max((size for kind, size in sizes
                                                 if kind == "lakehouse publisher"
                                                 and size is not None), default=None),
                            "backends_kb": sum(size for _, size in sizes
                                               if size is not None)})
                    counters["samples"] += 1
                except (subprocess.CalledProcessError, ValueError, KeyError):
                    counters["sample_errors"] += 1
                try:
                    with open("/proc/loadavg", encoding="ascii") as f:
                        loads.append(float(f.read().split()[0]))
                except (OSError, ValueError):
                    pass
                seen = watched_now()
                if seen is not None:
                    counters["process_samples"] += 1
                    for name in seen:
                        process_counts[name] = process_counts.get(name, 0) + 1
                next_at += args.sample_interval
                done.wait(max(0.0, next_at - time.monotonic()))

        def write_progress():
            if args.receipt:
                with lock:
                    state = {"started_utc": utc(started), "now_utc": utc(time.time()),
                             "acked": list(acked), "row_checks": len(checks),
                             "rewrites": len(rewrites), "insert_errors": insert_errors,
                             "rewrite_errors": rewrite_errors, **counters}
                tmp = args.receipt + ".progress.tmp"
                with open(tmp, "w", encoding="utf-8") as out:
                    out.write(json.dumps(state, indent=2) + "\n")
                os.replace(tmp, args.receipt + ".progress")

        def checker():
            next_at = time.monotonic() + args.check_interval
            while not stop.wait(max(0.0, next_at - time.monotonic())):
                for name in names:
                    with lock:
                        lo = {w: acked[w] for w in writers_of[name]}
                    try:
                        out = db.value(
                            WRITERS_SQL.format(table=local[name]) + ";"
                            f" SELECT {WRONG_SQL} FROM {local[name]}")
                        with lock:
                            hi = {w: begun[w] for w in writers_of[name]}
                        lines = out.splitlines()
                        check = {"table": name,
                                 "writers": parse_writers("\n".join(lines[:-1])),
                                 "bounds": {w: (lo[w], hi[w]) for w in lo},
                                 "wrong_values": int(lines[-1])}
                    except (subprocess.CalledProcessError, ValueError, IndexError):
                        # an answer that cannot be read is a check that failed
                        with lock:
                            counters["check_errors"] += 1
                        continue
                    checks.append(check)
                # the lake reader counts the manifests of each table's current
                # snapshot; a count that gives no answer is made again, and one
                # that never came counts against the run
                began = time.monotonic()
                found, failed = read_lake_patiently(
                    lambda: lake_counts(lake_command, properties, names),
                    lambda text: print(text, file=sys.stderr), time.sleep,
                    "a count of the lake's manifests")
                with lock:
                    counters["lake_count_seconds_max"] = max(
                        counters["lake_count_seconds_max"],
                        round(time.monotonic() - began, 1))
                    if found:
                        counters["lake_counts_retried"] += failed
                        for name, count in found.items():
                            manifests[name].append(
                                {"at_s": round(time.time() - started, 1), **count})
                    else:
                        counters["lake_counts_missing"] += 1
                write_progress()
                next_at += args.check_interval

        def fingerprint(name):
            rows, total = db.value(f"SELECT count(*), {CHECKSUM_SQL}"
                                   f" FROM {local[name]}").split("|")
            # without a snapshot argument: the published base of a staged table
            pin, files, small = db.value(
                "SELECT snapshot_id_resolved, file_count, small_files FROM"
                f" lakehouse.table_health('{local[name]}')").split("|")
            return (int(rows), int(total), int(files)), int(pin), int(small)

        def drained(name):
            limit = time.monotonic() + bound_s + 30
            while pending_of(name):
                if time.monotonic() > limit or stop.is_set():
                    counters["undrained"] += not stop.is_set()
                    return False
                time.sleep(1)
            return True

        def rewrite(name):
            hold[name].set()
            try:
                limit = time.monotonic() + 30
                while not all(idle[w].is_set() for w in writers_of[name]):
                    if time.monotonic() > limit:
                        break
                    time.sleep(0.2)
                if not drained(name):
                    return
                # before its first publication a staged table has no base, and
                # the rewrite is refused: none is tried
                if db.value(f"SELECT count(*) FROM public.{RECORD}"
                            f" WHERE relid = '{local[name]}'::regclass") == "0":
                    no_base.append({"table": name, "at_utc": utc(time.time())})
                    return
                step, states = "repin", []
                before = pin = small = None
                for attempt in range(REWRITE_TRIES):
                    if step == "drain" and not drained(name):
                        return
                    if step in ("repin", "drain"):
                        # read with the ledger empty and the writers held
                        before, pin, small = fingerprint(name)
                    began, t = time.time(), time.monotonic()
                    # a plain standalone SELECT, never in a transaction block;
                    # dry_run defaults to true
                    try:
                        out, state = db.attempt(rewrite_statement(local[name], pin),
                                                timeout=REWRITE_TIMEOUT_S)
                    except subprocess.TimeoutExpired:
                        out, state = None, "timeout"
                    seconds = time.monotonic() - t
                    with lock:
                        windows[name].append((began, began + seconds))
                    if state is None:
                        after, _, _ = fingerprint(name)
                        status, files_in, files_out, new = out.split("|")
                        rewrites.append({
                            "table": name, "status": status, "files_in": int(files_in),
                            "files_out": int(files_out),
                            "new_snapshot": int(new) if new else None,
                            "before": before, "after": after,
                            "small_files_before": small,
                            "seconds": round(seconds, 3), "began_s": began,
                            "retried_after": states,
                            **probe_metadata(args.catalog, prefix, name),
                            "at_utc": utc(time.time())})
                        return
                    states.append(state)
                    with lock:
                        rewrite_errors[state] = rewrite_errors.get(state, 0) + 1
                    step = rewrite_step(state)
                    if step is None:
                        return
                    time.sleep(REWRITE_RETRY_S)
                counters["rewrites_given_up"] += 1
            except (subprocess.CalledProcessError, ValueError):
                with lock:
                    rewrite_errors["unknown"] = rewrite_errors.get("unknown", 0) + 1
            finally:
                hold[name].clear()

        def maintainer():
            step = args.rewrite_interval / len(names)
            turn = 0
            next_at = time.monotonic() + step
            while not stop.wait(max(0.0, next_at - time.monotonic())):
                rewrite(names[turn % len(names)])
                turn += 1
                next_at += step

        # what a thread's body is, by name: a thread that ends with an
        # exception, or is alive at the verdict, fails the run
        jobs = [(f"writer {w}", (lambda w=w: writer(w)))
                for w in range(args.writers)]
        jobs += list(zip(("sampler", "checker", "maintainer"),
                         (sampler, checker, maintainer)))
        ended = []
        spawned = [(name, threading.Thread(target=run_guarded,
                                           args=(body, name, ended, lock),
                                           daemon=True))
                   for name, body in jobs]
        writers = [t for name, t in spawned if name.startswith("writer ")]
        others = [t for name, t in spawned if not name.startswith("writer ")]
        for _, t in spawned:
            t.start()
        for t in writers:
            t.join()
        stop.set()
        insert_seconds = time.monotonic() - t0
        # a check can still be in a count of the manifests: up to three tries
        others[1].join(timeout=LAKE_TRIES * LAKE_COUNT_TIMEOUT_S
                       + (LAKE_TRIES - 1) * LAKE_RETRY_S + 60)
        others[2].join(timeout=REWRITE_TIMEOUT_S + bound_s + 600)

        drain_limit = time.monotonic() + bound_s + 30
        while time.monotonic() < drain_limit:
            if not any(pending_of(name) for name in names):
                break
            time.sleep(1)
        drain_seconds = time.monotonic() - t0 - insert_seconds
        done.set()
        others[0].join(timeout=60)

        lake, lake_failures = read_lake_patiently(
            lambda: read_lake(lake_command, properties, names),
            lambda text: print(text, file=sys.stderr), time.sleep)
        # the last read counted the manifests too; a table whose count is blank
        # there, or absent, counts as one whose count never came
        with lock:
            for name in names:
                side = lake.get(name) or {}
                if (isinstance(side.get("manifests"), int)
                        and isinstance(side.get("manifest_bytes"), int)):
                    manifests[name].append(
                        {"at_s": round(time.time() - started, 1),
                         "manifests": side["manifests"],
                         "manifest_bytes": side["manifest_bytes"]})
                else:
                    counters["lake_counts_missing"] += 1
        finals, per_table, timing, ledgers = [], {}, {}, {}
        for name in names:
            inserted = {w: acked[w] for w in writers_of[name]}
            rows, total = db.value(f"SELECT count(*), {CHECKSUM_SQL}"
                                   f" FROM {local[name]}").split("|")
            finals.append({
                "table": name, "inserted": inserted, "lake_side": lake.get(name),
                "table_side": {
                    "writers": parse_writers(db.value(
                        WRITERS_SQL.format(table=local[name]))),
                    "wrong_values": int(db.value(
                        f"SELECT {WRONG_SQL} FROM {local[name]}")),
                    "rows": int(rows), "checksum": int(total)}})
            ledger = parse_ledger(db.value(
                "SELECT snapshot_id, extract(epoch FROM staged_at) * 1000,"
                " extract(epoch FROM pg_xact_commit_timestamp(xmin)) * 1000, xmin,"
                f" extract(epoch FROM publish_started) * 1000 FROM public.{RECORD}"
                f" WHERE relid = '{local[name]}'::regclass"))
            ledgers[name] = ledger
            lags, without = ledger_lags(ledger)
            ages = ages_at_publish_start(ledger)
            per_table[name] = {
                "start_ages": ages, "unpublished_at_end": pending_of(name),
                "without_commit_time": without, "inserted": sum(inserted.values()),
                "published_rows": int(db.value(
                    f"SELECT coalesce(sum(row_count), 0) FROM public.{RECORD}"
                    f" WHERE relid = '{local[name]}'::regclass"))}
            timing[name] = {
                "age_at_publish_start": summarize(ages),
                "age_at_publish_start_within_bound": within(ages, bound_s),
                "ledger_lag": summarize(lags),
                "publish_duration": summarize(publish_durations(ledger)),
                "publish_duration_over_time": trend(publish_points(ledger)),
                "publishes": len({r[3] for r in ledger}),
                "segments_per_publish": segments_per_publish(ledger),
                "commits_per_minute": commits_per_minute(len(ledger), insert_seconds),
                "rewrite_duration_over_time": trend(
                    [(r["began_s"], r["seconds"]) for r in rewrites
                     if r["table"] == name and r["status"] in REWRITE_DONE]),
                "age_at_publish_start_while_another_table_is_rewritten":
                    ages_by_window(
                        [(start_ms / 1000.0, (start_ms - staged_ms) / 1000.0)
                         for _, staged_ms, _, _, start_ms in ledger],
                        [w for other in names if other != name
                         for w in windows[other]],
                        settings["sleep_s"]),
                "at_the_end": ({"snapshots": lake[name].get("snapshots"),
                                "manifests_of_the_current_snapshot":
                                    lake[name].get("manifests")}
                               if name in lake else NOT_READ),
                "pending_segments_max": max(pending[name], default=None),
                "pending_bytes_max": max(pending_bytes[name], default=None),
                "pending_segments_drift": quarters(pending[name]),
                "rows_inserted": sum(inserted.values()),
                "rewrites": [r for r in rewrites if r["table"] == name]}

        total_seconds = insert_seconds + drain_seconds
        expected_samples = int(total_seconds / args.sample_interval)
        planned = int(args.rate * args.duration) * args.writers
        alive = [name for name, t in spawned if t.is_alive()]
        state = {
            "names": names, "checks": checks, "finals": finals,
            "expected_checks": expected_checks(args.duration, args.check_interval,
                                               len(names)),
            "check_errors": counters["check_errors"], "per_table": per_table,
            "bound_s": bound_s, "rewrites": rewrites,
            "undrained": counters["undrained"], "insert_errors": insert_errors,
            "rewrite_errors": rewrite_errors,
            "rewrites_given_up": counters["rewrites_given_up"],
            "publish_failure_samples": counters["publish_failure_samples"],
            "publish_sqlstates": publish_sqlstates,
            "sample_errors": counters["sample_errors"], "pending": pending,
            "ceilings": ceilings, "expected_samples": expected_samples,
            "manifests": manifests,
            "lake_counts_missing": counters["lake_counts_missing"],
            "rows_inserted": sum(acked), "rows_planned": planned,
            "samples": counters["samples"], "ended": ended, "alive": alive,
        }
        invariants, verdict = verdicts(verdict_parts(state))
        receipt = {
            "run": "mixed append, publish and rewrite run (R2 gate)",
            "evidence": "local runtime against the emulator fixture stack"
                        " (RULES section 10)",
            "commit": args.commit, "build": args.build,
            "assertions": db.value("SHOW debug_assertions"),
            "server_version": db.value("SHOW server_version"),
            "extensions": extensions, "fixtures": args.fixture,
            "started_utc": utc(started), "ended_utc": utc(time.time()),
            "reservation": {"start_utc": args.reservation_start,
                            "end_utc": args.reservation_end,
                            "also_ran": args.also_ran},
            "settings": {**settings, "publish_database": publish_database,
                         "table_settings_set_by": "lakehouse.set_table_option",
                         "publish_max_delay_s": delay_s,
                         "publish_max_delay_source": delay_source,
                         "instance_publish_max_delay_s": instance_delay_s,
                         "publish_max_lag_s": lag_s,
                         "waited_before_first_insert_s": settle_s,
                         "lock_timeout_ms": timeouts.get("lock_timeout"),
                         "statement_timeout_ms": timeouts.get("statement_timeout"),
                         "maintenance": "lakehouse.rewrite_data_files, binpack, with"
                                        " dry_run => false and otherwise the call's"
                                        " defaults; no expiry, no orphan removal"},
            "bound_rule": "delay + max(1, min(publish_max_lag, delay, instance delay"
                          " if on))",
            "ledger_ceiling_segments": ceilings,
            "ledger_ceiling_rule": f"{PUBLISH_ALLOWANCE} * ceil({CATCH_UP} * a table's"
                                   " rate * (bound + sample interval))",
            "load": {"rows_inserted": sum(acked), "rows_planned": planned,
                     "insert_seconds": round(insert_seconds, 1),
                     "drain_seconds": round(drain_seconds, 1)},
            "errors_counted": {
                "insert": insert_errors, "rewrite": rewrite_errors,
                "after_a_rewrite_state": REWRITE_STEPS,
                "rewrites_not_tried_for_want_of_a_base": no_base,
                "rewrite_states_the_specs_name": REWRITE_RETRYABLE,
                "insert_states_the_specs_name": "none"},
            "tables": timing,
            "row_checks": len(checks),
            "samples": counters["samples"],
            "ledger_relation_bytes": ({"first": ledger_size[0], "last": ledger_size[-1],
                                       "max": max(ledger_size)} if ledger_size else None),
            "memory": memory_report(memory),
            "host_load_1min": ({"min": min(loads), "max": max(loads)} if loads
                               else "not available on this platform"),
            "processes": process_report(process_counts, counters["process_samples"]),
            "lake_read_method": "PyIceberg, a scan of each remote table at its"
                                " current snapshot, after the drain, with the store's"
                                " own keys and not through the catalog's signer",
            "lake_last_read_retried": lake_failures,
            "lake_last_read_came": bool(lake),
            "lake_manifests": manifest_report(manifests),
            "manifest_bound": "the default properties of Iceberg's writer: one"
                              " short of 100 in the newest bin, then two for each"
                              " 8 MB of the manifests and one less (module 05d)",
            "lake_counts_missing": counters["lake_counts_missing"],
            "lake_counts_retried": counters["lake_counts_retried"],
            "lake_count_seconds_max": counters["lake_count_seconds_max"],
            "threads_ended_early": ended,
            "threads_alive_at_verdict": alive,
            "reported_not_judged": "commits per minute, segments per publish, publish"
                                   " and rewrite duration over time, snapshot count"
                                   " and load-table reply size at each rewrite,"
                                   " manifests at the end, and the ages while another"
                                   " table is rewritten",
            "not_exercised": NOT_EXERCISED,
            "invariants": invariants,
            "verdict": verdict,
        }
        text = json.dumps(receipt, indent=2)
        print(text)
        if args.receipt:
            with open(args.receipt, "w", encoding="utf-8") as out:
                out.write(text + "\n")
        return 0 if verdict == "PASS" else 1
    finally:
        if created_sql:
            try:
                db.run("".join(f"DROP TABLE IF EXISTS {local[name]};" for name in names)
                       + f" DROP FOREIGN DATA WRAPPER IF EXISTS {WRAPPER} CASCADE;"
                       f" DROP FUNCTION IF EXISTS public.{RECORD}() CASCADE;"
                       f" DROP TABLE IF EXISTS public.{RECORD}")
            except subprocess.CalledProcessError:
                print("cleanup: could not drop the run's SQL objects", file=sys.stderr)
        if not drop_remote(args.catalog, prefix, names, created_namespace):
            print("cleanup: could not drop the run's remote tables or namespace",
                  file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
