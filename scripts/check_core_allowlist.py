"""Check the RULES §3 core-allowlist table against the tree.

The fork may change PostgreSQL files only where specs/lakehouse/RULES.md §3
lists them. This check diffs the tree with the PostgreSQL base recorded in
.github/postgres-base and requires the table and that diff to agree in both
directions: every changed file outside the directories §3 names is covered by
a table entry, and every entry covers at least one changed file.

Later upstream syncs were squash imports, so the base commit need not be in
the fork's history and is absent from a shallow checkout. When it is missing,
the check fetches that one commit, trees only, from postgres/postgres or
--base-url, into a throwaway object store that borrows the repository's
objects. The repository keeps its refs, its configuration and its history.

Exit status: 0 when the table and the tree agree, 1 on a mismatch, 2 when the
check could not run.
"""

import argparse
from contextlib import contextmanager
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


UPSTREAM = "https://github.com/postgres/postgres.git"
PIN = ".github/postgres-base"
RULES = "specs/lakehouse/RULES.md"
SECTION = "## 3. Core-allowlist"
# The base file holds one commit ID and a newline, as datalake-ci requires.
BASE_ID = re.compile(rb"[0-9a-f]{40}\n?")
# A path, or a directory written with a trailing slash. No wildcards.
ENTRY = re.compile(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*/?")
GOVERNED = re.compile(
    r"does not govern the lakehouse directories \((?P<lakehouse>[^()]*)\)"
    r" or this repository's own files \((?P<repository>[^()]*)\)")


class CannotRun(Exception):
    """The check itself is misconfigured; exit 2."""


def git(where, *args, check=True):
    # A names-only diff needs trees alone; refuse a lazy blob fetch rather than
    # wait on the network for an answer the check does not need.
    env = dict(os.environ, GIT_NO_LAZY_FETCH="1", GIT_OPTIONAL_LOCKS="0")
    result = subprocess.run(["git", "-C", str(where), *args], capture_output=True, env=env)
    if check and result.returncode:
        detail = result.stderr.decode("utf-8", "replace").strip().splitlines()
        raise CannotRun(f"git {args[0]} failed: {detail[-1] if detail else result.returncode}")
    return result


def covers(path, entry):
    """A directory entry covers what lies under it; a file entry is exact."""
    return path.startswith(entry) if entry.endswith("/") else path == entry


def rules_text(root):
    """RULES.md as text; it is read as UTF-8 whatever the locale says."""
    try:
        return (root / RULES).read_bytes().decode("utf-8")
    except OSError:
        raise CannotRun(f"{RULES} cannot be read") from None
    except UnicodeDecodeError:
        raise CannotRun(f"{RULES} is not UTF-8 text") from None


def base_id(root):
    try:
        recorded = (root / PIN).read_bytes()
    except OSError:
        raise CannotRun(f"{PIN} is missing; this branch records no PostgreSQL base") from None
    if not BASE_ID.fullmatch(recorded):
        raise CannotRun(f"{PIN} is not one full commit ID and a newline")
    return recorded.strip().decode()


def commit(where, ref):
    """The full ID of the commit `ref` names in the repository at `where`."""
    found = git(where, "rev-parse", "--verify", "--quiet", ref + "^{commit}")
    return found.stdout.decode().strip()


@contextmanager
def object_store(root, base, url, fetch):
    """Yield the repository to diff in.

    When `base` is in the repository's object store, that is the repository
    itself. Otherwise the base is fetched into a temporary bare repository
    that borrows the repository's objects, and that is yielded instead: the
    repository keeps its refs, its configuration and, for a full clone, its
    complete history.
    """
    present = ["cat-file", "-e", base + "^{commit}"]
    if git(root, *present, check=False).returncode == 0:
        yield root
        return
    if not fetch:
        raise CannotRun(f"base {base[:12]} is not in the repository; allow the fetch")
    with tempfile.TemporaryDirectory(prefix="core-allowlist-") as scratch:
        store = Path(scratch) / "base.git"
        git(root, "init", "--quiet", "--bare", str(store))
        objects = Path(git(root, "rev-parse", "--git-path", "objects").stdout.decode().strip())
        info = store / "objects" / "info"
        info.mkdir(parents=True, exist_ok=True)
        (info / "alternates").write_text(str((root / objects).resolve()) + "\n")
        # Trees only: a names-only diff never needs the base's blobs. A
        # conforming server either sends the commit or fails the fetch.
        git(store, "fetch", "--quiet", "--depth=1", "--filter=blob:none", url, base)
        if git(store, *present, check=False).returncode:
            raise CannotRun(f"base {base[:12]} is not reachable at {url}")
        yield store


def changed_paths(store, base, head):
    # Without rename detection a renamed file is its old path and its new one,
    # so both need an entry.
    names = git(store, "diff", "--name-only", "--no-renames", "-z", base, head).stdout
    return [name.decode("utf-8", "surrogateescape") for name in names.split(b"\0") if name]


def fenced_lines(lines):
    """Return the indexes of the lines that open, close or lie inside a code fence.

    A fence opens on a line indented by at most three spaces that starts with
    three backticks or tildes, and only a line starting with the same marker
    closes it. A fence left open runs to the end of the text.
    """
    fenced, marker = set(), ""
    for index, line in enumerate(lines):
        body = line.lstrip(" ")
        at_fence = len(line) - len(body) <= 3 and body.startswith(("```", "~~~"))
        if marker:
            fenced.add(index)
            if at_fence and body.startswith(marker):
                marker = ""
        elif at_fence:
            fenced.add(index)
            marker = body[:3]
    return fenced


def parse_rules(text):
    """Return the directories an entry may not lie in, and the entries, from RULES §3."""
    lines = text.split("\n")
    # Fences are worked out over the whole text, so a block that opens before
    # the section and closes inside it is still a block.
    fenced = fenced_lines(lines)
    start = next((i for i, line in enumerate(lines)
                  if line.startswith(SECTION) and i not in fenced), None)
    if start is None:
        raise CannotRun(f"{RULES} has no '{SECTION}' section")
    end = next((i for i in range(start + 1, len(lines))
                if lines[i].startswith("## ") and i not in fenced), len(lines))
    lines = lines[start:end]

    def listed(group, what, number):
        tokens = re.findall(r"`([^`]+)`", group)
        if not tokens:
            raise CannotRun(f"{RULES}:{number}: {what} lists no path")
        for token in tokens:
            if not ENTRY.fullmatch(token):
                raise CannotRun(f"{RULES}:{number}: {token!r} is not a path or a directory")
        return tokens

    flat = " ".join(line.strip() for line in lines)
    governed = GOVERNED.search(flat)
    if not governed:
        raise CannotRun(f"{RULES} §3 must say which directories it does not govern")
    exempt = (listed(governed["lakehouse"], "the lakehouse directories", start + 1)
              + listed(governed["repository"], "the repository's own files", start + 1))

    entries, width = [], None
    for index, line in enumerate(lines):
        body = line.lstrip(" ")
        number = start + index + 1
        if start + index in fenced:
            continue  # an illustration inside a code block, not the table
        # GitHub renders a row indented by up to three spaces, and one that
        # omits its leading pipe, as part of the table, so both are read here.
        if len(line) - len(body) > 3 or "|" not in body:
            continue
        cells = [cell.strip() for cell in body.strip().strip("|").split("|")]
        if width is None:  # the header names the columns and fixes their number
            if len(cells) < 3 or cells[:2] != ["Area", "Files"]:
                raise CannotRun(f"{RULES}:{number}: the table must begin with a header whose "
                                "second column is 'Files'")
            width = len(cells)
            continue
        # Markdown does not split a cell on an escaped pipe or on a pipe inside
        # a code span, and this does, so such a row is refused rather than
        # read with an entry missing.
        if len(cells) != width:
            raise CannotRun(f"{RULES}:{number}: a table row must have {width} cells; "
                            "write no pipe inside a cell")
        if all(cell and set(cell) <= set("-:") for cell in cells):
            continue  # the separator row
        if cells[0] == "Area":
            raise CannotRun(f"{RULES}:{number}: a second header; §3 holds one table")
        for token in listed(cells[1], "the Files cell", number):
            if any(covers(token.rstrip("/"), path) for path in exempt):
                raise CannotRun(f"{RULES}:{number}: {token} lies in a directory §3 does not govern")
            if token in [entry for entry, _, _ in entries]:
                raise CannotRun(f"{RULES}:{number}: {token} is listed twice")
            entries.append((token, cells[0], number))
    if not entries:
        raise CannotRun(f"{RULES} §3 lists no files")
    return exempt, entries


def compare(changed, exempt, entries):
    """Return (PostgreSQL files changed, those without an entry, entries matching nothing)."""
    postgres = [path for path in changed if not any(covers(path, path_) for path_ in exempt)]
    unlisted = [path for path in postgres
                if not any(covers(path, entry) for entry, _, _ in entries)]
    stale = [entry for entry in entries if not any(covers(path, entry[0]) for path in changed)]
    return postgres, unlisted, stale


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent,
                        help="repository whose tree and RULES are checked")
    parser.add_argument("--head", default="HEAD", help="commit whose tree is checked")
    parser.add_argument("--base-url", default=UPSTREAM,
                        help="where a missing base commit is fetched from")
    parser.add_argument("--no-fetch", action="store_true",
                        help="fail when the base commit is not in the repository")
    parser.add_argument("--rules-only", action="store_true",
                        help="check that RULES §3 parses, and stop")
    args = parser.parse_args()
    try:
        exempt, entries = parse_rules(rules_text(args.root))
        if args.rules_only:
            areas = len({area for _, area, _ in entries})
            print(f"core allowlist: RULES §3 lists {len(entries)} entries in {areas} areas")
            return 0
        base, head = base_id(args.root), commit(args.root, args.head)
        with object_store(args.root, base, args.base_url, not args.no_fetch) as store:
            changed = changed_paths(store, base, head)
        postgres, unlisted, stale = compare(changed, exempt, entries)
    except CannotRun as error:
        print(f"core allowlist: {error}", file=sys.stderr)
        return 2
    if unlisted or stale:
        print(f"core allowlist: RULES §3 and the tree disagree (base {base[:12]}, "
              f"head {head[:12]}): {len(unlisted)} changed file(s) have no table entry, "
              f"{len(stale)} table entry/entries match no changed file", file=sys.stderr)
        for path in unlisted:
            print(f"  no table entry: {path}", file=sys.stderr)
        for entry, area, number in stale:
            print(f"  no changed file: {entry} ({area}, {RULES}:{number})", file=sys.stderr)
        return 1
    print(f"core allowlist: {len(postgres)} changed PostgreSQL files match {len(entries)} table "
          f"entries (base {base[:12]}, head {head[:12]})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
