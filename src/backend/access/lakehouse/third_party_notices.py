#!/usr/bin/env python3
"""Write the third-party notices of the Rust module (RULES §9).

Two files. The first lists every third-party crate the locked dependency set
names for `pgdatalake-core` on this platform, with each crate's licence
expression and the licence, copying and notice files found anywhere in its
package. Crates used only by tests are left out. Crates used only to build
(build scripts, procedural macros) and optional dependencies the build does
not compile are kept, so the list is longer than what the module links.

The second is the toolchain's own notices of the Rust standard library, which
the module also links and which the locked set does not name. It is copied as
the toolchain ships it, and it is not checked against what the toolchain
builds into the library: for 1.100.0 it does not name `addr2line` or `object`.

It fails, writing nothing, when a crate has no licence expression, when an
expression names a licence this file does not list, when a crate carries no
licence file and is not named in WITHOUT_FILE, when a licence file is not
UTF-8, when a line of a licence text opens like an entry's licence line (the
package check counts those), when anything an entry writes on one line holds
a line end, or when the toolchain ships no library notices.
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT_CRATE = "pgdatalake-core"

# The licences met in the locked set when this list was written. A new one
# stops the build until someone adds it here: that is the point of the list.
# It records what is in the set; it is not a legal review.
KNOWN = frozenset({
    "0BSD", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause", "BSL-1.0", "CC0-1.0",
    "CDLA-Permissive-2.0", "ISC", "LLVM-exception", "MIT", "MIT-0",
    "Unicode-3.0", "Unlicense", "Zlib",
})

# Crates whose package carries no licence file. Each is under the licence
# named here alone, and the file says where its text stands.
WITHOUT_FILE = {"apache-avro": "Apache-2.0", "flatbuffers": "Apache-2.0"}

FILE_PREFIXES = ("LICENSE", "LICENCE", "COPYING", "NOTICE", "UNLICENSE", "COPYRIGHT")
APACHE_OPENING = "Apache License"
# Where a rustup toolchain keeps the notices of the standard library.
LIBRARY_NOTICES = Path("share/doc/rust/COPYRIGHT-library.html")


def licence_ids(expression):
    """The licence and exception identifiers of an SPDX expression, old `/` form included."""
    return [word for word in re.split(r"[\s()/]+", expression)
            if word and word not in ("AND", "OR", "WITH")]


def closure(metadata, root_name=ROOT_CRATE):
    """Third-party packages `root_name` depends on, test-only dependencies left out."""
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    members = set(metadata["workspace_members"])
    roots = [ident for ident in members if packages[ident]["name"] == root_name]
    if len(roots) != 1:
        raise ValueError(f"expected one workspace member named {root_name}, found {len(roots)}")
    seen, pending = set(), [roots[0]]
    while pending:
        ident = pending.pop()
        if ident in seen:
            continue
        seen.add(ident)
        for dep in nodes[ident]["deps"]:
            if any(kind["kind"] != "dev" for kind in dep["dep_kinds"]):
                pending.append(dep["pkg"])
    return sorted((packages[ident] for ident in seen - members),
                  key=lambda package: (package["name"], package["version"]))


def licence_files(directory):
    """The licence, copying and notice files of a package, at any depth, by relative path."""
    found = []
    for parent, _, names in os.walk(directory):
        found += [os.path.relpath(os.path.join(parent, name), directory)
                  for name in names if name.upper().startswith(FILE_PREFIXES)]
    return sorted(found)


def read_text(path):
    """A licence file's text with its own line ends."""
    with open(path, encoding="utf-8", newline="") as source:
        return source.read()


def render(packages, read=read_text):
    """The notices text, or ValueError listing every problem found."""
    problems, entries, apache_at = [], [], None
    for package in packages:
        name, version = package["name"], package["version"]
        expression = package.get("license")
        directory = os.path.dirname(package["manifest_path"])
        if not expression:
            problems.append(f"{name} {version}: no licence expression")
            continue
        unknown = sorted(set(licence_ids(expression)) - KNOWN)
        if unknown:
            problems.append(f"{name} {version}: licence not in the known list: {', '.join(unknown)}")
        texts = []
        for entry in licence_files(directory):
            try:
                texts.append((entry, read(os.path.join(directory, entry))))
            except UnicodeDecodeError:
                problems.append(f"{name} {version}: {entry} is not UTF-8")
        if not texts:
            if WITHOUT_FILE.get(name) != expression:
                problems.append(f"{name} {version}: the package carries no licence file")
        elif name in WITHOUT_FILE:
            problems.append(f"{name} {version}: is listed in WITHOUT_FILE but carries a licence file")
        if apache_at is None:
            for entry, text in texts:
                if text.lstrip().startswith(APACHE_OPENING):
                    apache_at = f"{name} {version}, file {entry}"
                    break
        entries.append((package, expression, texts))
    if any(not texts for _, _, texts in entries) and apache_at is None:
        problems.append("no package carries the Apache License text that WITHOUT_FILE points to")
    if problems:
        raise ValueError("\n".join(problems))

    out = [
        "Third-party notices",
        "",
        f"The locked dependency set of the module names the {len(entries)} third-party Rust crates below.",
        "The module is built from these; some are used only while building, and a few",
        "are optional dependencies that the build does not compile. Each entry gives",
        "the crate's licence expression and every licence, copying and notice file",
        "found in its package. The Rust standard library, which the module also",
        "links, has the notices its toolchain ships in",
        "lakehouse-rust-library-notices.html beside this file.",
        "",
    ]
    for package, expression, texts in entries:
        rule = "=" * 78
        out += [rule, f"{package['name']} {package['version']}", f"Licence: {expression}"]
        if package.get("repository"):
            out.append(f"Source: {package['repository']}")
        out.append(rule)
        if not texts:
            out += ["", "The package carries no licence file. The text of the Apache License,",
                    f"Version 2.0, stands in this file under {apache_at}.", ""]
        for entry, text in texts:
            out += ["", f"--- {entry} ---", "", text.rstrip("\r\n"), ""]
    # The package check counts the lines that open like an entry's licence
    # line against the first line's number. No licence text may hold such a
    # line, and nothing written on one line may hold a line end. A NUL counts
    # as one: grep ends a line there.
    alike = [f"{package['name']} {package['version']}: a line of {entry} opens like an entry's licence line"
             for package, _, texts in entries for entry, text in texts
             if re.search(r"^Licence: ", text, flags=re.M)]
    alike += [f"{package['name']} {package['version']}: {entry} holds a NUL"
              for package, _, texts in entries for entry, text in texts if "\0" in text]
    for package, expression, texts in entries:
        fields = [("name", package["name"]), ("version", package["version"]),
                  ("licence expression", expression), ("repository", package.get("repository") or "")]
        fields += [("licence file path", entry) for entry, _ in texts]
        alike += [f"{package['name']} {package['version']}: its {field} holds a line end"
                  for field, value in fields if re.search(r"[\n\r\0]", value)]
    text = "\n".join(out) + "\n"
    # Whatever the checks above let through, the count itself must hold.
    lines = len(re.findall(r"^Licence: ", text, flags=re.M))
    if not alike and lines != len(entries):
        alike.append(f"{lines} lines open like an entry's licence line, for {len(entries)} entries")
    if alike:
        raise ValueError("\n".join(alike))
    return text


def library_notices(sysroot):
    """The toolchain's notices of the standard library, or ValueError."""
    path = Path(sysroot) / LIBRARY_NOTICES
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"the toolchain ships no standard library notices ({LIBRARY_NOTICES})")
    return path


def sysroot(manifest_dir):
    return subprocess.run(["rustc", "--print", "sysroot"], check=True, capture_output=True,
                          text=True, cwd=manifest_dir).stdout.strip()


def cargo_metadata(manifest_dir):
    host = subprocess.run(["rustc", "-vV"], check=True, capture_output=True, text=True,
                          cwd=manifest_dir).stdout.split("host: ")[1].split()[0]
    return json.loads(subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--locked", "--filter-platform", host],
        check=True, capture_output=True, text=True, cwd=manifest_dir).stdout)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--manifest-dir", required=True, type=Path,
                        help="directory of the cargo workspace (core/)")
    parser.add_argument("--out", required=True, type=Path, help="the notices file to write")
    parser.add_argument("--library-out", required=True, type=Path,
                        help="where to copy the toolchain's standard library notices")
    args = parser.parse_args(argv)
    manifest_dir = args.manifest_dir.resolve()
    try:
        text = render(closure(cargo_metadata(manifest_dir)))
        library = library_notices(sysroot(manifest_dir))
    except ValueError as problem:
        print(f"third-party notices: refused\n{problem}", file=sys.stderr)
        return 1
    for target in (args.out, args.library_out):
        target.parent.mkdir(parents=True, exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="") as target:
        target.write(text)
    shutil.copyfile(library, args.library_out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
