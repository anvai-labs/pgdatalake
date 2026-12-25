#!/usr/bin/env python3
"""Write the third-party notices of the Rust module (RULES §9).

The notices file lists every third-party crate that `pgdatalake-core` is
built from on this platform, as the locked dependency set resolves it, with
each crate's licence expression and the licence, copying and notice files its
package carries. Crates used only by tests are left out; crates used only to
build (build scripts, procedural macros) are kept, which lists more than the
module links and never less.

It fails, writing nothing, when a crate has no licence expression, when an
expression names a licence this file does not list, or when a crate carries no
licence file and is not named in WITHOUT_FILE.
"""
import argparse
import json
import os
import re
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
    """The licence, copying and notice files at the top of a package, by name."""
    return sorted(entry for entry in os.listdir(directory)
                  if entry.upper().startswith(FILE_PREFIXES)
                  and (Path(directory) / entry).is_file())


def render(packages, read=lambda path: Path(path).read_text(encoding="utf-8", errors="replace")):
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
        texts = [(entry, read(os.path.join(directory, entry))) for entry in licence_files(directory)]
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
        f"The module is built from the {len(entries)} third-party Rust crates below.",
        "Each entry gives the crate's licence expression and the licence, copying",
        "and notice files its package carries, unchanged.",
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
            out += ["", f"--- {entry} ---", "", text.rstrip("\n"), ""]
    return "\n".join(out) + "\n"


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
    args = parser.parse_args(argv)
    try:
        text = render(closure(cargo_metadata(args.manifest_dir.resolve())))
    except ValueError as problem:
        print(f"third-party notices: refused\n{problem}", file=sys.stderr)
        return 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
