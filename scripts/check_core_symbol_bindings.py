#!/usr/bin/env python3
"""Fail when a loadable module binds a server symbol to a library.

The server exports its symbols for the modules it loads, and a module
normally finds them at load time. On macOS the linker first looks for an
undefined symbol in the libraries on the link line and only then leaves it
for that lookup. macOS 26's system library exports `hash_create`,
`hash_destroy` and `hash_search`, so a module calling the server's functions
of those names was bound to the system's, which take other arguments: the
managed write state crashed the backend on its first INSERT.

Every symbol the server exports must therefore stay unresolved until load
time. The lakehouse module keeps the three known names by defining them
itself as private forwards to the server's functions
(src/backend/access/lakehouse/server_symbols.c). This checks the linker's
own record, so it runs on macOS only. The lakehouse meson build runs it as a
test; run it by hand on any other module:

    python3 scripts/check_core_symbol_bindings.py MODULE SERVER_BINARY

Exit status 1 lists the symbols and the flag that fixes each.
"""

import argparse
import pathlib
import subprocess
import sys


# How the linker records a symbol it left for the loader to find.
LOAD_TIME = ("<flat-namespace>",)
RESOLVED_AT_LOAD = "<flat-namespace>"


def imports(module):
    """Symbol -> image the linker bound it to."""
    listing = subprocess.run(["dyld_info", "-imports", str(module)],
                             capture_output=True, text=True, check=True).stdout
    bound = {}
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[0].startswith("_") and parts[1] == "(from":
            bound[parts[0]] = parts[2].rstrip(")")
    if not bound:
        raise SystemExit(f"{module}: dyld_info listed no imports")
    return bound


def exports(server):
    """Symbols the server defines, with 'nm' type letters: an undefined
    entry ('U') is one the server itself imports, such as a libc function."""
    listing = subprocess.run(["nm", "-g", str(server)],
                             capture_output=True, text=True, check=True).stdout
    defined = set()
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[1] != "U" and parts[2].startswith("_"):
            defined.add(parts[2])
    if not defined:
        raise SystemExit(f"{server}: nm listed no defined symbols")
    return defined


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("module", type=pathlib.Path)
    parser.add_argument("server", type=pathlib.Path, help="the postgres binary")
    args = parser.parse_args()

    bound = imports(args.module)
    server_symbols = exports(args.server)
    misbound = sorted(name for name, image in bound.items()
                      if image not in LOAD_TIME and name in server_symbols)
    if misbound:
        print(f"{args.module}: {len(misbound)} server symbol(s) are bound to a library "
              "instead of being left for the server:", file=sys.stderr)
        for name in misbound[:10]:
            print(f"  {name}  (from {bound[name]})", file=sys.stderr)
        print("Define each name in the module as a private forward to the server's "
              "function, as src/backend/access/lakehouse/server_symbols.c does.",
              file=sys.stderr)
        return 1
    resolved = sum(1 for image in bound.values() if image == RESOLVED_AT_LOAD)
    print(f"{args.module.name}: {resolved} symbol(s) resolved at load time, "
          "none of the server's bound to a library")
    return 0


if __name__ == "__main__":
    sys.exit(main())
