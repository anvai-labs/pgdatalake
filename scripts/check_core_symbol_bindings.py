#!/usr/bin/env python3
"""Fail when a loadable module binds a server symbol to a library.

The server exports its symbols for the modules it loads, and a module
normally finds them at load time. On macOS the linker first looks for an
undefined symbol in the libraries on the link line and only then leaves it
for that lookup. macOS 26's system library exports `hash_create`,
`hash_destroy` and `hash_search`, so a module calling the server's functions
of those names was bound to the system's, which take other arguments: the
managed write state crashed the backend on its first INSERT.

PostgreSQL's own modules are linked against the server executable
(`-bundle_loader`), and the loader takes their server symbols from there.
The lakehouse module cannot be: it is defined in a directory the build
processes before that executable exists, so it assembles its own link line.
It keeps the three known names by defining them itself as private forwards
to the server's functions (src/backend/access/lakehouse/server_symbols.c).

Every symbol the server exports must therefore be left to the loader, which
takes it from the server. This checks the linker's own record, so it runs on
macOS only. The lakehouse meson build runs it as a test. It works on any
module: one linked with -bundle_loader names the server executable for its
symbols, and one linked in a flat namespace leaves every symbol to the
loader, which finds the server's first.

    python3 scripts/check_core_symbol_bindings.py MODULE SERVER_BINARY
    python3 scripts/check_core_symbol_bindings.py --self-test

Exit status 1 lists the misbound symbols and says where the fix belongs.
"""

import argparse
import pathlib
import subprocess
import sys


# How the linker records a symbol the loader will take from the server: left
# by name; bound to the main executable (a module linked with -bundle_loader);
# or, in a flat namespace, recorded against the module itself and resolved in
# load order, the server executable first.
LOAD_TIME = ("<flat-namespace>", "<main-executable>", "<this-image>")


def run(command):
    """A tool's output, or a plain message when it cannot run."""
    try:
        return subprocess.run(command, capture_output=True, text=True,
                              check=True).stdout
    except FileNotFoundError:
        raise SystemExit(f"this check needs {command[0]}: it runs on macOS")
    except subprocess.CalledProcessError as failure:
        raise SystemExit(f"{' '.join(command)} failed: {failure.stderr.strip()}")


def parse_imports(listing):
    """Symbol -> the images the linker bound it to, in `dyld_info -imports`
    output. A set: a universal image lists every slice, and one slice may
    bind what another leaves to the loader."""
    bound = {}
    for line in listing.splitlines():
        # "[ordinal]  _symbol[+0xaddend]  [weak-import]  (from image)". The
        # ordinal column is printed for an image linked with chained fixups
        # only; the addend, for a bind at an offset into the symbol.
        if "(from" not in line:
            continue
        before, image = line.split("(from", 1)
        symbols = [part for part in before.split() if part.startswith("_")]
        if symbols:
            name = symbols[-1].split("+", 1)[0]
            bound.setdefault(name, set()).add(image.strip().rstrip(")"))
    return bound


def imports(module):
    """Symbol -> the images the linker bound it to."""
    bound = parse_imports(run(["dyld_info", "-imports", str(module)]))
    if not bound:
        raise SystemExit(f"{module}: dyld_info listed no imports")
    return bound


def misbound(bound, server_symbols):
    """Server symbols bound to a library in any slice of the module."""
    return sorted(name for name, images in bound.items()
                  if name in server_symbols
                  and any(image not in LOAD_TIME for image in images))


def exports(server):
    """Symbols the server defines, with 'nm' type letters: an undefined
    entry ('U') is one the server itself imports, such as a libc function."""
    listing = run(["nm", "-g", str(server)])
    defined = set()
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) >= 3 and parts[1] != "U" and parts[2].startswith("_"):
            defined.add(parts[2])
    if not defined:
        raise SystemExit(f"{server}: nm listed no defined symbols")
    return defined


def self_test():
    """Every listing dyld_info prints parses to the bindings it names: both
    link formats, a bind with an addend, an image name with a space, and each
    slice of a universal image on its own."""
    server = {"_hash_create", "_palloc", "_hash_search"}
    classic = ("_hash_create  (from libSystem)\n"
               "         _palloc  [weak-import]  (from <main-executable>)\n"
               "         _lakehouse_own  (from /opt/my lib/libdyld.dylib)\n"
               "         _hash_search  (from libSystem)\n")
    # An image linked with chained fixups prints the ordinal column first,
    # and a bind at an offset into a symbol carries its addend.
    chained = ("      0x0000  _hash_create  (from libSystem)\n"
               "      0x0001  _palloc  [weak-import]  (from <main-executable>)\n"
               "      0x0002  _lakehouse_own  (from /opt/my lib/libdyld.dylib)\n"
               "      0x0003  _hash_search+0x100  (from libSystem)\n")
    listings = {
        "classic": "        -imports:\n" + classic,
        "chained fixups": "        -imports:\n" + "".join(chained),
    }
    expected = {"_hash_create": {"libSystem"}, "_palloc": {"<main-executable>"},
                "_lakehouse_own": {"/opt/my lib/libdyld.dylib"},
                "_hash_search": {"libSystem"}}
    for name, listing in listings.items():
        bound = parse_imports(listing)
        wrong = misbound(bound, server)
        if bound != expected or wrong != ["_hash_create", "_hash_search"]:
            raise SystemExit(f"self-test: a {name} listing parsed as {bound}, "
                             f"misbound {wrong}")
    # a universal image lists each slice: one binds a name the other leaves
    universal = ("/mod.bundle [x86_64]:\n    -imports:\n"
                 "      _hash_create  (from libSystem)\n"
                 "      _palloc  (from <flat-namespace>)\n"
                 "/mod.bundle [arm64]:\n    -imports:\n"
                 "      _hash_create  (from <this-image>)\n"
                 "      _palloc  (from <flat-namespace>)\n")
    bound = parse_imports(universal)
    wrong = misbound(bound, server)
    wanted = {"_hash_create": {"libSystem", "<this-image>"},
              "_palloc": {"<flat-namespace>"}}
    if bound != wanted or wrong != ["_hash_create"]:
        raise SystemExit(f"self-test: a universal image parsed as {bound}, "
                         f"misbound {wrong}")
    print("check_core_symbol_bindings: self-test OK")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("module", type=pathlib.Path, nargs="?")
    parser.add_argument("server", type=pathlib.Path, nargs="?", help="the postgres binary")
    parser.add_argument("--self-test", action="store_true",
                        help="check the listing parser on every listing dyld_info "
                             "prints and exit")
    args = parser.parse_args()
    if args.self_test:
        if args.module is not None or args.server is not None:
            parser.error("--self-test takes no module or server")
        return self_test()
    if args.module is None or args.server is None:
        parser.error("a module and the server binary are required")

    bound = imports(args.module)
    server_symbols = exports(args.server)
    wrong = misbound(bound, server_symbols)
    if wrong:
        print(f"{args.module}: {len(wrong)} server symbol(s) are bound to a library "
              "instead of being left for the server:", file=sys.stderr)
        for name in wrong[:10]:
            libraries = ", ".join(sorted(image for image in bound[name]
                                         if image not in LOAD_TIME))
            print(f"  {name}  (from {libraries})", file=sys.stderr)
        print("Define each name in the module as a private forward to the server's "
              "function, as src/backend/access/lakehouse/server_symbols.c does.",
              file=sys.stderr)
        return 1
    resolved = sum(1 for images in bound.values() if images & set(LOAD_TIME))
    print(f"{args.module.name}: {resolved} symbol(s) left to the loader, "
          "none of the server's bound to a library")
    return 0


if __name__ == "__main__":
    sys.exit(main())
