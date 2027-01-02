#!/usr/bin/env python3
"""The extension scripts and control files hold ASCII only.

CREATE EXTENSION reads a script in the encoding of the database. A dash or a
section sign of UTF-8 in a comment is enough to stop it in an EUC_JP database,
and in a LATIN1 database it ends up garbled in the descriptions of the objects.

Checks every *.sql and *.control file of the distribution and of the stock
packages, and the scripts that stock/managed_sql.py writes from them.
"""

import argparse
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

LAKE = Path(__file__).resolve().parents[1] / 'src/backend/access/lakehouse'


def faults(path, name):
    """Where a file leaves ASCII: one line of text for each such line."""
    return [f'{name}:{number}: {line.decode("utf-8", "replace").strip()[:100]}'
            for number, line in enumerate(path.read_bytes().split(b'\n'), 1) if not line.isascii()]


def check(lake, out):
    """How many files, how many generated scripts, and the faults in them."""
    found = [path for directory in (lake, lake / 'stock')
             for pattern in ('*.sql', '*.control') for path in sorted(directory.glob(pattern))]
    bad = [fault for path in found for fault in faults(path, path.relative_to(lake))]
    # the generated scripts hold the same faults, and a byte that is not UTF-8 stops the generator
    if bad:
        return len(found), None, bad
    generate = [sys.executable, '-B', str(lake / 'stock/managed_sql.py'), '--lake-dir', str(lake)]
    written = subprocess.run(generate, check=True, capture_output=True, text=True).stdout.split()
    for name in written:
        subprocess.run([*generate, '--out', str(out / name)], check=True)
        bad += faults(out / name, f'{name} (written by stock/managed_sql.py)')
    return len(found), len(written), bad


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    with TemporaryDirectory() as directory:
        out = Path(directory)
        probe = out / 'probe.sql'
        probe.write_bytes('-- plain\n-- a dash \u2014\n'.encode())
        if faults(probe, 'probe') != ['probe:2: -- a dash \u2014']:
            sys.exit('the check does not find a dash that is not ASCII')
        found, written, bad = check(LAKE, out)
    if bad:
        sys.exit('not ASCII, so CREATE EXTENSION can fail in a database that is not UTF-8:\n  ' + '\n  '.join(bad))
    if not found or not written:
        sys.exit(f'nothing to check: {found} files, {written} generated')
    print(f'extension scripts: {found} files and {written} generated scripts are ASCII')


if __name__ == '__main__':
    main()
