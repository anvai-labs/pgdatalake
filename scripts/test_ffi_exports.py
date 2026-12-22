#!/usr/bin/env python3
"""Every C function the Rust core exports has a caller in the shipped C code.

The C interface is private to the extension (specs/lakehouse/01-architecture.md,
decision D2). An export without a shipped caller is a contract nobody uses.
"""
import re
import unittest
from pathlib import Path

LAKE = Path(__file__).resolve().parent.parent / 'src/backend/access/lakehouse'


def exports():
    for path in sorted((LAKE / 'core/pgdatalake-core/src').rglob('*.rs')):
        # An attribute stands alone on its line; prose mentions do not count.
        for after in re.split(r'^#\[(?:unsafe\()?no_mangle\)?\]$', path.read_text(), flags=re.M)[1:]:
            yield re.search(r'\bfn (\w+)', after)[1]


class Exports(unittest.TestCase):
    def test_each_export_has_a_shipped_c_caller(self):
        names = list(exports())
        self.assertGreater(len(names), 100, 'the exports were not found')
        sources = '\n'.join(path.read_text() for path in sorted(LAKE.glob('*.[ch]')))
        called = set(re.findall(r'(\w+)\s*\(', sources))
        self.assertEqual([name for name in names if name not in called], [],
                         'delete these exports, or land them with their C caller')


if __name__ == '__main__':
    unittest.main()
