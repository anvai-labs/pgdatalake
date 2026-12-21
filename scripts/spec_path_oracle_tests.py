"""Local tests with the optional parser lock. Run with the development interpreter."""

import unittest
from unittest.mock import patch

import spec_path_oracle as oracle


class OracleTest(unittest.TestCase):
    def test_source_paths_inside_code(self):
        for text in ('`code src/gone/a.c` after', '    code src/gone/a.c',
                     '```sh\nsrc/gone/a.c\n```', '`*(Superseded 2026-12-17: src/gone/a.c`'):
            with self.subTest(text=text):
                self.assertEqual(list(oracle.shown(text)), [('path', 'src/gone/a.c')])

    def test_code_cannot_open_a_note_or_link(self):
        text = '`*(Superseded 2026-12-17: [x](gone.md)` [y](live.md)'
        self.assertEqual(list(oracle.shown(text)), [('link', 'live.md')])
        retired = '*(Superseded 2026-12-17: `src/gone/a.c`)* [x](live.md)'
        self.assertEqual(list(oracle.shown(retired)), [('link', 'live.md')])

    def test_report_a_missing_path(self):
        with patch.object(oracle, 'observe', return_value=[]):
            self.assertEqual(oracle.compare([('case', '`code src/gone/a.c` after')]), 1)


if __name__ == '__main__':
    unittest.main()
