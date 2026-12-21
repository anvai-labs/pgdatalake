"""Exercise the spec tile dispatcher and the immutable PR baseline."""

from copy import deepcopy
import json
import random
from pathlib import Path
import unittest
from unittest.mock import patch

import check_spec_path_tiles as tiles
import spec_path_documents as docs


class TileTest(unittest.TestCase):
    def test_registry(self):
        registry = tiles.load_tiles()
        self.assertEqual(list(sorted(registry)), tiles.cases(registry))
        for key, case in registry.items():
            with self.subTest(case=key):
                tiles.check_case(case)

    def test_quoted_context(self):
        for factory in (docs.tables, docs.definitions):
            quoted = next(text for text in factory() if text.startswith('# T\n\n> '))
            self.assertTrue(all(line.startswith('> ') and not line.startswith('> > ')
                                for line in quoted.splitlines()[2:]), quoted)

    def test_link_titles_are_distinct(self):
        documents = ''.join(docs.links(random.Random(449), 100))
        for title in (' "t > x"', ' (t (x))', r" 't \'x'"):
            self.assertIn(title + ')', documents)

    def test_generators(self):
        for factory in docs.MATRICES:
            self.assertIsInstance(next(factory()), str)
        for factory in docs.PROBES:
            first = list(factory(random.Random(449), 3))
            self.assertEqual(len(first), 3)
            self.assertEqual(first, list(factory(random.Random(449), 3)))

    def test_unexpected_pass_and_wrong_refusal(self):
        case = dict(tiles.load_tiles()['SP01-escape_before_two'], status='deferred',
                    known='line 1: refused')
        with self.assertRaises(AssertionError):
            tiles.check_case(case)
        case['edits'] = [{'probe': '> > x', 'control': '> x'}]
        with self.assertRaises(AssertionError):
            tiles.check_case(case)

    def test_schema(self):
        tile = json.loads((tiles.TILES / 'SP01.json').read_text())
        first = next(iter(tile['cases'].values()))
        for field, bad in [('status', 'skip'), ('reason', ''), ('known', True),
                           ('desired', [[True, 'path', 'a']]), ('edits', []),
                           ('edits', [{'probe': 'x', 'control': 'x'}])]:
            invalid = deepcopy(tile)
            next(iter(invalid['cases'].values()))[field] = bad
            with self.subTest(field=field), self.assertRaises(ValueError):
                tiles.parse_tile('SP01', json.dumps(invalid))
        for text in ['{"a": 1, "a": 2}', json.dumps(tile).replace('"probe":', '"probe": "", "probe":')]:
            with self.assertRaises(ValueError):
                tiles.parse_tile('SP01', text)
        with self.assertRaises(ValueError):
            tiles.parse_tile('SP01-X', json.dumps(tile))
        with self.assertRaises(ValueError):
            tiles.cases(tiles.load_tiles(), 'absent')
        with self.assertRaises(AssertionError):
            tiles.check_case(dict(first, desired=[[1, 'link', 'wrong']]))

    def test_base_and_promotion(self):
        current = tiles.load_tiles()
        base = deepcopy(current)
        key = next(iter(base))
        base[key]['status'] = 'deferred'
        promoted = {**base, key: dict(base[key], status='promoted')}
        tiles.check_transition(base, promoted)
        tiles.check_transition(promoted, promoted)
        for change in [{}, base, {**promoted, 'new': base[key]},
                       {**promoted, key: dict(promoted[key], reason='rewrite')}]:
            with self.assertRaises(ValueError):
                tiles.check_transition(promoted, change)
        with self.assertRaises(ValueError):
            tiles.load_tiles('HEAD')
        with patch('check_read_planning_ratchet.subprocess.check_output', return_value=''):
            self.assertIsNone(tiles.load_tiles('a' * 40))
        for row in ['100644 blob abc\tscripts/check_spec_path_tiles.py\n',
                    '120000 blob abc\tscripts/spec_path_tiles/SP01.json\n']:
            with patch('check_read_planning_ratchet.subprocess.check_output', return_value=row):
                with self.assertRaises(ValueError):
                    tiles.load_tiles('a' * 40)

    def test_sentinel_checks_full_registry(self):
        text = (Path(__file__).resolve().parents[1] / '.github/workflows/docs-sentinel.yml').read_text()
        self.assertIn('test_spec_path_tiles.py', text)
        self.assertIn('python3 -B scripts/check_spec_path_tiles.py --base "$BASE_SHA"', text)
