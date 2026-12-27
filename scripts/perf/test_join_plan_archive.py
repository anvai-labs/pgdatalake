"""Check the historical 08d plan comparison against its recorded arms."""

import hashlib
import json
from pathlib import Path
from statistics import median
import unittest


ROOT = Path(__file__).resolve().parents[2]
MODULES = ROOT / 'specs/lakehouse/modules'
ARCHIVE = MODULES / 'fixtures/tpcds-join-cardinality/plan-selection.json'
SPEC = MODULES / '08d-join-cardinality.md'


class PlanArchive(unittest.TestCase):
    def test_diagnostic_labels(self):
        text = SPEC.read_text()
        runs = json.loads(ARCHIVE.read_text())['runs']
        for q in ('18', '28', '54', '68'):
            with self.subTest(query=q):
                samples = runs[q]['samples']
                path = ROOT / f'scripts/perf/tpcds/queries99/query{q}.sql'
                self.assertEqual({s['sql_sha256'] for s in samples},
                                 {hashlib.sha256(path.read_bytes()).hexdigest()})
                executed = {s['executed_sql_sha256'] for s in samples}
                self.assertEqual(len(executed), 1)
                self.assertRegex(executed.pop(), r'^[a-f0-9]{64}$')
                results = {(s['rows'], s['digest']) for s in samples
                           if s['status'] == 'ok'}
                self.assertEqual(len(results), 1)
                rows, digest = results.pop()
                self.assertEqual(rows, {'18': 0, '28': 1, '54': 6, '68': 23}[q])
                self.assertRegex(digest, r'^[a-f0-9]{64}$')

                arm = 'oracle' if q == '68' else 'composite_truth'
                if q == '68':
                    self.assertNotIn('composite_truth', {s['arm'] for s in samples})
                line, = (line for line in text.splitlines()
                         if line.startswith(f'| q{q} | '))
                ordinary, label, diagnostic = (
                    cell.strip() for cell in line.split('|')[2:-1])
                self.assertEqual(label, f'`{arm}`')
                pairs = [0] if q == '68' else [0, 1]
                cap = runs[q]['identity']['cap_seconds']
                timed_out = q in ('28', '54')
                self.assertEqual(ordinary, self.cell(samples, 'off', pairs,
                                                     cap if timed_out else None))
                self.assertEqual(diagnostic, self.cell(samples, arm, pairs))
                self.cell(samples, 'no_nest', pairs)

    def cell(self, samples, arm, pairs, cap=None):
        selected = [s for s in samples if s['arm'] == arm]
        self.assertEqual(sorted(s['pair'] for s in selected), pairs)
        calls = [sum(s['object'][k] for k in ('head', 'range', 'whole'))
                 for s in selected]
        if cap is not None:
            self.assertEqual({s['status'] for s in selected}, {'timeout'})
            return f'{cap} cap / {min(calls):,}–{max(calls):,}'
        self.assertEqual({s['status'] for s in selected}, {'ok'})
        self.assertEqual(len(set(calls)), 1)
        return f"{median(s['seconds'] for s in selected):.2f} / {calls[0]:,}"
