"""Exact synthetic guard limitations. No suppression applies to the real tree."""

import copy
import json
import re
import unittest

import test_read_planning as fixtures
from check_read_planning_ratchet import LEDGER, check_transition


class RatchetTest(unittest.TestCase):
    def test_transition(self):
        original = {'RP01-call': {'severity': 'Medium', 'issue': 443, 'reason': 'test', 'status': 'deferred'}}
        promoted = copy.deepcopy(original)
        promoted['RP01-call']['status'] = 'promoted'
        check_transition(original, original)
        check_transition(original, promoted)
        for old, new in [(original, {}), (promoted, original), (original, {**original, 'extra': {}})]:
            with self.assertRaises(ValueError):
                check_transition(old, new)
        for key, value in [('severity', 'High'), ('issue', None), ('reason', ''), ('status', 'skip')]:
            bad = copy.deepcopy(original)
            bad['RP01-call'][key] = value
            with self.assertRaises(ValueError):
                check_transition(None, bad)

    def test_unexpected_results_fail_closed(self):
        broken, desired = CASES['RP01-call']
        with self.assertRaisesRegex(AssertionError, 'promote'):
            self.check_result('RP01-call', 'deferred', desired)
        with self.assertRaisesRegex(AssertionError, 'unreviewed'):
            self.check_result('RP01-call', 'deferred', ['some other failure'])
        with self.assertRaisesRegex(AssertionError, 'regressed'):
            self.check_result('RP01-call', 'promoted', broken)
        self.check_result('RP01-call', 'promoted', desired)

    def check_result(self, case, status, actual):
        broken, desired = CASES[case]
        if status == 'deferred':
            self.assertNotEqual(actual, desired, f'{case} fixed: promote it in {LEDGER.name}')
            self.assertEqual(actual, broken, 'unreviewed change to the known failure')
        else:
            self.assertEqual(actual, desired, 'promoted case regressed')

    def test_probes(self):
        ledger = json.loads(LEDGER.read_text())
        check_transition(None, ledger)
        self.assertEqual(set(ledger), set(CASES))
        for case, (broken, desired) in CASES.items():
            with self.subTest(case=case):
                self.assertNotEqual(broken, desired)
                self.assertEqual(probe(case, control=True), desired, 'ordinary spelling regressed')
                self.check_result(case, ledger[case]['status'], probe(case, control=False))


COLLISION = ["other.h: a macro is named like the model's ProbeTag; a use of that name would not reach the model"]
CASES = {
    'RP01-call': ([], ["managed_scan.c: calls lakehouse_read_cost with ['0', '0'], not a relation's own x->rows and x->pages"]),
    'RP01-write': ([], ["managed_scan.c: sets total_cost from '0', not from the model's cost"]),
    'RP02-local': ([], COLLISION),
    'RP02-import': (COLLISION, []),
    'RP03-member': (COLLISION, []),
    'RP04-attribute': ([], ['managed_scan.c: declares a LakehouseReadCost outside a function; a model value lives in the function that takes it from the model']),
    'RP05-setting': (['managed_scan.c: a macro names a core cost setting (cpu_tuple_cost); read costs come from lakehouse_read_cost in read_planning.c'], []),
    'RP05-call': ([], ['managed_scan.c: lakehouse_managed_rel_size does not call lakehouse_read_size (read_planning.c)']),
}


def probe(case, *, control):
    tree = fixtures.ReadPlanningGuardTest()
    try:
        tree.setUp()
        face, header = 'managed_scan.c', 'read_planning.h'
        gap = ' ' if control else '\n#\n'
        mark = 'x' if control else '\u0301'
        if case == 'RP01-call':
            tree.edit(face, fixtures.MADE, fixtures.MADE + f'cost{gap}= lakehouse_read_cost{gap}(0, 0);\n')
        elif case == 'RP01-write':
            tree.append(face, f'\nvoid f(Path *p) {{ p->total_cost{gap}= 0; }}\n')
        elif case in ('RP02-local', 'RP02-import', 'RP03-member'):
            tree.write('other.h', '#define ProbeTag replacement\n')
            tag = 'extern ' + ('' if control else '_Alignas(16) ') + 'struct ProbeTag *model_hook;\n'
            if case == 'RP02-local':
                tree.append(header, tag)
            else:
                if case == 'RP03-member':
                    member = 'struct ProbeTag *member;\n'
                    tree.write('members.h', member)
                    tag = 'struct Helper {\n' + (member if control else '#include "members.h"\n') + '};\n'
                tree.write('helper.h', tag)
                tree.append(header, '#include "helper.h"\nextern struct ProbeTag *obj;\n')
        elif case == 'RP04-attribute':
            attribute = '' if control else '__attribute__((unused)) '
            tree.append(face, f'\nstatic LakehouseReadCost {attribute}fabricated;\n')
        elif case == 'RP05-setting':
            tree.append(face, f'\n#define PROBE_RATE q{mark}cpu_tuple_cost\n')
        elif case == 'RP05-call':
            tree.edit(face, 'lakehouse_read_size(', f'q{mark}lakehouse_read_size(')
        else:
            raise AssertionError(case)
        return [re.sub(r'^([^:]+):\d+:', r'\1:', item) for item in tree.problems()]
    finally:
        tree.doCleanups()
