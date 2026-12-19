"""Exercise every synthetic case and control; never filter real-tree results."""

import copy
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import check_read_planning_ratchet as ratchet

import test_read_planning as fixtures
from check_read_planning_ratchet import cases, check_transition, load_tiles, parse_tile


class RatchetTest(unittest.TestCase):
    def test_required_sentinel_name_is_reserved_for_comparison_event(self):
        workflow = Path(__file__).resolve().parents[1] / '.github/workflows/docs-sentinel.yml'
        text = workflow.read_text(encoding='utf-8')
        event = "github.event_name == 'pull_request'"
        self.assertIn("    name: ${{ " + event + " && 'sentinel' || "
                      "github.event_name == 'push' && 'contract-smoke' || 'manual-docs' }}\n", text)
        step = text.split('      - name: Reject growth or reopening of read-planning exceptions\n')[1]
        self.assertTrue(step.startswith('        if: ' + event + '\n'))
        self.assertIn('check_read_planning_ratchet.py --base "$BASE_SHA"', step.split('      - name:')[0])
        # Compare with the merge commit's base parent, which fetch-depth 2
        # provides; pull_request.base.sha can be an older, unfetched commit.
        self.assertIn('BASE_SHA=$(git rev-parse HEAD^1)', step.split('      - name:')[0])
        self.assertNotIn('pull_request.base.sha', text)

    def test_only_promotion_can_change_a_case(self):
        original = load_tiles()
        case_id = next(iter(original))
        original[case_id]['status'] = 'deferred'
        promoted = copy.deepcopy(original)
        promoted[case_id]['status'] = 'promoted'
        check_transition(original, promoted)
        check_transition(promoted, promoted)
        check_transition(original, {**original, 'RP10-new': promoted[case_id]})
        for old, new in [(original, {}), (promoted, original), (original, {**original, 'RP10-new': original[case_id]})]:
            with self.assertRaises(ValueError):
                check_transition(old, new)
        for old in (original, promoted):
            for key in ('known', 'desired', 'edits', 'reason', 'severity', 'issue'):
                changed = copy.deepcopy(old)
                changed[case_id][key] = 'substitution'
                with self.assertRaises(ValueError):
                    check_transition(old, changed)

    def test_directory_alias_cannot_reopen_enrollment(self):
        with TemporaryDirectory() as tmp:
            alias = Path(tmp) / 'tiles'
            alias.symlink_to(ratchet.TILES, target_is_directory=True)
            with mock.patch.object(ratchet, 'TILES', alias), self.assertRaises(ValueError):
                load_tiles()
        with mock.patch.object(ratchet.subprocess, 'check_output', return_value='120000 blob abc\tscripts/read_planning_tiles\n'):
            with self.assertRaises(ValueError):
                load_tiles('a' * 40)

    def test_base_commands_are_anchored_to_the_checkout(self):
        row = '100644 blob abc\tscripts/read_planning_tiles/RP01.json\n'
        with mock.patch.object(ratchet.subprocess, 'check_output',
                               side_effect=[row, (ratchet.TILES / 'RP01.json').read_bytes()]) as git:
            load_tiles('a' * 40)
        for call in git.call_args_list:
            self.assertEqual(call.kwargs.get('cwd'), Path(__file__).resolve().parents[1])

    def test_regular_tile_modes_round_trip_as_a_base(self):
        tile = ratchet.TILES / 'RP01.json'
        for mode in ('100644', '100755'):
            row = f'{mode} blob abc\tscripts/read_planning_tiles/RP01.json\n'
            with mock.patch.object(ratchet.subprocess, 'check_output', side_effect=[row, tile.read_bytes()]):
                self.assertEqual(load_tiles('a' * 40), parse_tile('RP01', tile.read_bytes()))

    def test_schema_and_duplicate_keys(self):
        with self.assertRaises(ValueError):
            parse_tile('RP01', '{"cases": {}, "cases": {}}')
        for key, value in [('severity', 'High'), ('issue', None), ('title', '')]:
            tile = {'severity': 'Low', 'issue': 443, 'title': 'Example', 'cases': {'probe': {
                'reason': 'test', 'status': 'deferred', 'known': [], 'desired': ['message'],
                'edits': [{'file': 'probe.c', 'control': 'x', 'probe': 'y'}]}}}
            parse_tile('RP01', json.dumps(tile))
            tile[key] = value
            with self.assertRaises(ValueError):
                parse_tile('RP01', json.dumps(tile))

    def test_dispatch_is_complete_and_ordered(self):
        registry = load_tiles()
        self.assertTrue(registry)
        self.assertEqual(list(cases(registry)), sorted(registry))
        # Inspect actual methods with an unfiltered loader even under -k.
        discovered = unittest.TestLoader().getTestCaseNames(type(self))
        self.assertCountEqual([name for name in discovered if name.startswith('test_RP')],
                              ['test_' + key.replace('-', '_') for key in registry])
        for category in {key.partition('-')[0] for key in registry}:
            self.assertEqual(list(cases(registry, category)),
                             sorted(key for key in registry if key.startswith(category + '-')))
        with self.assertRaises(ValueError):
            list(cases(registry, 'missing'))

    def test_changed_line_is_not_the_same_diagnostic(self):
        key = 'RP01-write'
        case = registry[key]
        actual = probe(case, 'probe')
        self.assertIn('managed_scan.c:36:', actual[0])
        with self.assertRaisesRegex(AssertionError, 'regressed'):
            self.check_result(key, case, [actual[0].replace(':36:', ':999:')])

    def test_unexpected_results_fail_closed(self):
        sample = {'known': [], 'desired': ['diagnostic'], 'status': 'deferred'}
        with self.assertRaisesRegex(AssertionError, 'promote'):
            self.check_result('sample', sample, sample['desired'])
        with self.assertRaisesRegex(AssertionError, 'changed failure'):
            self.check_result('sample', sample, ['some other failure'])
        sample['status'] = 'promoted'
        with self.assertRaisesRegex(AssertionError, 'regressed'):
            self.check_result('sample', sample, sample['known'])
        self.check_result('sample', sample, sample['desired'])

    def check_result(self, key, case, actual):
        if case['status'] == 'deferred':
            self.assertNotEqual(actual, case['desired'], f'{key} fixed: promote it in its tile')
            self.assertEqual(actual, case['known'], 'changed failure')
        else:
            self.assertEqual(actual, case['desired'], 'promoted case regressed')



def tile_test(key, case):
    def run(self):
        self.assertEqual(probe(case, 'control'), case['desired'], 'ordinary spelling regressed')
        self.check_result(key, case, probe(case, 'probe'))
    run.__doc__ = f"{key}: {case['title']} ({case['status']})"
    return run


def probe(case, variant):
    tree = fixtures.ReadPlanningGuardTest()
    try:
        tree.setUp()
        for edit in case['edits']:
            text = edit[variant] if variant in edit else edit['text']
            if 'replace' in edit:
                tree.edit(edit['file'], edit['replace'], text)
            elif (tree.lake / edit['file']).exists():
                tree.append(edit['file'], text)
            else:
                tree.write(edit['file'], text)
        return tree.problems()
    finally:
        tree.doCleanups()


# Register one discoverable unittest per immutable ID. -k RP06 selects a tile;
# CI uses standard discovery without a filter, including every subcase.
registry = load_tiles()
for key in cases(registry):
    setattr(RatchetTest, 'test_' + key.replace('-', '_'), tile_test(key, registry[key]))
