"""Guard the PR #423 fixture ledger against growth or reopened exceptions."""

import argparse
import json
from pathlib import Path
import re
import subprocess

LEDGER = Path(__file__).with_name('read_planning_ratchet.json')


def check_transition(base, current):
    if not isinstance(current, dict) or not current:
        raise ValueError('missing read-planning ratchet cases')
    if base is not None and current.keys() != base.keys():
        raise ValueError('do not add or delete cases: promote resolved cases in place')
    for case, entry in current.items():
        if (not re.fullmatch(r'RP[0-9]+-[a-z]+', case)
                or set(entry) != {'severity', 'issue', 'reason', 'status'}
                or entry['severity'] not in ('Low', 'Medium')
                or type(entry['issue']) is not int or entry['issue'] <= 0
                or not isinstance(entry['reason'], str) or not entry['reason'].strip()
                or entry['status'] not in ('deferred', 'promoted')):
            raise ValueError(f'{case}: invalid preventive guard exception')
        if base is not None and entry != base[case] and entry != dict(base[case], status='promoted'):
            raise ValueError(f'{case}: only promotion is permitted')


def read_base(sha):
    if not re.fullmatch('[0-9a-f]{40}', sha):
        raise ValueError('expected the full PR base SHA')
    path = 'scripts/' + LEDGER.name
    # A missing commit must fail, not look like the initial enrollment PR.
    if not subprocess.check_output(['git', 'ls-tree', sha, '--', path]):
        return None
    return json.loads(subprocess.check_output(['git', 'show', f'{sha}:{path}']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    args = parser.parse_args()
    check_transition(read_base(args.base), json.loads(LEDGER.read_text()))
