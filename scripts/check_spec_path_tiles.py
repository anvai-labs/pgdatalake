"""Run paired Markdown fixtures and compare their frozen PR baseline."""

import argparse
from concurrent.futures import ProcessPoolExecutor
import json
import re
import signal
from time import perf_counter

import check_spec_paths as reader
from check_read_planning_ratchet import ROOT, cases, check_transition, load_registry, unique_keys

TILES = ROOT / 'scripts/spec_path_tiles'


def words(value):
    return isinstance(value, str) and bool(value.strip())


def result(value):
    if isinstance(value, str):
        return bool(re.fullmatch(r'line [1-9][0-9]*: .+', value))
    return isinstance(value, list) and all(
        isinstance(row, list) and len(row) == 3 and type(row[0]) is int and row[0] > 0
        and row[1] in ('link', 'path') and words(row[2]) for row in value)


def parse_tile(category, text):
    tile = json.loads(text, object_pairs_hook=unique_keys)
    if (not re.fullmatch(r'SP[0-9]{2,}', category)
            or not isinstance(tile, dict) or set(tile) != {'title', 'severity', 'issue', 'cases'}
            or not words(tile['title']) or tile['severity'] not in ('High', 'Medium', 'Low')
            or type(tile['issue']) is not int or tile['issue'] <= 0
            or not isinstance(tile['cases'], dict) or not tile['cases']):
        raise ValueError(f'{category}: invalid spec tile')
    entries = {}
    for name, case in tile.pop('cases').items():
        key = f'{category}-{name}'
        if (not re.fullmatch(r'[a-z][a-z0-9_]*', name) or not isinstance(case, dict)
                or set(case) - {'github'} != {'reason', 'status', 'edits', 'known', 'desired'}
                or not words(case['reason']) or case['status'] not in ('promoted', 'deferred')
                or not result(case['desired']) or not result(case['known'])
                or (case['status'] == 'deferred' and case['known'] == case['desired'])
                or not isinstance(case['edits'], list) or len(case['edits']) != 1):
            raise ValueError(f'{key}: invalid case')
        if 'github' in case:
            snapshot = case['github']
            if (not isinstance(snapshot, list) or len(snapshot) != 3
                    or not isinstance(snapshot[0], list) or not all(map(words, snapshot[0]))
                    or any(type(flag) is not bool for flag in snapshot[1:])):
                raise ValueError(f'{key}: invalid GitHub snapshot')
        edit = case['edits'][0]
        if (not isinstance(edit, dict) or set(edit) not in (
                {'control', 'probe'}, {'control', 'probe', 'rule'}, {'control', 'probe', 'stress'})
                or edit.get('stress', 'quotes') != 'quotes'
                or not all(map(words, edit.values())) or edit['control'] == edit['probe']):
            raise ValueError(f'{key}: expected a probe and a distinct passing control')
        entries[key] = {**tile, **case}
    return entries


def load_tiles(base=None):
    return load_registry(base, TILES, 'scripts/check_spec_path_tiles.py', parse_tile)


def observe(text, module=reader):
    try:
        return [list(row) for row in module.citations(module.prose(text))]
    except module.CannotRun as error:
        return str(error)


def quote_stress(module):
    """Bound both regex calls even when the first fails. Charge CPU, not queue time."""
    def expired(*_):
        raise TimeoutError

    line = '> ' * 64 + 'hello'
    previous = signal.signal(signal.SIGPROF, expired)
    try:
        signal.setitimer(signal.ITIMER_PROF, 0.2)
        module.markdown_blocks.NESTED_QUOTE.match(line)
        module.QUOTE_TAB.match(line)
        return observe(line, module)
    except TimeoutError:
        return 'line 1: exceeded CPU budget'
    finally:
        signal.setitimer(signal.ITIMER_PROF, 0)
        signal.signal(signal.SIGPROF, previous)


def check_case(case, module=reader):
    edit, = case['edits']
    control = observe(edit['control'], module)
    if control != []:
        raise AssertionError(f'control: {control!r}')
    actual = observe(edit['probe'], module)
    if 'rule' in edit:
        rules = (ROOT / 'specs/lakehouse/RULES.md').read_text().split('## 7. ')[1].split('## 8. ')[0]
        if actual != case['desired']:
            raise AssertionError(f'definition refusal changed: {actual!r}')
        if edit['rule'] not in ' '.join(rules.split()):
            actual = 'line 1: missing from section 7'
    if 'stress' in edit:
        if actual != case['desired']:
            raise AssertionError(f'quote refusal changed: {actual!r}')
        actual = quote_stress(module)
    expected = case['known' if case['status'] == 'deferred' else 'desired']
    if actual != expected:
        raise AssertionError(f'expected {expected!r}, got {actual!r}')


def run_tile(item):
    category, group = item
    start = perf_counter()
    for key, case in group:
        try:
            check_case(case)
        except AssertionError as error:
            raise AssertionError(f'{key}: {error}') from error
    return f'{category}: {len(group)} cases in {perf_counter() - start:.4f}s'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', help='full PR base SHA')
    parser.add_argument('--category')
    parser.add_argument('--jobs', type=int, default=1)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--list', action='store_true')
    mode.add_argument('--mutate', action='store_true')
    mode.add_argument('--oracle', action='store_true')
    mode.add_argument('--generate', metavar='FAMILY')
    parser.add_argument('--limit', type=int)
    parser.add_argument('--seed', type=int, default=449)
    args = parser.parse_args()
    registry = load_tiles()
    if args.base is not None:
        check_transition(load_tiles(args.base), registry)
    if args.oracle or args.generate:
        import spec_path_oracle
        if args.generate:
            return spec_path_oracle.generate(args.generate, args.seed, args.limit)
        return spec_path_oracle.run(registry, cases(registry, args.category))
    if args.mutate:
        from spec_path_mutations import run
        return run(registry, cases(registry, args.category), args.category is None)
    groups = {}
    for key in cases(registry, args.category):
        case = registry[key]
        if args.list:
            print(key, case['status'], case['title'], case['reason'])
        else:
            groups.setdefault(key.partition('-')[0], []).append((key, case))
    if args.jobs == 1:
        for item in groups.items():
            print(run_tile(item))
    elif groups:
        with ProcessPoolExecutor(args.jobs) as pool:
            for row in pool.map(run_tile, groups.items()):
                print(row)


if __name__ == '__main__':
    main()
