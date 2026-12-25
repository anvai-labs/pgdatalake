"""Load, enumerate and compare immutable read-planning fixture tiles."""

import argparse
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
TILES = ROOT / 'scripts/read_planning_tiles'


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'duplicate tile key: {key}')
        result[key] = value
    return result


def valid_edit(edit):
    if not isinstance(edit, dict) or not all(isinstance(s, str) for s in edit.values()):
        return False
    if not re.fullmatch(r'[A-Za-z0-9_]+\.[ch]', edit.get('file', '')):
        return False
    if 'replace' in edit and not edit['replace']:
        return False
    return set(edit) - {'file', 'replace'} in ({'text'}, {'probe', 'control'})


def parse_tile(category, text):
    tile = json.loads(text, object_pairs_hook=unique_keys)
    if (not re.fullmatch(r'RP[0-9]{2,}', category)
            or not isinstance(tile, dict) or set(tile) != {'title', 'severity', 'issue', 'cases'}
            or tile['severity'] not in ('Low', 'Medium')
            or type(tile['issue']) is not int or tile['issue'] <= 0
            or not isinstance(tile['title'], str) or not tile['title'].strip()
            or not isinstance(tile['cases'], dict) or not tile['cases']):
        raise ValueError(f'{category}: invalid fixture tile')
    result = {}
    for name, case in tile.pop('cases').items():
        key = f'{category}-{name}'
        if (not re.fullmatch(r'[a-z][a-z0-9_]*', name)
                or not isinstance(case, dict) or set(case) != {'reason', 'status', 'edits', 'known', 'desired'}
                or not isinstance(case['reason'], str) or not case['reason'].strip()
                or case['status'] not in ('deferred', 'promoted')
                or not isinstance(case['edits'], list) or not all(map(valid_edit, case['edits']))
                or not any(edit.get('probe') != edit.get('control') for edit in case['edits'])
                or case['known'] == case['desired']
                or not all(isinstance(items, list) and all(isinstance(s, str) and s for s in items)
                           for items in (case['known'], case['desired']))):
            raise ValueError(f'{key}: invalid fixture case')
        result[key] = {**tile, **case}
    return result


def load_tiles(base=None):
    return load_registry(base, TILES, 'scripts/check_read_planning_ratchet.py', parse_tile)


def load_registry(base, directory, checker, parse):
    """Read fixture data only, even when comparing with another revision."""
    if base is None:
        if directory.is_symlink():
            raise ValueError('the tile directory cannot be a symlink')
        paths = sorted(directory.iterdir())
        if not paths or any(not p.is_file() or p.is_symlink() or p.suffix != '.json' for p in paths):
            raise ValueError('missing or invalid fixture tiles')
        sources = ((p.stem, p.read_bytes()) for p in paths)
    else:
        if not re.fullmatch('[0-9a-f]{40}', base):
            raise ValueError('expected the full PR base SHA')
        # No trailing slash: a blob or symlink at the directory path must be
        # visible. A base that already has the checker cannot bootstrap again.
        folder = directory.relative_to(ROOT).as_posix()
        rows = subprocess.check_output(['git', 'ls-tree', '-r', base, '--', checker,
                                        folder], cwd=ROOT, text=True).splitlines()
        if not rows:
            return None
        paths = []
        for row in rows:
            metadata, path = row.split('\t', 1)
            if path == checker:
                continue
            # JSON is data: Git's executable bit has no effect on loading it.
            if not metadata.startswith(('100644 blob ', '100755 blob ')) or not re.fullmatch(
                    re.escape(folder) + r'/[A-Z]+[0-9]+\.json', path):
                raise ValueError(f'invalid base tile: {path}')
            paths.append(path)
        if not paths:
            raise ValueError('existing ratchet has no base tiles')
        sources = ((Path(p).stem, subprocess.check_output(['git', 'show', f'{base}:{p}'], cwd=ROOT))
                   for p in paths)
    registry = {}
    for category, text in sources:
        entries = parse(category, text)
        if registry.keys() & entries.keys():
            raise ValueError(f'duplicate category: {category}')
        registry.update(entries)
    return registry


def cases(registry, category=None):
    selected = sorted(key for key in registry if category is None or key.partition('-')[0] == category)
    if not selected:
        raise ValueError(f'no cases for {category}')
    return selected


def check_transition(base, current):
    if base is None:
        return
    if base.keys() - current.keys():
        raise ValueError('do not delete cases: promote resolved cases in place')
    for key in current.keys() - base.keys():
        if current[key]['status'] != 'promoted':
            raise ValueError(f'{key}: new coverage must already pass')
    for key, prior in base.items():
        if current[key] not in (prior, dict(prior, status='promoted')):
            raise ValueError(f'{key}: only promotion is permitted; fixtures and diagnostics are frozen')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', help='compare the complete registry against this PR base SHA')
    parser.add_argument('--category', help='restrict the listing, not the transition check')
    args = parser.parse_args()
    registry = load_tiles()
    if args.base is not None:
        check_transition(load_tiles(args.base), registry)
    for key in cases(registry, args.category):
        entry = registry[key]
        print(f"{key}: {entry['title']} | {entry['severity']} | {entry['status']} | #{entry['issue']}")
