"""Local differential evidence only. No network access or dependency in CI."""

from html.parser import HTMLParser
from itertools import islice
import random
import re
from time import perf_counter
from urllib.parse import unquote

from cmarkgfm import github_flavored_markdown_to_html as gfm, Options
from markdown_it import MarkdownIt
from mdit_py_plugins.footnote import footnote_plugin

from check_spec_path_tiles import observe
from spec_path_documents import MATRICES, PROBES


class Facts(HTMLParser):
    """The three observable properties frozen from GitHub's GFM endpoint."""

    def __init__(self, html):
        super().__init__()
        self.targets = set()
        self.table = self.footnotes = False
        self.feed(html)
        self.close()

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        self.table |= tag == 'table'
        self.footnotes |= tag == 'section' and 'footnotes' in attrs.get('class', '')
        if tag in ('a', 'img'):
            value = attrs.get('href') or attrs.get('src')
            if value and not value.startswith('#'):
                self.targets.add(unquote(value))

    def snapshot(self):
        return [sorted(self.targets), self.table, self.footnotes]


MD = MarkdownIt('commonmark').enable('table')
PLUGIN = MarkdownIt('commonmark').enable('table').use(footnote_plugin)
MARKER = re.compile(r'(?<!\\)\*\(Superseded [0-9]{4}-[0-9]{2}-[0-9]{2}')
TEXT = re.compile(r'\ue000|\)\*|(?<![A-Za-z0-9_./$-])src/gone[A-Za-z0-9_./-]*')
SECTION = re.compile(r'(?:[0-9]+(?:\.[0-9]+)*\.?\s+)?Superseded\b')


def shown(text):
    """Read inline children in order. Preserve backticks throughout a retired note."""
    if '\ue000' in text:
        raise ValueError('reserved marker in fixture')
    section = None
    parent = None
    for token in MD.parse(MARKER.sub('\ue000', text)):
        if token.type.endswith('_open'):
            parent = token
        if not section and token.type in ('fence', 'code_block'):
            for path in TEXT.findall(token.content):
                if path.startswith('src/'):
                    yield 'path', path.rstrip('.').rstrip('/')
        if token.type != 'inline':
            continue
        if parent.type == 'heading_open':
            level = int(parent.tag[1:])
            if section and level <= section:
                section = None
            if not section and SECTION.match(token.content):
                section = level
        if section:
            continue
        depth, retired = 0, False
        for child in token.children or ():
            if child.type in ('link_open', 'image'):
                depth += int(child.type == 'link_open')
                href = child.attrGet('href') or child.attrGet('src') or ''
                path = unquote(href.split('#')[0].split('?')[0])
                if path and not retired and not re.match(r'[a-zA-Z][a-zA-Z0-9+.-]*:', href):
                    yield 'link', path
            elif child.type == 'link_close':
                depth -= 1
            elif child.type in ('text', 'code_inline'):
                for part in TEXT.findall(child.content):
                    if part == '\ue000':
                        if (child.type == 'text' and not depth
                                and parent.type in ('paragraph_open', 'td_open', 'th_open')):
                            retired = True
                    elif part == ')*':
                        retired = False
                    elif not retired:
                        yield 'path', part.rstrip('.').rstrip('/')


def compare(documents):
    refused = missed = count = 0
    for key, text in documents:
        count += 1
        result = observe(text)
        if isinstance(result, str):
            refused += 1
            continue
        missing = set(shown(text)) - {(kind, value) for _, kind, value in result}
        if missing:
            missed += 1
            if missed <= 10:
                print(f'{key}: markdown-it only {sorted(missing)!r} in {text!r}')
    print(f'{count} documents, {refused} refusals, {missed} with missing targets or paths')
    return missed


def run(registry, keys):
    docs = {k: registry[k]['edits'][0]['probe'] for k in keys}
    for name, renderer in [('cmark', gfm), ('cmark+footnotes', lambda text: gfm(
            text, options=Options.CMARK_OPT_FOOTNOTES)), ('markdown-it', MD.render),
            ('markdown-it+footnotes', PLUGIN.render), ('reader', observe)]:
        start = perf_counter()
        raw = {k: renderer(text) for k, text in docs.items()}
        print(f'{name}: {len(raw)} probes in {perf_counter() - start:.6f}s')
        if name != 'reader':
            diff = [k for k in keys if 'github' in registry[k]
                    and Facts(raw[k]).snapshot() != registry[k]['github']]
            print(f'GitHub snapshot differences: {diff}')
    # A stand-in disagreement needs inspection. It never changes a CI expectation.
    for status in ('promoted', 'deferred'):
        print(status)
        compare((k, text) for k, text in docs.items() if registry[k]['status'] == status)


def generate(name, seed, limit):
    generators = {f.__name__: f for f in MATRICES + PROBES}
    if name not in generators:
        raise SystemExit(f'choose one of {sorted(generators)}')
    factory = generators[name]
    if factory in MATRICES:
        docs = islice(factory(), limit)
    elif limit:
        docs = factory(random.Random(seed), limit)
    else:
        raise SystemExit('a seeded probe needs --limit')
    if compare(enumerate(docs, 1)):
        raise SystemExit(1)
