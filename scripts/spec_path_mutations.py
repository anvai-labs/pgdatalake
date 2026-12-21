"""Development only. Replay the #449 path mutations without editing the checkout."""

import contextlib
import functools
from io import StringIO
from pathlib import Path
import re
import subprocess
import tempfile
import sys
import types
import unittest
from unittest.mock import patch

import check_spec_path_tiles as tiles
import test_spec_paths as fixtures
from spec_path_mutants import MUTATIONS


def load(source):
    module = types.ModuleType('mutant')
    module.__file__ = tiles.reader.__file__
    with patch.object(sys, 'path', sys.path.copy()):
        exec(compile(source, module.__file__, 'exec'), vars(module))
    return module


def suite(module, directory):
    # Repeat the existing assertions in process, using one real git index.
    # Each ordinary edit changes only the bytes of two already tracked files.
    # The no-spec and non-repository checks still use their own directories.
    class Replay(fixtures.SpecPathsTest):
        def setUp(self):
            if self._testMethodName == 'test_a_repository_without_specs_is_reported':
                temporary = tempfile.TemporaryDirectory()
                self.addCleanup(temporary.cleanup)
                self.root = Path(temporary.name)
                return
            self.root = directory
            self.write({fixtures.GOALS: fixtures.SPECS_TEXT, fixtures.OTHER: '# Other\n\nText.\n'})

        def commit(self):
            pass

        def check(self, root=None):
            args = [module.__file__, '--root', str(root or directory)]
            out, err = StringIO(), StringIO()
            with patch.object(sys, 'argv', args), contextlib.redirect_stdout(out), \
                    contextlib.redirect_stderr(err):
                try:
                    code = module.main()
                except Exception as error:
                    self.fail(f'reader raised {error!r}')
            return subprocess.CompletedProcess(args, code, out.getvalue(), err.getvalue())

    # The actual checkout is checked once, before mutation. Its subprocess
    # cannot see a module that lives only in this process.
    names = unittest.defaultTestLoader.getTestCaseNames(Replay)
    names.remove('test_the_repositorys_specs_resolve')
    original = module.prose
    cached = functools.cache(lambda text: tuple(original(text)))
    module.prose = lambda text: iter(cached(text))
    git = module.git
    listing = git(directory, 'ls-files', '-z')
    module.git = lambda path, *args: (listing if path == directory and args == ('ls-files', '-z')
                                      else git(path, *args))
    result = unittest.TestResult()
    result.failfast = True
    with patch.dict(sys.modules, check_spec_paths=module), patch.object(sys, 'path', sys.path.copy()):
        unittest.TestSuite(Replay(name) for name in names).run(result)
    if result.errors:
        raise RuntimeError(result.errors[0][1])
    return result.failures


def run(registry, keys, full):
    source = Path(tiles.reader.__file__).read_text()
    fixture = fixtures.SpecPathsTest()
    try:
        fixture.setUp()
        fixture.test_the_repositorys_specs_resolve()
        for key in keys:
            tiles.check_case(registry[key])
        if full and (errors := suite(load(source), fixture.root)):
            raise RuntimeError(f'clean suite failed: {errors[0]}')
        survivors, invalid = [], []
        for name, old, new in MUTATIONS:
            if source.count(old) != 1:
                raise ValueError(f'{name}: expected one source match')
            try:
                mutant = load(source.replace(old, new))
            except (SyntaxError, re.error) as error:
                print(f'invalid: {name}: {error}')
                invalid.append(name)
                continue
            for key in keys:
                try:
                    tiles.check_case(registry[key], mutant)
                except (IndexError, AttributeError, TypeError, ValueError) as error:
                    print(f'{key}: {name} raised {error!r}')
                    break
                except AssertionError:
                    print(f'{key}: {name}')
                    break
            else:
                if full and (errors := suite(mutant, fixture.root)):
                    print(f'{errors[0][0].id()}: {name}')
                else:
                    survivors.append(name)
    finally:
        fixture.doCleanups()
    valid = len(MUTATIONS) - len(invalid)
    print(f'{valid - len(survivors)}/{valid} detected, {len(invalid)} invalid')
    if survivors:
        raise SystemExit(f'survivors: {survivors}')
