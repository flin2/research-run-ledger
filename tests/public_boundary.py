#!/usr/bin/env python3
# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Check the boundary between the private branches and the public release branch.

The private branches track the paths in PRIVATE_PATHS; the public `main` branch must carry none of them, in its tree or its history. This file is the single list of those paths: the release script reads it with `--list`.

Usage:
  public_boundary.py --list          print the private paths, one per line
  public_boundary.py --object-format print the declared Git object format
  public_boundary.py --check REF     fail if REF's tree or history contains a private path
  public_boundary.py --check-index   fail if the Git index contains a private path
  public_boundary.py --ci            in GitHub Actions: check HEAD when the run is for `main`; on any branch, fail if .gitignore ignores a private path
"""

import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parent.parent
PRIVATE_PATHS = ('_plan', '_private', 'CLAUDE.md', 'AGENTS.md')
OBJECT_FORMAT = 'sha256'


def git(*args):
    return subprocess.run(
        ['git', *args], cwd=ROOT, check=True, stdout=subprocess.PIPE, universal_newlines=True,
    ).stdout


def private_entries(names):
    found = set()
    for name in names:
        for private in PRIVATE_PATHS:
            if name == private or name.startswith(private + '/'):
                found.add(private)
    return sorted(found)


def check_ref(ref):
    errors = []
    tree = git('ls-tree', '-r', '--name-only', ref).splitlines()
    for private in private_entries(tree):
        errors.append('{} present in the tree of {}'.format(private, ref))
    for private in PRIVATE_PATHS:
        if git('log', '--format=%H', ref, '--', private).strip():
            errors.append('{} present in the history of {}'.format(private, ref))
    return errors


def check_index():
    index = git('ls-files', '--cached').splitlines()
    return ['{} present in the index'.format(private) for private in private_entries(index)]


def check_not_ignored():
    # A private path must stay tracked on the private branches, so .gitignore must never ignore it.
    result = subprocess.run(
        ['git', 'check-ignore', '--no-index', *PRIVATE_PATHS],
        cwd=ROOT, stdout=subprocess.PIPE, universal_newlines=True,
    )
    return ['{} is ignored by .gitignore'.format(path) for path in result.stdout.split()]


def main(argv):
    if argv == ['--list']:
        print('\n'.join(PRIVATE_PATHS))
        return 0
    if argv == ['--object-format']:
        print(OBJECT_FORMAT)
        return 0
    if len(argv) == 2 and argv[0] == '--check':
        errors = check_ref(argv[1])
    elif argv == ['--check-index']:
        errors = check_index()
    elif argv == ['--ci']:
        errors = check_not_ignored()
        actual = git('rev-parse', '--show-object-format').strip()
        if actual != OBJECT_FORMAT:
            errors.append('object format is {}, expected {}'.format(actual, OBJECT_FORMAT))
        if 'main' in (os.environ.get('GITHUB_REF_NAME'), os.environ.get('GITHUB_BASE_REF')):
            errors += check_ref('HEAD')
    else:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    if errors:
        print('\n'.join('FAIL: ' + error for error in errors), file=sys.stderr)
        return 1
    print('OK: public boundary')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
